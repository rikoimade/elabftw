<?php

/**
 * @author Nicolas CARPi <nico-git@deltablot.email>
 * @copyright 2026 Nicolas CARPi
 * @see https://www.elabftw.net Official website
 * @license AGPL-3.0
 * @package elabftw
 */

declare(strict_types=1);

namespace Elabftw\Models;

use Elabftw\Elabftw\CanSqlBuilder;
use Elabftw\Enums\AccessType;
use Elabftw\Enums\EntityType;
use Elabftw\Enums\Scope;
use Elabftw\Enums\State;
use Elabftw\Exceptions\ImproperActionException;
use Elabftw\Exceptions\ResourceNotFoundException;
use Elabftw\Interfaces\QueryParamsInterface;
use Elabftw\Models\Users\AnonymousUser;
use Elabftw\Models\Users\Users;
use Override;
use PDO;

use function array_filter;
use function array_key_exists;
use function array_keys;
use function array_map;
use function array_slice;
use function array_values;
use function count;
use function explode;
use function implode;
use function in_array;
use function max;
use function min;
use function sprintf;
use function strtolower;
use function trim;

/**
 * Read-only relation graph model for Experiments and Resources (Items).
 * Enforces entity read permissions on every node and guarantees edges never leak unreadable entries.
 */
final class Graph extends AbstractRest
{
    public const int DEFAULT_LIMIT = 300;

    public const int MAX_LIMIT = 1500;

    public const int MAX_DEPTH = 3;

    /**
     * Link tables between concrete entity types: [table, sourceType, targetType, prefix]
     */
    private const array LINK_TABLES = array(
        array('experiments2experiments', EntityType::Experiments, EntityType::Experiments, 'e2e'),
        array('experiments2items', EntityType::Experiments, EntityType::Items, 'e2i'),
        array('items2experiments', EntityType::Items, EntityType::Experiments, 'i2e'),
        array('items2items', EntityType::Items, EntityType::Items, 'i2i'),
    );

    public function __construct(public Users $requester)
    {
        parent::__construct();
    }

    #[Override]
    public function getApiPath(): string
    {
        return 'api/v2/graph/';
    }

    #[Override]
    public function readAll(?QueryParamsInterface $queryParams = null): array
    {
        $queryParams ??= $this->getQueryParams();
        $query = $queryParams->getQuery();

        $limit = $query->getInt('limit', self::DEFAULT_LIMIT);
        $limit = max(1, min(self::MAX_LIMIT, $limit));

        $types = $this->parseTypes($query->getString('types'));
        $includeOrphans = $query->getBoolean('include_orphans');
        $includeProvenance = $query->getBoolean('include_provenance');

        $centerTypeRaw = trim($query->getString('center_type'));
        $centerId = $query->getInt('center_id');

        if ($centerTypeRaw !== '' && $centerId > 0) {
            $centerType = $this->parseConcreteType($centerTypeRaw);
            $depth = max(1, min(self::MAX_DEPTH, $query->getInt('depth', 1)));
            return $this->buildLocalGraph($centerType, $centerId, $depth, $types, $includeProvenance, $limit);
        }

        $scopeRaw = $query->getInt('scope', Scope::Team->value);
        $scope = Scope::tryFrom($scopeRaw) ?? Scope::Team;
        if ($this->requester instanceof AnonymousUser && $scope === Scope::User) {
            $scope = Scope::Team;
        }

        $folderId = $query->getInt('folder');
        $includeSubfolders = $query->getBoolean('include_subfolders');
        $categoryId = $query->getInt('category');
        $statusId = $query->getInt('status');
        $searchQ = trim($query->getString('q'));

        return $this->buildGlobalGraph(
            types: $types,
            scope: $scope,
            folderId: $folderId > 0 ? $folderId : null,
            includeSubfolders: $includeSubfolders,
            categoryId: $categoryId > 0 ? $categoryId : null,
            statusId: $statusId > 0 ? $statusId : null,
            searchQ: $searchQ,
            includeOrphans: $includeOrphans,
            includeProvenance: $includeProvenance,
            limit: $limit,
        );
    }

    /**
     * @param list<EntityType> $types
     */
    private function buildGlobalGraph(
        array $types,
        Scope $scope,
        ?int $folderId,
        bool $includeSubfolders,
        ?int $categoryId,
        ?int $statusId,
        string $searchQ,
        bool $includeOrphans,
        bool $includeProvenance,
        int $limit,
    ): array {
        $nodesByUid = array();
        $truncated = false;
        $perTypeLimit = count($types) > 1 ? (int) ($limit / 2) + ($limit % 2) : $limit;

        foreach ($types as $type) {
            $rows = $this->fetchGlobalNodesForType(
                entityType: $type,
                scope: $scope,
                folderId: $folderId,
                includeSubfolders: $includeSubfolders,
                categoryId: $categoryId,
                statusId: $statusId,
                searchQ: $searchQ,
                limit: $perTypeLimit + 1,
            );
            if (count($rows) > $perTypeLimit) {
                $truncated = true;
                $rows = array_slice($rows, 0, $perTypeLimit);
            }
            foreach ($rows as $row) {
                $node = $this->formatNode($type, $row);
                $nodesByUid[$node['uid']] = $node;
            }
        }

        $edges = $this->collectEdgesForNodeSet($nodesByUid, $includeProvenance);

        if (!$includeOrphans) {
            $connectedUids = array();
            foreach ($edges as $edge) {
                $connectedUids[$edge['source']] = true;
                $connectedUids[$edge['target']] = true;
            }
            $nodesByUid = array_filter(
                $nodesByUid,
                static fn(array $node): bool => isset($connectedUids[$node['uid']]),
            );
        }

        return $this->buildPayload($nodesByUid, $edges, $truncated, null);
    }

    /**
     * Traverse up to $depth hops from a center node, verifying read permissions at every hop
     * so unreadable entries are never traversed or revealed.
     *
     * @param list<EntityType> $types
     */
    private function buildLocalGraph(
        EntityType $centerType,
        int $centerId,
        int $depth,
        array $types,
        bool $includeProvenance,
        int $limit,
    ): array {
        if (!in_array($centerType, $types, true)) {
            $types[] = $centerType;
        }

        $centerRows = $this->fetchReadableNodesByIds($centerType, array($centerId));
        if ($centerRows === array()) {
            throw new ResourceNotFoundException();
        }

        $centerNode = $this->formatNode($centerType, $centerRows[0]);
        $centerUid = $centerNode['uid'];
        $nodesByUid = array($centerUid => $centerNode);
        $frontier = array(
            EntityType::Experiments->value => $centerType === EntityType::Experiments ? array($centerId) : array(),
            EntityType::Items->value => $centerType === EntityType::Items ? array($centerId) : array(),
        );
        $truncated = false;

        for ($hop = 0; $hop < $depth; $hop++) {
            $discovered = array(
                EntityType::Experiments->value => array(),
                EntityType::Items->value => array(),
            );

            foreach (self::LINK_TABLES as [$table, $sourceType, $targetType]) {
                $srcFrontier = $frontier[$sourceType->value];
                if ($srcFrontier !== array() && in_array($targetType, $types, true)) {
                    foreach ($this->fetchLinkedIds($table, 'item_id', 'link_id', $srcFrontier) as $neighborId) {
                        $uid = $targetType->value . ':' . $neighborId;
                        if (!isset($nodesByUid[$uid])) {
                            $discovered[$targetType->value][$neighborId] = true;
                        }
                    }
                }

                $tgtFrontier = $frontier[$targetType->value];
                if ($tgtFrontier !== array() && in_array($sourceType, $types, true)) {
                    foreach ($this->fetchLinkedIds($table, 'link_id', 'item_id', $tgtFrontier) as $neighborId) {
                        $uid = $sourceType->value . ':' . $neighborId;
                        if (!isset($nodesByUid[$uid])) {
                            $discovered[$sourceType->value][$neighborId] = true;
                        }
                    }
                }
            }

            if ($includeProvenance) {
                foreach ($types as $type) {
                    $ids = $frontier[$type->value] ?? array();
                    if ($ids === array()) {
                        continue;
                    }
                    // Outgoing provenance from frontier nodes
                    foreach ($ids as $fid) {
                        $fNode = $nodesByUid[$type->value . ':' . $fid] ?? null;
                        if ($fNode !== null && $fNode['created_from_id'] !== null && $fNode['created_from_type'] !== null) {
                            $parentType = EntityType::tryFrom((string) $fNode['created_from_type']);
                            if ($parentType !== null && in_array($parentType, $types, true)) {
                                $parentUid = $parentType->value . ':' . $fNode['created_from_id'];
                                if (!isset($nodesByUid[$parentUid])) {
                                    $discovered[$parentType->value][(int) $fNode['created_from_id']] = true;
                                }
                            }
                        }
                    }
                    // Incoming provenance (entries duplicated from frontier nodes)
                    foreach ($types as $childType) {
                        foreach ($this->fetchChildrenByProvenance($childType, $type, $ids) as $childId) {
                            $childUid = $childType->value . ':' . $childId;
                            if (!isset($nodesByUid[$childUid])) {
                                $discovered[$childType->value][$childId] = true;
                            }
                        }
                    }
                }
            }

            $nextFrontier = array(
                EntityType::Experiments->value => array(),
                EntityType::Items->value => array(),
            );

            foreach ($types as $type) {
                $candidateIds = array_keys($discovered[$type->value] ?? array());
                if ($candidateIds === array()) {
                    continue;
                }
                $remaining = $limit - count($nodesByUid);
                if ($remaining <= 0) {
                    $truncated = true;
                    break;
                }
                $readableRows = $this->fetchReadableNodesByIds($type, $candidateIds);
                if (count($readableRows) > $remaining) {
                    $truncated = true;
                    $readableRows = array_slice($readableRows, 0, $remaining);
                }
                foreach ($readableRows as $row) {
                    $node = $this->formatNode($type, $row);
                    $nodesByUid[$node['uid']] = $node;
                    $nextFrontier[$type->value][] = (int) $row['id'];
                }
            }

            $frontier = $nextFrontier;
            if ($frontier[EntityType::Experiments->value] === array() && $frontier[EntityType::Items->value] === array()) {
                break;
            }
        }

        $edges = $this->collectEdgesForNodeSet($nodesByUid, $includeProvenance);
        return $this->buildPayload($nodesByUid, $edges, $truncated, $centerUid);
    }

    private function fetchGlobalNodesForType(
        EntityType $entityType,
        Scope $scope,
        ?int $folderId,
        bool $includeSubfolders,
        ?int $categoryId,
        ?int $statusId,
        string $searchQ,
        int $limit,
    ): array {
        $canFilter = new CanSqlBuilder($this->requester, AccessType::Read, 'entity')->getCanFilter();
        $where = array('entity.state = :state');
        $params = array(
            ':state' => array(State::Normal->value, PDO::PARAM_INT),
            ':userid' => array($this->requester->getUserid(), PDO::PARAM_INT),
        );

        if ($scope === Scope::User) {
            $where[] = 'entity.userid = :scope_userid';
            $params[':scope_userid'] = array($this->requester->getUserid(), PDO::PARAM_INT);
        } elseif ($scope === Scope::Team) {
            $where[] = 'entity.team = :scope_team';
            $params[':scope_team'] = array($this->requester->getTeam(), PDO::PARAM_INT);
        }

        if ($folderId !== null) {
            if ($includeSubfolders) {
                $subtreeIds = new Folders($this->requester)->readSubtreeIds(
                    $folderId,
                    $entityType,
                    $this->requester->getTeam(),
                );
                if ($subtreeIds === array()) {
                    return array();
                }
                $where[] = sprintf('entity.folder_id IN (%s)', implode(', ', $subtreeIds));
            } else {
                $where[] = 'entity.folder_id = :folder_id';
                $params[':folder_id'] = array($folderId, PDO::PARAM_INT);
            }
        }

        if ($categoryId !== null) {
            $where[] = 'entity.category = :category_id';
            $params[':category_id'] = array($categoryId, PDO::PARAM_INT);
        }

        if ($statusId !== null) {
            $where[] = 'entity.status = :status_id';
            $params[':status_id'] = array($statusId, PDO::PARAM_INT);
        }

        if ($searchQ !== '') {
            $where[] = '(entity.title LIKE :search_q OR CAST(entity.custom_id AS CHAR) LIKE :search_q_cid)';
            $like = '%' . $searchQ . '%';
            $params[':search_q'] = array($like, PDO::PARAM_STR);
            $params[':search_q_cid'] = array($like, PDO::PARAM_STR);
        }

        $sql = sprintf(
            '%s WHERE %s %s ORDER BY entity.modified_at DESC, entity.id DESC LIMIT %d',
            $this->getNodeSelectSql($entityType),
            implode(' AND ', $where),
            $canFilter,
            $limit,
        );

        $req = $this->Db->prepare($sql);
        foreach ($params as $key => [$val, $pdoType]) {
            $req->bindValue($key, $val, $pdoType);
        }
        $this->Db->execute($req);
        return $req->fetchAll();
    }

    /**
     * @param list<int> $ids
     */
    private function fetchReadableNodesByIds(EntityType $entityType, array $ids): array
    {
        if ($ids === array()) {
            return array();
        }
        $cleanIds = array_map(static fn(int $id): int => $id, $ids);
        $canFilter = new CanSqlBuilder($this->requester, AccessType::Read, 'entity')->getCanFilter();

        $sql = sprintf(
            '%s WHERE entity.id IN (%s) AND entity.state IN (:state_normal, :state_archived) %s',
            $this->getNodeSelectSql($entityType),
            implode(', ', $cleanIds),
            $canFilter,
        );
        $req = $this->Db->prepare($sql);
        $req->bindValue(':state_normal', State::Normal->value, PDO::PARAM_INT);
        $req->bindValue(':state_archived', State::Archived->value, PDO::PARAM_INT);
        $req->bindValue(':userid', $this->requester->getUserid(), PDO::PARAM_INT);
        $this->Db->execute($req);
        return $req->fetchAll();
    }

    private function getNodeSelectSql(EntityType $entityType): string
    {
        $writeAccessSql = $this->requester instanceof AnonymousUser || $this->requester->impersonatorId !== null
            ? '0'
            : sprintf(
                'CASE WHEN (entity.locked = 0 AND entity.state = %d AND %s) THEN 1 ELSE 0 END',
                State::Normal->value,
                new CanSqlBuilder($this->requester, AccessType::Write, 'entity')->getCanCondition(),
            );

        return sprintf(
            "SELECT
                entity.id,
                entity.title,
                entity.custom_id,
                entity.date,
                entity.modified_at,
                entity.team,
                entity.userid,
                entity.folder_id,
                entity.created_from_id,
                entity.created_from_type,
                %4\$s AS has_write_access,
                cat.title AS category_title,
                cat.color AS category_color,
                st.title AS status_title,
                st.color AS status_color,
                f.name AS folder_name,
                f.color AS folder_color,
                t.name AS team_name,
                CONCAT(u.firstname, ' ', u.lastname) AS owner
            FROM %1\$s AS entity
            LEFT JOIN %2\$s AS cat ON cat.id = entity.category
            LEFT JOIN %3\$s AS st ON st.id = entity.status
            LEFT JOIN folders AS f ON f.id = entity.folder_id
            LEFT JOIN teams AS t ON t.id = entity.team
            LEFT JOIN users AS u ON u.userid = entity.userid",
            $entityType->value,
            $entityType->toCategoryTable(),
            $entityType->toStatusTable(),
            $writeAccessSql,
        );
    }

    /**
     * Collect all permitted edges whose source AND target are both present in $nodesByUid.
     *
     * @param array<string, array> $nodesByUid
     * @return list<array{id: string, source: string, target: string, relation: string}>
     */
    private function collectEdgesForNodeSet(array $nodesByUid, bool $includeProvenance): array
    {
        $idsByType = array(
            EntityType::Experiments->value => array(),
            EntityType::Items->value => array(),
        );
        foreach ($nodesByUid as $node) {
            $idsByType[$node['type']][] = (int) $node['id'];
        }

        $edges = array();
        $seen = array();

        foreach (self::LINK_TABLES as [$table, $sourceType, $targetType, $prefix]) {
            $srcIds = $idsByType[$sourceType->value];
            $tgtIds = $idsByType[$targetType->value];
            if ($srcIds === array() || $tgtIds === array()) {
                continue;
            }
            $sql = sprintf(
                'SELECT item_id, link_id FROM %s WHERE item_id IN (%s) AND link_id IN (%s)',
                $table,
                implode(', ', $srcIds),
                implode(', ', $tgtIds),
            );
            $req = $this->Db->prepare($sql);
            $this->Db->execute($req);
            foreach ($req->fetchAll() as $row) {
                $srcUid = $sourceType->value . ':' . (int) $row['item_id'];
                $tgtUid = $targetType->value . ':' . (int) $row['link_id'];
                if ($srcUid === $tgtUid || !isset($nodesByUid[$srcUid], $nodesByUid[$tgtUid])) {
                    continue;
                }
                $edgeId = sprintf('%s:%d:%d', $prefix, (int) $row['item_id'], (int) $row['link_id']);
                if (isset($seen[$edgeId])) {
                    continue;
                }
                $seen[$edgeId] = true;
                $edges[] = array(
                    'id' => $edgeId,
                    'source' => $srcUid,
                    'target' => $tgtUid,
                    'relation' => $table,
                );
            }
        }

        if ($includeProvenance) {
            foreach ($nodesByUid as $node) {
                if ($node['created_from_id'] === null || $node['created_from_type'] === null) {
                    continue;
                }
                $parentUid = $node['created_from_type'] . ':' . $node['created_from_id'];
                if ($parentUid === $node['uid'] || !isset($nodesByUid[$parentUid])) {
                    continue;
                }
                $edgeId = sprintf('prov:%s->%s', $parentUid, $node['uid']);
                if (isset($seen[$edgeId])) {
                    continue;
                }
                $seen[$edgeId] = true;
                $edges[] = array(
                    'id' => $edgeId,
                    'source' => $parentUid,
                    'target' => $node['uid'],
                    'relation' => 'provenance',
                );
            }
        }

        return $edges;
    }

    /**
     * @param list<int> $ids
     * @return list<int>
     */
    private function fetchLinkedIds(string $table, string $matchColumn, string $returnColumn, array $ids): array
    {
        $sql = sprintf(
            'SELECT DISTINCT %s FROM %s WHERE %s IN (%s)',
            $returnColumn,
            $table,
            $matchColumn,
            implode(', ', $ids),
        );
        $req = $this->Db->prepare($sql);
        $this->Db->execute($req);
        $result = array();
        foreach ($req->fetchAll(PDO::FETCH_COLUMN) as $val) {
            $result[] = (int) $val;
        }
        return $result;
    }

    /**
     * @param list<int> $parentIds
     * @return list<int>
     */
    private function fetchChildrenByProvenance(EntityType $childType, EntityType $parentType, array $parentIds): array
    {
        $sql = sprintf(
            'SELECT id FROM %s WHERE created_from_type = :parent_type AND created_from_id IN (%s)',
            $childType->value,
            implode(', ', $parentIds),
        );
        $req = $this->Db->prepare($sql);
        $req->bindValue(':parent_type', $parentType->toInt(), PDO::PARAM_INT);
        $this->Db->execute($req);
        $result = array();
        foreach ($req->fetchAll(PDO::FETCH_COLUMN) as $val) {
            $result[] = (int) $val;
        }
        return $result;
    }

    private function formatNode(EntityType $type, array $row): array
    {
        $id = (int) $row['id'];
        $createdFromType = null;
        if ($row['created_from_type'] !== null) {
            $parsed = EntityType::fromInt((int) $row['created_from_type']);
            if ($parsed === EntityType::Experiments || $parsed === EntityType::Items) {
                $createdFromType = $parsed->value;
            }
        }

        return array(
            'uid' => $type->value . ':' . $id,
            'id' => $id,
            'type' => $type->value,
            'title' => (string) ($row['title'] ?? ''),
            'custom_id' => $row['custom_id'] !== null ? (string) $row['custom_id'] : null,
            'category_title' => $row['category_title'] !== null ? (string) $row['category_title'] : null,
            'category_color' => $row['category_color'] !== null ? (string) $row['category_color'] : null,
            'status_title' => $row['status_title'] !== null ? (string) $row['status_title'] : null,
            'status_color' => $row['status_color'] !== null ? (string) $row['status_color'] : null,
            'folder_id' => $row['folder_id'] !== null ? (int) $row['folder_id'] : null,
            'folder_name' => $row['folder_name'] !== null ? (string) $row['folder_name'] : null,
            'folder_color' => $row['folder_color'] !== null ? (string) $row['folder_color'] : null,
            'team' => (int) $row['team'],
            'team_name' => $row['team_name'] !== null ? (string) $row['team_name'] : null,
            'date' => $row['date'] !== null ? (string) $row['date'] : null,
            'modified_at' => $row['modified_at'] !== null ? (string) $row['modified_at'] : null,
            'owner' => trim((string) ($row['owner'] ?? '')),
            'url' => sprintf('%s?mode=view&id=%d', $type->toPage(), $id),
            'has_write_access' => (int) ($row['has_write_access'] ?? 0) === 1,
            'created_from_id' => $row['created_from_id'] !== null ? (int) $row['created_from_id'] : null,
            'created_from_type' => $createdFromType,
        );
    }

    /**
     * @param array<string, array> $nodesByUid
     * @param list<array{id: string, source: string, target: string, relation: string}> $edges
     */
    private function buildPayload(array $nodesByUid, array $edges, bool $truncated, ?string $centerUid): array
    {
        $usedFolderIds = array();
        foreach ($nodesByUid as $node) {
            if ($node['folder_id'] !== null) {
                $usedFolderIds[(int) $node['folder_id']] = true;
            }
        }

        $foldersPayload = array();
        if ($usedFolderIds !== array() && $this->requester->getTeam() > 0) {
            $teamFolders = new Folders($this->requester)->readAllForTeam();
            $byId = array();
            foreach ($teamFolders as $folder) {
                $byId[(int) $folder['id']] = $folder;
            }
            // Include referenced folders and their ancestors so compound folder nesting stays intact.
            $includedIds = array();
            foreach (array_keys($usedFolderIds) as $fid) {
                $curr = $fid;
                while ($curr !== null && isset($byId[$curr]) && !isset($includedIds[$curr])) {
                    $includedIds[$curr] = true;
                    $curr = $byId[$curr]['parent_id'] !== null ? (int) $byId[$curr]['parent_id'] : null;
                }
            }
            foreach (array_keys($includedIds) as $fid) {
                $f = $byId[$fid];
                $foldersPayload[] = array(
                    'id' => (int) $f['id'],
                    'parent_id' => $f['parent_id'] !== null ? (int) $f['parent_id'] : null,
                    'entity_type' => (string) $f['entity_type'],
                    'name' => (string) $f['name'],
                    'color' => $f['color'] !== null ? (string) $f['color'] : null,
                    'full_path' => (string) $f['full_path'],
                );
            }
        }

        // Strip internal provenance helper keys from public node payload if not needed, or keep them clean.
        $nodes = array_values(array_map(static function (array $node): array {
            unset($node['created_from_id'], $node['created_from_type']);
            return $node;
        }, $nodesByUid));

        return array(
            'nodes' => $nodes,
            'edges' => $edges,
            'folders' => $foldersPayload,
            'meta' => array(
                'node_count' => count($nodes),
                'edge_count' => count($edges),
                'truncated' => $truncated,
                'center_uid' => $centerUid,
            ),
        );
    }

    /**
     * @return list<EntityType>
     */
    private function parseTypes(string $raw): array
    {
        if (trim($raw) === '') {
            return array(EntityType::Experiments, EntityType::Items);
        }
        $types = array();
        foreach (explode(',', $raw) as $part) {
            $trimmed = strtolower(trim($part));
            if ($trimmed === '') {
                continue;
            }
            $type = $this->parseConcreteType($trimmed);
            if (!array_key_exists($type->value, $types)) {
                $types[$type->value] = $type;
            }
        }
        return $types !== array() ? array_values($types) : array(EntityType::Experiments, EntityType::Items);
    }

    private function parseConcreteType(string $raw): EntityType
    {
        $type = EntityType::tryFrom(strtolower(trim($raw)));
        if ($type !== EntityType::Experiments && $type !== EntityType::Items) {
            throw new ImproperActionException('Graph entity type must be experiments or items.');
        }
        return $type;
    }
}
