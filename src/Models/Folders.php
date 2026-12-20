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
use Elabftw\Enums\Action;
use Elabftw\Enums\EntityType;
use Elabftw\Enums\State;
use Elabftw\Exceptions\ForbiddenException;
use Elabftw\Exceptions\ImproperActionException;
use Elabftw\Exceptions\ResourceNotFoundException;
use Elabftw\Interfaces\QueryParamsInterface;
use Elabftw\Models\Users\AnonymousUser;
use Elabftw\Models\Users\Users;
use Elabftw\Params\Guard;
use Elabftw\Services\Filter;
use Elabftw\Traits\SetIdTrait;
use Override;
use PDO;
use Throwable;

use function _;
use function array_key_exists;
use function array_map;
use function array_merge;
use function implode;
use function in_array;
use function is_int;
use function is_numeric;
use function is_string;
use function ltrim;
use function mb_strlen;
use function sprintf;
use function trim;

/**
 * Team-scoped hierarchical folders for Experiments and Resources (Items).
 */
final class Folders extends AbstractRest
{
    use SetIdTrait;

    public const int MAX_NAME_LENGTH = 255;

    public const int MAX_DEPTH = 16;

    private const int FULL_PATH_LENGTH = 8192;

    public function __construct(public Users $requester, ?int $id = null)
    {
        parent::__construct();
        $this->setId($id);
    }

    #[Override]
    public function getApiPath(): string
    {
        return 'api/v2/folders/';
    }

    #[Override]
    public function readOne(): array
    {
        $folder = $this->readRawFolderOrExplode($this->id ?? throw new ImproperActionException('Missing folder id.'));
        $paths = $this->readPaths($folder['team'], $folder['entity_type']);
        $counts = $this->readEntryCounts(EntityType::from($folder['entity_type']), $folder['team']);
        $id = (int) $folder['id'];

        return array_merge(
            $folder,
            array(
                'full_path' => $paths[$id]['full_path'] ?? $folder['name'],
                'depth' => $paths[$id]['depth'] ?? 0,
                'entry_count' => $counts[$id] ?? 0,
            ),
        );
    }

    #[Override]
    public function readAll(?QueryParamsInterface $queryParams = null): array
    {
        $queryParams ??= $this->getQueryParams();
        $entityTypeParam = trim($queryParams->getQuery()->getString('entity_type'));
        $entityType = $entityTypeParam !== '' ? $this->parseEntityType($entityTypeParam) : null;
        return $this->readAllForTeam($entityType);
    }

    /**
     * Read all folders in the requester's current team (optionally filtered by entity type),
     * enriched with computed full_path, depth, and permission-aware entry_count.
     */
    public function readAllForTeam(?EntityType $entityType = null): array
    {
        $teamId = $this->requireTeamId();
        $sql = 'SELECT id, team, entity_type, parent_id, name, color, position, userid, created_at, modified_at
            FROM folders
            WHERE team = :team';
        if ($entityType !== null) {
            $sql .= ' AND entity_type = :entity_type';
        }
        $sql .= ' ORDER BY parent_id IS NOT NULL ASC, position ASC, name ASC, id ASC';

        $req = $this->Db->prepare($sql);
        $req->bindValue(':team', $teamId, PDO::PARAM_INT);
        if ($entityType !== null) {
            $req->bindValue(':entity_type', $entityType->value);
        }
        $this->Db->execute($req);
        $rows = $req->fetchAll();

        if ($rows === array()) {
            return array();
        }

        $typesToLoad = $entityType !== null
            ? array($entityType)
            : array(EntityType::Experiments, EntityType::Items);

        $pathsByType = array();
        $countsByType = array();
        foreach ($typesToLoad as $type) {
            $pathsByType[$type->value] = $this->readPaths($teamId, $type->value);
            $countsByType[$type->value] = $this->readEntryCounts($type, $teamId);
        }

        return array_map(static function (array $row) use ($pathsByType, $countsByType): array {
            $id = (int) $row['id'];
            $typeKey = (string) $row['entity_type'];
            $row['full_path'] = $pathsByType[$typeKey][$id]['full_path'] ?? $row['name'];
            $row['depth'] = $pathsByType[$typeKey][$id]['depth'] ?? 0;
            $row['entry_count'] = $countsByType[$typeKey][$id] ?? 0;
            return $row;
        }, $rows);
    }

    /**
     * Return a folder ID along with all of its descendant folder IDs in the same team and entity type.
     *
     * @return list<int>
     */
    public function readSubtreeIds(int $folderId, EntityType $entityType, int $teamId): array
    {
        $sql = 'WITH RECURSIVE folder_tree AS (
            SELECT id
            FROM folders
            WHERE id = :folder_id AND team = :team AND entity_type = :entity_type
            UNION ALL
            SELECT child.id
            FROM folders AS child
            INNER JOIN folder_tree AS ft ON ft.id = child.parent_id
            WHERE child.team = :team_child AND child.entity_type = :entity_type_child
        )
        SELECT id FROM folder_tree';

        $req = $this->Db->prepare($sql);
        $req->bindValue(':folder_id', $folderId, PDO::PARAM_INT);
        $req->bindValue(':team', $teamId, PDO::PARAM_INT);
        $req->bindValue(':entity_type', $entityType->value);
        $req->bindValue(':team_child', $teamId, PDO::PARAM_INT);
        $req->bindValue(':entity_type_child', $entityType->value);
        $this->Db->execute($req);

        $ids = array();
        foreach ($req->fetchAll(PDO::FETCH_COLUMN) as $id) {
            $ids[] = (int) $id;
        }
        return $ids;
    }

    /**
     * Return ordered breadcrumb chain from root to the given folder ID.
     */
    public function readBreadcrumb(int $folderId, EntityType $entityType, int $teamId): array
    {
        $sql = 'WITH RECURSIVE ancestors AS (
            SELECT id, name, color, parent_id, 0 AS level
            FROM folders
            WHERE id = :folder_id AND team = :team AND entity_type = :entity_type
            UNION ALL
            SELECT p.id, p.name, p.color, p.parent_id, a.level + 1
            FROM folders AS p
            INNER JOIN ancestors AS a ON a.parent_id = p.id
            WHERE p.team = :team_parent AND p.entity_type = :entity_type_parent
        )
        SELECT id, name, color, parent_id
        FROM ancestors
        ORDER BY level DESC';

        $req = $this->Db->prepare($sql);
        $req->bindValue(':folder_id', $folderId, PDO::PARAM_INT);
        $req->bindValue(':team', $teamId, PDO::PARAM_INT);
        $req->bindValue(':entity_type', $entityType->value);
        $req->bindValue(':team_parent', $teamId, PDO::PARAM_INT);
        $req->bindValue(':entity_type_parent', $entityType->value);
        $this->Db->execute($req);

        return $req->fetchAll();
    }

    /**
     * Validate that a folder exists in the given team and matches the expected entity type.
     */
    public function assertBelongsToTeamAndType(int $folderId, EntityType $entityType, int $teamId): void
    {
        $sql = 'SELECT id FROM folders WHERE id = :id AND team = :team AND entity_type = :entity_type';
        $req = $this->Db->prepare($sql);
        $req->bindValue(':id', $folderId, PDO::PARAM_INT);
        $req->bindValue(':team', $teamId, PDO::PARAM_INT);
        $req->bindValue(':entity_type', $entityType->value);
        $this->Db->execute($req);
        if ($req->fetchColumn() === false) {
            throw new ImproperActionException(_('The selected folder does not exist in this team.'));
        }
    }

    #[Override]
    public function postAction(Action $action, array $reqBody): int
    {
        $this->canWriteOrExplode();

        return match ($action) {
            Action::Create => $this->create($reqBody),
            default => throw new ImproperActionException('Invalid action for folders endpoint.'),
        };
    }

    #[Override]
    public function patch(Action $action, array $params): array
    {
        $this->canWriteOrExplode();

        if ($action !== Action::Update) {
            throw new ImproperActionException('Invalid action for folders endpoint.');
        }

        $folderId = $this->id ?? throw new ImproperActionException('Missing folder id.');
        $folder = $this->readRawFolderOrExplode($folderId);
        $teamId = (int) $folder['team'];
        $entityType = EntityType::from((string) $folder['entity_type']);

        $sets = array();
        $bindings = array();

        if (array_key_exists('name', $params)) {
            $name = $this->sanitizeName($params['name']);
            $sets[] = 'name = :name';
            $bindings[':name'] = array($name, PDO::PARAM_STR);
        }

        if (array_key_exists('color', $params)) {
            $color = $this->sanitizeColor($params['color']);
            $sets[] = 'color = :color';
            $bindings[':color'] = array($color, $color === null ? PDO::PARAM_NULL : PDO::PARAM_STR);
        }

        if (array_key_exists('position', $params)) {
            if (!is_numeric($params['position']) || (int) $params['position'] < 0) {
                throw new ImproperActionException('Invalid folder position.');
            }
            $sets[] = 'position = :position';
            $bindings[':position'] = array((int) $params['position'], PDO::PARAM_INT);
        }

        if (array_key_exists('parent_id', $params)) {
            $parentId = $this->parseNullableParentId($params['parent_id']);
            if ($parentId !== null) {
                if ($parentId === $folderId) {
                    throw new ImproperActionException(_('A folder cannot be moved inside itself.'));
                }
                $this->assertBelongsToTeamAndType($parentId, $entityType, $teamId);
                $descendants = $this->readSubtreeIds($folderId, $entityType, $teamId);
                if (in_array($parentId, $descendants, true)) {
                    throw new ImproperActionException(_('A folder cannot be moved into one of its subfolders.'));
                }
                $paths = $this->readPaths($teamId, $entityType->value);
                $parentDepth = $paths[$parentId]['depth'] ?? 0;
                $subtreeHeight = $this->readSubtreeHeight($folderId, $teamId, $entityType->value);
                if ($parentDepth + 1 + $subtreeHeight >= self::MAX_DEPTH) {
                    throw new ImproperActionException(sprintf(_('Maximum folder depth (%d) exceeded.'), self::MAX_DEPTH));
                }
            }
            $sets[] = 'parent_id = :parent_id';
            $bindings[':parent_id'] = array($parentId, $parentId === null ? PDO::PARAM_NULL : PDO::PARAM_INT);
        }

        if ($sets === array()) {
            throw new ImproperActionException('No valid fields to update.');
        }

        $sql = sprintf('UPDATE folders SET %s WHERE id = :id AND team = :team', implode(', ', $sets));
        $req = $this->Db->prepare($sql);
        foreach ($bindings as $key => [$val, $pdoType]) {
            $req->bindValue($key, $val, $pdoType);
        }
        $req->bindValue(':id', $folderId, PDO::PARAM_INT);
        $req->bindValue(':team', $teamId, PDO::PARAM_INT);
        $this->Db->execute($req);

        return $this->readOne();
    }

    #[Override]
    public function destroy(bool $recursive = false): bool
    {
        $this->canWriteOrExplode();

        $folderId = $this->id ?? throw new ImproperActionException('Missing folder id.');
        $folder = $this->readRawFolderOrExplode($folderId);
        $teamId = (int) $folder['team'];
        $parentId = $folder['parent_id'] !== null ? (int) $folder['parent_id'] : null;
        $entityTable = EntityType::from((string) $folder['entity_type'])->value;

        $this->Db->beginTransaction();
        try {
            if (!$recursive) {
                // Keep direct child folders and entries organized under the parent folder instead of dropping them.
                $reparentFolders = $this->Db->prepare(
                    'UPDATE folders SET parent_id = :parent_id WHERE parent_id = :id AND team = :team',
                );
                $this->Db->bindNullableInt($reparentFolders, ':parent_id', $parentId);
                $reparentFolders->bindValue(':id', $folderId, PDO::PARAM_INT);
                $reparentFolders->bindValue(':team', $teamId, PDO::PARAM_INT);
                $this->Db->execute($reparentFolders);

                $reparentEntries = $this->Db->prepare(
                    sprintf('UPDATE %s SET folder_id = :parent_id WHERE folder_id = :id AND team = :team', $entityTable),
                );
                $this->Db->bindNullableInt($reparentEntries, ':parent_id', $parentId);
                $reparentEntries->bindValue(':id', $folderId, PDO::PARAM_INT);
                $reparentEntries->bindValue(':team', $teamId, PDO::PARAM_INT);
                $this->Db->execute($reparentEntries);
            }

            $del = $this->Db->prepare('DELETE FROM folders WHERE id = :id AND team = :team');
            $del->bindValue(':id', $folderId, PDO::PARAM_INT);
            $del->bindValue(':team', $teamId, PDO::PARAM_INT);
            $this->Db->execute($del);

            $this->Db->commit();
            return $del->rowCount() > 0;
        } catch (Throwable $e) {
            $this->Db->rollBack();
            throw $e;
        }
    }

    private function create(array $reqBody): int
    {
        $teamId = $this->requireTeamId();
        $name = $this->sanitizeName(Guard::getNonEmptyStringValueOfRequiredParam('name', $reqBody));
        $entityType = $this->parseEntityType(Guard::getNonEmptyStringValueOfRequiredParam('entity_type', $reqBody));
        $parentId = array_key_exists('parent_id', $reqBody) ? $this->parseNullableParentId($reqBody['parent_id']) : null;
        $color = array_key_exists('color', $reqBody) ? $this->sanitizeColor($reqBody['color']) : null;
        $position = 0;
        if (array_key_exists('position', $reqBody) && $reqBody['position'] !== null && $reqBody['position'] !== '') {
            if (!is_numeric($reqBody['position']) || (int) $reqBody['position'] < 0) {
                throw new ImproperActionException('Invalid folder position.');
            }
            $position = (int) $reqBody['position'];
        }

        if ($parentId !== null) {
            $this->assertBelongsToTeamAndType($parentId, $entityType, $teamId);
            $paths = $this->readPaths($teamId, $entityType->value);
            if (($paths[$parentId]['depth'] ?? 0) + 1 >= self::MAX_DEPTH) {
                throw new ImproperActionException(sprintf(_('Maximum folder depth (%d) exceeded.'), self::MAX_DEPTH));
            }
        }

        $sql = 'INSERT INTO folders (team, entity_type, parent_id, name, color, position, userid)
            VALUES (:team, :entity_type, :parent_id, :name, :color, :position, :userid)';
        $req = $this->Db->prepare($sql);
        $req->bindValue(':team', $teamId, PDO::PARAM_INT);
        $req->bindValue(':entity_type', $entityType->value);
        $this->Db->bindNullableInt($req, ':parent_id', $parentId);
        $req->bindValue(':name', $name);
        $req->bindValue(':color', $color, $color === null ? PDO::PARAM_NULL : PDO::PARAM_STR);
        $req->bindValue(':position', $position, PDO::PARAM_INT);
        $req->bindValue(':userid', $this->requester->getUserid(), PDO::PARAM_INT);
        $this->Db->execute($req);

        return $this->Db->lastInsertId();
    }

    private function canWriteOrExplode(): void
    {
        if ($this->requester instanceof AnonymousUser || $this->requester->impersonatorId !== null) {
            throw new ForbiddenException();
        }
        $this->requireTeamId();
    }

    private function requireTeamId(): int
    {
        $teamId = $this->requester->getTeam();
        if ($teamId <= 0) {
            throw new ForbiddenException();
        }
        return $teamId;
    }

    private function parseEntityType(string $value): EntityType
    {
        $entityType = EntityType::tryFrom($value);
        if ($entityType !== EntityType::Experiments && $entityType !== EntityType::Items) {
            throw new ImproperActionException('Folder entity_type must be experiments or items.');
        }
        return $entityType;
    }

    private function sanitizeName(mixed $raw): string
    {
        if (!is_string($raw)) {
            throw new ImproperActionException('Invalid folder name.');
        }
        $clean = trim(Filter::toPureString($raw));
        if ($clean === '') {
            throw new ImproperActionException(_('Folder name cannot be empty.'));
        }
        if (mb_strlen($clean) > self::MAX_NAME_LENGTH) {
            throw new ImproperActionException(sprintf(_('Input is too long. Maximum length is %d characters.'), self::MAX_NAME_LENGTH));
        }
        return $clean;
    }

    private function sanitizeColor(mixed $raw): ?string
    {
        if ($raw === null || $raw === '') {
            return null;
        }
        if (!is_string($raw)) {
            throw new ImproperActionException('Invalid folder color.');
        }
        return Filter::nullableHexColor(ltrim(trim($raw), '#'));
    }

    private function parseNullableParentId(mixed $raw): ?int
    {
        if ($raw === null || $raw === '' || $raw === 0 || $raw === '0') {
            return null;
        }
        if (is_int($raw) && $raw > 0) {
            return $raw;
        }
        if (is_string($raw) && is_numeric($raw) && (int) $raw > 0) {
            return (int) $raw;
        }
        throw new ImproperActionException('Invalid parent_id.');
    }

    private function readRawFolderOrExplode(int $folderId): array
    {
        $teamId = $this->requireTeamId();
        $sql = 'SELECT id, team, entity_type, parent_id, name, color, position, userid, created_at, modified_at
            FROM folders
            WHERE id = :id AND team = :team';
        $req = $this->Db->prepare($sql);
        $req->bindValue(':id', $folderId, PDO::PARAM_INT);
        $req->bindValue(':team', $teamId, PDO::PARAM_INT);
        $this->Db->execute($req);
        $row = $req->fetch();
        if ($row === false) {
            throw new ResourceNotFoundException();
        }
        return $row;
    }

    /**
     * Compute full_path and depth for all folders of a team and entity_type in one recursive CTE.
     *
     * @return array<int, array{full_path: string, depth: int}>
     */
    private function readPaths(int $teamId, string $entityType): array
    {
        $sql = sprintf(
            "WITH RECURSIVE folder_paths AS (
                SELECT id, parent_id, CAST(name AS CHAR(%d)) AS full_path, 0 AS depth
                FROM folders
                WHERE team = :team AND entity_type = :entity_type AND parent_id IS NULL
                UNION ALL
                SELECT f.id, f.parent_id, CONCAT(fp.full_path, ' / ', f.name), fp.depth + 1
                FROM folders AS f
                INNER JOIN folder_paths AS fp ON fp.id = f.parent_id
                WHERE f.team = :team_child AND f.entity_type = :entity_type_child
            )
            SELECT id, full_path, depth FROM folder_paths",
            self::FULL_PATH_LENGTH,
        );
        $req = $this->Db->prepare($sql);
        $req->bindValue(':team', $teamId, PDO::PARAM_INT);
        $req->bindValue(':entity_type', $entityType);
        $req->bindValue(':team_child', $teamId, PDO::PARAM_INT);
        $req->bindValue(':entity_type_child', $entityType);
        $this->Db->execute($req);

        $paths = array();
        foreach ($req->fetchAll() as $row) {
            $paths[(int) $row['id']] = array(
                'full_path' => (string) $row['full_path'],
                'depth' => (int) $row['depth'],
            );
        }
        return $paths;
    }

    private function readSubtreeHeight(int $folderId, int $teamId, string $entityType): int
    {
        $sql = 'WITH RECURSIVE subtree AS (
            SELECT id, 0 AS height
            FROM folders
            WHERE id = :id AND team = :team AND entity_type = :entity_type
            UNION ALL
            SELECT f.id, st.height + 1
            FROM folders AS f
            INNER JOIN subtree AS st ON st.id = f.parent_id
            WHERE f.team = :team_child AND f.entity_type = :entity_type_child
        )
        SELECT COALESCE(MAX(height), 0) FROM subtree';
        $req = $this->Db->prepare($sql);
        $req->bindValue(':id', $folderId, PDO::PARAM_INT);
        $req->bindValue(':team', $teamId, PDO::PARAM_INT);
        $req->bindValue(':entity_type', $entityType);
        $req->bindValue(':team_child', $teamId, PDO::PARAM_INT);
        $req->bindValue(':entity_type_child', $entityType);
        $this->Db->execute($req);

        return (int) $req->fetchColumn();
    }

    /**
     * Count readable Normal entries grouped by folder_id so private entries are never leaked in folder counts.
     *
     * @return array<int, int>
     */
    private function readEntryCounts(EntityType $entityType, int $teamId): array
    {
        $canFilter = new CanSqlBuilder($this->requester, AccessType::Read, 'entity')->getCanFilter();
        $sql = sprintf(
            'SELECT entity.folder_id, COUNT(entity.id) AS cnt
            FROM %s AS entity
            WHERE entity.folder_id IS NOT NULL
                AND entity.team = :team
                AND entity.state = :state
                %s
            GROUP BY entity.folder_id',
            $entityType->value,
            $canFilter,
        );
        $req = $this->Db->prepare($sql);
        $req->bindValue(':team', $teamId, PDO::PARAM_INT);
        $req->bindValue(':state', State::Normal->value, PDO::PARAM_INT);
        $req->bindValue(':userid', $this->requester->getUserid(), PDO::PARAM_INT);
        $this->Db->execute($req);

        $counts = array();
        foreach ($req->fetchAll() as $row) {
            $counts[(int) $row['folder_id']] = (int) $row['cnt'];
        }
        return $counts;
    }
}
