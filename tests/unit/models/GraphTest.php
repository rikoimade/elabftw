<?php

declare(strict_types=1);

/**
 * @author Nicolas CARPi / Deltablot
 * @copyright 2026 Nicolas CARPi
 * @see https://www.elabftw.net Official website
 * @license AGPL-3.0
 * @package elabftw
 */

namespace Elabftw\Models;

use Elabftw\Elabftw\Db;
use Elabftw\Enums\Action;
use Elabftw\Enums\BasePermissions;
use Elabftw\Exceptions\ImproperActionException;
use Elabftw\Exceptions\ResourceNotFoundException;
use Elabftw\Models\Links\Experiments2ExperimentsLinks;
use Elabftw\Models\Links\Experiments2ItemsLinks;
use Elabftw\Models\Links\Items2ExperimentsLinks;
use Elabftw\Models\Links\Items2ItemsLinks;
use Elabftw\Traits\TestsUtilsTrait;
use PDO;
use Symfony\Component\HttpFoundation\InputBag;

use function array_column;
use function array_filter;
use function array_values;

final class GraphTest extends \PHPUnit\Framework\TestCase
{
    use TestsUtilsTrait;

    /** @var list<array{table: string, id: int}> */
    private array $createdEntities = array();

    /** @var list<int> */
    private array $createdFolderIds = array();

    protected function tearDown(): void
    {
        $db = Db::getConnection();
        foreach (array('experiments2experiments', 'experiments2items', 'items2experiments', 'items2items') as $linkTable) {
            foreach ($this->createdEntities as $entry) {
                $req = $db->prepare('DELETE FROM ' . $linkTable . ' WHERE item_id = :id OR link_id = :id2');
                $req->bindValue(':id', $entry['id'], PDO::PARAM_INT);
                $req->bindValue(':id2', $entry['id'], PDO::PARAM_INT);
                $db->execute($req);
            }
        }
        foreach ($this->createdEntities as $entry) {
            $req = $db->prepare('DELETE FROM ' . $entry['table'] . ' WHERE id = :id');
            $req->bindValue(':id', $entry['id'], PDO::PARAM_INT);
            $db->execute($req);
        }
        foreach ($this->createdFolderIds as $folderId) {
            $req = $db->prepare('DELETE FROM folders WHERE id = :id');
            $req->bindValue(':id', $folderId, PDO::PARAM_INT);
            $db->execute($req);
        }
        $this->createdEntities = array();
        $this->createdFolderIds = array();
    }

    public function testGlobalAndLocalGraphEdgesAndDepth(): void
    {
        $user = $this->getRegularUserInTeam(1);

        $expA = new Experiments($user);
        $expAId = $expA->create(title: 'Graph Exp A', canreadBase: BasePermissions::Team);
        $this->createdEntities[] = array('table' => 'experiments', 'id' => $expAId);
        $expA->setId($expAId);

        $expB = new Experiments($user);
        $expBId = $expB->create(title: 'Graph Exp B', canreadBase: BasePermissions::Team);
        $this->createdEntities[] = array('table' => 'experiments', 'id' => $expBId);
        $expB->setId($expBId);

        $item1 = new Items($user);
        $item1Id = $item1->create(title: 'Graph Resource 1', canreadBase: BasePermissions::Team);
        $this->createdEntities[] = array('table' => 'items', 'id' => $item1Id);
        $item1->setId($item1Id);

        $item2 = new Items($user);
        $item2Id = $item2->create(title: 'Graph Resource 2', canreadBase: BasePermissions::Team);
        $this->createdEntities[] = array('table' => 'items', 'id' => $item2Id);
        $item2->setId($item2Id);

        $orphanExp = new Experiments($user);
        $orphanId = $orphanExp->create(title: 'Graph Orphan Exp', canreadBase: BasePermissions::Team);
        $this->createdEntities[] = array('table' => 'experiments', 'id' => $orphanId);

        // Chain: expA -> item1 -> item2 -> expB, plus expA -> expB
        new Experiments2ItemsLinks($expA, $item1Id)->create();
        new Items2ItemsLinks($item1, $item2Id)->create();
        new Items2ExperimentsLinks($item2, $expBId)->create();
        new Experiments2ExperimentsLinks($expA, $expBId)->create();

        $graph = new Graph($user);

        // Local depth=1 around expA: expA, item1, expB (item2 is 2 hops away via item1 or expB)
        $local1 = $graph->readAll($graph->getQueryParams(new InputBag(array(
            'center_type' => 'experiments',
            'center_id' => $expAId,
            'depth' => 1,
        ))));
        $local1Uids = array_column($local1['nodes'], 'uid');
        $this->assertSame('experiments:' . $expAId, $local1['meta']['center_uid']);
        $this->assertContains('experiments:' . $expAId, $local1Uids);
        $this->assertContains('items:' . $item1Id, $local1Uids);
        $this->assertContains('experiments:' . $expBId, $local1Uids);
        $this->assertNotContains('items:' . $item2Id, $local1Uids);

        // Local depth=2 around expA reaches item2 as well
        $local2 = $graph->readAll($graph->getQueryParams(new InputBag(array(
            'center_type' => 'experiments',
            'center_id' => $expAId,
            'depth' => 2,
        ))));
        $local2Uids = array_column($local2['nodes'], 'uid');
        $this->assertContains('items:' . $item2Id, $local2Uids);
        $this->assertNotContains('experiments:' . $orphanId, $local2Uids);

        // Global without orphans excludes orphanExp, with orphans includes it
        $globalNoOrphans = $graph->readAll($graph->getQueryParams(new InputBag(array(
            'scope' => 2,
            'q' => 'Graph ',
            'include_orphans' => 0,
        ))));
        $this->assertNotContains('experiments:' . $orphanId, array_column($globalNoOrphans['nodes'], 'uid'));
        $this->assertContains('experiments:' . $expAId, array_column($globalNoOrphans['nodes'], 'uid'));

        $globalWithOrphans = $graph->readAll($graph->getQueryParams(new InputBag(array(
            'scope' => 2,
            'q' => 'Graph ',
            'include_orphans' => 1,
        ))));
        $this->assertContains('experiments:' . $orphanId, array_column($globalWithOrphans['nodes'], 'uid'));
    }

    public function testGraphStrictlyHidesUnreadableNodesAndEdges(): void
    {
        $owner = $this->getRegularUserInTeam(1);
        $otherUser = $this->getRegularUserInTeam(1, array($owner->getUserid()));

        $publicExp = new Experiments($owner);
        $publicId = $publicExp->create(title: 'Public Bridge Exp', canreadBase: BasePermissions::Team);
        $this->createdEntities[] = array('table' => 'experiments', 'id' => $publicId);
        $publicExp->setId($publicId);

        $secretItem = new Items($owner);
        $secretId = $secretItem->create(title: 'Secret Private Item', canreadBase: BasePermissions::UserOnly);
        $this->createdEntities[] = array('table' => 'items', 'id' => $secretId);
        $secretItem->setId($secretId);

        $beyondExp = new Experiments($owner);
        $beyondId = $beyondExp->create(title: 'Beyond Secret Exp', canreadBase: BasePermissions::Team);
        $this->createdEntities[] = array('table' => 'experiments', 'id' => $beyondId);

        new Experiments2ItemsLinks($publicExp, $secretId)->create();
        new Items2ExperimentsLinks($secretItem, $beyondId)->create();

        // Owner sees all 3 nodes in a 2-hop neighborhood
        $ownerGraph = new Graph($owner)->readAll(new Graph($owner)->getQueryParams(new InputBag(array(
            'center_type' => 'experiments',
            'center_id' => $publicId,
            'depth' => 2,
        ))));
        $ownerUids = array_column($ownerGraph['nodes'], 'uid');
        $this->assertContains('items:' . $secretId, $ownerUids);
        $this->assertContains('experiments:' . $beyondId, $ownerUids);

        // Other user sees ONLY publicId: secretItem is hidden AND traversal stops so beyondExp is not leaked through it
        $otherGraph = new Graph($otherUser)->readAll(new Graph($otherUser)->getQueryParams(new InputBag(array(
            'center_type' => 'experiments',
            'center_id' => $publicId,
            'depth' => 2,
        ))));
        $otherUids = array_column($otherGraph['nodes'], 'uid');
        $this->assertSame(array('experiments:' . $publicId), $otherUids);
        $this->assertSame(array(), $otherGraph['edges']);
        // Owner can write to publicExp; another regular user with only Team read access cannot
        $ownerPublicNode = array_values(array_filter(
            $ownerGraph['nodes'],
            static fn(array $n): bool => $n['uid'] === 'experiments:' . $publicId,
        ))[0];
        $this->assertTrue($ownerPublicNode['has_write_access']);
        $this->assertFalse($otherGraph['nodes'][0]['has_write_access']);

        // Centering directly on an unreadable entry throws 404 ResourceNotFoundException
        $this->expectException(ResourceNotFoundException::class);
        new Graph($otherUser)->readAll(new Graph($otherUser)->getQueryParams(new InputBag(array(
            'center_type' => 'items',
            'center_id' => $secretId,
            'depth' => 1,
        ))));
    }

    public function testFolderMetadataAndInvalidTypeValidation(): void
    {
        $user = $this->getRegularUserInTeam(1);
        $folderId = new Folders($user)->postAction(Action::Create, array(
            'name' => 'Graph Folder',
            'entity_type' => 'experiments',
        ));
        $this->createdFolderIds[] = $folderId;

        $expId = new Experiments($user)->postAction(Action::Create, array(
            'title' => 'Foldered Graph Exp',
            'folder_id' => $folderId,
        ));
        $this->createdEntities[] = array('table' => 'experiments', 'id' => $expId);

        $graph = new Graph($user);
        $res = $graph->readAll($graph->getQueryParams(new InputBag(array(
            'folder' => $folderId,
            'include_orphans' => 1,
        ))));
        $this->assertContains('experiments:' . $expId, array_column($res['nodes'], 'uid'));
        $this->assertContains($folderId, array_column($res['folders'], 'id'));

        $this->expectException(ImproperActionException::class);
        $graph->readAll($graph->getQueryParams(new InputBag(array('types' => 'invalid_type'))));
    }
}
