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
use Elabftw\Enums\EntityType;
use Elabftw\Exceptions\ForbiddenException;
use Elabftw\Exceptions\ImproperActionException;
use Elabftw\Exceptions\ResourceNotFoundException;
use Elabftw\Models\Users\AnonymousUser;
use Elabftw\Traits\TestsUtilsTrait;
use PDO;
use Symfony\Component\HttpFoundation\InputBag;

use function array_column;
use function in_array;

final class FoldersTest extends \PHPUnit\Framework\TestCase
{
    use TestsUtilsTrait;

    /** @var list<int> */
    private array $createdFolderIds = array();

    /** @var list<array{table: string, id: int}> */
    private array $createdEntities = array();

    protected function tearDown(): void
    {
        $db = Db::getConnection();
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

    public function testCreateReadHierarchyAndBreadcrumb(): void
    {
        $user = $this->getRegularUserInTeam(1);
        $folders = new Folders($user);

        $rootId = $folders->postAction(Action::Create, array(
            'name' => 'Project Alpha',
            'entity_type' => 'experiments',
            'color' => '#2980b9',
        ));
        $this->createdFolderIds[] = $rootId;

        $childId = $folders->postAction(Action::Create, array(
            'name' => 'Phase 1',
            'entity_type' => 'experiments',
            'parent_id' => $rootId,
        ));
        $this->createdFolderIds[] = $childId;

        $grandChildId = $folders->postAction(Action::Create, array(
            'name' => 'PCR Runs',
            'entity_type' => 'experiments',
            'parent_id' => $childId,
        ));
        $this->createdFolderIds[] = $grandChildId;

        $folders->setId($grandChildId);
        $one = $folders->readOne();

        $this->assertSame('PCR Runs', $one['name']);
        $this->assertSame('Project Alpha / Phase 1 / PCR Runs', $one['full_path']);
        $this->assertSame(2, $one['depth']);
        $this->assertSame(0, $one['entry_count']);

        $breadcrumb = $folders->readBreadcrumb($grandChildId, EntityType::Experiments, 1);
        $this->assertSame(array($rootId, $childId, $grandChildId), array_column($breadcrumb, 'id'));

        $allExp = $folders->readAll($folders->getQueryParams(new InputBag(array('entity_type' => 'experiments'))));
        $allIds = array_column($allExp, 'id');
        $this->assertContains($rootId, $allIds);
        $this->assertContains($childId, $allIds);
        $this->assertContains($grandChildId, $allIds);

        $allItems = $folders->readAll($folders->getQueryParams(new InputBag(array('entity_type' => 'items'))));
        $this->assertNotContains($rootId, array_column($allItems, 'id'));
    }

    public function testPatchPreventsSelfAndDescendantCycle(): void
    {
        $user = $this->getRegularUserInTeam(1);
        $folders = new Folders($user);

        $parentId = $folders->postAction(Action::Create, array(
            'name' => 'Cycle Parent',
            'entity_type' => 'experiments',
        ));
        $this->createdFolderIds[] = $parentId;

        $childId = $folders->postAction(Action::Create, array(
            'name' => 'Cycle Child',
            'entity_type' => 'experiments',
            'parent_id' => $parentId,
        ));
        $this->createdFolderIds[] = $childId;

        $folders->setId($parentId);
        $updated = $folders->patch(Action::Update, array('name' => 'Cycle Parent Renamed', 'color' => '27ae60'));
        $this->assertSame('Cycle Parent Renamed', $updated['name']);
        $this->assertSame('27ae60', $updated['color']);

        try {
            $folders->patch(Action::Update, array('parent_id' => $parentId));
            $this->fail('Expected ImproperActionException when moving folder into itself.');
        } catch (ImproperActionException) {
            $this->addToAssertionCount(1);
        }

        $this->expectException(ImproperActionException::class);
        $folders->patch(Action::Update, array('parent_id' => $childId));
    }

    public function testTeamIsolationBlocksCrossTeamReadAndEntityAssignment(): void
    {
        $team1User = $this->getRegularUserInTeam(1);
        $team2User = $this->getRegularUserInTeam(2);

        $team1Folders = new Folders($team1User);
        $team1FolderId = $team1Folders->postAction(Action::Create, array(
            'name' => 'Team 1 Secret Folder',
            'entity_type' => 'experiments',
        ));
        $this->createdFolderIds[] = $team1FolderId;

        $team2Folders = new Folders($team2User, $team1FolderId);
        try {
            $team2Folders->readOne();
            $this->fail('Expected ResourceNotFoundException when reading another team folder.');
        } catch (ResourceNotFoundException) {
            $this->addToAssertionCount(1);
        }

        $expTeam2 = new Experiments($team2User);
        $expId = $expTeam2->create(title: 'Team 2 Experiment');
        $this->createdEntities[] = array('table' => 'experiments', 'id' => $expId);
        $expTeam2->setId($expId);

        $this->expectException(ImproperActionException::class);
        $expTeam2->patch(Action::Update, array('folder_id' => $team1FolderId));
    }

    public function testAnonymousUserCannotMutateFolders(): void
    {
        $anon = new AnonymousUser(1);
        $folders = new Folders($anon);

        $this->expectException(ForbiddenException::class);
        $folders->postAction(Action::Create, array(
            'name' => 'Anon Attempt',
            'entity_type' => 'experiments',
        ));
    }

    public function testEntityFolderFilteringAndSafeDeletion(): void
    {
        $user = $this->getRegularUserInTeam(1);
        $folders = new Folders($user);

        $parentId = $folders->postAction(Action::Create, array(
            'name' => 'Parent Dir',
            'entity_type' => 'experiments',
        ));
        $this->createdFolderIds[] = $parentId;

        $childId = $folders->postAction(Action::Create, array(
            'name' => 'Child Dir',
            'entity_type' => 'experiments',
            'parent_id' => $parentId,
        ));
        $this->createdFolderIds[] = $childId;

        $expModel = new Experiments($user);
        $expInParent = $expModel->postAction(Action::Create, array(
            'title' => 'Parent Entry',
            'folder_id' => $parentId,
        ));
        $this->createdEntities[] = array('table' => 'experiments', 'id' => $expInParent);

        $expInChild = $expModel->postAction(Action::Create, array(
            'title' => 'Child Entry',
            'folder_id' => $childId,
        ));
        $this->createdEntities[] = array('table' => 'experiments', 'id' => $expInChild);

        $expUnfiled = $expModel->create(title: 'Unfiled Entry');
        $this->createdEntities[] = array('table' => 'experiments', 'id' => $expUnfiled);

        // Exact folder filter
        $exactParams = $expModel->getQueryParams(new InputBag(array('folder' => (string) $parentId, 'limit' => 100)));
        $exactIds = array_column($expModel->readShow($exactParams), 'id');
        $this->assertContains($expInParent, $exactIds);
        $this->assertNotContains($expInChild, $exactIds);
        $this->assertNotContains($expUnfiled, $exactIds);

        // Include subfolders filter
        $subParams = $expModel->getQueryParams(new InputBag(array(
            'folder' => (string) $parentId,
            'include_subfolders' => '1',
            'limit' => 100,
        )));
        $subIds = array_column($expModel->readShow($subParams), 'id');
        $this->assertContains($expInParent, $subIds);
        $this->assertContains($expInChild, $subIds);
        $this->assertNotContains($expUnfiled, $subIds);

        // Unfiled filter
        $unfiledParams = $expModel->getQueryParams(new InputBag(array('folder' => 'unfiled', 'limit' => 100)));
        $unfiledIds = array_column($expModel->readShow($unfiledParams), 'id');
        $this->assertContains($expUnfiled, $unfiledIds);
        $this->assertNotContains($expInParent, $unfiledIds);

        // Non-recursive delete of child moves child's entry up to parent folder without deleting the entry
        $folders->setId($childId);
        $this->assertTrue($folders->destroy(false));

        $expAfterChildDelete = new Experiments($user, $expInChild)->readOne();
        $this->assertSame($parentId, $expAfterChildDelete['folder_id']);

        // Recursive delete of parent unfiles entries (sets folder_id = null) without deleting them
        $folders->setId($parentId);
        $this->assertTrue($folders->destroy(true));

        $expAfterParentDelete = new Experiments($user, $expInChild)->readOne();
        $this->assertNull($expAfterParentDelete['folder_id']);
    }

    public function testEntryCountRespectsReadPermissions(): void
    {
        $owner = $this->getRegularUserInTeam(1);
        $otherUser = $this->getRegularUserInTeam(1, array($owner->getUserid()));

        $folders = new Folders($owner);
        $folderId = $folders->postAction(Action::Create, array(
            'name' => 'Mixed Visibility Folder',
            'entity_type' => 'items',
        ));
        $this->createdFolderIds[] = $folderId;

        $items = new Items($owner);
        $privateItemId = $items->create(
            title: 'Private Item',
            canreadBase: BasePermissions::UserOnly,
        );
        $this->createdEntities[] = array('table' => 'items', 'id' => $privateItemId);
        $items->setId($privateItemId);
        $items->patch(Action::Update, array('folder_id' => $folderId));

        $teamItemId = $items->create(
            title: 'Team Item',
            canreadBase: BasePermissions::Team,
        );
        $this->createdEntities[] = array('table' => 'items', 'id' => $teamItemId);
        $items->setId($teamItemId);
        $items->patch(Action::Update, array('folder_id' => $folderId));

        $ownerView = new Folders($owner, $folderId)->readOne();
        $otherView = new Folders($otherUser, $folderId)->readOne();

        $this->assertSame(2, $ownerView['entry_count']);
        $this->assertSame(1, $otherView['entry_count']);
        $this->assertTrue(in_array($folderId, $folders->readSubtreeIds($folderId, EntityType::Items, 1), true));
    }
}
