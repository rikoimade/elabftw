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
use Elabftw\Enums\BasePermissions;
use Elabftw\Exceptions\ForbiddenException;
use Elabftw\Exceptions\ImproperActionException;
use Elabftw\Models\Links\Experiments2ItemsLinks;
use Elabftw\Models\Users\AnonymousUser;
use Elabftw\Traits\TestsUtilsTrait;
use GuzzleHttp\Client;
use GuzzleHttp\Handler\MockHandler;
use GuzzleHttp\HandlerStack;
use GuzzleHttp\Psr7\Response;
use PDO;

use function array_column;
use function json_encode;

final class ChatTest extends \PHPUnit\Framework\TestCase
{
    use TestsUtilsTrait;

    /** @var list<array{table: string, id: int}> */
    private array $createdEntities = array();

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
            $req->execute();
        }
        $this->createdEntities = array();
    }

    public function testReadStatusInBuiltinMode(): void
    {
        $user = $this->getRegularUserInTeam(1);
        $chat = new Chat($user, apiUrl: '', apiKey: '', model: '');

        $status = $chat->readAll();
        $this->assertSame('builtin', $status['mode']);
        $this->assertFalse($status['provider_configured']);
        $this->assertSame('elabftw-builtin', $status['model']);
        $this->assertSame($user->getTeam(), $status['team_id']);
    }

    public function testAnonymousUserIsForbidden(): void
    {
        $anon = new AnonymousUser(1);
        $chat = new Chat($anon, apiUrl: '');

        $this->expectException(ForbiddenException::class);
        $chat->readAll();
    }

    public function testEmptyMessageThrowsImproperAction(): void
    {
        $user = $this->getRegularUserInTeam(1);
        $chat = new Chat($user, apiUrl: '');

        $this->expectException(ImproperActionException::class);
        $chat->chat(array('message' => '   '));
    }

    public function testBuiltinSummarizeLinksAndPermissionIsolation(): void
    {
        $owner = $this->getRegularUserInTeam(1);
        $otherUser = $this->getRegularUserInTeam(2);

        $exp = new Experiments($owner);
        $expId = $exp->create(
            title: 'Chat Secret PCR Assay',
            body: '<p>Thermal cycling at 95C for 30s.</p>',
            canreadBase: BasePermissions::User,
        );
        $this->createdEntities[] = array('table' => 'experiments', 'id' => $expId);
        $exp->setId($expId);

        $item = new Items($owner);
        $itemId = $item->create(
            title: 'Chat Taq Polymerase',
            canreadBase: BasePermissions::Team,
        );
        $this->createdEntities[] = array('table' => 'items', 'id' => $itemId);

        new Experiments2ItemsLinks($exp, $itemId)->create();

        // Owner can summarize and inspect links
        $ownerChat = new Chat($owner, apiUrl: '');
        $summary = $ownerChat->chat(array(
            'message' => 'Summarize this entry',
            'context' => array(
                'page' => 'experiments.php',
                'entity_type' => 'experiments',
                'entity_id' => $expId,
            ),
        ));

        $this->assertSame('builtin', $summary['mode']);
        $this->assertStringContainsString('Chat Secret PCR Assay', $summary['reply']);
        $this->assertStringContainsString('Thermal cycling at 95C', $summary['reply']);
        $this->assertSame('experiments:' . $expId, $summary['context_entity']['uid']);

        $linksResp = $ownerChat->chat(array(
            'message' => 'Show linked entries',
            'context' => array(
                'page' => 'experiments.php',
                'entity_type' => 'experiments',
                'entity_id' => $expId,
            ),
        ));
        $this->assertStringContainsString('Chat Taq Polymerase', $linksResp['reply']);
        $this->assertContains('items:' . $itemId, array_column($linksResp['references'], 'uid'));

        // Unrelated user in another team must NOT see the private experiment via context or search
        $otherChat = new Chat($otherUser, apiUrl: '');
        $leakedSummary = $otherChat->chat(array(
            'message' => 'Summarize this entry',
            'context' => array(
                'page' => 'experiments.php',
                'entity_type' => 'experiments',
                'entity_id' => $expId,
            ),
        ));
        $this->assertNull($leakedSummary['context_entity']);
        $this->assertStringNotContainsString('Chat Secret PCR Assay', $leakedSummary['reply']);

        $leakedSearch = $otherChat->chat(array('message' => 'search Thermal cycling'));
        $this->assertStringContainsString('No readable experiments or resources matched', $leakedSearch['reply']);
        $this->assertStringNotContainsString('Chat Secret PCR Assay', $leakedSearch['reply']);
        $this->assertEmpty($leakedSearch['references']);
    }

    public function testExternalOpenAiCompatibleLlmMode(): void
    {
        $user = $this->getRegularUserInTeam(1);

        $exp = new Experiments($user);
        $expId = $exp->create(
            title: 'LLM Grounded Experiment',
            body: '<p>Measured absorbance 0.42 OD600.</p>',
            canreadBase: BasePermissions::Team,
        );
        $this->createdEntities[] = array('table' => 'experiments', 'id' => $expId);

        $mock = new MockHandler(array(
            new Response(
                200,
                array('Content-Type' => 'application/json'),
                (string) json_encode(array(
                    'choices' => array(
                        array(
                            'message' => array(
                                'role' => 'assistant',
                                'content' => 'The measured absorbance in this experiment is **0.42 OD600**.',
                            ),
                        ),
                    ),
                )),
            ),
        ));
        $client = new Client(array('handler' => HandlerStack::create($mock)));

        $chat = new Chat(
            requester: $user,
            httpClient: $client,
            apiUrl: 'https://llm.example.test/v1',
            apiKey: 'test-key',
            model: 'llama3.2',
        );

        $status = $chat->readAll();
        $this->assertSame('llm', $status['mode']);
        $this->assertTrue($status['provider_configured']);
        $this->assertSame('llama3.2', $status['model']);

        $reply = $chat->chat(array(
            'message' => 'What was the OD600 reading?',
            'history' => array(
                array('role' => 'user', 'content' => 'Hello'),
                array('role' => 'assistant', 'content' => 'Hi! How can I help?'),
            ),
            'context' => array(
                'page' => 'experiments.php',
                'entity_type' => 'experiments',
                'entity_id' => $expId,
            ),
        ));

        $this->assertSame('llm', $reply['mode']);
        $this->assertSame('llama3.2', $reply['model']);
        $this->assertStringContainsString('0.42 OD600', $reply['reply']);
        $this->assertSame('experiments:' . $expId, $reply['context_entity']['uid']);
        $this->assertContains('experiments:' . $expId, array_column($reply['references'], 'uid'));
    }
}
