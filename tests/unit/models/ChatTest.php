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
use GuzzleHttp\Exception\ConnectException;
use GuzzleHttp\Handler\MockHandler;
use GuzzleHttp\HandlerStack;
use GuzzleHttp\Middleware;
use GuzzleHttp\Psr7\Request;
use GuzzleHttp\Psr7\Response;
use PDO;

use function array_column;
use function json_decode;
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
        $chat = new Chat($user, apiUrl: '', apiKey: '', model: '', ollamaPresets: array());

        $status = $chat->readAll();
        $this->assertSame('builtin', $status['mode']);
        $this->assertFalse($status['provider_configured']);
        $this->assertSame('builtin', $status['default_provider']);
        $this->assertSame('elabftw-builtin', $status['model']);
        $this->assertSame($user->getTeam(), $status['team_id']);
    }

    public function testAnonymousUserIsForbidden(): void
    {
        $anon = new AnonymousUser(1);
        $chat = new Chat($anon, apiUrl: '', ollamaPresets: array());

        $this->expectException(ForbiddenException::class);
        $chat->readAll();
    }

    public function testEmptyMessageThrowsImproperAction(): void
    {
        $user = $this->getRegularUserInTeam(1);
        $chat = new Chat($user, apiUrl: '', ollamaPresets: array());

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
        $ownerChat = new Chat($owner, apiUrl: '', ollamaPresets: array());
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
        $otherChat = new Chat($otherUser, apiUrl: '', ollamaPresets: array());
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

    public function testOllamaPresetDiscoveryAndDefaultSelection(): void
    {
        $user = $this->getRegularUserInTeam(1);

        $mock = new MockHandler(array(
            // one-north reachable with embedding + chat models
            new Response(
                200,
                array('Content-Type' => 'application/json'),
                (string) json_encode(array(
                    'models' => array(
                        array('name' => 'nomic-embed-text:latest'),
                        array('name' => 'llama3.2:latest'),
                        array('name' => 'gemma4:e4b'),
                    ),
                )),
            ),
            // two-north unreachable
            new ConnectException('Connection refused', new Request('GET', 'http://172.20.69.69:11434/api/tags')),
            // three-north reachable
            new Response(
                200,
                array('Content-Type' => 'application/json'),
                (string) json_encode(array(
                    'models' => array(
                        array('name' => 'qwen2.5:14b'),
                    ),
                )),
            ),
        ));
        $client = new Client(array('handler' => HandlerStack::create($mock)));

        $chat = new Chat($user, httpClient: $client, apiUrl: '', apiKey: '', model: '');
        $status = $chat->readAll();

        $this->assertSame('llm', $status['mode']);
        $this->assertTrue($status['provider_configured']);
        $this->assertSame('one-north', $status['default_provider']);
        $this->assertSame('gemma4:e4b', $status['default_model']);

        $byId = array();
        foreach ($status['providers'] as $p) {
            $byId[$p['id']] = $p;
        }
        $this->assertTrue($byId['one-north']['reachable']);
        $this->assertSame(array('gemma4:e4b', 'llama3.2:latest'), $byId['one-north']['models']);
        $this->assertFalse($byId['two-north']['reachable']);
        $this->assertSame(array(), $byId['two-north']['models']);
        $this->assertTrue($byId['three-north']['reachable']);
        $this->assertSame(array('qwen2.5:14b'), $byId['three-north']['models']);
    }

    public function testOllamaPresetChatIncludesEnrichedContextAndStripsThinkTags(): void
    {
        $owner = $this->getRegularUserInTeam(1);
        $otherUser = $this->getRegularUserInTeam(2);

        $exp = new Experiments($owner);
        $expId = $exp->create(
            title: 'Ollama Spectrophotometry Assay',
            body: '<p>Peak absorbance at 540nm for xylitol calibration.</p>',
            canreadBase: BasePermissions::Team,
        );
        $this->createdEntities[] = array('table' => 'experiments', 'id' => $expId);
        $exp->setId($expId);

        $item = new Items($owner);
        $itemId = $item->create(
            title: 'Xylitol Calibration Buffer',
            body: '<p>Prepared 10mM Tris buffer pH 7.4.</p>',
            canreadBase: BasePermissions::Team,
        );
        $this->createdEntities[] = array('table' => 'items', 'id' => $itemId);
        new Experiments2ItemsLinks($exp, $itemId)->create();

        // Private entry belonging to another team that must NOT appear in owner's LLM prompt
        $secretExp = new Experiments($otherUser);
        $secretExpId = $secretExp->create(
            title: 'Other Team Xylitol Secret',
            body: '<p>Confidential xylitol note.</p>',
            canreadBase: BasePermissions::User,
        );
        $this->createdEntities[] = array('table' => 'experiments', 'id' => $secretExpId);

        $history = array();
        $mock = new MockHandler(array(
            new Response(
                200,
                array('Content-Type' => 'application/json'),
                (string) json_encode(array(
                    'model' => 'gemma4:e4b',
                    'message' => array(
                        'role' => 'assistant',
                        'content' => '<think>internal reasoning</think>The peak absorbance is **540nm** using Xylitol Calibration Buffer.',
                    ),
                    'done' => true,
                )),
            ),
        ));
        $stack = HandlerStack::create($mock);
        $stack->push(Middleware::history($history));
        $client = new Client(array('handler' => $stack));

        $chat = new Chat($owner, httpClient: $client, apiUrl: '');
        $resp = $chat->chat(array(
            'message' => 'What buffer was used for xylitol?',
            'provider' => array(
                'id' => 'one-north',
                'model' => 'gemma4:e4b',
            ),
            'context' => array(
                'page' => 'experiments.php',
                'entity_type' => 'experiments',
                'entity_id' => $expId,
            ),
        ));

        $this->assertSame('llm', $resp['mode']);
        $this->assertSame('one-north', $resp['provider']);
        $this->assertSame('gemma4:e4b', $resp['model']);
        $this->assertSame('The peak absorbance is **540nm** using Xylitol Calibration Buffer.', $resp['reply']);
        $this->assertStringNotContainsString('<think>', $resp['reply']);

        // Inspect outgoing request to one-north Ollama
        $this->assertIsArray($history);
        $this->assertCount(1, $history);
        $sentRequest = $history[0]['request'];
        $this->assertSame('http://172.20.69.81:11434/api/chat', (string) $sentRequest->getUri());
        $sentBody = json_decode((string) $sentRequest->getBody(), true);
        $this->assertFalse($sentBody['stream']);
        $systemPrompt = (string) $sentBody['messages'][0]['content'];
        $this->assertStringContainsString('Ollama Spectrophotometry Assay', $systemPrompt);
        $this->assertStringContainsString('Xylitol Calibration Buffer', $systemPrompt);
        $this->assertStringNotContainsString('Other Team Xylitol Secret', $systemPrompt);
    }

    public function testCustomProviderChatAndModelListing(): void
    {
        $user = $this->getRegularUserInTeam(1);
        $history = array();

        $mock = new MockHandler(array(
            // 1. list_models for custom OpenAI-compatible provider
            new Response(
                200,
                array('Content-Type' => 'application/json'),
                (string) json_encode(array(
                    'data' => array(
                        array('id' => 'gpt-4o-mini'),
                        array('id' => 'claude-3-5-sonnet'),
                    ),
                )),
            ),
            // 2. chat completion against custom OpenAI-compatible provider
            new Response(
                200,
                array('Content-Type' => 'application/json'),
                (string) json_encode(array(
                    'choices' => array(
                        array(
                            'message' => array(
                                'role' => 'assistant',
                                'content' => 'Custom provider response OK.',
                            ),
                        ),
                    ),
                )),
            ),
        ));
        $stack = HandlerStack::create($mock);
        $stack->push(Middleware::history($history));
        $client = new Client(array('handler' => $stack));

        $chat = new Chat($user, httpClient: $client, apiUrl: '', ollamaPresets: array());

        $modelsResp = $chat->chat(array(
            'operation' => 'list_models',
            'provider' => array(
                'id' => 'custom',
                'protocol' => 'openai',
                'url' => 'https://my-gateway.example.test/v1/chat/completions',
                'api_key' => 'secret-token',
            ),
        ));
        $this->assertTrue($modelsResp['reachable']);
        $this->assertSame(array('claude-3-5-sonnet', 'gpt-4o-mini'), $modelsResp['models']);

        $chatResp = $chat->chat(array(
            'message' => 'Hello custom provider',
            'provider' => array(
                'id' => 'custom',
                'protocol' => 'openai',
                'url' => 'https://my-gateway.example.test/v1',
                'api_key' => 'secret-token',
                'model' => 'gpt-4o-mini',
            ),
        ));
        $this->assertSame('llm', $chatResp['mode']);
        $this->assertSame('custom', $chatResp['provider']);
        $this->assertSame('my-gateway.example.test', $chatResp['provider_label']);
        $this->assertSame('gpt-4o-mini', $chatResp['model']);
        $this->assertSame('Custom provider response OK.', $chatResp['reply']);

        $this->assertIsArray($history);
        $this->assertCount(2, $history);
        $this->assertSame('https://my-gateway.example.test/v1/models', (string) $history[0]['request']->getUri());
        $this->assertSame('Bearer secret-token', $history[0]['request']->getHeaderLine('Authorization'));
        $this->assertSame('https://my-gateway.example.test/v1/chat/completions', (string) $history[1]['request']->getUri());
    }

    public function testCustomProviderRejectsInvalidUrlScheme(): void
    {
        $user = $this->getRegularUserInTeam(1);
        $chat = new Chat($user, apiUrl: '', ollamaPresets: array());

        $this->expectException(ImproperActionException::class);
        $chat->chat(array(
            'message' => 'Test',
            'provider' => array(
                'id' => 'custom',
                'protocol' => 'openai',
                'url' => 'file:///etc/passwd',
                'model' => 'test-model',
            ),
        ));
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
            ollamaPresets: array(),
        );

        $status = $chat->readAll();
        $this->assertSame('llm', $status['mode']);
        $this->assertTrue($status['provider_configured']);
        $this->assertSame('env', $status['default_provider']);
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
