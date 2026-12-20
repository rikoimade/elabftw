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
use Elabftw\Elabftw\Env;
use Elabftw\Enums\AccessType;
use Elabftw\Enums\EntityType;
use Elabftw\Enums\State;
use Elabftw\Exceptions\ForbiddenException;
use Elabftw\Exceptions\ImproperActionException;
use Elabftw\Interfaces\QueryParamsInterface;
use Elabftw\Models\Users\AnonymousUser;
use Elabftw\Models\Users\Users;
use Elabftw\Params\Guard;
use GuzzleHttp\Client;
use GuzzleHttp\Exception\GuzzleException;
use JsonException;
use Override;
use PDO;
use Symfony\Component\HttpFoundation\InputBag;
use Throwable;

use function array_filter;
use function array_key_exists;
use function array_map;
use function array_merge;
use function array_slice;
use function array_values;
use function count;
use function explode;
use function html_entity_decode;
use function implode;
use function in_array;
use function is_array;
use function is_numeric;
use function is_string;
use function json_decode;
use function mb_strlen;
use function mb_substr;
use function preg_match;
use function preg_replace;
use function rtrim;
use function sprintf;
use function str_ends_with;
use function strcmp;
use function strip_tags;
use function strtolower;
use function trim;
use function usort;

/**
 * Context-aware floating Lab Assistant chat model.
 *
 * Works out of the box with a built-in permission-filtered eLabFTW lab assistant
 * (summarizing the active entry, inspecting links, listing folders, searching readable entries)
 * and seamlessly upgrades to any OpenAI-compatible LLM (OpenAI, Ollama, LiteLLM, vLLM)
 * when ELAB_AI_API_URL is configured in the environment.
 */
final class Chat extends AbstractRest
{
    public const int MAX_MESSAGE_LENGTH = 4000;

    public const int MAX_HISTORY_MESSAGES = 16;

    public const int MAX_REFERENCES = 8;

    public const int MAX_EXCERPT_LENGTH = 900;

    private const string DEFAULT_MODEL = 'gpt-4o-mini';

    private string $resolvedApiUrl;

    private string $resolvedApiKey;

    private string $resolvedModel;

    private string $resolvedSystemPrompt;

    public function __construct(
        public Users $requester,
        private ?Client $httpClient = null,
        ?string $apiUrl = null,
        ?string $apiKey = null,
        ?string $model = null,
        ?string $systemPrompt = null,
    ) {
        parent::__construct();
        $this->resolvedApiUrl = rtrim($apiUrl ?? Env::asString('ELAB_AI_API_URL'), '/');
        $this->resolvedApiKey = $apiKey ?? Env::asString('ELAB_AI_API_KEY');
        $configuredModel = trim($model ?? Env::asString('ELAB_AI_MODEL'));
        $this->resolvedModel = $configuredModel !== '' ? $configuredModel : self::DEFAULT_MODEL;
        $this->resolvedSystemPrompt = trim($systemPrompt ?? Env::asString('ELAB_AI_SYSTEM_PROMPT'));
    }

    #[Override]
    public function getApiPath(): string
    {
        return 'api/v2/chat/';
    }

    #[Override]
    public function readAll(?QueryParamsInterface $queryParams = null): array
    {
        $this->ensureAuthenticatedUser();
        $isLlm = $this->isLlmConfigured();

        return array(
            'mode' => $isLlm ? 'llm' : 'builtin',
            'provider_configured' => $isLlm,
            'model' => $isLlm ? $this->resolvedModel : 'elabftw-builtin',
            'user_name' => (string) ($this->requester->userData['fullname'] ?? ''),
            'team_id' => $this->requester->getTeam(),
        );
    }

    /**
     * Handle a chat turn from the floating chat interface.
     *
     * @param array<string, mixed> $reqBody
     * @return array<string, mixed>
     */
    public function chat(array $reqBody): array
    {
        $this->ensureAuthenticatedUser();

        $message = trim(Guard::getNonEmptyStringValueOfRequiredParam('message', $reqBody));
        if ($message === '') {
            throw new ImproperActionException('Message cannot be empty.');
        }
        if (mb_strlen($message) > self::MAX_MESSAGE_LENGTH) {
            throw new ImproperActionException(
                sprintf('Message exceeds maximum length of %d characters.', self::MAX_MESSAGE_LENGTH),
            );
        }

        $history = $this->parseHistory($reqBody['history'] ?? array());
        $context = is_array($reqBody['context'] ?? null) ? $reqBody['context'] : array();

        $activeEntity = $this->resolveActiveEntity($context);
        $selectedEntities = $this->resolveSelectedEntities($context);

        if ($this->isLlmConfigured()) {
            return $this->callExternalLlm($message, $history, $context, $activeEntity, $selectedEntities);
        }

        return $this->runBuiltinAssistant($message, $activeEntity, $selectedEntities);
    }

    private function ensureAuthenticatedUser(): void
    {
        if ($this->requester instanceof AnonymousUser) {
            throw new ForbiddenException();
        }
    }

    private function isLlmConfigured(): bool
    {
        return $this->resolvedApiUrl !== '';
    }

    /**
     * @return list<array{role: string, content: string}>
     */
    private function parseHistory(mixed $raw): array
    {
        if (!is_array($raw)) {
            return array();
        }
        $clean = array();
        foreach ($raw as $item) {
            if (!is_array($item)) {
                continue;
            }
            $role = is_string($item['role'] ?? null) ? trim($item['role']) : '';
            $content = is_string($item['content'] ?? null) ? trim($item['content']) : '';
            if (!in_array($role, array('user', 'assistant'), true) || $content === '') {
                continue;
            }
            if (mb_strlen($content) > self::MAX_MESSAGE_LENGTH) {
                $content = mb_substr($content, 0, self::MAX_MESSAGE_LENGTH);
            }
            $clean[] = array('role' => $role, 'content' => $content);
        }
        if (count($clean) > self::MAX_HISTORY_MESSAGES) {
            $clean = array_slice($clean, -self::MAX_HISTORY_MESSAGES);
        }
        return $clean;
    }

    /**
     * @param array<string, mixed> $context
     * @return array<string, mixed>|null
     */
    private function resolveActiveEntity(array $context): ?array
    {
        $rawType = is_string($context['entity_type'] ?? null) ? trim($context['entity_type']) : '';
        $rawId = $context['entity_id'] ?? null;
        if (!is_numeric($rawId)) {
            return null;
        }
        $entityId = (int) $rawId;
        if ($entityId <= 0) {
            return null;
        }
        $entityType = match ($rawType) {
            'experiments' => EntityType::Experiments,
            'items' => EntityType::Items,
            default => null,
        };
        if ($entityType === null) {
            return null;
        }
        $rows = $this->fetchReadableEntriesByIds($entityType, array($entityId));
        return $rows[0] ?? null;
    }

    /**
     * @param array<string, mixed> $context
     * @return list<array<string, mixed>>
     */
    private function resolveSelectedEntities(array $context): array
    {
        $rawUids = $context['selected_uids'] ?? null;
        if (!is_array($rawUids) || $rawUids === array()) {
            return array();
        }
        $expIds = array();
        $itemIds = array();
        foreach (array_slice($rawUids, 0, 5) as $uid) {
            if (!is_string($uid)) {
                continue;
            }
            $parts = explode(':', $uid, 2);
            if (count($parts) !== 2 || !is_numeric($parts[1])) {
                continue;
            }
            $id = (int) $parts[1];
            if ($id <= 0) {
                continue;
            }
            if ($parts[0] === 'experiments') {
                $expIds[] = $id;
            } elseif ($parts[0] === 'items') {
                $itemIds[] = $id;
            }
        }

        $resolved = array();
        if ($expIds !== array()) {
            $resolved = array_merge($resolved, $this->fetchReadableEntriesByIds(EntityType::Experiments, $expIds));
        }
        if ($itemIds !== array()) {
            $resolved = array_merge($resolved, $this->fetchReadableEntriesByIds(EntityType::Items, $itemIds));
        }
        return $resolved;
    }

    /**
     * @param list<array{role: string, content: string}> $history
     * @param array<string, mixed> $context
     * @param array<string, mixed>|null $activeEntity
     * @param list<array<string, mixed>> $selectedEntities
     * @return array<string, mixed>
     */
    private function callExternalLlm(
        string $message,
        array $history,
        array $context,
        ?array $activeEntity,
        array $selectedEntities,
    ): array {
        $systemLines = array(
            $this->resolvedSystemPrompt !== ''
                ? $this->resolvedSystemPrompt
                : 'You are the eLabFTW Lab Assistant. Help the researcher concisely and accurately using the provided laboratory notebook context. Never fabricate data that is not in the context.',
            sprintf(
                'Current user: %s (team ID %d).',
                (string) ($this->requester->userData['fullname'] ?? 'Researcher'),
                $this->requester->getTeam(),
            ),
        );

        $page = is_string($context['page'] ?? null) ? trim($context['page']) : '';
        if ($page !== '') {
            $systemLines[] = sprintf('Current page: %s', $page);
        }

        $references = array();
        if ($activeEntity !== null) {
            $systemLines[] = $this->formatEntityForPrompt('Active entry', $activeEntity);
            $references[] = $this->toReferenceCard($activeEntity);
        }

        foreach ($selectedEntities as $selected) {
            if ($activeEntity !== null && $selected['uid'] === $activeEntity['uid']) {
                continue;
            }
            $systemLines[] = $this->formatEntityForPrompt('Selected graph node', $selected);
            $references[] = $this->toReferenceCard($selected);
        }

        $messages = array(
            array('role' => 'system', 'content' => implode("\n\n", $systemLines)),
        );
        foreach ($history as $turn) {
            $messages[] = $turn;
        }
        $messages[] = array('role' => 'user', 'content' => $message);

        $headers = array(
            'Content-Type' => 'application/json',
            'Accept' => 'application/json',
        );
        if ($this->resolvedApiKey !== '') {
            $headers['Authorization'] = 'Bearer ' . $this->resolvedApiKey;
        }

        $endpoint = str_ends_with($this->resolvedApiUrl, '/chat/completions')
            ? $this->resolvedApiUrl
            : $this->resolvedApiUrl . '/chat/completions';

        $client = $this->httpClient ?? new Client(array('timeout' => 45.0, 'connect_timeout' => 10.0));

        try {
            $response = $client->post($endpoint, array(
                'headers' => $headers,
                'json' => array(
                    'model' => $this->resolvedModel,
                    'messages' => $messages,
                    'temperature' => 0.3,
                ),
            ));
            $decoded = json_decode((string) $response->getBody(), true, 512, JSON_THROW_ON_ERROR);
        } catch (GuzzleException|JsonException $e) {
            throw new ImproperActionException(sprintf('AI provider request failed: %s', $e->getMessage()));
        }

        $reply = '';
        if (is_array($decoded) && is_array($decoded['choices'] ?? null) && is_array($decoded['choices'][0] ?? null)) {
            $msgObj = $decoded['choices'][0]['message'] ?? null;
            if (is_array($msgObj) && is_string($msgObj['content'] ?? null)) {
                $reply = trim($msgObj['content']);
            }
        }
        if ($reply === '') {
            throw new ImproperActionException('AI provider returned an empty response.');
        }

        return array(
            'reply' => $reply,
            'mode' => 'llm',
            'model' => $this->resolvedModel,
            'references' => array_slice($references, 0, self::MAX_REFERENCES),
            'context_entity' => $activeEntity !== null ? $this->toReferenceCard($activeEntity) : null,
        );
    }

    /**
     * Built-in permission-safe assistant that works without any external LLM key.
     *
     * @param array<string, mixed>|null $activeEntity
     * @param list<array<string, mixed>> $selectedEntities
     * @return array<string, mixed>
     */
    private function runBuiltinAssistant(string $message, ?array $activeEntity, array $selectedEntities): array
    {
        $lower = strtolower(trim($message));
        $primaryEntity = $activeEntity ?? ($selectedEntities[0] ?? null);

        // 1. Help / LLM configuration guidance
        if (preg_match('/\b(help|commands?|what can you do|llm|openai|ollama|api key|configure|setup)\b/', $lower) === 1) {
            return $this->buildBuiltinResponse(
                implode("\n", array(
                    '**Built-in Lab Assistant** is active (no external API key required).',
                    '',
                    'Here is what I can do right now using your permission-filtered eLabFTW data:',
                    '- **Summarize this entry** — inspect title, status, tags, links, and body excerpt of the current entry or selected graph node',
                    '- **Show linked entries** — list incoming & outgoing links for the active entry',
                    '- **Recent entries** — list your latest experiments and resources',
                    '- **List folders** — show your team folder hierarchy and entry counts',
                    '- **Search <keyword>** — find readable experiments & resources matching a title, tag, ID, or body keyword',
                    '',
                    'To connect an external LLM (OpenAI, Ollama, LiteLLM, or vLLM), set these environment variables on your eLabFTW container:',
                    '```',
                    'ELAB_AI_API_URL=https://api.openai.com/v1',
                    'ELAB_AI_API_KEY=sk-...',
                    'ELAB_AI_MODEL=gpt-4o-mini',
                    '```',
                )),
                $primaryEntity !== null ? array($this->toReferenceCard($primaryEntity)) : array(),
                $activeEntity,
            );
        }

        // 2. Linked entries / relations for the active entry or selected graph nodes
        if (preg_match('/\b(links?|linked|connected|relations?|neighbors?|neighbours?|wires?)\b/', $lower) === 1) {
            if ($primaryEntity === null) {
                return $this->buildBuiltinResponse(
                    'Open an experiment or resource (or select a node in the Relation Graph) first, then ask me to **show linked entries**.',
                    array(),
                    $activeEntity,
                );
            }
            return $this->respondWithEntityLinks($primaryEntity, $activeEntity);
        }

        // 3. Summarize / inspect current entry or selected graph nodes
        if (preg_match('/\b(summarize|summarise|summary|this entry|this experiment|this resource|explain|details?|overview|inspect|describe)\b/', $lower) === 1) {
            if ($primaryEntity === null) {
                return $this->buildBuiltinResponse(
                    'No active entry is attached to this page yet. Open an experiment or resource, or select a node in the **Relation Graph**, and ask again — or type `recent` to browse your latest entries.',
                    array(),
                    $activeEntity,
                );
            }
            return $this->respondWithEntitySummary($primaryEntity, $selectedEntities, $activeEntity);
        }

        // 4. Folders overview
        if (preg_match('/\b(folders?|director(?:y|ies)|tree)\b/', $lower) === 1) {
            return $this->respondWithFolders($activeEntity);
        }

        // 5. Recent entries
        if (preg_match('/\b(recent|latest|newest|list|my entries|my experiments|my resources|show experiments|show resources)\b/', $lower) === 1) {
            $onlyMine = preg_match('/\bmy\b/', $lower) === 1;
            $types = array(EntityType::Experiments, EntityType::Items);
            if (preg_match('/\bexperiments?\b/', $lower) === 1 && preg_match('/\b(resources?|items?)\b/', $lower) !== 1) {
                $types = array(EntityType::Experiments);
            } elseif (preg_match('/\b(resources?|items?)\b/', $lower) === 1 && preg_match('/\bexperiments?\b/', $lower) !== 1) {
                $types = array(EntityType::Items);
            }
            return $this->respondWithRecentEntries($types, $onlyMine, $activeEntity);
        }

        // 6. Search readable entries (explicit or implicit keyword search)
        $searchQuery = $this->extractSearchQuery($message);
        if ($searchQuery !== '') {
            return $this->respondWithSearch($searchQuery, $activeEntity);
        }

        return $this->buildBuiltinResponse(
            $primaryEntity !== null
                ? sprintf(
                    'I am looking at **%s**. Ask me to **summarize this entry**, **show linked entries**, **list folders**, or **search <keyword>**.',
                    (string) $primaryEntity['title'],
                )
                : 'Ask me to **show recent entries**, **list folders**, **search <keyword>**, or type **help** to see all commands and LLM setup options.',
            $primaryEntity !== null ? array($this->toReferenceCard($primaryEntity)) : array(),
            $activeEntity,
        );
    }

    /**
     * @param array<string, mixed> $entity
     * @param list<array<string, mixed>> $selectedEntities
     * @param array<string, mixed>|null $activeEntity
     * @return array<string, mixed>
     */
    private function respondWithEntitySummary(array $entity, array $selectedEntities, ?array $activeEntity): array
    {
        $typeLabel = $entity['type'] === 'items' ? 'Resource' : 'Experiment';
        $lines = array(
            sprintf('**%s** (%s #%d)', (string) $entity['title'], $typeLabel, (int) $entity['id']),
        );

        $metaParts = array();
        if (!empty($entity['date'])) {
            $metaParts[] = sprintf('Date: %s', (string) $entity['date']);
        }
        if (!empty($entity['owner'])) {
            $metaParts[] = sprintf('Owner: %s', (string) $entity['owner']);
        }
        if (!empty($entity['category_title'])) {
            $metaParts[] = sprintf('Category: %s', (string) $entity['category_title']);
        }
        if (!empty($entity['status_title'])) {
            $metaParts[] = sprintf('Status: %s', (string) $entity['status_title']);
        }
        if (!empty($entity['folder_name'])) {
            $metaParts[] = sprintf('Folder: %s', (string) $entity['folder_name']);
        }
        if ($metaParts !== array()) {
            $lines[] = '- ' . implode(' · ', $metaParts);
        }

        $tags = $entity['tags'] ?? array();
        if (is_array($tags) && $tags !== array()) {
            $lines[] = sprintf('- Tags: %s', implode(', ', array_map(static fn(mixed $tag): string => '`' . (string) $tag . '`', $tags)));
        }

        $links = $this->fetchEntityLinks(EntityType::from((string) $entity['type']), (int) $entity['id']);
        $lines[] = sprintf('- Links: %d outgoing, %d incoming', count($links['outgoing']), count($links['incoming']));

        $excerpt = (string) ($entity['excerpt'] ?? '');
        if ($excerpt !== '') {
            $lines[] = '';
            $lines[] = '**Excerpt:**';
            $lines[] = $excerpt;
        }

        if (count($selectedEntities) > 1) {
            $lines[] = '';
            $lines[] = sprintf('Also selected on the canvas (%d total): %s.', count($selectedEntities), implode(', ', array_map(static fn(array $e): string => (string) $e['title'], $selectedEntities)));
        }

        $refs = array($this->toReferenceCard($entity));
        foreach ($selectedEntities as $other) {
            if ($other['uid'] !== $entity['uid']) {
                $refs[] = $this->toReferenceCard($other);
            }
        }

        return $this->buildBuiltinResponse(implode("\n", $lines), $refs, $activeEntity);
    }

    /**
     * @param array<string, mixed> $entity
     * @param array<string, mixed>|null $activeEntity
     * @return array<string, mixed>
     */
    private function respondWithEntityLinks(array $entity, ?array $activeEntity): array
    {
        $links = $this->fetchEntityLinks(EntityType::from((string) $entity['type']), (int) $entity['id']);
        $outgoing = $links['outgoing'];
        $incoming = $links['incoming'];

        if ($outgoing === array() && $incoming === array()) {
            return $this->buildBuiltinResponse(
                sprintf('**%s** has no readable linked entries yet. You can drag wires to connect it in the **Relation Graph**.', (string) $entity['title']),
                array($this->toReferenceCard($entity)),
                $activeEntity,
            );
        }

        $lines = array(
            sprintf('Connections for **%s**:', (string) $entity['title']),
        );
        $refs = array();
        $seenUids = array();

        if ($outgoing !== array()) {
            $lines[] = '';
            $lines[] = sprintf('**Links to (%d):**', count($outgoing));
            foreach (array_slice($outgoing, 0, 5) as $node) {
                $lines[] = sprintf('- %s (%s #%d)', (string) $node['title'], $node['type'] === 'items' ? 'Resource' : 'Experiment', (int) $node['id']);
                if (!isset($seenUids[$node['uid']])) {
                    $seenUids[$node['uid']] = true;
                    $refs[] = $node;
                }
            }
        }

        if ($incoming !== array()) {
            $lines[] = '';
            $lines[] = sprintf('**Linked from (%d):**', count($incoming));
            foreach (array_slice($incoming, 0, 5) as $node) {
                $lines[] = sprintf('- %s (%s #%d)', (string) $node['title'], $node['type'] === 'items' ? 'Resource' : 'Experiment', (int) $node['id']);
                if (!isset($seenUids[$node['uid']])) {
                    $seenUids[$node['uid']] = true;
                    $refs[] = $node;
                }
            }
        }

        return $this->buildBuiltinResponse(implode("\n", $lines), array_slice($refs, 0, self::MAX_REFERENCES), $activeEntity);
    }

    /**
     * @param array<string, mixed>|null $activeEntity
     * @return array<string, mixed>
     */
    private function respondWithFolders(?array $activeEntity): array
    {
        $Folders = new Folders($this->requester);
        $expFolders = $Folders->readAllForTeam(EntityType::Experiments);
        $itemFolders = $Folders->readAllForTeam(EntityType::Items);

        if ($expFolders === array() && $itemFolders === array()) {
            return $this->buildBuiltinResponse(
                'There are no folders in your current team yet. You can create one from the sidebar **Folders** section.',
                array(),
                $activeEntity,
            );
        }

        $lines = array('**Folders in your current team:**');
        if ($expFolders !== array()) {
            $lines[] = '';
            $lines[] = '**Experiments folders:**';
            foreach (array_slice($expFolders, 0, 12) as $folder) {
                $lines[] = sprintf('- `%s` (%d entries)', (string) ($folder['full_path'] ?? $folder['name']), (int) ($folder['entry_count'] ?? 0));
            }
        }
        if ($itemFolders !== array()) {
            $lines[] = '';
            $lines[] = '**Resources folders:**';
            foreach (array_slice($itemFolders, 0, 12) as $folder) {
                $lines[] = sprintf('- `%s` (%d entries)', (string) ($folder['full_path'] ?? $folder['name']), (int) ($folder['entry_count'] ?? 0));
            }
        }

        return $this->buildBuiltinResponse(implode("\n", $lines), array(), $activeEntity);
    }

    /**
     * @param list<EntityType> $types
     * @param array<string, mixed>|null $activeEntity
     * @return array<string, mixed>
     */
    private function respondWithRecentEntries(array $types, bool $onlyMine, ?array $activeEntity): array
    {
        $entries = $this->searchReadableEntries($types, '', $onlyMine, 6);
        if ($entries === array()) {
            return $this->buildBuiltinResponse(
                'No matching readable entries were found in your current team.',
                array(),
                $activeEntity,
            );
        }

        $header = $onlyMine ? '**Your most recent entries:**' : '**Most recent team entries:**';
        $lines = array($header);
        $refs = array();
        foreach ($entries as $entry) {
            $typeLabel = $entry['type'] === 'items' ? 'Resource' : 'Experiment';
            $lines[] = sprintf('- **%s** (%s #%d · %s)', (string) $entry['title'], $typeLabel, (int) $entry['id'], (string) ($entry['date'] ?? ''));
            $refs[] = $this->toReferenceCard($entry);
        }

        return $this->buildBuiltinResponse(implode("\n", $lines), $refs, $activeEntity);
    }

    /**
     * @param array<string, mixed>|null $activeEntity
     * @return array<string, mixed>
     */
    private function respondWithSearch(string $query, ?array $activeEntity): array
    {
        $entries = $this->searchReadableEntries(array(EntityType::Experiments, EntityType::Items), $query, false, 6);
        if ($entries === array()) {
            return $this->buildBuiltinResponse(
                sprintf('No readable experiments or resources matched `%s`. Try another keyword, or ask for **recent entries** or **help**.', $query),
                array(),
                $activeEntity,
            );
        }

        $lines = array(sprintf('Found **%d** readable %s matching `%s`:', count($entries), count($entries) === 1 ? 'entry' : 'entries', $query));
        $refs = array();
        foreach ($entries as $entry) {
            $typeLabel = $entry['type'] === 'items' ? 'Resource' : 'Experiment';
            $lines[] = sprintf('- **%s** (%s #%d)', (string) $entry['title'], $typeLabel, (int) $entry['id']);
            $refs[] = $this->toReferenceCard($entry);
        }

        return $this->buildBuiltinResponse(implode("\n", $lines), $refs, $activeEntity);
    }

    private function extractSearchQuery(string $message): string
    {
        $trimmed = trim($message);
        if (preg_match('/^(?:search|find|lookup|look up|query|locate)\s+(?:for\s+)?(?:experiments?|resources?|items?|entries?)?\s*[:\-]?\s*(.+)$/i', $trimmed, $m) === 1) {
            return trim($m[1], " \t\n\r\0\x0B\"'?.!");
        }
        // Fallback: use message as search keyword if it looks like a concrete lookup phrase
        $cleaned = trim((string) preg_replace('/[?!.,]+$/', '', $trimmed));
        if (mb_strlen($cleaned) >= 2 && mb_strlen($cleaned) <= 80 && !in_array(strtolower($cleaned), array('hi', 'hello', 'hey', 'thanks', 'thank you', 'ok', 'okay'), true)) {
            return $cleaned;
        }
        return '';
    }

    /**
     * @param list<array<string, mixed>> $references
     * @param array<string, mixed>|null $activeEntity
     * @return array<string, mixed>
     */
    private function buildBuiltinResponse(string $reply, array $references, ?array $activeEntity): array
    {
        return array(
            'reply' => $reply,
            'mode' => 'builtin',
            'model' => 'elabftw-builtin',
            'references' => array_slice($references, 0, self::MAX_REFERENCES),
            'context_entity' => $activeEntity !== null ? $this->toReferenceCard($activeEntity) : null,
        );
    }

    /**
     * @param list<int> $ids
     * @return list<array<string, mixed>>
     */
    private function fetchReadableEntriesByIds(EntityType $entityType, array $ids): array
    {
        if ($ids === array()) {
            return array();
        }
        $cleanIds = array_values(array_filter(array_map(static fn(int $id): int => $id, $ids), static fn(int $id): bool => $id > 0));
        if ($cleanIds === array()) {
            return array();
        }

        $canFilter = new CanSqlBuilder($this->requester, AccessType::Read, 'entity')->getCanFilter();
        $sql = sprintf(
            '%s WHERE entity.id IN (%s) AND entity.state IN (:state_normal, :state_archived) %s',
            $this->getEntrySelectSql($entityType),
            implode(', ', $cleanIds),
            $canFilter,
        );
        $req = $this->Db->prepare($sql);
        $req->bindValue(':state_normal', State::Normal->value, PDO::PARAM_INT);
        $req->bindValue(':state_archived', State::Archived->value, PDO::PARAM_INT);
        $req->bindValue(':userid', $this->requester->getUserid(), PDO::PARAM_INT);
        $this->Db->execute($req);
        $rows = $req->fetchAll();

        return $this->hydrateEntries($entityType, $rows);
    }

    /**
     * @param list<EntityType> $types
     * @return list<array<string, mixed>>
     */
    private function searchReadableEntries(array $types, string $query, bool $onlyMine, int $limit): array
    {
        $combined = array();
        $perTypeLimit = count($types) > 1 ? $limit : $limit;

        foreach ($types as $entityType) {
            $canFilter = new CanSqlBuilder($this->requester, AccessType::Read, 'entity')->getCanFilter();
            $where = array('entity.state = :state');
            $params = array(
                ':state' => array(State::Normal->value, PDO::PARAM_INT),
                ':userid' => array($this->requester->getUserid(), PDO::PARAM_INT),
            );

            if ($onlyMine) {
                $where[] = 'entity.userid = :mine_userid';
                $params[':mine_userid'] = array($this->requester->getUserid(), PDO::PARAM_INT);
            } else {
                $where[] = 'entity.team = :team_id';
                $params[':team_id'] = array($this->requester->getTeam(), PDO::PARAM_INT);
            }

            if ($query !== '') {
                $where[] = '(entity.title LIKE :q_title OR entity.body LIKE :q_body OR CAST(entity.custom_id AS CHAR) LIKE :q_cid OR EXISTS (SELECT 1 FROM tags2entity AS t2e INNER JOIN tags AS tg ON tg.id = t2e.tag_id WHERE t2e.item_type = :q_tag_type AND t2e.item_id = entity.id AND tg.tag LIKE :q_tag))';
                $like = '%' . $query . '%';
                $params[':q_title'] = array($like, PDO::PARAM_STR);
                $params[':q_body'] = array($like, PDO::PARAM_STR);
                $params[':q_cid'] = array($like, PDO::PARAM_STR);
                $params[':q_tag_type'] = array($entityType->value, PDO::PARAM_STR);
                $params[':q_tag'] = array($like, PDO::PARAM_STR);
            }

            $sql = sprintf(
                '%s WHERE %s %s ORDER BY entity.modified_at DESC, entity.id DESC LIMIT %d',
                $this->getEntrySelectSql($entityType),
                implode(' AND ', $where),
                $canFilter,
                $perTypeLimit,
            );
            $req = $this->Db->prepare($sql);
            foreach ($params as $key => [$val, $pdoType]) {
                $req->bindValue($key, $val, $pdoType);
            }
            $this->Db->execute($req);
            $combined = array_merge($combined, $this->hydrateEntries($entityType, $req->fetchAll()));
        }

        usort(
            $combined,
            static fn(array $a, array $b): int => strcmp((string) ($b['modified_at'] ?? ''), (string) ($a['modified_at'] ?? '')),
        );

        return array_slice($combined, 0, $limit);
    }

    private function getEntrySelectSql(EntityType $entityType): string
    {
        return sprintf(
            "SELECT
                entity.id,
                entity.title,
                entity.body,
                entity.custom_id,
                entity.date,
                entity.modified_at,
                entity.team,
                cat.title AS category_title,
                st.title AS status_title,
                f.name AS folder_name,
                CONCAT(u.firstname, ' ', u.lastname) AS owner
            FROM %1\$s AS entity
            LEFT JOIN %2\$s AS cat ON cat.id = entity.category
            LEFT JOIN %3\$s AS st ON st.id = entity.status
            LEFT JOIN folders AS f ON f.id = entity.folder_id
            LEFT JOIN users AS u ON u.userid = entity.userid",
            $entityType->value,
            $entityType->toCategoryTable(),
            $entityType->toStatusTable(),
        );
    }

    /**
     * @param array<int, array<string, mixed>> $rows
     * @return list<array<string, mixed>>
     */
    private function hydrateEntries(EntityType $entityType, array $rows): array
    {
        if ($rows === array()) {
            return array();
        }
        $ids = array_values(array_map(static fn(array $row): int => (int) $row['id'], $rows));
        $tagsById = $this->fetchTagsForIds($entityType, $ids);
        $page = $entityType === EntityType::Items ? 'database.php' : 'experiments.php';

        $hydrated = array();
        foreach ($rows as $row) {
            $id = (int) $row['id'];
            $hydrated[] = array(
                'uid' => sprintf('%s:%d', $entityType->value, $id),
                'id' => $id,
                'type' => $entityType->value,
                'title' => (string) ($row['title'] ?? ''),
                'custom_id' => $row['custom_id'] !== null ? (string) $row['custom_id'] : null,
                'date' => $row['date'] !== null ? (string) $row['date'] : null,
                'modified_at' => $row['modified_at'] !== null ? (string) $row['modified_at'] : null,
                'category_title' => $row['category_title'] !== null ? (string) $row['category_title'] : null,
                'status_title' => $row['status_title'] !== null ? (string) $row['status_title'] : null,
                'folder_name' => $row['folder_name'] !== null ? (string) $row['folder_name'] : null,
                'owner' => trim((string) ($row['owner'] ?? '')),
                'tags' => $tagsById[$id] ?? array(),
                'excerpt' => $this->toPlainExcerpt((string) ($row['body'] ?? '')),
                'url' => sprintf('%s?mode=view&id=%d', $page, $id),
            );
        }
        return $hydrated;
    }

    /**
     * @param list<int> $ids
     * @return array<int, list<string>>
     */
    private function fetchTagsForIds(EntityType $entityType, array $ids): array
    {
        if ($ids === array()) {
            return array();
        }
        $sql = sprintf(
            'SELECT t2e.item_id, tg.tag
            FROM tags2entity AS t2e
            INNER JOIN tags AS tg ON tg.id = t2e.tag_id
            WHERE t2e.item_type = :item_type AND t2e.item_id IN (%s)
            ORDER BY tg.tag ASC',
            implode(', ', $ids),
        );
        $req = $this->Db->prepare($sql);
        $req->bindValue(':item_type', $entityType->value);
        $this->Db->execute($req);

        $map = array();
        foreach ($req->fetchAll() as $row) {
            $itemId = (int) $row['item_id'];
            $map[$itemId][] = (string) $row['tag'];
        }
        return $map;
    }

    /**
     * @return array{outgoing: list<array<string, mixed>>, incoming: list<array<string, mixed>>}
     */
    private function fetchEntityLinks(EntityType $entityType, int $entityId): array
    {
        $Graph = new Graph($this->requester);
        $queryParams = $Graph->getQueryParams(new InputBag(array(
            'center_type' => $entityType->value,
            'center_id' => $entityId,
            'depth' => 1,
            'limit' => 50,
        )));

        try {
            $payload = $Graph->readAll($queryParams);
        } catch (Throwable) {
            return array('outgoing' => array(), 'incoming' => array());
        }

        $centerUid = sprintf('%s:%d', $entityType->value, $entityId);
        $nodesByUid = array();
        foreach ($payload['nodes'] ?? array() as $node) {
            if (is_array($node) && is_string($node['uid'] ?? null)) {
                $nodesByUid[$node['uid']] = $node;
            }
        }

        $outgoing = array();
        $incoming = array();
        foreach ($payload['edges'] ?? array() as $edge) {
            if (!is_array($edge) || ($edge['relation'] ?? '') === 'provenance') {
                continue;
            }
            if (($edge['source'] ?? '') === $centerUid && array_key_exists((string) ($edge['target'] ?? ''), $nodesByUid)) {
                $outgoing[] = $this->toReferenceCard($nodesByUid[(string) $edge['target']]);
            } elseif (($edge['target'] ?? '') === $centerUid && array_key_exists((string) ($edge['source'] ?? ''), $nodesByUid)) {
                $incoming[] = $this->toReferenceCard($nodesByUid[(string) $edge['source']]);
            }
        }

        return array('outgoing' => $outgoing, 'incoming' => $incoming);
    }

    private function toPlainExcerpt(string $rawBody): string
    {
        if (trim($rawBody) === '') {
            return '';
        }
        $plain = html_entity_decode(strip_tags($rawBody), ENT_QUOTES | ENT_HTML5, 'UTF-8');
        $plain = trim((string) preg_replace('/\s+/u', ' ', $plain));
        if (mb_strlen($plain) > self::MAX_EXCERPT_LENGTH) {
            return rtrim(mb_substr($plain, 0, self::MAX_EXCERPT_LENGTH - 1)) . '…';
        }
        return $plain;
    }

    /**
     * @param array<string, mixed> $entry
     */
    private function formatEntityForPrompt(string $label, array $entry): string
    {
        $parts = array(
            sprintf('%s: %s (%s #%d)', $label, (string) $entry['title'], (string) $entry['type'], (int) $entry['id']),
        );
        if (!empty($entry['date'])) {
            $parts[] = 'Date: ' . (string) $entry['date'];
        }
        if (!empty($entry['category_title'])) {
            $parts[] = 'Category: ' . (string) $entry['category_title'];
        }
        if (!empty($entry['status_title'])) {
            $parts[] = 'Status: ' . (string) $entry['status_title'];
        }
        if (!empty($entry['tags']) && is_array($entry['tags'])) {
            $parts[] = 'Tags: ' . implode(', ', array_map(static fn(mixed $t): string => (string) $t, $entry['tags']));
        }
        if (!empty($entry['excerpt'])) {
            $parts[] = 'Excerpt: ' . (string) $entry['excerpt'];
        }
        return implode("\n", $parts);
    }

    /**
     * @param array<string, mixed> $entry
     * @return array{uid: string, id: int, type: string, title: string, url: string, status_title: ?string, category_title: ?string}
     */
    private function toReferenceCard(array $entry): array
    {
        return array(
            'uid' => (string) ($entry['uid'] ?? ''),
            'id' => (int) ($entry['id'] ?? 0),
            'type' => (string) ($entry['type'] ?? 'experiments'),
            'title' => (string) ($entry['title'] ?? ''),
            'url' => (string) ($entry['url'] ?? ''),
            'status_title' => isset($entry['status_title']) && $entry['status_title'] !== '' ? (string) $entry['status_title'] : null,
            'category_title' => isset($entry['category_title']) && $entry['category_title'] !== '' ? (string) $entry['category_title'] : null,
        );
    }
}
