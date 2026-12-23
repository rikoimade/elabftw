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
use Elabftw\Services\MaterialsCalculator;
use GuzzleHttp\Client;
use GuzzleHttp\Exception\BadResponseException;
use GuzzleHttp\Exception\GuzzleException;
use GuzzleHttp\Promise\Utils as PromiseUtils;
use JsonException;
use Override;
use PDO;
use Psr\Http\Message\ResponseInterface;
use Symfony\Component\HttpFoundation\InputBag;
use Throwable;

use function array_filter;
use function array_key_exists;
use function array_map;
use function array_merge;
use function array_slice;
use function array_unique;
use function array_values;
use function count;
use function explode;
use function filter_var;
use function html_entity_decode;
use function implode;
use function in_array;
use function is_array;
use function is_bool;
use function is_numeric;
use function is_string;
use function json_decode;
use function json_encode;
use function max;
use function mb_strlen;
use function mb_substr;
use function min;
use function parse_url;
use function preg_match;
use function preg_replace;
use function preg_split;
use function rtrim;
use function sort;
use function sprintf;
use function str_contains;
use function str_ends_with;
use function strcmp;
use function strip_tags;
use function strtolower;
use function substr;
use function trim;
use function usort;

use const FILTER_VALIDATE_URL;
use const JSON_THROW_ON_ERROR;
use const JSON_UNESCAPED_SLASHES;
use const JSON_UNESCAPED_UNICODE;
use const PHP_URL_HOST;
use const PHP_URL_SCHEME;
use const SORT_NATURAL;
use const SORT_FLAG_CASE;

/**
 * Context-aware floating Lab Assistant chat model.
 *
 * Supports:
 * - Preset LAN Ollama cluster nodes (one-north, two-north, three-north) with live model discovery
 * - User-specified custom providers (OpenAI-compatible or Ollama)
 * - Server environment LLM configuration (ELAB_AI_API_URL / ELAB_AI_API_KEY / ELAB_AI_MODEL)
 * - Built-in offline permission-filtered eLabFTW assistant fallback
 */
final class Chat extends AbstractRest
{
    public const int MAX_MESSAGE_LENGTH = 4000;

    public const int MAX_HISTORY_MESSAGES = 16;

    public const int MAX_REFERENCES = 8;

    public const int MAX_EXCERPT_LENGTH = 900;

    public const int MAX_LLM_ACTIVE_EXCERPT_LENGTH = 4000;

    public const int MAX_PROVIDER_URL_LENGTH = 512;

    public const int MAX_TOOL_ROUNDS = 4;

    public const int MAX_TOOL_CALLS_PER_ROUND = 6;

    /**
     * Preset Ollama cluster providers.
     *
     * @var array<string, array{id: string, label: string, protocol: 'ollama', url: string, host: string}>
     */
    public const array OLLAMA_PRESETS = array(
        'one-north' => array(
            'id' => 'one-north',
            'label' => 'one-north',
            'protocol' => 'ollama',
            'url' => 'http://172.20.69.81:11434',
            'host' => '172.20.69.81',
        ),
        'two-north' => array(
            'id' => 'two-north',
            'label' => 'two-north',
            'protocol' => 'ollama',
            'url' => 'http://172.20.69.69:11434',
            'host' => '172.20.69.69',
        ),
        'three-north' => array(
            'id' => 'three-north',
            'label' => 'three-north',
            'protocol' => 'ollama',
            'url' => 'http://172.20.68.250:11434',
            'host' => '172.20.68.250',
        ),
    );

    private const string DEFAULT_MODEL = 'gpt-4o-mini';

    /** @var list<string> */
    private const array PREFERRED_OLLAMA_MODELS = array(
        'gemma4:e4b',
        'gemma4:latest',
        'qwen2.5:14b',
        'qwen4:latest',
        'llama3.2:latest',
        'llama3.1:8b',
        'gemma3:12b',
        'gemma3:4b',
        'mistral:latest',
    );

    /** @var list<string> */
    private const array RETRIEVAL_STOP_WORDS = array(
        'the', 'and', 'for', 'with', 'this', 'that', 'from', 'have', 'has', 'had', 'what', 'which',
        'who', 'when', 'where', 'why', 'how', 'can', 'could', 'would', 'should', 'will', 'shall',
        'please', 'about', 'into', 'onto', 'over', 'under', 'between', 'through', 'during', 'before',
        'after', 'above', 'below', 'more', 'most', 'some', 'such', 'only', 'than', 'then', 'there',
        'here', 'their', 'them', 'they', 'your', 'yours', 'mine', 'ours', 'just', 'like', 'also',
        'very', 'much', 'many', 'make', 'made', 'does', 'did', 'done', 'being', 'been', 'were',
        'show', 'list', 'tell', 'give', 'help', 'find', 'search', 'look', 'lookup', 'query',
        'summarize', 'summarise', 'summary', 'explain', 'describe', 'details', 'detail', 'overview',
        'inspect', 'check', 'compare', 'suggest', 'draft', 'write', 'create', 'entry', 'entries',
        'experiment', 'experiments', 'resource', 'resources', 'item', 'items', 'recent', 'latest',
        'newest', 'folder', 'folders', 'directory', 'directories', 'link', 'links', 'linked',
        'connected', 'relation', 'relations', 'notebook', 'elabftw', 'today', 'yesterday',
    );

    private string $resolvedApiUrl;

    private string $resolvedApiKey;

    private string $resolvedModel;

    private string $resolvedSystemPrompt;

    /** @var array<string, array{id: string, label: string, protocol: 'ollama', url: string, host: string}> */
    private array $ollamaPresets;

    private MaterialsCalculator $materialsCalc;

    /**
     * @param array<string, array{id: string, label: string, protocol: 'ollama', url: string, host: string}>|null $ollamaPresets
     */
    public function __construct(
        public Users $requester,
        private ?Client $httpClient = null,
        ?string $apiUrl = null,
        ?string $apiKey = null,
        ?string $model = null,
        ?string $systemPrompt = null,
        ?array $ollamaPresets = null,
    ) {
        parent::__construct();
        $this->resolvedApiUrl = rtrim($apiUrl ?? Env::asString('ELAB_AI_API_URL'), '/');
        $this->resolvedApiKey = $apiKey ?? Env::asString('ELAB_AI_API_KEY');
        $configuredModel = trim($model ?? Env::asString('ELAB_AI_MODEL'));
        $this->resolvedModel = $configuredModel !== '' ? $configuredModel : self::DEFAULT_MODEL;
        $this->resolvedSystemPrompt = trim($systemPrompt ?? Env::asString('ELAB_AI_SYSTEM_PROMPT'));
        $this->ollamaPresets = $ollamaPresets ?? self::OLLAMA_PRESETS;
        $this->materialsCalc = new MaterialsCalculator();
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

        $providers = $this->probeOllamaPresets();

        if ($this->isEnvLlmConfigured()) {
            $providers[] = array(
                'id' => 'env',
                'label' => 'Server Default',
                'protocol' => 'openai',
                'url' => '',
                'host' => '',
                'reachable' => true,
                'models' => array($this->resolvedModel),
                'default_model' => $this->resolvedModel,
            );
        }

        $providers[] = array(
            'id' => 'builtin',
            'label' => 'Built-in (Offline)',
            'protocol' => 'builtin',
            'url' => '',
            'host' => '',
            'reachable' => true,
            'models' => array('elabftw-builtin'),
            'default_model' => 'elabftw-builtin',
        );

        $defaultProvider = 'builtin';
        $defaultModel = 'elabftw-builtin';

        if ($this->isEnvLlmConfigured()) {
            $defaultProvider = 'env';
            $defaultModel = $this->resolvedModel;
        } else {
            foreach ($providers as $provider) {
                if ($provider['protocol'] === 'ollama' && $provider['reachable'] && $provider['default_model'] !== '') {
                    $defaultProvider = $provider['id'];
                    $defaultModel = $provider['default_model'];
                    break;
                }
            }
        }

        $isLlm = $defaultProvider !== 'builtin';

        return array(
            'mode' => $isLlm ? 'llm' : 'builtin',
            'provider_configured' => $isLlm,
            'default_provider' => $defaultProvider,
            'default_model' => $defaultModel,
            'model' => $defaultModel,
            'providers' => $providers,
            'user_name' => (string) ($this->requester->userData['fullname'] ?? ''),
            'team_id' => $this->requester->getTeam(),
        );
    }

    /**
     * Handle a chat turn or provider model-discovery request from the floating chat interface.
     *
     * @param array<string, mixed> $reqBody
     * @return array<string, mixed>
     */
    public function chat(array $reqBody): array
    {
        $this->ensureAuthenticatedUser();

        if (($reqBody['operation'] ?? null) === 'list_models') {
            return $this->listModelsForProvider($reqBody);
        }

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
        $providerConfig = $this->resolveProviderSelection($reqBody['provider'] ?? null);

        $activeEntity = $this->resolveActiveEntity($context);
        $selectedEntities = $this->resolveSelectedEntities($context);

        if ($providerConfig['mode'] === 'llm') {
            return $this->callExternalLlm($providerConfig, $message, $history, $context, $activeEntity, $selectedEntities);
        }

        return $this->runBuiltinAssistant($message, $activeEntity, $selectedEntities);
    }

    private function ensureAuthenticatedUser(): void
    {
        if ($this->requester instanceof AnonymousUser) {
            throw new ForbiddenException();
        }
    }

    private function isEnvLlmConfigured(): bool
    {
        return $this->resolvedApiUrl !== '';
    }

    /**
     * Probe preset Ollama nodes in parallel for reachability and installed models.
     *
     * @return list<array{id: string, label: string, protocol: string, url: string, host: string, reachable: bool, models: list<string>, default_model: string}>
     */
    private function probeOllamaPresets(): array
    {
        if ($this->ollamaPresets === array()) {
            return array();
        }

        $client = $this->httpClient ?? new Client(array('timeout' => 2.0, 'connect_timeout' => 1.5));
        $promises = array();
        foreach ($this->ollamaPresets as $id => $preset) {
            $promises[$id] = $client->getAsync(rtrim($preset['url'], '/') . '/api/tags');
        }

        $settled = PromiseUtils::settle($promises)->wait();
        $providers = array();

        foreach ($this->ollamaPresets as $id => $preset) {
            $models = array();
            $reachable = false;
            $outcome = $settled[$id] ?? null;

            if (is_array($outcome) && ($outcome['state'] ?? '') === 'fulfilled' && ($outcome['value'] ?? null) instanceof ResponseInterface) {
                $parsed = $this->parseOllamaTagsBody((string) $outcome['value']->getBody());
                if ($parsed !== null) {
                    $reachable = true;
                    $models = $parsed;
                }
            }

            $providers[] = array(
                'id' => $preset['id'],
                'label' => $preset['label'],
                'protocol' => $preset['protocol'],
                'url' => $preset['url'],
                'host' => $preset['host'],
                'reachable' => $reachable,
                'models' => $models,
                'default_model' => $this->pickDefaultOllamaModel($models),
            );
        }

        return $providers;
    }

    /**
     * Test connection and fetch available models for a preset or custom provider.
     *
     * @param array<string, mixed> $reqBody
     * @return array{reachable: bool, provider: string, protocol: string, models: list<string>, default_model: string}
     */
    private function listModelsForProvider(array $reqBody): array
    {
        $rawProvider = is_array($reqBody['provider'] ?? null) ? $reqBody['provider'] : array();
        $providerId = is_string($rawProvider['id'] ?? null) ? trim($rawProvider['id']) : '';

        if ($providerId === '') {
            throw new ImproperActionException('Provider id is required.');
        }

        if (array_key_exists($providerId, $this->ollamaPresets)) {
            $preset = $this->ollamaPresets[$providerId];
            $models = $this->fetchOllamaModels($preset['url'], '');
            return array(
                'reachable' => true,
                'provider' => $preset['id'],
                'protocol' => 'ollama',
                'models' => $models,
                'default_model' => $this->pickDefaultOllamaModel($models),
            );
        }

        if ($providerId === 'custom') {
            $rawUrl = is_string($rawProvider['url'] ?? null) ? $rawProvider['url'] : '';
            $url = $this->validateProviderUrl($rawUrl);
            $protocol = $this->parseCustomProtocol($rawProvider['protocol'] ?? 'openai');
            $apiKey = is_string($rawProvider['api_key'] ?? null) ? trim($rawProvider['api_key']) : '';

            if ($protocol === 'ollama') {
                $models = $this->fetchOllamaModels($url, $apiKey);
                return array(
                    'reachable' => true,
                    'provider' => 'custom',
                    'protocol' => 'ollama',
                    'models' => $models,
                    'default_model' => $this->pickDefaultOllamaModel($models),
                );
            }

            $models = $this->fetchOpenAiModels($url, $apiKey);
            return array(
                'reachable' => true,
                'provider' => 'custom',
                'protocol' => 'openai',
                'models' => $models,
                'default_model' => $models[0] ?? '',
            );
        }

        throw new ImproperActionException('Model listing is only supported for Ollama presets and custom providers.');
    }

    /**
     * @return list<string>
     */
    private function fetchOllamaModels(string $rawUrl, string $apiKey): array
    {
        $baseUrl = $this->normalizeOllamaBaseUrl($rawUrl);
        $client = $this->httpClient ?? new Client(array('timeout' => 8.0, 'connect_timeout' => 4.0));
        $headers = array('Accept' => 'application/json');
        if ($apiKey !== '') {
            $headers['Authorization'] = 'Bearer ' . $apiKey;
        }

        try {
            $response = $client->get($baseUrl . '/api/tags', array('headers' => $headers));
            $models = $this->parseOllamaTagsBody((string) $response->getBody());
        } catch (GuzzleException $e) {
            throw new ImproperActionException(sprintf('Could not reach Ollama server: %s', $e->getMessage()));
        }

        if ($models === null) {
            throw new ImproperActionException('Invalid response from Ollama /api/tags endpoint.');
        }

        return $models;
    }

    /**
     * @return list<string>
     */
    private function fetchOpenAiModels(string $rawUrl, string $apiKey): array
    {
        $baseUrl = $this->normalizeOpenAiBaseUrl($rawUrl);
        $client = $this->httpClient ?? new Client(array('timeout' => 8.0, 'connect_timeout' => 4.0));
        $headers = array('Accept' => 'application/json');
        if ($apiKey !== '') {
            $headers['Authorization'] = 'Bearer ' . $apiKey;
        }

        try {
            $response = $client->get($baseUrl . '/models', array('headers' => $headers));
            $decoded = json_decode((string) $response->getBody(), true, 512, JSON_THROW_ON_ERROR);
        } catch (GuzzleException|JsonException $e) {
            throw new ImproperActionException(sprintf('Could not fetch models from provider: %s', $e->getMessage()));
        }

        if (!is_array($decoded)) {
            throw new ImproperActionException('Invalid response from provider /models endpoint.');
        }

        $items = is_array($decoded['data'] ?? null)
            ? $decoded['data']
            : (is_array($decoded['models'] ?? null) ? $decoded['models'] : array());

        $models = array();
        foreach ($items as $item) {
            if (!is_array($item)) {
                continue;
            }
            $id = is_string($item['id'] ?? null)
                ? trim($item['id'])
                : (is_string($item['name'] ?? null) ? trim($item['name']) : '');
            if ($id !== '') {
                $models[] = $id;
            }
        }

        $models = array_values(array_unique($models));
        sort($models, SORT_NATURAL | SORT_FLAG_CASE);
        return $models;
    }

    /**
     * @return list<string>|null
     */
    private function parseOllamaTagsBody(string $body): ?array
    {
        try {
            $decoded = json_decode($body, true, 512, JSON_THROW_ON_ERROR);
        } catch (JsonException) {
            return null;
        }

        if (!is_array($decoded) || !is_array($decoded['models'] ?? null)) {
            return null;
        }

        $all = array();
        $chatOnly = array();
        foreach ($decoded['models'] as $entry) {
            if (!is_array($entry) || !is_string($entry['name'] ?? null)) {
                continue;
            }
            $name = trim($entry['name']);
            if ($name === '') {
                continue;
            }
            $all[] = $name;
            if (!$this->isEmbeddingModelName($name)) {
                $chatOnly[] = $name;
            }
        }

        $selected = $chatOnly !== array() ? $chatOnly : $all;
        $selected = array_values(array_unique($selected));
        sort($selected, SORT_NATURAL | SORT_FLAG_CASE);
        return $selected;
    }

    private function isEmbeddingModelName(string $name): bool
    {
        $lower = strtolower($name);
        return str_contains($lower, 'embed')
            || str_contains($lower, 'bge-')
            || str_contains($lower, 'minilm')
            || str_contains($lower, 'rerank');
    }

    /**
     * @param list<string> $models
     */
    private function pickDefaultOllamaModel(array $models): string
    {
        foreach (self::PREFERRED_OLLAMA_MODELS as $preferred) {
            if (in_array($preferred, $models, true)) {
                return $preferred;
            }
        }
        return $models[0] ?? '';
    }

    /**
     * Resolve which provider should handle a chat turn.
     *
     * @return array{mode: 'builtin'|'llm', id: string, label: string, protocol: 'builtin'|'ollama'|'openai', url: string, api_key: string, model: string}
     */
    private function resolveProviderSelection(mixed $rawProvider): array
    {
        // Backward-compatible default when caller does not specify a provider
        if (!is_array($rawProvider) || $rawProvider === array()) {
            if ($this->isEnvLlmConfigured()) {
                return array(
                    'mode' => 'llm',
                    'id' => 'env',
                    'label' => 'Server Default',
                    'protocol' => 'openai',
                    'url' => $this->resolvedApiUrl,
                    'api_key' => $this->resolvedApiKey,
                    'model' => $this->resolvedModel,
                );
            }
            return array(
                'mode' => 'builtin',
                'id' => 'builtin',
                'label' => 'Built-in',
                'protocol' => 'builtin',
                'url' => '',
                'api_key' => '',
                'model' => 'elabftw-builtin',
            );
        }

        $id = is_string($rawProvider['id'] ?? null) ? trim($rawProvider['id']) : '';
        $requestedModel = is_string($rawProvider['model'] ?? null) ? trim($rawProvider['model']) : '';

        if ($id === '' || $id === 'builtin') {
            return array(
                'mode' => 'builtin',
                'id' => 'builtin',
                'label' => 'Built-in',
                'protocol' => 'builtin',
                'url' => '',
                'api_key' => '',
                'model' => 'elabftw-builtin',
            );
        }

        if ($id === 'env') {
            if (!$this->isEnvLlmConfigured()) {
                throw new ImproperActionException('Server default AI provider is not configured.');
            }
            return array(
                'mode' => 'llm',
                'id' => 'env',
                'label' => 'Server Default',
                'protocol' => 'openai',
                'url' => $this->resolvedApiUrl,
                'api_key' => $this->resolvedApiKey,
                'model' => $requestedModel !== '' ? $requestedModel : $this->resolvedModel,
            );
        }

        if (array_key_exists($id, $this->ollamaPresets)) {
            $preset = $this->ollamaPresets[$id];
            $model = $requestedModel;
            if ($model === '') {
                $available = $this->fetchOllamaModels($preset['url'], '');
                $model = $this->pickDefaultOllamaModel($available);
            }
            if ($model === '') {
                throw new ImproperActionException(sprintf('No chat models found on Ollama server %s.', $preset['label']));
            }
            return array(
                'mode' => 'llm',
                'id' => $preset['id'],
                'label' => $preset['label'],
                'protocol' => 'ollama',
                'url' => $preset['url'],
                'api_key' => '',
                'model' => $model,
            );
        }

        if ($id === 'custom') {
            $rawUrl = is_string($rawProvider['url'] ?? null) ? $rawProvider['url'] : '';
            $url = $this->validateProviderUrl($rawUrl);
            $protocol = $this->parseCustomProtocol($rawProvider['protocol'] ?? 'openai');
            $apiKey = is_string($rawProvider['api_key'] ?? null) ? trim($rawProvider['api_key']) : '';
            if ($requestedModel === '') {
                throw new ImproperActionException('Please specify a model name for your custom provider.');
            }
            $host = (string) (parse_url($url, PHP_URL_HOST) ?? 'Custom');
            return array(
                'mode' => 'llm',
                'id' => 'custom',
                'label' => $host,
                'protocol' => $protocol,
                'url' => $url,
                'api_key' => $apiKey,
                'model' => $requestedModel,
            );
        }

        throw new ImproperActionException(sprintf('Unknown AI provider "%s".', $id));
    }

    /**
     * @return 'ollama'|'openai'
     */
    private function parseCustomProtocol(mixed $raw): string
    {
        $val = is_string($raw) ? strtolower(trim($raw)) : 'openai';
        return match ($val) {
            'ollama' => 'ollama',
            'openai', 'openai-compatible', '' => 'openai',
            default => throw new ImproperActionException('Unsupported custom provider protocol. Use "openai" or "ollama".'),
        };
    }

    private function validateProviderUrl(string $rawUrl): string
    {
        $url = rtrim(trim($rawUrl), '/');
        if ($url === '') {
            throw new ImproperActionException('Provider URL is required.');
        }
        if (mb_strlen($url) > self::MAX_PROVIDER_URL_LENGTH) {
            throw new ImproperActionException('Provider URL is too long.');
        }
        if (filter_var($url, FILTER_VALIDATE_URL) === false) {
            throw new ImproperActionException('Provider URL must be a valid http:// or https:// URL.');
        }
        $scheme = strtolower((string) (parse_url($url, PHP_URL_SCHEME) ?? ''));
        $host = (string) (parse_url($url, PHP_URL_HOST) ?? '');
        if (!in_array($scheme, array('http', 'https'), true) || $host === '') {
            throw new ImproperActionException('Provider URL must use http:// or https:// with a valid hostname.');
        }
        return $url;
    }

    private function normalizeOllamaBaseUrl(string $url): string
    {
        $clean = rtrim(trim($url), '/');
        foreach (array('/v1/chat/completions', '/api/chat', '/api/tags', '/api/generate', '/v1') as $suffix) {
            if (str_ends_with(strtolower($clean), $suffix)) {
                $clean = rtrim(substr($clean, 0, -mb_strlen($suffix)), '/');
                break;
            }
        }
        return $clean;
    }

    private function normalizeOpenAiBaseUrl(string $url): string
    {
        $clean = rtrim(trim($url), '/');
        foreach (array('/chat/completions', '/models') as $suffix) {
            if (str_ends_with(strtolower($clean), $suffix)) {
                $clean = rtrim(substr($clean, 0, -mb_strlen($suffix)), '/');
                break;
            }
        }
        return $clean;
    }

    private function cleanLlmReply(string $raw): string
    {
        $trimmed = trim($raw);
        if ($trimmed === '') {
            return '';
        }
        $stripped = trim((string) preg_replace('/<think>[\s\S]*?<\/think>/i', '', $trimmed));
        return $stripped !== '' ? $stripped : $trimmed;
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
     * @param array{mode: 'builtin'|'llm', id: string, label: string, protocol: 'builtin'|'ollama'|'openai', url: string, api_key: string, model: string} $provider
     * @param list<array{role: string, content: string}> $history
     * @param array<string, mixed> $context
     * @param array<string, mixed>|null $activeEntity
     * @param list<array<string, mixed>> $selectedEntities
     * @return array<string, mixed>
     */
    private function callExternalLlm(
        array $provider,
        string $message,
        array $history,
        array $context,
        ?array $activeEntity,
        array $selectedEntities,
    ): array {
        $expStatuses = $this->fetchTeamStatuses(EntityType::Experiments);
        $itemStatuses = $this->fetchTeamStatuses(EntityType::Items);
        $expCategories = $this->fetchTeamCategories(EntityType::Experiments);
        $itemCategories = $this->fetchTeamCategories(EntityType::Items);

        $baseSystemLines = array(
            $this->resolvedSystemPrompt !== ''
                ? $this->resolvedSystemPrompt
                : implode(' ', array(
                    'You are the eLabFTW Lab Assistant, an intelligent scientific assistant embedded inside the user\'s electronic lab notebook.',
                    'Use the provided read-only notebook tools whenever the user asks to find, filter, count, inspect, or compare experiments, resources, statuses, categories, folders, or links.',
                    'ALWAYS use the deterministic materials science tools (materials_formula_analysis, materials_precursor_batch, materials_xrd_calc, materials_unit_convert) for any chemical formula molar mass, at.%/wt.%, precursor weighing, XRD Bragg/Scherrer, or eV/nm/cm-1/THz unit conversion instead of doing arithmetic mentally.',
                    'All notebook tools are strictly scoped to the current user\'s permissions and current team.',
                    'Ground every statement about notebook entries, IDs, statuses, and measurements strictly in tool results or provided context — never fabricate entries or IDs.',
                    'When the user asks about "my" / "I" entries (e.g., "which experiments do I need to redo"), first query with only_mine=true; if none are owned by the user and team_readable_count > 0, you may also check team-readable entries with only_mine=false and clearly distinguish between the user\'s own entries and teammates\' entries.',
                    'Cite notebook entries by title and #ID. Keep responses well-structured, concise, and helpful.',
                )),
            sprintf(
                'Current user: %s (user ID %d, team ID %d).',
                (string) ($this->requester->userData['fullname'] ?? 'Researcher'),
                $this->requester->getUserid(),
                $this->requester->getTeam(),
            ),
        );

        if ($expStatuses !== array()) {
            $baseSystemLines[] = 'Experiment statuses in this team: ' . implode(', ', $expStatuses) . '.';
        }
        if ($itemStatuses !== array()) {
            $baseSystemLines[] = 'Resource statuses in this team: ' . implode(', ', $itemStatuses) . '.';
        }
        if ($expCategories !== array()) {
            $baseSystemLines[] = 'Experiment categories in this team: ' . implode(', ', array_slice($expCategories, 0, 20)) . '.';
        }
        if ($itemCategories !== array()) {
            $baseSystemLines[] = 'Resource categories in this team: ' . implode(', ', array_slice($itemCategories, 0, 20)) . '.';
        }

        $page = is_string($context['page'] ?? null) ? trim($context['page']) : '';
        if ($page !== '') {
            $baseSystemLines[] = sprintf('Current page: %s', $page);
        }

        $references = array();
        $seenUids = array();

        if ($activeEntity !== null) {
            $baseSystemLines[] = $this->formatEntityForPrompt('Active entry', $activeEntity, true);
            $seenUids[(string) $activeEntity['uid']] = true;
            $references[] = $this->toReferenceCard($activeEntity);

            $links = $this->fetchEntityLinks(EntityType::from((string) $activeEntity['type']), (int) $activeEntity['id']);
            $linkLines = array();
            if ($links['outgoing'] !== array()) {
                $linkLines[] = 'Links to: ' . implode(', ', array_map(
                    static fn(array $n): string => sprintf('%s (%s #%d)', (string) $n['title'], (string) $n['type'], (int) $n['id']),
                    array_slice($links['outgoing'], 0, 8),
                ));
            }
            if ($links['incoming'] !== array()) {
                $linkLines[] = 'Linked from: ' . implode(', ', array_map(
                    static fn(array $n): string => sprintf('%s (%s #%d)', (string) $n['title'], (string) $n['type'], (int) $n['id']),
                    array_slice($links['incoming'], 0, 8),
                ));
            }
            if ($linkLines !== array()) {
                $baseSystemLines[] = "Active entry links:\n" . implode("\n", $linkLines);
            }
        }

        foreach ($selectedEntities as $selected) {
            $uid = (string) $selected['uid'];
            if (isset($seenUids[$uid])) {
                continue;
            }
            $seenUids[$uid] = true;
            $baseSystemLines[] = $this->formatEntityForPrompt('Selected graph node', $selected, false);
            $references[] = $this->toReferenceCard($selected);
        }

        $messages = array(
            array('role' => 'system', 'content' => implode("\n\n", $baseSystemLines)),
        );
        foreach ($history as $turn) {
            $messages[] = $turn;
        }
        $messages[] = array('role' => 'user', 'content' => $message);

        $tools = $this->getLlmToolDefinitions();
        $useTools = true;
        $rawReply = '';

        for ($round = 0; $round <= self::MAX_TOOL_ROUNDS; $round++) {
            $allowToolsThisRound = $useTools && $round < self::MAX_TOOL_ROUNDS;

            try {
                $decoded = $this->dispatchLlmRequest($provider, $messages, $allowToolsThisRound ? $tools : array());
            } catch (BadResponseException $e) {
                $statusCode = $e->getResponse()->getStatusCode();
                if ($allowToolsThisRound && $round === 0 && ($statusCode === 400 || $statusCode === 422)) {
                    // Model or gateway does not support tool calling: enrich prompt with structured pre-retrieval and retry without tools
                    $useTools = false;
                    $fallbackSystemLines = $this->appendFallbackRetrievalToSystemLines($baseSystemLines, $message, $seenUids, $references);
                    $messages[0] = array('role' => 'system', 'content' => implode("\n\n", $fallbackSystemLines));
                    try {
                        $decoded = $this->dispatchLlmRequest($provider, $messages, array());
                    } catch (GuzzleException|JsonException $retryEx) {
                        throw new ImproperActionException(sprintf('AI provider (%s) request failed: %s', $provider['label'], $retryEx->getMessage()));
                    }
                } else {
                    throw new ImproperActionException(sprintf('AI provider (%s) request failed: %s', $provider['label'], $e->getMessage()));
                }
            } catch (GuzzleException|JsonException $e) {
                throw new ImproperActionException(sprintf('AI provider (%s) request failed: %s', $provider['label'], $e->getMessage()));
            }

            $parsedTurn = $this->parseLlmTurnResponse($provider['protocol'], $decoded);
            if ($allowToolsThisRound && $parsedTurn['tool_calls'] !== array()) {
                $messages[] = $parsedTurn['assistant_message'];
                foreach (array_slice($parsedTurn['tool_calls'], 0, self::MAX_TOOL_CALLS_PER_ROUND) as $call) {
                    $toolResult = $this->executeLlmTool($call['name'], $call['arguments'], $seenUids, $references);
                    $encodedResult = (string) json_encode($toolResult, JSON_UNESCAPED_UNICODE | JSON_UNESCAPED_SLASHES);
                    if ($provider['protocol'] === 'ollama') {
                        $messages[] = array(
                            'role' => 'tool',
                            'tool_name' => $call['name'],
                            'content' => $encodedResult,
                        );
                    } else {
                        $messages[] = array(
                            'role' => 'tool',
                            'tool_call_id' => $call['id'],
                            'content' => $encodedResult,
                        );
                    }
                }
                continue;
            }

            $rawReply = $parsedTurn['content'];
            break;
        }

        $reply = $this->cleanLlmReply($rawReply);
        if ($reply === '') {
            throw new ImproperActionException(sprintf('AI provider (%s) returned an empty response.', $provider['label']));
        }

        return array(
            'reply' => $reply,
            'mode' => 'llm',
            'provider' => $provider['id'],
            'provider_label' => $provider['label'],
            'model' => $provider['model'],
            'references' => array_slice($references, 0, self::MAX_REFERENCES),
            'context_entity' => $activeEntity !== null ? $this->toReferenceCard($activeEntity) : null,
        );
    }

    /**
     * @param array{mode: 'builtin'|'llm', id: string, label: string, protocol: 'builtin'|'ollama'|'openai', url: string, api_key: string, model: string} $provider
     * @param list<array<string, mixed>> $messages
     * @param list<array<string, mixed>> $tools
     * @return array<string, mixed>
     * @throws GuzzleException
     * @throws JsonException
     */
    private function dispatchLlmRequest(array $provider, array $messages, array $tools): array
    {
        $headers = array(
            'Content-Type' => 'application/json',
            'Accept' => 'application/json',
        );
        if ($provider['api_key'] !== '') {
            $headers['Authorization'] = 'Bearer ' . $provider['api_key'];
        }

        $client = $this->httpClient ?? new Client(array('timeout' => 120.0, 'connect_timeout' => 10.0));

        if ($provider['protocol'] === 'ollama') {
            $endpoint = $this->normalizeOllamaBaseUrl($provider['url']) . '/api/chat';
            $payload = array(
                'model' => $provider['model'],
                'stream' => false,
                'messages' => $messages,
                'options' => array('temperature' => 0.3),
            );
            if ($tools !== array()) {
                $payload['tools'] = $tools;
            }
        } else {
            $endpoint = $this->normalizeOpenAiBaseUrl($provider['url']) . '/chat/completions';
            $payload = array(
                'model' => $provider['model'],
                'messages' => $messages,
                'temperature' => 0.3,
            );
            if ($tools !== array()) {
                $payload['tools'] = $tools;
                $payload['tool_choice'] = 'auto';
            }
        }

        $response = $client->post($endpoint, array(
            'headers' => $headers,
            'json' => $payload,
        ));
        $decoded = json_decode((string) $response->getBody(), true, 512, JSON_THROW_ON_ERROR);
        return is_array($decoded) ? $decoded : array();
    }

    /**
     * @param array<string, mixed> $decoded
     * @return array{content: string, assistant_message: array<string, mixed>, tool_calls: list<array{id: string, name: string, arguments: array<string, mixed>}>}
     */
    private function parseLlmTurnResponse(string $protocol, array $decoded): array
    {
        $msgObj = null;
        if ($protocol === 'ollama') {
            $msgObj = is_array($decoded['message'] ?? null) ? $decoded['message'] : null;
        } elseif (is_array($decoded['choices'] ?? null) && is_array($decoded['choices'][0] ?? null)) {
            $msgObj = is_array($decoded['choices'][0]['message'] ?? null) ? $decoded['choices'][0]['message'] : null;
        }

        if ($msgObj === null) {
            return array(
                'content' => '',
                'assistant_message' => array('role' => 'assistant', 'content' => ''),
                'tool_calls' => array(),
            );
        }

        $content = is_string($msgObj['content'] ?? null) ? $msgObj['content'] : '';
        $rawToolCalls = is_array($msgObj['tool_calls'] ?? null) ? $msgObj['tool_calls'] : array();
        $parsedCalls = array();
        $normalizedForHistory = array();

        foreach ($rawToolCalls as $idx => $rawCall) {
            if (!is_array($rawCall) || !is_array($rawCall['function'] ?? null)) {
                continue;
            }
            $fn = $rawCall['function'];
            $name = is_string($fn['name'] ?? null) ? trim($fn['name']) : '';
            if ($name === '') {
                continue;
            }
            $callId = is_string($rawCall['id'] ?? null) && trim($rawCall['id']) !== ''
                ? trim($rawCall['id'])
                : sprintf('call_%d', $idx + 1);
            $rawArgs = $fn['arguments'] ?? array();
            $args = array();
            if (is_array($rawArgs)) {
                $args = $rawArgs;
            } elseif (is_string($rawArgs) && trim($rawArgs) !== '') {
                try {
                    $decodedArgs = json_decode($rawArgs, true, 512, JSON_THROW_ON_ERROR);
                    if (is_array($decodedArgs)) {
                        $args = $decodedArgs;
                    }
                } catch (JsonException) {
                    $args = array();
                }
            }

            $parsedCalls[] = array(
                'id' => $callId,
                'name' => $name,
                'arguments' => $args,
            );

            if ($protocol === 'ollama') {
                $normalizedForHistory[] = array(
                    'id' => $callId,
                    'function' => array(
                        'name' => $name,
                        'arguments' => $args === array() ? (object) array() : $args,
                    ),
                );
            } else {
                $normalizedForHistory[] = array(
                    'id' => $callId,
                    'type' => 'function',
                    'function' => array(
                        'name' => $name,
                        'arguments' => is_string($rawArgs) ? $rawArgs : (string) json_encode($args === array() ? (object) array() : $args),
                    ),
                );
            }
        }

        $assistantMsg = array(
            'role' => 'assistant',
            'content' => $content,
        );
        if ($normalizedForHistory !== array()) {
            $assistantMsg['tool_calls'] = $normalizedForHistory;
        }

        return array(
            'content' => $content,
            'assistant_message' => $assistantMsg,
            'tool_calls' => $parsedCalls,
        );
    }

    /**
     * Read-only tool definitions exposed to LLMs (all execution is server-side permission-filtered).
     *
     * @return list<array<string, mixed>>
     */
    private function getLlmToolDefinitions(): array
    {
        return array(
            array(
                'type' => 'function',
                'function' => array(
                    'name' => 'search_entries',
                    'description' => 'Search readable experiments and/or resources in the current user\'s team. Supports filtering by status, category, folder, tag, date range, free-text query, and ownership (only_mine).',
                    'parameters' => array(
                        'type' => 'object',
                        'properties' => array(
                            'type' => array(
                                'type' => 'string',
                                'enum' => array('experiments', 'items', 'all'),
                                'description' => 'Entry type: "experiments", "items" (resources), or "all". Defaults to "all".',
                            ),
                            'query' => array(
                                'type' => 'string',
                                'description' => 'Optional keyword to match in title, body, custom ID, tags, status, category, folder, or owner.',
                            ),
                            'status' => array(
                                'type' => 'string',
                                'description' => 'Optional status filter (e.g. "Need to be redone", "Fail", "Running", "Success"). Partial case-insensitive match.',
                            ),
                            'category' => array(
                                'type' => 'string',
                                'description' => 'Optional category filter (partial case-insensitive match).',
                            ),
                            'folder' => array(
                                'type' => 'string',
                                'description' => 'Optional folder name or path filter.',
                            ),
                            'tag' => array(
                                'type' => 'string',
                                'description' => 'Optional tag filter.',
                            ),
                            'only_mine' => array(
                                'type' => 'boolean',
                                'description' => 'Set true to return only entries owned by the current user; false for all readable entries in the current team.',
                            ),
                            'date_from' => array(
                                'type' => 'string',
                                'description' => 'Optional start date filter (YYYY-MM-DD).',
                            ),
                            'date_to' => array(
                                'type' => 'string',
                                'description' => 'Optional end date filter (YYYY-MM-DD).',
                            ),
                            'limit' => array(
                                'type' => 'integer',
                                'description' => 'Maximum number of entries to return (1 to 20, default 10).',
                            ),
                        ),
                    ),
                ),
            ),
            array(
                'type' => 'function',
                'function' => array(
                    'name' => 'get_entry_details',
                    'description' => 'Get detailed readable content, metadata, and tags for a specific experiment or resource by ID.',
                    'parameters' => array(
                        'type' => 'object',
                        'required' => array('type', 'id'),
                        'properties' => array(
                            'type' => array(
                                'type' => 'string',
                                'enum' => array('experiments', 'items'),
                            ),
                            'id' => array(
                                'type' => 'integer',
                                'description' => 'Numeric ID of the experiment or resource.',
                            ),
                        ),
                    ),
                ),
            ),
            array(
                'type' => 'function',
                'function' => array(
                    'name' => 'get_entry_links',
                    'description' => 'Get incoming and outgoing readable linked entries for a specific experiment or resource.',
                    'parameters' => array(
                        'type' => 'object',
                        'required' => array('type', 'id'),
                        'properties' => array(
                            'type' => array(
                                'type' => 'string',
                                'enum' => array('experiments', 'items'),
                            ),
                            'id' => array(
                                'type' => 'integer',
                            ),
                        ),
                    ),
                ),
            ),
            array(
                'type' => 'function',
                'function' => array(
                    'name' => 'list_workspace_metadata',
                    'description' => 'List folders (with entry counts), experiment statuses/categories, and resource statuses/categories in the current team.',
                    'parameters' => array(
                        'type' => 'object',
                        'properties' => (object) array(),
                    ),
                ),
            ),
            array(
                'type' => 'function',
                'function' => array(
                    'name' => 'materials_formula_analysis',
                    'description' => 'Deterministically parse a chemical formula (supports decimal stoichiometry, nested parentheses/brackets, and hydrates like CuSO4·5H2O or LiNi0.8Mn0.1Co0.1O2) and return exact IUPAC molar mass (g/mol), elemental at.% and wt.%, and optional target batch mass/moles breakdown.',
                    'parameters' => array(
                        'type' => 'object',
                        'required' => array('formula'),
                        'properties' => array(
                            'formula' => array(
                                'type' => 'string',
                                'description' => 'Chemical formula, e.g. "LiNi0.8Mn0.1Co0.1O2", "BaTiO3", "CuSO4·5H2O", "Ca3(PO4)2".',
                            ),
                            'target_mass_g' => array(
                                'type' => 'number',
                                'description' => 'Optional target batch mass in grams to compute moles and per-element mass.',
                            ),
                            'target_moles' => array(
                                'type' => 'number',
                                'description' => 'Optional target moles to compute mass in grams and per-element mass.',
                            ),
                        ),
                    ),
                ),
            ),
            array(
                'type' => 'function',
                'function' => array(
                    'name' => 'materials_precursor_batch',
                    'description' => 'Calculate exact precursor masses (g, mg, mmol) needed to synthesize a target batch mass of a target compound, accounting for stoichiometry, precursor purity %, and optional excess %.',
                    'parameters' => array(
                        'type' => 'object',
                        'required' => array('target_formula', 'target_mass_g', 'precursors'),
                        'properties' => array(
                            'target_formula' => array(
                                'type' => 'string',
                                'description' => 'Target compound formula, e.g. "BaTiO3" or "LiNi0.8Mn0.1Co0.1O2".',
                            ),
                            'target_mass_g' => array(
                                'type' => 'number',
                                'description' => 'Desired batch mass of target product in grams.',
                            ),
                            'precursors' => array(
                                'type' => 'array',
                                'description' => 'List of precursors supplying elements of the target compound.',
                                'items' => array(
                                    'type' => 'object',
                                    'required' => array('formula', 'target_element'),
                                    'properties' => array(
                                        'formula' => array('type' => 'string', 'description' => 'Precursor chemical formula, e.g. "BaCO3".'),
                                        'target_element' => array('type' => 'string', 'description' => 'Element symbol supplied by this precursor, e.g. "Ba".'),
                                        'purity_percent' => array('type' => 'number', 'description' => 'Optional purity percentage (0-100, default 100).'),
                                        'excess_percent' => array('type' => 'number', 'description' => 'Optional molar excess percentage (e.g. 5 for 5% Li excess, default 0).'),
                                    ),
                                ),
                            ),
                        ),
                    ),
                ),
            ),
            array(
                'type' => 'function',
                'function' => array(
                    'name' => 'materials_xrd_calc',
                    'description' => 'Deterministic XRD Bragg\'s Law (2theta <-> d-spacing, Q) and optional Scherrer crystallite size calculator using standard X-ray anodes (CuKa, CuKa1, CoKa, MoKa, CrKa, FeKa, AgKa) or custom wavelength.',
                    'parameters' => array(
                        'type' => 'object',
                        'properties' => array(
                            'two_theta_deg' => array(
                                'type' => 'number',
                                'description' => 'Diffraction angle 2θ in degrees (0 < 2θ < 180). Provide either two_theta_deg or d_spacing_angstrom.',
                            ),
                            'd_spacing_angstrom' => array(
                                'type' => 'number',
                                'description' => 'Interplanar spacing d in Angstroms. Provide either two_theta_deg or d_spacing_angstrom.',
                            ),
                            'anode' => array(
                                'type' => 'string',
                                'description' => 'X-ray anode preset: CuKa (default), CuKa1, CuKa2, CoKa, CoKa1, MoKa, MoKa1, CrKa, FeKa, AgKa.',
                            ),
                            'wavelength_angstrom' => array(
                                'type' => 'number',
                                'description' => 'Optional custom X-ray wavelength in Angstroms (overrides anode preset).',
                            ),
                            'order' => array(
                                'type' => 'integer',
                                'description' => 'Diffraction order n (default 1).',
                            ),
                            'fwhm_deg' => array(
                                'type' => 'number',
                                'description' => 'Optional observed peak FWHM in degrees 2θ to compute Scherrer crystallite size.',
                            ),
                            'shape_factor_k' => array(
                                'type' => 'number',
                                'description' => 'Optional Scherrer shape factor K (default 0.9).',
                            ),
                            'instrumental_fwhm_deg' => array(
                                'type' => 'number',
                                'description' => 'Optional instrumental broadening FWHM in degrees 2θ (default 0).',
                            ),
                        ),
                    ),
                ),
            ),
            array(
                'type' => 'function',
                'function' => array(
                    'name' => 'materials_unit_convert',
                    'description' => 'Convert photon/spectroscopy energy & wavelength units using exact CODATA SI constants (eV, meV, keV, nm, um, angstrom, cm-1, THz, kJ/mol, K, J).',
                    'parameters' => array(
                        'type' => 'object',
                        'required' => array('value', 'from_unit'),
                        'properties' => array(
                            'value' => array(
                                'type' => 'number',
                                'description' => 'Positive numerical value to convert.',
                            ),
                            'from_unit' => array(
                                'type' => 'string',
                                'description' => 'Input unit: eV, meV, keV, nm, um, angstrom, cm-1, THz, kJ/mol, K, or J.',
                            ),
                        ),
                    ),
                ),
            ),
        );
    }

    /**
     * Execute a read-only, CanSqlBuilder-enforced tool call requested by the LLM.
     *
     * @param array<string, mixed> $args
     * @param array<string, bool> $seenUids
     * @param list<array<string, mixed>> $references
     * @return array<string, mixed>
     */
    private function executeLlmTool(string $name, array $args, array &$seenUids, array &$references): array
    {
        return match ($name) {
            'search_entries' => $this->toolSearchEntries($args, $seenUids, $references),
            'get_entry_details' => $this->toolGetEntryDetails($args, $seenUids, $references),
            'get_entry_links' => $this->toolGetEntryLinks($args, $seenUids, $references),
            'list_workspace_metadata' => $this->toolListWorkspaceMetadata(),
            'materials_formula_analysis' => $this->toolMaterialsFormulaAnalysis($args),
            'materials_precursor_batch' => $this->toolMaterialsPrecursorBatch($args),
            'materials_xrd_calc' => $this->toolMaterialsXrdCalc($args),
            'materials_unit_convert' => $this->toolMaterialsUnitConvert($args),
            default => array('error' => sprintf('Unknown tool "%s".', $name)),
        };
    }

    /**
     * @param array<string, mixed> $args
     * @return array<string, mixed>
     */
    private function toolMaterialsFormulaAnalysis(array $args): array
    {
        $formula = is_string($args['formula'] ?? null) ? trim($args['formula']) : '';
        $targetMassG = is_numeric($args['target_mass_g'] ?? null) ? (float) $args['target_mass_g'] : null;
        $targetMoles = is_numeric($args['target_moles'] ?? null) ? (float) $args['target_moles'] : null;

        try {
            return $this->materialsCalc->analyzeFormula($formula, $targetMassG, $targetMoles);
        } catch (ImproperActionException $e) {
            return array('error' => $e->getMessage());
        }
    }

    /**
     * @param array<string, mixed> $args
     * @return array<string, mixed>
     */
    private function toolMaterialsPrecursorBatch(array $args): array
    {
        $targetFormula = is_string($args['target_formula'] ?? null) ? trim($args['target_formula']) : '';
        $targetMassG = is_numeric($args['target_mass_g'] ?? null) ? (float) $args['target_mass_g'] : 0.0;
        $rawPrecursors = is_array($args['precursors'] ?? null) ? array_values($args['precursors']) : array();
        $precursors = array();
        foreach ($rawPrecursors as $item) {
            if (is_array($item)) {
                $precursors[] = $item;
            }
        }

        try {
            return $this->materialsCalc->calculatePrecursorBatch($targetFormula, $targetMassG, $precursors);
        } catch (ImproperActionException $e) {
            return array('error' => $e->getMessage());
        }
    }

    /**
     * @param array<string, mixed> $args
     * @return array<string, mixed>
     */
    private function toolMaterialsXrdCalc(array $args): array
    {
        $twoTheta = is_numeric($args['two_theta_deg'] ?? null) ? (float) $args['two_theta_deg'] : null;
        $dSpacing = is_numeric($args['d_spacing_angstrom'] ?? null) ? (float) $args['d_spacing_angstrom'] : null;
        $anode = is_string($args['anode'] ?? null) && trim($args['anode']) !== '' ? trim($args['anode']) : 'CuKa';
        $wavelength = is_numeric($args['wavelength_angstrom'] ?? null) ? (float) $args['wavelength_angstrom'] : null;
        $order = is_numeric($args['order'] ?? null) ? (int) $args['order'] : 1;
        $fwhm = is_numeric($args['fwhm_deg'] ?? null) ? (float) $args['fwhm_deg'] : null;
        $shapeK = is_numeric($args['shape_factor_k'] ?? null) ? (float) $args['shape_factor_k'] : 0.9;
        $instFwhm = is_numeric($args['instrumental_fwhm_deg'] ?? null) ? (float) $args['instrumental_fwhm_deg'] : 0.0;

        try {
            return $this->materialsCalc->calculateXrd(
                twoThetaDeg: $twoTheta,
                dSpacingAngstrom: $dSpacing,
                anode: $anode,
                wavelengthAngstrom: $wavelength,
                order: $order,
                fwhmDeg: $fwhm,
                shapeFactorK: $shapeK,
                instrumentalFwhmDeg: $instFwhm,
            );
        } catch (ImproperActionException $e) {
            return array('error' => $e->getMessage());
        }
    }

    /**
     * @param array<string, mixed> $args
     * @return array<string, mixed>
     */
    private function toolMaterialsUnitConvert(array $args): array
    {
        $value = is_numeric($args['value'] ?? null) ? (float) $args['value'] : 0.0;
        $fromUnit = is_string($args['from_unit'] ?? null) ? trim($args['from_unit']) : '';

        try {
            return $this->materialsCalc->convertSpectroscopyUnit($value, $fromUnit);
        } catch (ImproperActionException $e) {
            return array('error' => $e->getMessage());
        }
    }

    /**
     * @param array<string, mixed> $args
     * @param array<string, bool> $seenUids
     * @param list<array<string, mixed>> $references
     * @return array<string, mixed>
     */
    private function toolSearchEntries(array $args, array &$seenUids, array &$references): array
    {
        $rawType = is_string($args['type'] ?? null) ? strtolower(trim($args['type'])) : 'all';
        $types = match ($rawType) {
            'experiments', 'experiment' => array(EntityType::Experiments),
            'items', 'item', 'resources', 'resource' => array(EntityType::Items),
            default => array(EntityType::Experiments, EntityType::Items),
        };

        $query = is_string($args['query'] ?? null) ? trim($args['query']) : '';
        $status = is_string($args['status'] ?? null) ? trim($args['status']) : '';
        $category = is_string($args['category'] ?? null) ? trim($args['category']) : '';
        $folder = is_string($args['folder'] ?? null) ? trim($args['folder']) : '';
        $tag = is_string($args['tag'] ?? null) ? trim($args['tag']) : '';
        $onlyMine = is_bool($args['only_mine'] ?? null)
            ? $args['only_mine']
            : (is_string($args['only_mine'] ?? null) && strtolower($args['only_mine']) === 'true');
        $dateFrom = is_string($args['date_from'] ?? null) ? trim($args['date_from']) : null;
        $dateTo = is_string($args['date_to'] ?? null) ? trim($args['date_to']) : null;
        $limit = is_numeric($args['limit'] ?? null) ? max(1, min(20, (int) $args['limit'])) : 10;

        $entries = $this->searchReadableEntries(
            types: $types,
            query: $query,
            onlyMine: $onlyMine,
            limit: $limit,
            status: $status !== '' ? $status : null,
            category: $category !== '' ? $category : null,
            folder: $folder !== '' ? $folder : null,
            tag: $tag !== '' ? $tag : null,
            dateFrom: $dateFrom,
            dateTo: $dateTo,
        );

        foreach ($entries as $entry) {
            $uid = (string) $entry['uid'];
            if (!isset($seenUids[$uid])) {
                $seenUids[$uid] = true;
                $references[] = $this->toReferenceCard($entry);
            }
        }

        $result = array(
            'scope' => $onlyMine ? 'only_mine' : 'current_team_readable',
            'count' => count($entries),
            'entries' => array_map(
                static fn(array $e): array => array(
                    'uid' => $e['uid'],
                    'id' => $e['id'],
                    'type' => $e['type'],
                    'title' => $e['title'],
                    'date' => $e['date'],
                    'owner' => $e['owner'],
                    'is_mine' => $e['is_mine'],
                    'status' => $e['status_title'],
                    'category' => $e['category_title'],
                    'folder' => $e['folder_name'],
                    'tags' => $e['tags'],
                    'excerpt' => $e['excerpt'],
                ),
                $entries,
            ),
        );

        // If user asked for their own entries and got 0, let the model know how many readable team entries match
        if ($onlyMine && $entries === array()) {
            $teamMatches = $this->searchReadableEntries(
                types: $types,
                query: $query,
                onlyMine: false,
                limit: 20,
                status: $status !== '' ? $status : null,
                category: $category !== '' ? $category : null,
                folder: $folder !== '' ? $folder : null,
                tag: $tag !== '' ? $tag : null,
                dateFrom: $dateFrom,
                dateTo: $dateTo,
            );
            $result['team_readable_count'] = count($teamMatches);
        }

        return $result;
    }

    /**
     * @param array<string, mixed> $args
     * @param array<string, bool> $seenUids
     * @param list<array<string, mixed>> $references
     * @return array<string, mixed>
     */
    private function toolGetEntryDetails(array $args, array &$seenUids, array &$references): array
    {
        $rawType = is_string($args['type'] ?? null) ? strtolower(trim($args['type'])) : '';
        $id = is_numeric($args['id'] ?? null) ? (int) $args['id'] : 0;
        $entityType = match ($rawType) {
            'experiments', 'experiment' => EntityType::Experiments,
            'items', 'item', 'resources', 'resource' => EntityType::Items,
            default => null,
        };
        if ($entityType === null || $id <= 0) {
            return array('error' => 'Valid type ("experiments" or "items") and positive integer id are required.');
        }

        $rows = $this->fetchReadableEntriesByIds($entityType, array($id));
        if ($rows === array()) {
            return array('error' => 'Entry not found or not readable by the current user.');
        }

        $entry = $rows[0];
        $uid = (string) $entry['uid'];
        if (!isset($seenUids[$uid])) {
            $seenUids[$uid] = true;
            $references[] = $this->toReferenceCard($entry);
        }

        return array(
            'uid' => $entry['uid'],
            'id' => $entry['id'],
            'type' => $entry['type'],
            'title' => $entry['title'],
            'custom_id' => $entry['custom_id'],
            'date' => $entry['date'],
            'modified_at' => $entry['modified_at'],
            'owner' => $entry['owner'],
            'is_mine' => $entry['is_mine'],
            'status' => $entry['status_title'],
            'category' => $entry['category_title'],
            'folder' => $entry['folder_name'],
            'tags' => $entry['tags'],
            'content' => $entry['full_text'],
        );
    }

    /**
     * @param array<string, mixed> $args
     * @param array<string, bool> $seenUids
     * @param list<array<string, mixed>> $references
     * @return array<string, mixed>
     */
    private function toolGetEntryLinks(array $args, array &$seenUids, array &$references): array
    {
        $rawType = is_string($args['type'] ?? null) ? strtolower(trim($args['type'])) : '';
        $id = is_numeric($args['id'] ?? null) ? (int) $args['id'] : 0;
        $entityType = match ($rawType) {
            'experiments', 'experiment' => EntityType::Experiments,
            'items', 'item', 'resources', 'resource' => EntityType::Items,
            default => null,
        };
        if ($entityType === null || $id <= 0) {
            return array('error' => 'Valid type ("experiments" or "items") and positive integer id are required.');
        }

        // Verify the requested center entry itself is readable before listing its links
        if ($this->fetchReadableEntriesByIds($entityType, array($id)) === array()) {
            return array('error' => 'Entry not found or not readable by the current user.');
        }

        $links = $this->fetchEntityLinks($entityType, $id);
        foreach (array_merge($links['outgoing'], $links['incoming']) as $card) {
            $uid = (string) $card['uid'];
            if (!isset($seenUids[$uid])) {
                $seenUids[$uid] = true;
                $references[] = $card;
            }
        }

        return $links;
    }

    /**
     * @return array<string, mixed>
     */
    private function toolListWorkspaceMetadata(): array
    {
        $Folders = new Folders($this->requester);
        $expFolders = array_map(
            static fn(array $f): array => array(
                'path' => (string) ($f['full_path'] ?? $f['name']),
                'entry_count' => (int) ($f['entry_count'] ?? 0),
            ),
            array_slice($Folders->readAllForTeam(EntityType::Experiments), 0, 30),
        );
        $itemFolders = array_map(
            static fn(array $f): array => array(
                'path' => (string) ($f['full_path'] ?? $f['name']),
                'entry_count' => (int) ($f['entry_count'] ?? 0),
            ),
            array_slice($Folders->readAllForTeam(EntityType::Items), 0, 30),
        );

        return array(
            'team_id' => $this->requester->getTeam(),
            'experiments_statuses' => $this->fetchTeamStatuses(EntityType::Experiments),
            'experiments_categories' => $this->fetchTeamCategories(EntityType::Experiments),
            'items_statuses' => $this->fetchTeamStatuses(EntityType::Items),
            'items_categories' => $this->fetchTeamCategories(EntityType::Items),
            'experiments_folders' => $expFolders,
            'items_folders' => $itemFolders,
        );
    }

    /**
     * Enrich system lines with heuristic & structured retrieval when the model does not support tool calling.
     *
     * @param list<string> $baseSystemLines
     * @param array<string, bool> $seenUids
     * @param list<array<string, mixed>> $references
     * @return list<string>
     */
    private function appendFallbackRetrievalToSystemLines(
        array $baseSystemLines,
        string $message,
        array &$seenUids,
        array &$references,
    ): array {
        $lines = $baseSystemLines;
        $retrieved = $this->retrieveRelevantEntriesForLlm($message, $seenUids);
        if ($retrieved['entries'] !== array()) {
            $blockLines = array($retrieved['heading'] . ':');
            foreach ($retrieved['entries'] as $entry) {
                $blockLines[] = $this->formatEntityForPrompt('Entry', $entry, false);
                if ($retrieved['attach_references']) {
                    $uid = (string) $entry['uid'];
                    if (!isset($seenUids[$uid])) {
                        $seenUids[$uid] = true;
                        $references[] = $this->toReferenceCard($entry);
                    }
                }
            }
            $lines[] = implode("\n---\n", $blockLines);
        }

        if (preg_match('/\b(folders?|director(?:y|ies)|tree|organiz(?:e|ation))\b/i', $message) === 1) {
            $folderContext = $this->formatFoldersForPrompt();
            if ($folderContext !== '') {
                $lines[] = $folderContext;
            }
        }

        return $lines;
    }

    /**
     * Retrieve permission-filtered notebook entries to ground non-tool LLM answers.
     *
     * @param array<string, bool> $excludeUids
     * @return array{heading: string, entries: list<array<string, mixed>>, attach_references: bool}
     */
    private function retrieveRelevantEntriesForLlm(string $message, array $excludeUids): array
    {
        $types = $this->detectEntityTypesInMessage($message);
        $onlyMine = $this->detectOnlyMineIntent($message);
        $matchedStatus = $this->matchStatusInMessage($message, $types);

        if ($matchedStatus !== null) {
            $hits = $this->searchReadableEntries($types, '', $onlyMine, 10, status: $matchedStatus);
            if ($hits === array() && $onlyMine) {
                $hits = $this->searchReadableEntries($types, '', false, 10, status: $matchedStatus);
                return array(
                    'heading' => sprintf('The current user owns 0 entries with status "%s"; readable team entries with status "%s"', $matchedStatus, $matchedStatus),
                    'entries' => $hits,
                    'attach_references' => true,
                );
            }
            return array(
                'heading' => sprintf('Readable entries matching status "%s"%s', $matchedStatus, $onlyMine ? ' (owned by current user)' : ''),
                'entries' => $hits,
                'attach_references' => true,
            );
        }

        $keywords = $this->extractRetrievalKeywords($message);
        $matched = array();
        $matchedUids = $excludeUids;

        foreach (array_slice($keywords, 0, 3) as $keyword) {
            $hits = $this->searchReadableEntries($types, $keyword, $onlyMine, 4);
            foreach ($hits as $hit) {
                $uid = (string) $hit['uid'];
                if (isset($matchedUids[$uid])) {
                    continue;
                }
                $matchedUids[$uid] = true;
                $matched[] = $hit;
                if (count($matched) >= 5) {
                    break 2;
                }
            }
        }

        if ($matched !== array()) {
            return array(
                'heading' => 'Relevant readable lab notebook entries matching the question',
                'entries' => $matched,
                'attach_references' => true,
            );
        }

        $asksForRecent = preg_match('/\b(recent|latest|newest|overview|my experiments?|my resources?|my entries|what do i have|all experiments?|all resources?)\b/i', $message) === 1;
        if ($asksForRecent || $excludeUids === array()) {
            $recent = $this->searchReadableEntries($types, '', $onlyMine, 5);
            if ($recent === array() && $onlyMine) {
                $recent = $this->searchReadableEntries($types, '', false, 5);
            }
            $filtered = array();
            foreach ($recent as $entry) {
                if (!isset($excludeUids[(string) $entry['uid']])) {
                    $filtered[] = $entry;
                }
            }
            return array(
                'heading' => 'Recent readable lab notebook entries in the current team',
                'entries' => $filtered,
                'attach_references' => $asksForRecent,
            );
        }

        return array(
            'heading' => '',
            'entries' => array(),
            'attach_references' => false,
        );
    }

    /**
     * @return list<string>
     */
    private function fetchTeamStatuses(EntityType $entityType): array
    {
        $sql = sprintf('SELECT title FROM %s WHERE team = :team ORDER BY title ASC', $entityType->toStatusTable());
        $req = $this->Db->prepare($sql);
        $req->bindValue(':team', $this->requester->getTeam(), PDO::PARAM_INT);
        $this->Db->execute($req);

        $titles = array();
        foreach ($req->fetchAll() as $row) {
            $title = trim((string) ($row['title'] ?? ''));
            if ($title !== '') {
                $titles[] = $title;
            }
        }
        return $titles;
    }

    /**
     * @return list<string>
     */
    private function fetchTeamCategories(EntityType $entityType): array
    {
        $sql = sprintf('SELECT title FROM %s WHERE team = :team ORDER BY title ASC', $entityType->toCategoryTable());
        $req = $this->Db->prepare($sql);
        $req->bindValue(':team', $this->requester->getTeam(), PDO::PARAM_INT);
        $this->Db->execute($req);

        $titles = array();
        foreach ($req->fetchAll() as $row) {
            $title = trim((string) ($row['title'] ?? ''));
            if ($title !== '') {
                $titles[] = $title;
            }
        }
        return $titles;
    }

    /**
     * @return list<EntityType>
     */
    private function detectEntityTypesInMessage(string $message): array
    {
        $lower = strtolower($message);
        $hasExp = preg_match('/\bexperiments?\b/', $lower) === 1;
        $hasItem = preg_match('/\b(resources?|items?)\b/', $lower) === 1;
        if ($hasExp && !$hasItem) {
            return array(EntityType::Experiments);
        }
        if ($hasItem && !$hasExp) {
            return array(EntityType::Items);
        }
        return array(EntityType::Experiments, EntityType::Items);
    }

    private function detectOnlyMineIntent(string $message): bool
    {
        $lower = strtolower($message);
        if (preg_match('/\b(team|group|colleagues?|everyone|others?|all\s+team)\b/', $lower) === 1) {
            return false;
        }
        return preg_match('/\b(i|my|mine|me)\b/', $lower) === 1;
    }

    /**
     * Match natural-language status references (e.g. "need to redo", "failed", "running") against the team's real statuses.
     *
     * @param list<EntityType> $types
     */
    private function matchStatusInMessage(string $message, array $types): ?string
    {
        $lower = strtolower(trim($message));
        $statuses = array();
        foreach ($types as $type) {
            $statuses = array_merge($statuses, $this->fetchTeamStatuses($type));
        }
        $statuses = array_values(array_unique($statuses));
        if ($statuses === array()) {
            return null;
        }

        // 1. Exact/substring match of a team status title
        foreach ($statuses as $status) {
            $statusLower = strtolower($status);
            if ($statusLower !== '' && str_contains($lower, $statusLower)) {
                return $status;
            }
        }

        // 2. Common natural-language synonyms mapped to the team's actual status titles
        $synonymRules = array(
            array('/\b(redo|redone|re-do|repeat|re-run|rerun)\b/', array('redo')),
            array('/\b(fail|failed|failing|failure|failures)\b/', array('fail')),
            array('/\b(running|in progress|ongoing)\b/', array('run', 'progress')),
            array('/\b(success|succeeded|successful|passed)\b/', array('success', 'pass')),
        );

        foreach ($synonymRules as [$pattern, $needles]) {
            if (preg_match($pattern, $lower) !== 1) {
                continue;
            }
            foreach ($statuses as $status) {
                $statusLower = strtolower($status);
                foreach ($needles as $needle) {
                    if (str_contains($statusLower, $needle)) {
                        return $status;
                    }
                }
            }
        }

        return null;
    }

    private function normalizeStatusFilter(string $rawStatus, EntityType $entityType): string
    {
        $trimmed = trim($rawStatus);
        if ($trimmed === '') {
            return '';
        }
        $matched = $this->matchStatusInMessage($trimmed, array($entityType));
        return $matched ?? $trimmed;
    }

    /**
     * @return list<string>
     */
    private function extractRetrievalKeywords(string $message): array
    {
        $tokens = preg_split('/[^\p{L}\p{N}_-]+/u', strtolower($message));
        if (!is_array($tokens)) {
            return array();
        }
        $keywords = array();
        foreach ($tokens as $token) {
            $token = trim($token, '-_');
            if (mb_strlen($token) < 3) {
                continue;
            }
            if (in_array($token, self::RETRIEVAL_STOP_WORDS, true)) {
                continue;
            }
            $keywords[] = $token;
        }
        $keywords = array_values(array_unique($keywords));
        usort($keywords, static fn(string $a, string $b): int => mb_strlen($b) <=> mb_strlen($a));
        return $keywords;
    }

    private function formatFoldersForPrompt(): string
    {
        $Folders = new Folders($this->requester);
        $expFolders = $Folders->readAllForTeam(EntityType::Experiments);
        $itemFolders = $Folders->readAllForTeam(EntityType::Items);
        if ($expFolders === array() && $itemFolders === array()) {
            return 'Team folders: none created yet.';
        }
        $lines = array('Team folders:');
        foreach (array_slice($expFolders, 0, 15) as $f) {
            $lines[] = sprintf('- [Experiments] %s (%d entries)', (string) ($f['full_path'] ?? $f['name']), (int) ($f['entry_count'] ?? 0));
        }
        foreach (array_slice($itemFolders, 0, 15) as $f) {
            $lines[] = sprintf('- [Resources] %s (%d entries)', (string) ($f['full_path'] ?? $f['name']), (int) ($f['entry_count'] ?? 0));
        }
        return implode("\n", $lines);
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
                    '- **Materials calculations (offline)** — `molar mass of LiNi0.8Mn0.1Co0.1O2`, `bragg 2theta 28.44 fwhm 0.25`, `convert 532 nm`',
                    '',
                    'To switch to an LLM, click the **Provider Settings** icon in the chat header to pick a built-in Ollama node (**one-north**, **two-north**, **three-north**) or enter your own **Custom provider** (OpenAI-compatible or Ollama).',
                    '',
                    'Admins can also set a server-wide default via environment variables:',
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

        // 1b. Deterministic offline materials science calculators
        $materialsResponse = $this->tryBuiltinMaterialsCalculation($message, $activeEntity);
        if ($materialsResponse !== null) {
            return $materialsResponse;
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

        // 5. Status-based queries (e.g. "which experiments do I need to redo?", "failed experiments")
        $detectedTypes = $this->detectEntityTypesInMessage($message);
        $matchedStatus = $this->matchStatusInMessage($message, $detectedTypes);
        if ($matchedStatus !== null) {
            return $this->respondWithStatusEntries($detectedTypes, $matchedStatus, $this->detectOnlyMineIntent($message), $activeEntity);
        }

        // 6. Recent entries
        if (preg_match('/\b(recent|latest|newest|list|my entries|my experiments|my resources|show experiments|show resources)\b/', $lower) === 1) {
            $onlyMine = $this->detectOnlyMineIntent($message);
            return $this->respondWithRecentEntries($detectedTypes, $onlyMine, $activeEntity);
        }

        // 7. Search readable entries (explicit or implicit keyword search)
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
     * Handle deterministic materials science calculations directly in offline Built-in mode.
     *
     * @param array<string, mixed>|null $activeEntity
     * @return array<string, mixed>|null
     */
    private function tryBuiltinMaterialsCalculation(string $message, ?array $activeEntity): ?array
    {
        $trimmed = trim($message);

        // 1. XRD Bragg / Scherrer (e.g. "bragg 2theta 28.44 fwhm 0.25", "xrd d 3.135 CoKa")
        if (preg_match('/\b(bragg|scherrer|xrd|2theta|2θ|d-?spacing)\b/i', $trimmed) === 1) {
            $twoTheta = null;
            $dSpacing = null;
            $fwhm = null;
            $anode = 'CuKa';

            if (preg_match('/(?:2\s*theta|2θ)\s*(?:=|of|at)?\s*(\d+(?:\.\d+)?)/i', $trimmed, $m) === 1) {
                $twoTheta = (float) $m[1];
            } elseif (preg_match('/(?:d-?spacing|\bd\b)\s*(?:=|of|at)?\s*(\d+(?:\.\d+)?)/i', $trimmed, $m) === 1) {
                $dSpacing = (float) $m[1];
            }
            if (preg_match('/fwhm\s*(?:=|of)?\s*(\d+(?:\.\d+)?)/i', $trimmed, $m) === 1) {
                $fwhm = (float) $m[1];
            }
            if (preg_match('/\b(CuKa1|CuKa2|CuKa|CoKa1|CoKa|MoKa1|MoKa|CrKa|FeKa|AgKa)\b/i', $trimmed, $m) === 1) {
                $anode = $m[1];
            }

            if ($twoTheta !== null || $dSpacing !== null) {
                try {
                    $res = $this->materialsCalc->calculateXrd(
                        twoThetaDeg: $twoTheta,
                        dSpacingAngstrom: $dSpacing,
                        anode: $anode,
                        fwhmDeg: $fwhm,
                    );
                    $lines = array(
                        sprintf('**XRD Calculation (%s, λ = %.5f Å, n = %d)**', (string) $res['source'], (float) $res['wavelength_angstrom'], (int) $res['order_n']),
                        sprintf('- **2θ**: %.4f° (θ = %.4f°)', (float) $res['two_theta_deg'], (float) $res['theta_deg']),
                        sprintf('- **d-spacing**: %.5f Å (%.5f nm)', (float) $res['d_spacing_angstrom'], (float) $res['d_spacing_nm']),
                        sprintf('- **Q**: %.5f Å⁻¹', (float) $res['q_inv_angstrom']),
                    );
                    if (is_array($res['scherrer'] ?? null)) {
                        $s = $res['scherrer'];
                        $lines[] = sprintf(
                            '- **Scherrer crystallite size** (K = %.2f, FWHM = %.4f°): **%.2f nm** (%.1f Å)',
                            (float) $s['shape_factor_k'],
                            (float) $s['corrected_fwhm_deg'],
                            (float) $s['crystallite_size_nm'],
                            (float) $s['crystallite_size_angstrom'],
                        );
                    }
                    return $this->buildBuiltinResponse(implode("\n", $lines), array(), $activeEntity);
                } catch (ImproperActionException $e) {
                    return $this->buildBuiltinResponse('XRD calculation error: ' . $e->getMessage(), array(), $activeEntity);
                }
            }
        }

        // 2. Spectroscopy / energy unit conversion (e.g. "convert 532 nm", "1.5 eV to nm", "1500 cm-1")
        if (preg_match('/(?:convert\s+)?(\d+(?:\.\d+)?)\s*(eV|meV|keV|nm|um|µm|μm|cm-1|cm\^-1|THz|kJ\/mol)\b/i', $trimmed, $m) === 1) {
            try {
                $res = $this->materialsCalc->convertSpectroscopyUnit((float) $m[1], $m[2]);
                $c = $res['conversions'];
                $lines = array(
                    sprintf('**Unit Conversion: %s %s**', $m[1], $m[2]),
                    sprintf('- **Energy**: %.5f eV (%.2f meV · %.3f kJ/mol)', (float) $c['eV'], (float) $c['meV'], (float) $c['kJ/mol']),
                    sprintf('- **Wavelength**: %.3f nm (%.5f µm · %.3f Å)', (float) $c['nm'], (float) $c['um'], (float) $c['angstrom']),
                    sprintf('- **Wavenumber / Frequency**: %.2f cm⁻¹ · %.4f THz', (float) $c['cm-1'], (float) $c['THz']),
                    sprintf('- **Thermal equivalent (E/kB)**: %.1f K', (float) $c['K']),
                );
                return $this->buildBuiltinResponse(implode("\n", $lines), array(), $activeEntity);
            } catch (ImproperActionException $e) {
                return $this->buildBuiltinResponse('Unit conversion error: ' . $e->getMessage(), array(), $activeEntity);
            }
        }

        // 3. Chemical formula molar mass & composition (e.g. "molar mass of BaTiO3", "formula LiNi0.8Mn0.1Co0.1O2 5g")
        if (preg_match('/(?:molar\s+mass|molecular\s+weight|formula|composition|stoichiometry|wt%|at%)\s*(?:of|for|:)?\s*([A-Z][A-Za-z0-9\(\)\[\]\.·•\*]+)(?:\s+(\d+(?:\.\d+)?)\s*g\b)?/i', $trimmed, $m) === 1) {
            $formula = $m[1];
            $massG = isset($m[2]) ? (float) $m[2] : null;
            try {
                $res = $this->materialsCalc->analyzeFormula($formula, targetMassG: $massG);
                $lines = array(
                    sprintf('**%s** — Molar mass: **%.4f g/mol** (%.4g atoms/f.u.)', (string) $res['formula'], (float) $res['molar_mass_g_mol'], (float) $res['total_atoms_per_fu']),
                );
                if (is_array($res['batch'] ?? null)) {
                    $b = $res['batch'];
                    $lines[] = sprintf('- Batch: **%.4f g** = **%.4f mmol** (%.6f mol)', (float) $b['mass_g'], (float) $b['mmol'], (float) $b['moles']);
                }
                foreach ($res['elements'] as $el) {
                    $row = sprintf(
                        '- **%s** (%s): %.4g · **%.2f wt%%** · %.2f at%%',
                        (string) $el['symbol'],
                        (string) $el['name'],
                        (float) $el['stoichiometry'],
                        (float) $el['weight_percent'],
                        (float) $el['atomic_percent'],
                    );
                    if (isset($el['element_mass_g'])) {
                        $row .= sprintf(' · %.4f g', (float) $el['element_mass_g']);
                    }
                    $lines[] = $row;
                }
                return $this->buildBuiltinResponse(implode("\n", $lines), array(), $activeEntity);
            } catch (ImproperActionException $e) {
                return $this->buildBuiltinResponse('Formula error: ' . $e->getMessage(), array(), $activeEntity);
            }
        }

        return null;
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
    private function respondWithStatusEntries(array $types, string $statusTitle, bool $onlyMine, ?array $activeEntity): array
    {
        $entries = $this->searchReadableEntries($types, '', $onlyMine, 10, status: $statusTitle);
        $fellBackToTeam = false;

        if ($entries === array() && $onlyMine) {
            $teamEntries = $this->searchReadableEntries($types, '', false, 10, status: $statusTitle);
            if ($teamEntries !== array()) {
                $entries = $teamEntries;
                $fellBackToTeam = true;
            }
        }

        if ($entries === array()) {
            return $this->buildBuiltinResponse(
                sprintf('No readable entries with status **%s** were found in your current team.', $statusTitle),
                array(),
                $activeEntity,
            );
        }

        $header = $fellBackToTeam
            ? sprintf(
                'You have no entries of your own with status **%s**, but there %s **%d** readable team %s with that status:',
                $statusTitle,
                count($entries) === 1 ? 'is' : 'are',
                count($entries),
                count($entries) === 1 ? 'entry' : 'entries',
            )
            : sprintf(
                '%s with status **%s** (%d):',
                $onlyMine ? '**Your entries**' : '**Readable team entries**',
                $statusTitle,
                count($entries),
            );

        $lines = array($header);
        $refs = array();
        foreach ($entries as $entry) {
            $typeLabel = $entry['type'] === 'items' ? 'Resource' : 'Experiment';
            $ownerSuffix = !empty($entry['owner']) ? ' · ' . (string) $entry['owner'] : '';
            $lines[] = sprintf(
                '- **%s** (%s #%d · %s%s)',
                (string) $entry['title'],
                $typeLabel,
                (int) $entry['id'],
                (string) ($entry['date'] ?? ''),
                $ownerSuffix,
            );
            $refs[] = $this->toReferenceCard($entry);
        }

        return $this->buildBuiltinResponse(implode("\n", $lines), $refs, $activeEntity);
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
            'provider' => 'builtin',
            'provider_label' => 'Built-in',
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
     * Permission-filtered, team-scoped search across readable experiments and/or resources.
     *
     * @param list<EntityType> $types
     * @return list<array<string, mixed>>
     */
    private function searchReadableEntries(
        array $types,
        string $query = '',
        bool $onlyMine = false,
        int $limit = 10,
        ?string $status = null,
        ?string $category = null,
        ?string $folder = null,
        ?string $tag = null,
        ?string $dateFrom = null,
        ?string $dateTo = null,
        bool $includeArchived = false,
    ): array {
        $combined = array();
        $perTypeLimit = max(1, min(25, $limit));

        foreach ($types as $entityType) {
            $canFilter = new CanSqlBuilder($this->requester, AccessType::Read, 'entity')->getCanFilter();
            $where = array('entity.team = :team_id');
            $params = array(
                ':team_id' => array($this->requester->getTeam(), PDO::PARAM_INT),
                ':userid' => array($this->requester->getUserid(), PDO::PARAM_INT),
            );

            if ($includeArchived) {
                $where[] = 'entity.state IN (:state_normal, :state_archived)';
                $params[':state_normal'] = array(State::Normal->value, PDO::PARAM_INT);
                $params[':state_archived'] = array(State::Archived->value, PDO::PARAM_INT);
            } else {
                $where[] = 'entity.state = :state';
                $params[':state'] = array(State::Normal->value, PDO::PARAM_INT);
            }

            if ($onlyMine) {
                $where[] = 'entity.userid = :mine_userid';
                $params[':mine_userid'] = array($this->requester->getUserid(), PDO::PARAM_INT);
            }

            if ($status !== null && trim($status) !== '') {
                $normalizedStatus = $this->normalizeStatusFilter($status, $entityType);
                $where[] = 'LOWER(st.title) LIKE LOWER(:f_status)';
                $params[':f_status'] = array('%' . $normalizedStatus . '%', PDO::PARAM_STR);
            }

            if ($category !== null && trim($category) !== '') {
                $where[] = 'LOWER(cat.title) LIKE LOWER(:f_category)';
                $params[':f_category'] = array('%' . trim($category) . '%', PDO::PARAM_STR);
            }

            if ($folder !== null && trim($folder) !== '') {
                $folderClean = trim($folder);
                if (str_contains($folderClean, '/')) {
                    $Folders = new Folders($this->requester);
                    $folderIds = array();
                    foreach ($Folders->readAllForTeam($entityType) as $fRow) {
                        $fullPath = strtolower((string) ($fRow['full_path'] ?? $fRow['name'] ?? ''));
                        if (str_contains($fullPath, strtolower($folderClean))) {
                            $folderIds[] = (int) $fRow['id'];
                        }
                    }
                    if ($folderIds === array()) {
                        continue;
                    }
                    $where[] = sprintf('entity.folder_id IN (%s)', implode(', ', $folderIds));
                } else {
                    $where[] = 'LOWER(f.name) LIKE LOWER(:f_folder)';
                    $params[':f_folder'] = array('%' . $folderClean . '%', PDO::PARAM_STR);
                }
            }

            if ($tag !== null && trim($tag) !== '') {
                $where[] = 'EXISTS (SELECT 1 FROM tags2entity AS t2e_f INNER JOIN tags AS tg_f ON tg_f.id = t2e_f.tag_id WHERE t2e_f.item_type = :f_tag_type AND t2e_f.item_id = entity.id AND LOWER(tg_f.tag) LIKE LOWER(:f_tag))';
                $params[':f_tag_type'] = array($entityType->value, PDO::PARAM_STR);
                $params[':f_tag'] = array('%' . trim($tag) . '%', PDO::PARAM_STR);
            }

            if ($dateFrom !== null && preg_match('/^\d{4}-\d{2}-\d{2}$/', $dateFrom) === 1) {
                $where[] = 'entity.date >= :date_from';
                $params[':date_from'] = array($dateFrom, PDO::PARAM_STR);
            }

            if ($dateTo !== null && preg_match('/^\d{4}-\d{2}-\d{2}$/', $dateTo) === 1) {
                $where[] = 'entity.date <= :date_to';
                $params[':date_to'] = array($dateTo, PDO::PARAM_STR);
            }

            if ($query !== '') {
                $where[] = '(entity.title LIKE :q_title OR entity.body LIKE :q_body OR CAST(entity.custom_id AS CHAR) LIKE :q_cid OR st.title LIKE :q_status OR cat.title LIKE :q_cat OR f.name LIKE :q_folder OR CONCAT(u.firstname, \' \', u.lastname) LIKE :q_owner OR EXISTS (SELECT 1 FROM tags2entity AS t2e INNER JOIN tags AS tg ON tg.id = t2e.tag_id WHERE t2e.item_type = :q_tag_type AND t2e.item_id = entity.id AND tg.tag LIKE :q_tag))';
                $like = '%' . $query . '%';
                $params[':q_title'] = array($like, PDO::PARAM_STR);
                $params[':q_body'] = array($like, PDO::PARAM_STR);
                $params[':q_cid'] = array($like, PDO::PARAM_STR);
                $params[':q_status'] = array($like, PDO::PARAM_STR);
                $params[':q_cat'] = array($like, PDO::PARAM_STR);
                $params[':q_folder'] = array($like, PDO::PARAM_STR);
                $params[':q_owner'] = array($like, PDO::PARAM_STR);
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
                entity.userid,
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
        $currentUserId = $this->requester->getUserid();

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
                'is_mine' => (int) ($row['userid'] ?? 0) === $currentUserId,
                'tags' => $tagsById[$id] ?? array(),
                'excerpt' => $this->toPlainExcerpt((string) ($row['body'] ?? ''), self::MAX_EXCERPT_LENGTH),
                'full_text' => $this->toPlainExcerpt((string) ($row['body'] ?? ''), self::MAX_LLM_ACTIVE_EXCERPT_LENGTH),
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

    private function toPlainExcerpt(string $rawBody, int $maxLength = self::MAX_EXCERPT_LENGTH): string
    {
        if (trim($rawBody) === '') {
            return '';
        }
        $plain = html_entity_decode(strip_tags($rawBody), ENT_QUOTES | ENT_HTML5, 'UTF-8');
        $plain = trim((string) preg_replace('/\s+/u', ' ', $plain));
        if (mb_strlen($plain) > $maxLength) {
            return rtrim(mb_substr($plain, 0, $maxLength - 1)) . '…';
        }
        return $plain;
    }

    /**
     * @param array<string, mixed> $entry
     */
    private function formatEntityForPrompt(string $label, array $entry, bool $useFullText = false): string
    {
        $parts = array(
            sprintf('%s: %s (%s #%d)', $label, (string) $entry['title'], (string) $entry['type'], (int) $entry['id']),
        );
        if (!empty($entry['date'])) {
            $parts[] = 'Date: ' . (string) $entry['date'];
        }
        if (!empty($entry['owner'])) {
            $parts[] = 'Owner: ' . (string) $entry['owner'];
        }
        if (!empty($entry['category_title'])) {
            $parts[] = 'Category: ' . (string) $entry['category_title'];
        }
        if (!empty($entry['status_title'])) {
            $parts[] = 'Status: ' . (string) $entry['status_title'];
        }
        if (!empty($entry['folder_name'])) {
            $parts[] = 'Folder: ' . (string) $entry['folder_name'];
        }
        if (!empty($entry['tags']) && is_array($entry['tags'])) {
            $parts[] = 'Tags: ' . implode(', ', array_map(static fn(mixed $t): string => (string) $t, $entry['tags']));
        }
        $bodyText = $useFullText
            ? (string) ($entry['full_text'] ?? $entry['excerpt'] ?? '')
            : (string) ($entry['excerpt'] ?? '');
        if ($bodyText !== '') {
            $parts[] = 'Content: ' . $bodyText;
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
