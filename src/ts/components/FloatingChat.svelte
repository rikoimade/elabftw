<script lang='ts'>
  /**
   * @author Nicolas CARPi <nico-git@deltablot.email>
   * @copyright 2026 Nicolas CARPi
   * @see https://www.elabftw.net Official website
   * @license AGPL-3.0
   * @package elabftw
   */
  import { onMount, tick } from 'svelte';
  import type { MathJaxObject } from '@mathjax/src/js/components/startup.js';
  import { ApiC } from '../api';
  import { core } from '../core';
  import i18next from '../i18n';
  import { Model } from '../interfaces';
  import { notify } from '../notify';

  declare const MathJax: MathJaxObject | undefined;

  interface ChatReference {
    uid: string;
    id: number;
    type: 'experiments' | 'items';
    title: string;
    url: string;
    status_title: string | null;
    category_title: string | null;
  }

  interface ChatMessage {
    id: string;
    role: 'user' | 'assistant';
    content: string;
    timestamp: string;
    references?: ChatReference[];
    providerLabel?: string;
    model?: string;
    isError?: boolean;
  }

  interface ChatProviderDescriptor {
    id: string;
    label: string;
    protocol: 'ollama' | 'openai' | 'builtin';
    url: string;
    host: string;
    reachable: boolean;
    models: string[];
    default_model: string;
  }

  interface ChatStatusResponse {
    mode: 'builtin' | 'llm';
    provider_configured: boolean;
    default_provider?: string;
    default_model?: string;
    model: string;
    providers?: ChatProviderDescriptor[];
    user_name: string;
    team_id: number;
  }

  interface ChatApiResponse {
    reply: string;
    mode: 'builtin' | 'llm';
    provider?: string;
    provider_label?: string;
    model: string;
    references?: ChatReference[];
    context_entity?: ChatReference | null;
  }

  interface ChatModelsResponse {
    reachable: boolean;
    provider: string;
    protocol: 'ollama' | 'openai';
    models: string[];
    default_model: string;
  }

  interface StoredProviderPrefs {
    providerId: string;
    presetModels: Record<string, string>;
    customProtocol: 'openai' | 'ollama';
    customUrl: string;
    customApiKey: string;
    customModel: string;
  }

  interface PageContext {
    page: string;
    entityType: 'experiments' | 'items' | null;
    entityId: number | null;
    label: string;
    selectedUids: string[];
  }

  type InlineSegment =
    | { kind: 'text'; text: string }
    | { kind: 'code'; text: string }
    | { kind: 'math'; text: string }
    | { kind: 'bold'; children: InlineSegment[] }
    | { kind: 'italic'; children: InlineSegment[] }
    | { kind: 'strike'; children: InlineSegment[] }
    | { kind: 'link'; text: string; href: string };

  type TableAlign = 'left' | 'center' | 'right';

  type RichBlock =
    | { kind: 'code'; text: string }
    | { kind: 'math'; text: string }
    | { kind: 'heading'; segments: InlineSegment[] }
    | { kind: 'hr' }
    | { kind: 'quote'; lines: InlineSegment[][] }
    | { kind: 'table'; headers: InlineSegment[][]; aligns: TableAlign[]; rows: InlineSegment[][][] }
    | { kind: 'list'; items: InlineSegment[][] }
    | { kind: 'olist'; items: InlineSegment[][] }
    | { kind: 'paragraph'; segments: InlineSegment[] };

  const MAX_STORED_MESSAGES = 50;
  const UI_PREFS_KEY = 'elab_floating_chat_ui_v1';

  const isEnabled = core.isAuth && !core.isAnon;
  const storageKey = `elab_floating_chat_v1_u${core.currentUserid}_t${core.currentTeam}`;
  const providerStorageKey = `elab_floating_chat_provider_v1_u${core.currentUserid}_t${core.currentTeam}`;

  let isOpen = $state(false);
  let isExpanded = $state(false);
  let isSending = $state(false);
  let hasUnread = $state(false);
  let statusLoaded = $state(false);
  let showSettings = $state(false);
  let isFetchingModels = $state(false);
  let providerFeedback = $state<{ kind: 'ok' | 'error'; text: string } | null>(null);
  let showApiKey = $state(false);

  let providers = $state<ChatProviderDescriptor[]>([
    {
      id: 'one-north',
      label: 'one-north',
      protocol: 'ollama',
      url: 'http://172.20.69.81:11434',
      host: '172.20.69.81',
      reachable: false,
      models: [],
      default_model: '',
    },
    {
      id: 'two-north',
      label: 'two-north',
      protocol: 'ollama',
      url: 'http://172.20.69.69:11434',
      host: '172.20.69.69',
      reachable: false,
      models: [],
      default_model: '',
    },
    {
      id: 'three-north',
      label: 'three-north',
      protocol: 'ollama',
      url: 'http://172.20.68.250:11434',
      host: '172.20.68.250',
      reachable: false,
      models: [],
      default_model: '',
    },
    {
      id: 'builtin',
      label: 'Built-in (Offline)',
      protocol: 'builtin',
      url: '',
      host: '',
      reachable: true,
      models: ['elabftw-builtin'],
      default_model: 'elabftw-builtin',
    },
  ]);

  let hasStoredProviderPref = false;
  let selectedProviderId = $state('builtin');
  let presetModels = $state<Record<string, string>>({});
  let customProtocol = $state<'openai' | 'ollama'>('openai');
  let customUrl = $state('');
  let customApiKey = $state('');
  let customModel = $state('');
  let customFetchedModels = $state<string[]>([]);

  let inputText = $state('');
  let messages = $state<ChatMessage[]>([]);
  let includeContext = $state(true);
  let pageContext = $state<PageContext>({
    page: '',
    entityType: null,
    entityId: null,
    label: '',
    selectedUids: [],
  });

  let messagesEl: HTMLDivElement | undefined = $state(undefined);
  let textareaEl: HTMLTextAreaElement | undefined = $state(undefined);

  function t(key: string, fallback: string, params?: Record<string, unknown>): string {
    const val = i18next.t(key, params ?? {});
    return val && val !== key ? val : fallback;
  }

  let selectedProvider = $derived(
    providers.find(p => p.id === selectedProviderId) ?? null,
  );

  let isCustomSelected = $derived(selectedProviderId === 'custom');

  let activeModel = $derived.by((): string => {
    if (selectedProviderId === 'builtin') {
      return 'elabftw-builtin';
    }
    if (selectedProviderId === 'custom') {
      return customModel.trim();
    }
    const stored = presetModels[selectedProviderId];
    if (stored && selectedProvider && (selectedProvider.models.length === 0 || selectedProvider.models.includes(stored))) {
      return stored;
    }
    return selectedProvider?.default_model ?? selectedProvider?.models[0] ?? '';
  });

  let isLlmActive = $derived(selectedProviderId !== 'builtin');

  let providerReady = $derived.by((): boolean => {
    if (selectedProviderId === 'builtin') return true;
    if (selectedProviderId === 'custom') {
      return customUrl.trim() !== '' && customModel.trim() !== '';
    }
    return Boolean(selectedProvider?.reachable && activeModel !== '');
  });

  let headerBadgeLabel = $derived.by((): string => {
    if (selectedProviderId === 'builtin') {
      return t('chat-mode-builtin', 'Built-in');
    }
    if (selectedProviderId === 'custom') {
      const m = customModel.trim();
      return m !== '' ? `Custom · ${m}` : t('chat-provider-custom', 'Custom provider');
    }
    const label = selectedProvider?.label ?? selectedProviderId;
    return activeModel !== '' ? `${label} · ${activeModel}` : label;
  });

  function detectBasePageContext(): PageContext {
    const pathParts = window.location.pathname.split('/').filter(Boolean);
    const scriptName = pathParts[pathParts.length - 1] ?? 'index.php';
    const params = new URLSearchParams(window.location.search);
    const rawId = Number.parseInt(params.get('id') ?? '', 10);
    const validId = Number.isFinite(rawId) && rawId > 0 ? rawId : null;

    if ((scriptName === 'experiments.php' || scriptName === 'database.php') && validId !== null) {
      const entityType: 'experiments' | 'items' = scriptName === 'database.php' ? 'items' : 'experiments';
      const fallbackPrefix = entityType === 'items' ? 'Resource' : 'Experiment';
      const docTitle = document.title.replace(/\s*-\s*eLabFTW\s*$/i, '').trim();
      const genericTitles = new Set(['', 'eLabFTW', 'Experiments', 'Resources']);
      const label = !genericTitles.has(docTitle)
        ? `${docTitle} (#${validId})`
        : `${fallbackPrefix} #${validId}`;
      return {
        page: scriptName,
        entityType,
        entityId: validId,
        label,
        selectedUids: [],
      };
    }

    const pageLabels: Record<string, string> = {
      'graph.php': 'Relation graph',
      'help.php': 'Help & Lab Guide',
      'materials.php': 'Materials tools',
      'dashboard.php': 'Dashboard',
      'experiments.php': 'Experiments',
      'database.php': 'Resources',
      'templates.php': 'Experiment templates',
      'resources-templates.php': 'Resource templates',
      'scheduler.php': 'Scheduler',
      'inventory.php': 'Inventory',
      'team.php': 'Team',
    };

    return {
      page: scriptName,
      entityType: null,
      entityId: null,
      label: pageLabels[scriptName] ?? scriptName.replace(/\.php$/i, ''),
      selectedUids: [],
    };
  }

  let hasEntityContext = $derived(
    pageContext.entityId !== null || pageContext.selectedUids.length > 0,
  );

  let contextDisplayLabel = $derived.by(() => {
    if (!includeContext) {
      return t('chat-context-off', 'Page context detached');
    }
    if (pageContext.selectedUids.length > 1) {
      return t('chat-context-graph', '{{count, number}} graph node(s) selected', {
        count: pageContext.selectedUids.length,
      });
    }
    return t('chat-context-entry', 'Context: {{label}}', { label: pageContext.label });
  });

  let quickPrompts = $derived.by((): string[] => {
    if (includeContext && hasEntityContext) {
      if (isLlmActive) {
        return [
          t('chat-prompt-summarize', 'Summarize this entry'),
          t('chat-prompt-next-steps', 'Suggest next steps'),
          t('chat-prompt-links', 'Show linked entries'),
          t('chat-prompt-recent', 'Show recent entries'),
        ];
      }
      return [
        t('chat-prompt-summarize', 'Summarize this entry'),
        t('chat-prompt-links', 'Show linked entries'),
        t('chat-prompt-recent', 'Show recent entries'),
        t('chat-prompt-folders', 'List folders'),
      ];
    }
    if (isLlmActive) {
      return [
        t('chat-prompt-recent', 'Show recent entries'),
        t('chat-prompt-folders', 'List folders'),
      ];
    }
    return [
      t('chat-prompt-recent', 'Show recent entries'),
      t('chat-prompt-folders', 'List folders'),
      t('chat-prompt-help', 'How to connect an LLM'),
    ];
  });

  function loadStoredState(): void {
    try {
      const rawMessages = localStorage.getItem(storageKey);
      if (rawMessages) {
        const parsed = JSON.parse(rawMessages);
        if (Array.isArray(parsed)) {
          messages = parsed.slice(-MAX_STORED_MESSAGES);
        }
      }
      const rawUi = localStorage.getItem(UI_PREFS_KEY);
      if (rawUi) {
        const ui = JSON.parse(rawUi);
        if (typeof ui?.isOpen === 'boolean') isOpen = ui.isOpen;
        if (typeof ui?.isExpanded === 'boolean') isExpanded = ui.isExpanded;
      }
      const rawProvider = localStorage.getItem(providerStorageKey);
      if (rawProvider) {
        const pref = JSON.parse(rawProvider) as Partial<StoredProviderPrefs>;
        if (typeof pref.providerId === 'string' && pref.providerId !== '') {
          selectedProviderId = pref.providerId;
          hasStoredProviderPref = true;
        }
        if (pref.presetModels && typeof pref.presetModels === 'object') {
          presetModels = { ...pref.presetModels };
        }
        if (pref.customProtocol === 'ollama' || pref.customProtocol === 'openai') {
          customProtocol = pref.customProtocol;
        }
        if (typeof pref.customUrl === 'string') customUrl = pref.customUrl;
        if (typeof pref.customApiKey === 'string') customApiKey = pref.customApiKey;
        if (typeof pref.customModel === 'string') customModel = pref.customModel;
      }
    } catch {
      // Ignore malformed storage entries
    }
  }

  function persistMessages(): void {
    try {
      localStorage.setItem(storageKey, JSON.stringify(messages.slice(-MAX_STORED_MESSAGES)));
    } catch {
      // Ignore quota errors
    }
  }

  function persistUiPrefs(): void {
    try {
      localStorage.setItem(UI_PREFS_KEY, JSON.stringify({ isOpen, isExpanded }));
    } catch {
      // Ignore quota errors
    }
  }

  function persistProviderPrefs(): void {
    try {
      const payload: StoredProviderPrefs = {
        providerId: selectedProviderId,
        presetModels,
        customProtocol,
        customUrl,
        customApiKey,
        customModel,
      };
      localStorage.setItem(providerStorageKey, JSON.stringify(payload));
      hasStoredProviderPref = true;
    } catch {
      // Ignore quota errors
    }
  }

  function selectProvider(providerId: string): void {
    selectedProviderId = providerId;
    providerFeedback = null;
    if (providerId !== 'custom' && providerId !== 'builtin') {
      const descriptor = providers.find(p => p.id === providerId);
      if (descriptor && descriptor.default_model !== '' && !presetModels[providerId]) {
        presetModels = { ...presetModels, [providerId]: descriptor.default_model };
      }
    }
    persistProviderPrefs();
  }

  function selectPresetModel(modelName: string): void {
    presetModels = { ...presetModels, [selectedProviderId]: modelName };
    persistProviderPrefs();
  }

  async function fetchChatStatus(force = false): Promise<void> {
    if (statusLoaded && !force) return;
    try {
      const data = await ApiC.getJson<ChatStatusResponse>(Model.Chat, { notifOnError: 0 });
      if (Array.isArray(data.providers) && data.providers.length > 0) {
        providers = data.providers;
      }

      const defaultProviderId = data.default_provider || (data.mode === 'llm' ? 'env' : 'builtin');

      if (!hasStoredProviderPref) {
        selectedProviderId = defaultProviderId;
        if (data.default_model && defaultProviderId !== 'builtin') {
          presetModels = { ...presetModels, [defaultProviderId]: data.default_model };
        }
      } else if (selectedProviderId !== 'custom') {
        const current = providers.find(p => p.id === selectedProviderId);
        if (!current) {
          selectedProviderId = defaultProviderId;
        } else if (current.default_model !== '' && (!presetModels[selectedProviderId] || (current.models.length > 0 && !current.models.includes(presetModels[selectedProviderId])))) {
          presetModels = { ...presetModels, [selectedProviderId]: current.default_model };
        }
      }

      statusLoaded = true;
    } catch {
      // Keep current state
    }
  }

  async function fetchModelsForSelectedProvider(): Promise<void> {
    if (isFetchingModels) return;
    providerFeedback = null;

    const reqProvider: Record<string, unknown> = { id: selectedProviderId };
    if (selectedProviderId === 'custom') {
      if (customUrl.trim() === '') {
        providerFeedback = { kind: 'error', text: t('chat-provider-url', 'Base URL') + ' is required.' };
        return;
      }
      reqProvider['protocol'] = customProtocol;
      reqProvider['url'] = customUrl.trim();
      if (customApiKey.trim() !== '') {
        reqProvider['api_key'] = customApiKey.trim();
      }
    }

    isFetchingModels = true;
    try {
      const response = await ApiC.post(Model.Chat, {
        operation: 'list_models',
        provider: reqProvider,
        notifOnSaved: 0,
        notifOnError: 0,
      });
      const data = (await response.json()) as ChatModelsResponse;
      const modelList = Array.isArray(data.models) ? data.models : [];

      if (selectedProviderId === 'custom') {
        customFetchedModels = modelList;
        if (customModel.trim() === '' && data.default_model) {
          customModel = data.default_model;
          persistProviderPrefs();
        }
        providerFeedback = {
          kind: 'ok',
          text: modelList.length > 0
            ? `Connected · ${modelList.length} models`
            : 'Connected (enter model name manually)',
        };
      } else {
        providers = providers.map(p => (
          p.id === selectedProviderId
            ? {
              ...p,
              reachable: true,
              models: modelList,
              default_model: data.default_model || modelList[0] || p.default_model,
            }
            : p
        ));
        if (modelList.length > 0 && (!presetModels[selectedProviderId] || !modelList.includes(presetModels[selectedProviderId]))) {
          presetModels = { ...presetModels, [selectedProviderId]: data.default_model || modelList[0] };
          persistProviderPrefs();
        }
        providerFeedback = {
          kind: 'ok',
          text: `Connected · ${modelList.length} models`,
        };
      }
    } catch (err) {
      const errMsg = err instanceof Error ? err.message : 'Connection failed';
      providerFeedback = { kind: 'error', text: errMsg };
    } finally {
      isFetchingModels = false;
    }
  }

  async function scrollToBottom(): Promise<void> {
    await tick();
    if (messagesEl) {
      messagesEl.scrollTop = messagesEl.scrollHeight;
    }
  }

  async function toggleOpen(force?: boolean): Promise<void> {
    const next = typeof force === 'boolean' ? force : !isOpen;
    isOpen = next;
    persistUiPrefs();
    if (isOpen) {
      hasUnread = false;
      void fetchChatStatus();
      await scrollToBottom();
      await tick();
      textareaEl?.focus();
    }
  }

  function toggleExpanded(): void {
    isExpanded = !isExpanded;
    persistUiPrefs();
  }

  function clearConversation(): void {
    messages = [];
    persistMessages();
    textareaEl?.focus();
  }

  function resizeTextarea(): void {
    if (!textareaEl) return;
    textareaEl.style.height = 'auto';
    const nextHeight = Math.min(textareaEl.scrollHeight, 128);
    textareaEl.style.height = `${Math.max(38, nextHeight)}px`;
  }

  function formatTime(iso: string): string {
    try {
      const dt = new Date(iso);
      return dt.toLocaleTimeString([], { hour: '2-digit', minute: '2-digit' });
    } catch {
      return '';
    }
  }

  function isSafeHref(raw: string): boolean {
    const trimmed = raw.trim();
    if (trimmed.startsWith('/') && !trimmed.startsWith('//')) return true;
    try {
      const parsed = new URL(trimmed, window.location.origin);
      return parsed.protocol === 'http:' || parsed.protocol === 'https:';
    } catch {
      return false;
    }
  }

  function parseInlineSegments(line: string, depth = 0): InlineSegment[] {
    if (depth > 4) {
      return [{ kind: 'text', text: line }];
    }
    const segments: InlineSegment[] = [];
    // Match inline code and LaTeX math spans before bold/italic/links so math operators stay intact.
    const regex = /(`[^`]+`|\$\$[^$\n]+\$\$|\\\[[^\n]+?\\\]|\\\([^\n]+?\\\)|\$(?!\s)(?:\\\$|[^$\n])+?(?<!\s)\$|\[[^\]\n]+\]\((?:https?:\/\/|\/)[^)\s]+\)|\*\*(?!\s)(?:(?!\*\*)[^\n])+?(?<!\s)\*\*|~~(?!\s)(?:(?!~~)[^\n])+?(?<!\s)~~|\*(?!\s)[^*\n]+?(?<!\s)\*)/g;
    let lastIndex = 0;
    let match: RegExpExecArray | null;

    while ((match = regex.exec(line)) !== null) {
      if (match.index > lastIndex) {
        segments.push({ kind: 'text', text: line.slice(lastIndex, match.index) });
      }
      const token = match[0];
      if (token.startsWith('`') && token.endsWith('`')) {
        segments.push({ kind: 'code', text: token.slice(1, -1) });
      } else if (
        (token.startsWith('$$') && token.endsWith('$$'))
        || (token.startsWith('\\[') && token.endsWith('\\]'))
        || (token.startsWith('\\(') && token.endsWith('\\)'))
        || (token.startsWith('$') && token.endsWith('$'))
      ) {
        segments.push({ kind: 'math', text: token });
      } else if (token.startsWith('[')) {
        const linkMatch = /^\[([^\]\n]+)\]\(([^)\s]+)\)$/.exec(token);
        if (linkMatch && isSafeHref(linkMatch[2])) {
          segments.push({ kind: 'link', text: linkMatch[1], href: linkMatch[2] });
        } else {
          segments.push({ kind: 'text', text: token });
        }
      } else if (token.startsWith('**') && token.endsWith('**')) {
        segments.push({ kind: 'bold', children: parseInlineSegments(token.slice(2, -2), depth + 1) });
      } else if (token.startsWith('~~') && token.endsWith('~~')) {
        segments.push({ kind: 'strike', children: parseInlineSegments(token.slice(2, -2), depth + 1) });
      } else if (token.startsWith('*') && token.endsWith('*')) {
        segments.push({ kind: 'italic', children: parseInlineSegments(token.slice(1, -1), depth + 1) });
      }
      lastIndex = regex.lastIndex;
    }

    if (lastIndex < line.length) {
      segments.push({ kind: 'text', text: line.slice(lastIndex) });
    }

    return segments.length > 0 ? segments : [{ kind: 'text', text: line }];
  }

  function splitTableRow(raw: string): string[] {
    let trimmed = raw.trim();
    if (trimmed.startsWith('|')) trimmed = trimmed.slice(1);
    if (trimmed.endsWith('|') && !trimmed.endsWith('\\|')) trimmed = trimmed.slice(0, -1);
    const cells: string[] = [];
    let current = '';
    for (let idx = 0; idx < trimmed.length; idx++) {
      if (trimmed[idx] === '\\' && trimmed[idx + 1] === '|') {
        current += '|';
        idx += 1;
      } else if (trimmed[idx] === '|') {
        cells.push(current.trim());
        current = '';
      } else {
        current += trimmed[idx];
      }
    }
    cells.push(current.trim());
    return cells;
  }

  function parseTableSeparator(raw: string): TableAlign[] | null {
    const trimmed = raw.trim();
    if (!trimmed.includes('|') || !trimmed.includes('-')) return null;
    const cells = splitTableRow(trimmed);
    if (cells.length === 0) return null;
    const aligns: TableAlign[] = [];
    for (const cell of cells) {
      if (!/^:?-{3,}:?$/.test(cell)) return null;
      if (cell.startsWith(':') && cell.endsWith(':')) aligns.push('center');
      else if (cell.endsWith(':')) aligns.push('right');
      else aligns.push('left');
    }
    return aligns;
  }

  function isTableStart(lines: string[], idx: number): boolean {
    if (idx + 1 >= lines.length) return false;
    const headerLine = lines[idx].trim();
    if (!headerLine.includes('|')) return false;
    const aligns = parseTableSeparator(lines[idx + 1]);
    if (!aligns) return false;
    return splitTableRow(headerLine).length === aligns.length;
  }

  function isDisplayMathBlockStart(trimmed: string): boolean {
    if (trimmed.startsWith('$$')) {
      return trimmed === '$$'
        || (trimmed.length > 4 && trimmed.endsWith('$$') && trimmed.indexOf('$$', 2) === trimmed.length - 2)
        || !trimmed.slice(2).includes('$$');
    }
    if (trimmed.startsWith('\\[')) {
      return trimmed === '\\['
        || (trimmed.length > 4 && trimmed.endsWith('\\]') && trimmed.indexOf('\\]', 2) === trimmed.length - 2)
        || !trimmed.slice(2).includes('\\]');
    }
    return false;
  }

  function parseMessageBlocks(content: string): RichBlock[] {
    const blocks: RichBlock[] = [];
    const lines = content.replace(/\r\n/g, '\n').split('\n');
    let i = 0;

    while (i < lines.length) {
      const line = lines[i];
      const trimmed = line.trim();

      if (trimmed.startsWith('```')) {
        const codeLines: string[] = [];
        i += 1;
        while (i < lines.length && !lines[i].trim().startsWith('```')) {
          codeLines.push(lines[i]);
          i += 1;
        }
        if (i < lines.length) i += 1;
        blocks.push({ kind: 'code', text: codeLines.join('\n') });
        continue;
      }

      // Single-line or multi-line display math blocks ($$...$$ or \[...\])
      if (trimmed.startsWith('$$')) {
        if (trimmed.length > 4 && trimmed.endsWith('$$') && trimmed.indexOf('$$', 2) === trimmed.length - 2) {
          blocks.push({ kind: 'math', text: trimmed });
          i += 1;
          continue;
        }
        if (trimmed === '$$' || !trimmed.slice(2).includes('$$')) {
          const mathLines = [trimmed];
          i += 1;
          while (i < lines.length) {
            const nextTrim = lines[i].trim();
            mathLines.push(nextTrim);
            i += 1;
            if (nextTrim.endsWith('$$')) break;
          }
          blocks.push({ kind: 'math', text: mathLines.join('\n') });
          continue;
        }
      }

      if (trimmed.startsWith('\\[')) {
        if (trimmed.length > 4 && trimmed.endsWith('\\]') && trimmed.indexOf('\\]', 2) === trimmed.length - 2) {
          blocks.push({ kind: 'math', text: trimmed });
          i += 1;
          continue;
        }
        if (trimmed === '\\[' || !trimmed.slice(2).includes('\\]')) {
          const mathLines = [trimmed];
          i += 1;
          while (i < lines.length) {
            const nextTrim = lines[i].trim();
            mathLines.push(nextTrim);
            i += 1;
            if (nextTrim.endsWith('\\]')) break;
          }
          blocks.push({ kind: 'math', text: mathLines.join('\n') });
          continue;
        }
      }

      if (trimmed === '') {
        i += 1;
        continue;
      }

      // GFM pipe tables
      if (isTableStart(lines, i)) {
        const rawHeaders = splitTableRow(lines[i]);
        const aligns = parseTableSeparator(lines[i + 1]) ?? rawHeaders.map((): TableAlign => 'left');
        const colCount = aligns.length;
        const headers = rawHeaders.slice(0, colCount).map(cell => parseInlineSegments(cell));
        i += 2;
        const rows: InlineSegment[][][] = [];
        while (i < lines.length) {
          const rowTrim = lines[i].trim();
          if (rowTrim === '' || !rowTrim.includes('|')) break;
          if (isTableStart(lines, i)) break;
          const rawCells = splitTableRow(rowTrim);
          const padded: InlineSegment[][] = [];
          for (let c = 0; c < colCount; c++) {
            padded.push(parseInlineSegments(rawCells[c] ?? ''));
          }
          rows.push(padded);
          i += 1;
        }
        blocks.push({ kind: 'table', headers, aligns, rows });
        continue;
      }

      if (/^#{1,6}\s+/.test(trimmed)) {
        blocks.push({ kind: 'heading', segments: parseInlineSegments(trimmed.replace(/^#{1,6}\s+/, '')) });
        i += 1;
        continue;
      }

      if (/^([-*_])\1{2,}$/.test(trimmed)) {
        blocks.push({ kind: 'hr' });
        i += 1;
        continue;
      }

      if (/^>\s?/.test(trimmed)) {
        const quoteLines: InlineSegment[][] = [];
        while (i < lines.length && /^>\s?/.test(lines[i].trim())) {
          const qText = lines[i].trim().replace(/^>\s?/, '');
          if (qText !== '') {
            quoteLines.push(parseInlineSegments(qText));
          }
          i += 1;
        }
        if (quoteLines.length > 0) {
          blocks.push({ kind: 'quote', lines: quoteLines });
        }
        continue;
      }

      if (/^[-*+]\s+/.test(trimmed)) {
        const items: InlineSegment[][] = [];
        while (i < lines.length && /^[-*+]\s+/.test(lines[i].trim())) {
          items.push(parseInlineSegments(lines[i].trim().replace(/^[-*+]\s+/, '')));
          i += 1;
        }
        blocks.push({ kind: 'list', items });
        continue;
      }

      if (/^\d+\.\s+/.test(trimmed)) {
        const items: InlineSegment[][] = [];
        while (i < lines.length && /^\d+\.\s+/.test(lines[i].trim())) {
          items.push(parseInlineSegments(lines[i].trim().replace(/^\d+\.\s+/, '')));
          i += 1;
        }
        blocks.push({ kind: 'olist', items });
        continue;
      }

      const paraLines: string[] = [];
      while (
        i < lines.length
        && (
          paraLines.length === 0
          || (
            lines[i].trim() !== ''
            && !lines[i].trim().startsWith('```')
            && !isDisplayMathBlockStart(lines[i].trim())
            && !isTableStart(lines, i)
            && !/^#{1,6}\s+/.test(lines[i].trim())
            && !/^([-*_])\1{2,}$/.test(lines[i].trim())
            && !/^>\s?/.test(lines[i].trim())
            && !/^[-*+]\s+/.test(lines[i].trim())
            && !/^\d+\.\s+/.test(lines[i].trim())
          )
        )
      ) {
        paraLines.push(lines[i]);
        i += 1;
      }
      blocks.push({ kind: 'paragraph', segments: parseInlineSegments(paraLines.join(' ')) });
    }

    return blocks;
  }

  async function typesetChatMath(): Promise<void> {
    if (!isOpen || showSettings || !messagesEl) return;
    await tick();
    if (!messagesEl) return;

    const pending = Array.from(
      messagesEl.querySelectorAll<HTMLElement>(
        '.floating-chat-math-block:not([data-math-done]), .floating-chat-math-inline:not([data-math-done])',
      ),
    );
    if (pending.length === 0) return;

    const mj = (typeof MathJax !== 'undefined' ? MathJax : (window as unknown as { MathJax?: MathJaxObject }).MathJax);
    if (!mj?.typesetPromise) return;

    for (const node of pending) {
      node.dataset.mathDone = '1';
    }
    try {
      if (mj.startup?.promise) {
        await mj.startup.promise;
      }
      await mj.typesetPromise(pending);
    } catch {
      for (const node of pending) {
        delete node.dataset.mathDone;
      }
    }
  }

  $effect(() => {
    const count = messages.length;
    if (isOpen && !showSettings && messagesEl && count > 0) {
      void typesetChatMath();
    }
  });

  async function copyMessage(text: string): Promise<void> {
    try {
      await navigator.clipboard.writeText(text);
      notify.success(t('copied', 'Copied to clipboard.'));
    } catch {
      // Clipboard API unavailable
    }
  }

  function buildProviderPayload(): Record<string, unknown> {
    if (selectedProviderId === 'builtin') {
      return { id: 'builtin' };
    }
    if (selectedProviderId === 'custom') {
      const customPayload: Record<string, unknown> = {
        id: 'custom',
        protocol: customProtocol,
        url: customUrl.trim(),
        model: customModel.trim(),
      };
      if (customApiKey.trim() !== '') {
        customPayload['api_key'] = customApiKey.trim();
      }
      return customPayload;
    }
    return {
      id: selectedProviderId,
      model: activeModel,
    };
  }

  async function sendMessage(overrideText?: string): Promise<void> {
    const text = (overrideText ?? inputText).trim();
    if (!text || isSending) return;

    if (selectedProviderId === 'custom' && (customUrl.trim() === '' || customModel.trim() === '')) {
      showSettings = true;
      providerFeedback = { kind: 'error', text: 'Enter both Base URL and Model for your custom provider.' };
      return;
    }

    const historySnapshot = messages
      .filter(m => !m.isError)
      .slice(-16)
      .map(m => ({ role: m.role, content: m.content }));

    const userMsg: ChatMessage = {
      id: `u_${Date.now()}_${Math.random().toString(36).slice(2, 7)}`,
      role: 'user',
      content: text,
      timestamp: new Date().toISOString(),
    };

    messages = [...messages, userMsg].slice(-MAX_STORED_MESSAGES);
    persistMessages();

    if (overrideText === undefined) {
      inputText = '';
      await tick();
      resizeTextarea();
    }

    isSending = true;
    await scrollToBottom();

    const payload: Record<string, unknown> = {
      message: text,
      history: historySnapshot,
      provider: buildProviderPayload(),
      notifOnSaved: 0,
      notifOnError: 0,
    };

    if (includeContext) {
      payload['context'] = {
        page: pageContext.page,
        entity_type: pageContext.entityType,
        entity_id: pageContext.entityId,
        selected_uids: pageContext.selectedUids,
      };
    }

    try {
      const response = await ApiC.post(Model.Chat, payload);
      const data = (await response.json()) as ChatApiResponse;
      statusLoaded = true;

      if (data.context_entity && pageContext.entityId === data.context_entity.id && pageContext.entityType === data.context_entity.type) {
        pageContext = {
          ...pageContext,
          label: `${data.context_entity.title} (#${data.context_entity.id})`,
        };
      }

      const assistantMsg: ChatMessage = {
        id: `a_${Date.now()}_${Math.random().toString(36).slice(2, 7)}`,
        role: 'assistant',
        content: data.reply,
        timestamp: new Date().toISOString(),
        references: Array.isArray(data.references) ? data.references : [],
        providerLabel: data.provider_label || (data.mode === 'llm' ? selectedProviderId : 'Built-in'),
        model: data.model,
      };
      messages = [...messages, assistantMsg].slice(-MAX_STORED_MESSAGES);
      persistMessages();
      if (!isOpen) {
        hasUnread = true;
      }
    } catch (err) {
      const errMsg = err instanceof Error ? err.message : t('error', 'Error');
      messages = [
        ...messages,
        {
          id: `e_${Date.now()}`,
          role: 'assistant',
          content: errMsg,
          timestamp: new Date().toISOString(),
          isError: true,
        },
      ].slice(-MAX_STORED_MESSAGES);
      persistMessages();
    } finally {
      isSending = false;
      await scrollToBottom();
    }
  }

  function handleComposerKeyDown(event: KeyboardEvent): void {
    if (event.key === 'Enter' && !event.shiftKey && !event.isComposing) {
      event.preventDefault();
      void sendMessage();
    }
  }

  onMount(() => {
    if (!isEnabled) return;

    pageContext = detectBasePageContext();
    loadStoredState();
    if (isOpen) {
      void fetchChatStatus();
      void scrollToBottom();
    }

    const handleGlobalKeyDown = (event: KeyboardEvent): void => {
      if (event.altKey && (event.key === '/' || event.code === 'Slash')) {
        event.preventDefault();
        void toggleOpen();
        return;
      }
      if (event.key === 'Escape' && isOpen) {
        const active = document.activeElement;
        if (active && active.closest('.floating-chat-root')) {
          event.preventDefault();
          if (showSettings) {
            showSettings = false;
            void scrollToBottom();
          } else {
            void toggleOpen(false);
          }
        }
      }
    };

    const handleGraphContextChange = (event: Event): void => {
      const detail = (event as CustomEvent<{
        selectedUids?: string[];
        activeNode?: { type: 'experiments' | 'items'; id: number; title: string } | null;
      }>).detail;
      if (!detail) return;
      const uids = Array.isArray(detail.selectedUids) ? detail.selectedUids : [];
      const activeNode = detail.activeNode ?? null;
      if (activeNode) {
        pageContext = {
          page: pageContext.page || 'graph.php',
          entityType: activeNode.type,
          entityId: activeNode.id,
          label: `${activeNode.title} (#${activeNode.id})`,
          selectedUids: uids,
        };
      } else if (uids.length > 0) {
        pageContext = {
          ...pageContext,
          entityType: null,
          entityId: null,
          selectedUids: uids,
        };
      } else {
        pageContext = detectBasePageContext();
      }
    };

    window.addEventListener('keydown', handleGlobalKeyDown);
    window.addEventListener('elab:chat-context-change', handleGraphContextChange);

    return () => {
      window.removeEventListener('keydown', handleGlobalKeyDown);
      window.removeEventListener('elab:chat-context-change', handleGraphContextChange);
    };
  });
</script>

{#snippet renderSegments(segments: InlineSegment[])}
  {#each segments as seg, si (si)}
    {#if seg.kind === 'bold'}
      <strong>{@render renderSegments(seg.children)}</strong>
    {:else if seg.kind === 'italic'}
      <em>{@render renderSegments(seg.children)}</em>
    {:else if seg.kind === 'strike'}
      <del>{@render renderSegments(seg.children)}</del>
    {:else if seg.kind === 'code'}
      <code class='floating-chat-inline-code'>{seg.text}</code>
    {:else if seg.kind === 'math'}
      <span class='floating-chat-math-inline'>{seg.text}</span>
    {:else if seg.kind === 'link'}
      <a
        class='floating-chat-link'
        href={seg.href}
        target={seg.href.startsWith('/') ? undefined : '_blank'}
        rel={seg.href.startsWith('/') ? undefined : 'noopener noreferrer'}
      >{seg.text}</a>
    {:else}
      {seg.text}
    {/if}
  {/each}
{/snippet}

{#if isEnabled}
  <div class='floating-chat-root' class:is-open={isOpen} class:is-expanded={isExpanded}>
    {#if isOpen}
      <section
        class='floating-chat-panel'
        aria-label={t('chat-title', 'Lab Assistant')}
      >
        <header class='floating-chat-header'>
          <div class='floating-chat-title-wrap'>
            <span class='floating-chat-avatar' aria-hidden='true'>
              <i class='fas fa-wand-magic-sparkles'></i>
            </span>
            <div class='floating-chat-title-meta'>
              <h2 class='floating-chat-title'>{t('chat-title', 'Lab Assistant')}</h2>
              <button
                type='button'
                class='floating-chat-mode-badge'
                class:is-llm={isLlmActive}
                class:is-ready={isLlmActive && providerReady}
                class:is-open={showSettings}
                title={t('chat-provider-settings', 'Provider & model settings')}
                aria-expanded={showSettings}
                onclick={() => {
                  showSettings = !showSettings;
                  if (!showSettings) void scrollToBottom();
                }}
              >
                <span class='floating-chat-status-dot' aria-hidden='true'></span>
                <span class='floating-chat-mode-label'>{headerBadgeLabel}</span>
                <i class={`fas ${showSettings ? 'fa-chevron-up' : 'fa-chevron-down'} floating-chat-mode-caret`} aria-hidden='true'></i>
              </button>
            </div>
          </div>

          <div class='floating-chat-header-actions'>
            <button
              type='button'
              class='floating-chat-icon-btn'
              class:is-active={showSettings}
              title={t('chat-provider-settings', 'Provider & model settings')}
              aria-label={t('chat-provider-settings', 'Provider & model settings')}
              aria-pressed={showSettings}
              onclick={() => {
                showSettings = !showSettings;
                if (!showSettings) void scrollToBottom();
              }}
            >
              <i class='fas fa-sliders fa-fw' aria-hidden='true'></i>
            </button>
            <button
              type='button'
              class='floating-chat-icon-btn'
              title={isExpanded ? t('chat-collapse', 'Compact view') : t('chat-expand', 'Expand view')}
              aria-label={isExpanded ? t('chat-collapse', 'Compact view') : t('chat-expand', 'Expand view')}
              onclick={toggleExpanded}
            >
              <i class={`fas ${isExpanded ? 'fa-compress' : 'fa-expand'} fa-fw`} aria-hidden='true'></i>
            </button>
            <button
              type='button'
              class='floating-chat-icon-btn'
              title={t('chat-clear', 'New chat')}
              aria-label={t('chat-clear', 'New chat')}
              disabled={messages.length === 0 || isSending}
              onclick={clearConversation}
            >
              <i class='fas fa-rotate-right fa-fw' aria-hidden='true'></i>
            </button>
            <button
              type='button'
              class='floating-chat-icon-btn'
              title={t('chat-close', 'Close chat')}
              aria-label={t('chat-close', 'Close chat')}
              onclick={() => void toggleOpen(false)}
            >
              <i class='fas fa-xmark fa-fw' aria-hidden='true'></i>
            </button>
          </div>
        </header>

        {#if showSettings}
          <div class='floating-chat-settings'>
            <div class='floating-chat-settings-header'>
              <span class='floating-chat-settings-title'>{t('chat-provider', 'AI provider')}</span>
              <button
                type='button'
                class='floating-chat-settings-refresh'
                disabled={isFetchingModels}
                title={t('chat-provider-refresh', 'Refresh models')}
                onclick={() => void fetchChatStatus(true)}
              >
                <i class={`fas fa-arrows-rotate ${isFetchingModels ? 'fa-spin' : ''} fa-fw`} aria-hidden='true'></i>
              </button>
            </div>

            <div class='floating-chat-provider-grid' role='radiogroup' aria-label={t('chat-provider', 'AI provider')}>
              {#each providers as prov (prov.id)}
                <button
                  type='button'
                  class='floating-chat-provider-card'
                  class:is-selected={selectedProviderId === prov.id}
                  class:is-offline={prov.protocol === 'ollama' && !prov.reachable}
                  role='radio'
                  aria-checked={selectedProviderId === prov.id}
                  onclick={() => selectProvider(prov.id)}
                >
                  <span class='floating-chat-provider-card-top'>
                    <span
                      class='floating-chat-provider-dot'
                      class:is-online={prov.reachable}
                      aria-hidden='true'
                    ></span>
                    <span class='floating-chat-provider-name'>{prov.label}</span>
                  </span>
                  <span class='floating-chat-provider-sub'>
                    {#if prov.protocol === 'ollama'}
                      {prov.host} · {prov.reachable ? `${prov.models.length}` : t('chat-provider-offline', 'Offline')}
                    {:else if prov.protocol === 'openai'}
                      {prov.default_model}
                    {:else}
                      No external LLM
                    {/if}
                  </span>
                </button>
              {/each}

              <button
                type='button'
                class='floating-chat-provider-card'
                class:is-selected={isCustomSelected}
                role='radio'
                aria-checked={isCustomSelected}
                onclick={() => selectProvider('custom')}
              >
                <span class='floating-chat-provider-card-top'>
                  <i class='fas fa-plug floating-chat-provider-plug' aria-hidden='true'></i>
                  <span class='floating-chat-provider-name'>{t('chat-provider-custom', 'Custom provider')}</span>
                </span>
                <span class='floating-chat-provider-sub'>
                  {customUrl.trim() !== '' ? customProtocol.toUpperCase() : 'OpenAI / Ollama'}
                </span>
              </button>
            </div>

            {#if selectedProvider && selectedProvider.protocol === 'ollama'}
              <div class='floating-chat-settings-field'>
                <label class='floating-chat-settings-label' for='chatPresetModelSelect'>
                  {t('chat-provider-model', 'Model')}
                </label>
                <div class='floating-chat-settings-inline'>
                  <select
                    id='chatPresetModelSelect'
                    class='floating-chat-select'
                    value={activeModel}
                    disabled={selectedProvider.models.length === 0}
                    onchange={(e) => selectPresetModel((e.currentTarget as HTMLSelectElement).value)}
                  >
                    {#if selectedProvider.models.length === 0}
                      <option value=''>{t('chat-provider-offline', 'Offline')}</option>
                    {:else}
                      {#each selectedProvider.models as modelName (modelName)}
                        <option value={modelName}>{modelName}</option>
                      {/each}
                    {/if}
                  </select>
                  <button
                    type='button'
                    class='floating-chat-small-btn'
                    disabled={isFetchingModels}
                    title={t('chat-provider-refresh', 'Refresh models')}
                    onclick={() => void fetchModelsForSelectedProvider()}
                  >
                    <i class={`fas fa-arrows-rotate ${isFetchingModels ? 'fa-spin' : ''} fa-fw`} aria-hidden='true'></i>
                  </button>
                </div>
              </div>
            {:else if isCustomSelected}
              <div class='floating-chat-settings-field'>
                <span class='floating-chat-settings-label'>{t('chat-provider-protocol', 'Protocol')}</span>
                <div class='floating-chat-protocol-toggle'>
                  <button
                    type='button'
                    class='floating-chat-protocol-btn'
                    class:is-active={customProtocol === 'openai'}
                    onclick={() => { customProtocol = 'openai'; providerFeedback = null; persistProviderPrefs(); }}
                  >
                    OpenAI-compatible
                  </button>
                  <button
                    type='button'
                    class='floating-chat-protocol-btn'
                    class:is-active={customProtocol === 'ollama'}
                    onclick={() => { customProtocol = 'ollama'; providerFeedback = null; persistProviderPrefs(); }}
                  >
                    Ollama
                  </button>
                </div>
              </div>

              <div class='floating-chat-settings-field'>
                <label class='floating-chat-settings-label' for='chatCustomUrlInput'>
                  {t('chat-provider-url', 'Base URL')}
                </label>
                <input
                  id='chatCustomUrlInput'
                  type='url'
                  class='floating-chat-input'
                  bind:value={customUrl}
                  placeholder={customProtocol === 'ollama' ? 'http://172.20.x.x:11434' : 'https://api.openai.com/v1'}
                  oninput={() => { providerFeedback = null; persistProviderPrefs(); }}
                />
              </div>

              <div class='floating-chat-settings-field'>
                <div class='floating-chat-settings-label-row'>
                  <label class='floating-chat-settings-label' for='chatCustomKeyInput'>
                    {t('chat-provider-api-key', 'API key (optional)')}
                  </label>
                  <span class='floating-chat-settings-note'>{t('chat-provider-api-key-note', 'Saved only in this browser')}</span>
                </div>
                <div class='floating-chat-settings-inline'>
                  <input
                    id='chatCustomKeyInput'
                    type={showApiKey ? 'text' : 'password'}
                    class='floating-chat-input'
                    autocomplete='off'
                    bind:value={customApiKey}
                    placeholder='sk-...'
                    oninput={() => persistProviderPrefs()}
                  />
                  <button
                    type='button'
                    class='floating-chat-small-btn'
                    title={showApiKey ? 'Hide key' : 'Show key'}
                    aria-label={showApiKey ? 'Hide key' : 'Show key'}
                    onclick={() => { showApiKey = !showApiKey; }}
                  >
                    <i class={`fas ${showApiKey ? 'fa-eye-slash' : 'fa-eye'} fa-fw`} aria-hidden='true'></i>
                  </button>
                </div>
              </div>

              <div class='floating-chat-settings-field'>
                <label class='floating-chat-settings-label' for='chatCustomModelInput'>
                  {t('chat-provider-model', 'Model')}
                </label>
                <div class='floating-chat-settings-inline'>
                  <input
                    id='chatCustomModelInput'
                    type='text'
                    class='floating-chat-input'
                    bind:value={customModel}
                    placeholder={customProtocol === 'ollama' ? 'llama3.2:latest' : 'gpt-4o-mini'}
                    oninput={() => persistProviderPrefs()}
                  />
                  <button
                    type='button'
                    class='floating-chat-small-btn floating-chat-fetch-btn'
                    disabled={isFetchingModels || customUrl.trim() === ''}
                    onclick={() => void fetchModelsForSelectedProvider()}
                  >
                    <i class={`fas ${isFetchingModels ? 'fa-spinner fa-spin' : 'fa-cloud-arrow-down'} fa-fw`} aria-hidden='true'></i>
                    <span>{t('chat-provider-fetch', 'Fetch models')}</span>
                  </button>
                </div>

                {#if customFetchedModels.length > 0}
                  <select
                    class='floating-chat-select floating-chat-select-mt'
                    aria-label={t('chat-provider-model', 'Model')}
                    value={customFetchedModels.includes(customModel) ? customModel : ''}
                    onchange={(e) => {
                      const val = (e.currentTarget as HTMLSelectElement).value;
                      if (val !== '') {
                        customModel = val;
                        persistProviderPrefs();
                      }
                    }}
                  >
                    <option value=''>Pick from fetched models ({customFetchedModels.length})…</option>
                    {#each customFetchedModels as modelName (modelName)}
                      <option value={modelName}>{modelName}</option>
                    {/each}
                  </select>
                {/if}
              </div>
            {/if}

            {#if providerFeedback}
              <div class='floating-chat-settings-feedback' class:is-error={providerFeedback.kind === 'error'}>
                <i class={`fas ${providerFeedback.kind === 'error' ? 'fa-circle-exclamation' : 'fa-circle-check'} fa-fw`} aria-hidden='true'></i>
                <span>{providerFeedback.text}</span>
              </div>
            {/if}

            <div class='floating-chat-settings-footer'>
              <button
                type='button'
                class='floating-chat-done-btn'
                onclick={() => {
                  showSettings = false;
                  void scrollToBottom();
                }}
              >
                {t('chat-provider-done', 'Done')}
              </button>
            </div>
          </div>
        {:else}
          <div class='floating-chat-context-bar'>
          <button
            type='button'
            class='floating-chat-context-pill'
            class:is-active={includeContext}
            title={t('chat-attach-context', 'Include page context')}
            aria-pressed={includeContext}
            onclick={() => { includeContext = !includeContext; }}
          >
            <i
              class={`fas ${
                !includeContext
                  ? 'fa-link-slash'
                  : pageContext.entityType === 'items'
                    ? 'fa-cubes-stacked'
                    : pageContext.entityType === 'experiments'
                      ? 'fa-flask'
                      : 'fa-compass'
              } fa-fw`}
              aria-hidden='true'
            ></i>
            <span class='floating-chat-context-text'>{contextDisplayLabel}</span>
          </button>
        </div>

        <div class='floating-chat-messages' bind:this={messagesEl} role='log' aria-live='polite'>
          {#if messages.length === 0}
            <div class='floating-chat-empty'>
              <div class='floating-chat-empty-icon' aria-hidden='true'>
                <i class='fas fa-comments'></i>
              </div>
              <p class='floating-chat-empty-text'>
                {t('chat-welcome', 'Ask anything about your experiments, resources, folders, or links.')}
              </p>
              <div class='floating-chat-prompts'>
                {#each quickPrompts as prompt (prompt)}
                  <button
                    type='button'
                    class='floating-chat-prompt-chip'
                    disabled={isSending}
                    onclick={() => void sendMessage(prompt)}
                  >
                    {prompt}
                  </button>
                {/each}
              </div>
            </div>
          {:else}
            {#each messages as msg (msg.id)}
              <article
                class='floating-chat-msg'
                class:is-user={msg.role === 'user'}
                class:is-assistant={msg.role === 'assistant'}
                class:is-error={Boolean(msg.isError)}
              >
                <div class='floating-chat-bubble'>
                  {#each parseMessageBlocks(msg.content) as block, bi (bi)}
                    {#if block.kind === 'code'}
                      <pre class='floating-chat-codeblock'><code>{block.text}</code></pre>
                    {:else if block.kind === 'math'}
                      <div class='floating-chat-math-block'>{block.text}</div>
                    {:else if block.kind === 'hr'}
                      <hr class='floating-chat-hr' />
                    {:else if block.kind === 'quote'}
                      <blockquote class='floating-chat-quote'>
                        {#each block.lines as qLine, qi (qi)}
                          <p class='floating-chat-para'>{@render renderSegments(qLine)}</p>
                        {/each}
                      </blockquote>
                    {:else if block.kind === 'table'}
                      <div class='floating-chat-table-wrap'>
                        <table class='floating-chat-table'>
                          <thead>
                            <tr>
                              {#each block.headers as cell, ci (ci)}
                                <th style={`text-align:${block.aligns[ci] ?? 'left'}`}>{@render renderSegments(cell)}</th>
                              {/each}
                            </tr>
                          </thead>
                          <tbody>
                            {#each block.rows as row, ri (ri)}
                              <tr>
                                {#each row as cell, ci (ci)}
                                  <td style={`text-align:${block.aligns[ci] ?? 'left'}`}>{@render renderSegments(cell)}</td>
                                {/each}
                              </tr>
                            {/each}
                          </tbody>
                        </table>
                      </div>
                    {:else if block.kind === 'heading'}
                      <p class='floating-chat-heading'>{@render renderSegments(block.segments)}</p>
                    {:else if block.kind === 'list'}
                      <ul class='floating-chat-list'>
                        {#each block.items as item, ii (ii)}
                          <li>{@render renderSegments(item)}</li>
                        {/each}
                      </ul>
                    {:else if block.kind === 'olist'}
                      <ol class='floating-chat-olist'>
                        {#each block.items as item, ii (ii)}
                          <li>{@render renderSegments(item)}</li>
                        {/each}
                      </ol>
                    {:else}
                      <p class='floating-chat-para'>{@render renderSegments(block.segments)}</p>
                    {/if}
                  {/each}

                  {#if msg.references && msg.references.length > 0}
                    <div class='floating-chat-refs'>
                      {#each msg.references as ref (ref.uid)}
                        <a class='floating-chat-ref-card' href={ref.url}>
                          <i
                            class={`fas ${ref.type === 'items' ? 'fa-cubes-stacked' : 'fa-flask'} fa-fw`}
                            aria-hidden='true'
                          ></i>
                          <span class='floating-chat-ref-body'>
                            <span class='floating-chat-ref-title'>{ref.title}</span>
                            {#if ref.status_title || ref.category_title}
                              <span class='floating-chat-ref-meta'>
                                {[ref.category_title, ref.status_title].filter(Boolean).join(' · ')}
                              </span>
                            {/if}
                          </span>
                          <i class='fas fa-arrow-up-right-from-square floating-chat-ref-ext' aria-hidden='true'></i>
                        </a>
                      {/each}
                    </div>
                  {/if}
                </div>

                <div class='floating-chat-msg-footer'>
                  <time class='floating-chat-time'>{formatTime(msg.timestamp)}</time>
                  {#if msg.role === 'assistant' && !msg.isError && msg.model}
                    <span class='floating-chat-msg-model'>
                      {msg.providerLabel && msg.model !== 'elabftw-builtin' ? `${msg.providerLabel} · ${msg.model}` : (msg.providerLabel ?? msg.model)}
                    </span>
                  {/if}
                  {#if msg.role === 'assistant' && !msg.isError}
                    <button
                      type='button'
                      class='floating-chat-copy-btn'
                      title={t('chat-copy', 'Copy message')}
                      aria-label={t('chat-copy', 'Copy message')}
                      onclick={() => void copyMessage(msg.content)}
                    >
                      <i class='fas fa-copy fa-fw' aria-hidden='true'></i>
                    </button>
                  {/if}
                </div>
              </article>
            {/each}
          {/if}

          {#if isSending}
            <div class='floating-chat-msg is-assistant'>
              <div class='floating-chat-bubble floating-chat-typing' aria-label={t('chat-thinking', 'Thinking…')}>
                <span></span><span></span><span></span>
              </div>
            </div>
          {/if}
        </div>

        <form
          class='floating-chat-composer'
          onsubmit={(e) => {
            e.preventDefault();
            void sendMessage();
          }}
        >
          <div class='floating-chat-input-row'>
            <textarea
              bind:this={textareaEl}
              bind:value={inputText}
              rows='1'
              class='floating-chat-textarea'
              placeholder={t('chat-placeholder', 'Ask about entries, links, folders, or search...')}
              aria-label={t('chat-placeholder', 'Ask about entries, links, folders, or search...')}
              disabled={isSending}
              oninput={resizeTextarea}
              onkeydown={handleComposerKeyDown}
            ></textarea>
            <button
              type='submit'
              class='floating-chat-send-btn'
              disabled={isSending || inputText.trim() === ''}
              title={t('chat-send', 'Send message')}
              aria-label={t('chat-send', 'Send message')}
            >
              <i class={`fas ${isSending ? 'fa-spinner fa-spin' : 'fa-paper-plane'} fa-fw`} aria-hidden='true'></i>
            </button>
          </div>
            <div class='floating-chat-composer-hint'>{t('chat-hint', 'Enter to send · Shift+Enter for new line')}</div>
          </form>
        {/if}
      </section>
    {/if}

    <button
      type='button'
      class='floating-chat-fab'
      aria-expanded={isOpen}
      aria-label={isOpen ? t('chat-close', 'Close chat') : t('chat-open', 'Open Lab Assistant (Alt+/)')}
      title={isOpen ? t('chat-close', 'Close chat') : t('chat-open', 'Open Lab Assistant (Alt+/)')}
      onclick={() => void toggleOpen()}
    >
      <i class={`fas ${isOpen ? 'fa-xmark' : 'fa-comments'} fa-fw`} aria-hidden='true'></i>
      {#if hasUnread && !isOpen}
        <span class='floating-chat-unread-dot' aria-hidden='true'></span>
      {/if}
    </button>
  </div>
{/if}
