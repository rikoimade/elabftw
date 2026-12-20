<script lang='ts'>
  /**
   * @author Nicolas CARPi <nico-git@deltablot.email>
   * @copyright 2026 Nicolas CARPi
   * @see https://www.elabftw.net Official website
   * @license AGPL-3.0
   * @package elabftw
   */
  import { onMount, tick } from 'svelte';
  import { ApiC } from '../api';
  import { core } from '../core';
  import i18next from '../i18n';
  import { Model } from '../interfaces';
  import { notify } from '../notify';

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
    isError?: boolean;
  }

  interface ChatStatusResponse {
    mode: 'builtin' | 'llm';
    provider_configured: boolean;
    model: string;
    user_name: string;
    team_id: number;
  }

  interface ChatApiResponse {
    reply: string;
    mode: 'builtin' | 'llm';
    model: string;
    references?: ChatReference[];
    context_entity?: ChatReference | null;
  }

  interface PageContext {
    page: string;
    entityType: 'experiments' | 'items' | null;
    entityId: number | null;
    label: string;
    selectedUids: string[];
  }

  interface InlineSegment {
    kind: 'text' | 'bold' | 'code';
    text: string;
  }

  type RichBlock =
    | { kind: 'code'; text: string }
    | { kind: 'list'; items: InlineSegment[][] }
    | { kind: 'paragraph'; segments: InlineSegment[] };

  const MAX_STORED_MESSAGES = 50;
  const UI_PREFS_KEY = 'elab_floating_chat_ui_v1';

  const isEnabled = core.isAuth && !core.isAnon;
  const storageKey = `elab_floating_chat_v1_u${core.currentUserid}_t${core.currentTeam}`;

  let isOpen = $state(false);
  let isExpanded = $state(false);
  let isSending = $state(false);
  let hasUnread = $state(false);
  let statusLoaded = $state(false);
  let chatMode = $state<'builtin' | 'llm'>('builtin');
  let chatModel = $state('elabftw-builtin');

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
      return [
        t('chat-prompt-summarize', 'Summarize this entry'),
        t('chat-prompt-links', 'Show linked entries'),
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

  async function fetchChatStatus(): Promise<void> {
    if (statusLoaded) return;
    try {
      const data = await ApiC.getJson<ChatStatusResponse>(Model.Chat, { notifOnError: 0 });
      chatMode = data.mode === 'llm' ? 'llm' : 'builtin';
      chatModel = data.model || 'elabftw-builtin';
      statusLoaded = true;
    } catch {
      // Keep default built-in badge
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

  function parseInlineSegments(line: string): InlineSegment[] {
    const segments: InlineSegment[] = [];
    const regex = /(\*\*[^*]+\*\*|`[^`]+`)/g;
    let lastIndex = 0;
    let match: RegExpExecArray | null;

    while ((match = regex.exec(line)) !== null) {
      if (match.index > lastIndex) {
        segments.push({ kind: 'text', text: line.slice(lastIndex, match.index) });
      }
      const token = match[0];
      if (token.startsWith('**') && token.endsWith('**')) {
        segments.push({ kind: 'bold', text: token.slice(2, -2) });
      } else if (token.startsWith('`') && token.endsWith('`')) {
        segments.push({ kind: 'code', text: token.slice(1, -1) });
      }
      lastIndex = regex.lastIndex;
    }

    if (lastIndex < line.length) {
      segments.push({ kind: 'text', text: line.slice(lastIndex) });
    }

    return segments.length > 0 ? segments : [{ kind: 'text', text: line }];
  }

  function parseMessageBlocks(content: string): RichBlock[] {
    const blocks: RichBlock[] = [];
    const lines = content.replace(/\r\n/g, '\n').split('\n');
    let i = 0;

    while (i < lines.length) {
      const line = lines[i];

      if (line.trim().startsWith('```')) {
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

      if (line.trim() === '') {
        i += 1;
        continue;
      }

      if (/^[-*]\s+/.test(line.trim())) {
        const items: InlineSegment[][] = [];
        while (i < lines.length && /^[-*]\s+/.test(lines[i].trim())) {
          items.push(parseInlineSegments(lines[i].trim().replace(/^[-*]\s+/, '')));
          i += 1;
        }
        blocks.push({ kind: 'list', items });
        continue;
      }

      const paraLines: string[] = [];
      while (
        i < lines.length
        && lines[i].trim() !== ''
        && !lines[i].trim().startsWith('```')
        && !/^[-*]\s+/.test(lines[i].trim())
      ) {
        paraLines.push(lines[i]);
        i += 1;
      }
      blocks.push({ kind: 'paragraph', segments: parseInlineSegments(paraLines.join(' ')) });
    }

    return blocks;
  }

  async function copyMessage(text: string): Promise<void> {
    try {
      await navigator.clipboard.writeText(text);
      notify.success(t('copied', 'Copied to clipboard.'));
    } catch {
      // Clipboard API unavailable
    }
  }

  async function sendMessage(overrideText?: string): Promise<void> {
    const text = (overrideText ?? inputText).trim();
    if (!text || isSending) return;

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
      chatMode = data.mode === 'llm' ? 'llm' : 'builtin';
      chatModel = data.model || chatModel;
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
          void toggleOpen(false);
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
              <span class='floating-chat-mode-badge' class:is-llm={chatMode === 'llm'}>
                {chatMode === 'llm' ? chatModel : t('chat-mode-builtin', 'Built-in')}
              </span>
            </div>
          </div>

          <div class='floating-chat-header-actions'>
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
                    {:else if block.kind === 'list'}
                      <ul class='floating-chat-list'>
                        {#each block.items as item, ii (ii)}
                          <li>
                            {#each item as seg, si (si)}
                              {#if seg.kind === 'bold'}
                                <strong>{seg.text}</strong>
                              {:else if seg.kind === 'code'}
                                <code class='floating-chat-inline-code'>{seg.text}</code>
                              {:else}
                                {seg.text}
                              {/if}
                            {/each}
                          </li>
                        {/each}
                      </ul>
                    {:else}
                      <p class='floating-chat-para'>
                        {#each block.segments as seg, si (si)}
                          {#if seg.kind === 'bold'}
                            <strong>{seg.text}</strong>
                          {:else if seg.kind === 'code'}
                            <code class='floating-chat-inline-code'>{seg.text}</code>
                          {:else}
                            {seg.text}
                          {/if}
                        {/each}
                      </p>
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
