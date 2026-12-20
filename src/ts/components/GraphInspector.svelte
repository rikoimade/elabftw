<script lang='ts'>
  /**
   * @author Nicolas CARPi / Deltablot
   * @copyright 2026 Nicolas CARPi
   * @see https://www.elabftw.net Official website
   * @license AGPL-3.0
   * @package elabftw
   */
  import i18next from '../i18n';
  import type { GraphEdge, GraphNode } from '../graph';

  let {
    node,
    allNodes,
    allEdges,
    canEdit = false,
    onSelectNode,
    onFocusNeighborhood,
    onDisconnectEdge,
    onClose,
  } = $props<{
    node: GraphNode;
    allNodes: GraphNode[];
    allEdges: GraphEdge[];
    canEdit?: boolean;
    onSelectNode: (uid: string) => void;
    onFocusNeighborhood: (node: GraphNode) => void;
    onDisconnectEdge?: (edge: GraphEdge) => void;
    onClose: () => void;
  }>();

  const t = (key: string, defaultValue: string): string => i18next.t(key, { defaultValue });

  const nodesByUid = $derived.by(() => {
    const map = new Map<string, GraphNode>();
    for (const item of allNodes) {
      map.set(item.uid, item);
    }
    return map;
  });

  const outgoing = $derived.by(() => {
    const list: Array<{ edge: GraphEdge; target: GraphNode }> = [];
    for (const edge of allEdges) {
      if (edge.source === node.uid) {
        const target = nodesByUid.get(edge.target);
        if (target) list.push({ edge, target });
      }
    }
    return list;
  });

  const incoming = $derived.by(() => {
    const list: Array<{ edge: GraphEdge; source: GraphNode }> = [];
    for (const edge of allEdges) {
      if (edge.target === node.uid) {
        const source = nodesByUid.get(edge.source);
        if (source) list.push({ edge, source });
      }
    }
    return list;
  });
</script>

<aside class='graph-inspector' aria-label={t('graph-inspector', 'Entry details')}>
  <div class='graph-inspector-header'>
    <span class={`graph-type-badge ${node.type === 'items' ? 'is-resource' : 'is-experiment'}`}>
      <i class={`fas ${node.type === 'items' ? 'fa-cubes-stacked' : 'fa-flask'} fa-fw`} aria-hidden='true'></i>
      {node.type === 'items' ? t('item', 'Resource') : t('experiment', 'Experiment')}
    </span>
    <button
      type='button'
      class='btn btn-sm btn-ghost'
      title={t('close', 'Close')}
      aria-label={t('close', 'Close')}
      onclick={onClose}
    >
      <i class='fas fa-xmark fa-fw' aria-hidden='true'></i>
    </button>
  </div>

  <h3 class='graph-inspector-title'>
    {#if node.custom_id}
      <span class='graph-custom-id'>{node.custom_id}</span>
    {/if}
    <span>{node.title || t('entity-default-title', 'Untitled')}</span>
  </h3>

  <div class='graph-inspector-pills'>
    {#if node.category_title}
      <span class='graph-meta-pill'>
        <span class='graph-dot' style={`background-color: #${node.category_color || '6f6f6f'}`}></span>
        {node.category_title}
      </span>
    {/if}
    {#if node.status_title}
      <span class='graph-meta-pill'>
        <span class='graph-dot' style={`background-color: #${node.status_color || 'bdbdbd'}`}></span>
        {node.status_title}
      </span>
    {/if}
    {#if node.folder_name}
      <span class='graph-meta-pill'>
        <i
          class='fas fa-folder fa-fw'
          style={node.folder_color ? `color: #${node.folder_color}` : undefined}
          aria-hidden='true'
        ></i>
        {node.folder_name}
      </span>
    {/if}
  </div>

  <dl class='graph-inspector-meta'>
    {#if node.owner}
      <div>
        <dt>{t('owner', 'Owner')}</dt>
        <dd>{node.owner}</dd>
      </div>
    {/if}
    {#if node.team_name}
      <div>
        <dt>{t('team', 'Team')}</dt>
        <dd>{node.team_name}</dd>
      </div>
    {/if}
    {#if node.date}
      <div>
        <dt>{t('started-on', 'Started on')}</dt>
        <dd>{node.date}</dd>
      </div>
    {/if}
  </dl>

  <div class='graph-inspector-actions'>
    <a class='btn btn-sm btn-primary' href={node.url}>
      <i class='fas fa-arrow-up-right-from-square fa-fw mr-1' aria-hidden='true'></i>
      {t('graph-open-entry', 'Open entry')}
    </a>
    <button
      type='button'
      class='btn btn-sm btn-secondary'
      onclick={() => onFocusNeighborhood(node)}
    >
      <i class='fas fa-crosshairs fa-fw mr-1' aria-hidden='true'></i>
      {t('graph-focus-neighborhood', 'Focus neighborhood')}
    </button>
  </div>

  <div class='graph-inspector-links'>
    <h4>{t('graph-outgoing-links', 'Links to')} ({outgoing.length})</h4>
    {#if outgoing.length === 0}
      <p class='graph-inspector-empty'>{t('graph-no-links', 'None in current view')}</p>
    {:else}
      <ul class='graph-link-list'>
        {#each outgoing as item (item.edge.id)}
          <li class='graph-link-row'>
            <button type='button' class='graph-link-item' onclick={() => onSelectNode(item.target.uid)}>
              <i class={`fas ${item.target.type === 'items' ? 'fa-cubes-stacked' : 'fa-flask'} fa-fw`} aria-hidden='true'></i>
              <span class='graph-link-title'>{item.target.title}</span>
              {#if item.edge.relation === 'provenance'}
                <span class='graph-edge-tag'>{t('graph-provenance', 'Copy')}</span>
              {/if}
            </button>
            {#if canEdit && node.has_write_access && item.edge.relation !== 'provenance' && onDisconnectEdge}
              <button
                type='button'
                class='graph-unlink-btn'
                title={t('graph-disconnect-wire', 'Disconnect wire')}
                aria-label={t('graph-disconnect-wire', 'Disconnect wire')}
                onclick={() => onDisconnectEdge(item.edge)}
              >
                <i class='fas fa-link-slash fa-fw' aria-hidden='true'></i>
              </button>
            {/if}
          </li>
        {/each}
      </ul>
    {/if}

    <h4>{t('graph-incoming-links', 'Linked from')} ({incoming.length})</h4>
    {#if incoming.length === 0}
      <p class='graph-inspector-empty'>{t('graph-no-links', 'None in current view')}</p>
    {:else}
      <ul class='graph-link-list'>
        {#each incoming as item (item.edge.id)}
          <li>
            <button type='button' class='graph-link-item' onclick={() => onSelectNode(item.source.uid)}>
              <i class={`fas ${item.source.type === 'items' ? 'fa-cubes-stacked' : 'fa-flask'} fa-fw`} aria-hidden='true'></i>
              <span class='graph-link-title'>{item.source.title}</span>
              {#if item.edge.relation === 'provenance'}
                <span class='graph-edge-tag'>{t('graph-provenance', 'Copy')}</span>
              {/if}
            </button>
          </li>
        {/each}
      </ul>
    {/if}
  </div>
</aside>
