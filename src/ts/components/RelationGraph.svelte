<script lang='ts'>
  /**
   * @author Nicolas CARPi / Deltablot
   * @copyright 2026 Nicolas CARPi
   * @see https://www.elabftw.net Official website
   * @license AGPL-3.0
   * @package elabftw
   */
  import cytoscape from 'cytoscape';
  import type { Core, ElementDefinition, LayoutOptions } from 'cytoscape';
  import { onDestroy, onMount } from 'svelte';
  import { ApiC } from '../api';
  import i18next from '../i18n';
  import { Model } from '../interfaces';
  import type { FolderItem } from '../interfaces';
  import type { GraphEdge, GraphFolder, GraphNode, GraphResponse } from '../graph';
  import GraphInspector from './GraphInspector.svelte';

  type LayoutMode = 'cose' | 'breadthfirst' | 'concentric' | 'circle' | 'grid';

  let {
    mode = 'global',
    initialCenterType = '',
    initialCenterId = 0,
    initialDepth = 1,
    initialFolder = '',
    teamFolders = [],
    isAnon = false,
  } = $props<{
    mode?: 'global' | 'local';
    initialCenterType?: string;
    initialCenterId?: number;
    initialDepth?: number;
    initialFolder?: string;
    teamFolders?: FolderItem[];
    isAnon?: boolean;
  }>();

  const t = (key: string, defaultValue: string, opts?: Record<string, unknown>): string =>
    i18next.t(key, { defaultValue, ...opts });

  let canvasEl = $state<HTMLDivElement | null>(null);
  let cy: Core | null = null;

  // Query state
  let scope = $state<string>('2');
  let showExperiments = $state<boolean>(true);
  let showItems = $state<boolean>(true);
  let selectedFolder = $state<string>(initialFolder);
  let includeOrphans = $state<boolean>(false);
  let includeProvenance = $state<boolean>(false);
  let groupByFolder = $state<boolean>(false);
  let layoutMode = $state<LayoutMode>('cose');
  let searchTerm = $state<string>('');

  // Local focus state (also used in global page when clicking "Focus neighborhood")
  let centerType = $state<string>(initialCenterType);
  let centerId = $state<number>(initialCenterId);
  let depth = $state<number>(initialDepth);

  // Loaded data
  let nodes = $state<GraphNode[]>([]);
  let edges = $state<GraphEdge[]>([]);
  let graphFolders = $state<GraphFolder[]>([]);
  let truncated = $state<boolean>(false);
  let centerUid = $state<string | null>(null);
  let selectedNode = $state<GraphNode | null>(null);
  let isLoading = $state<boolean>(false);
  let errorMessage = $state<string>('');
  let requestSeq = 0;

  const isLocalMode = $derived(mode === 'local' || (centerType !== '' && centerId > 0));

  const fullGraphUrl = $derived.by(() => {
    if (centerType && centerId > 0) {
      return `/graph.php?center_type=${encodeURIComponent(centerType)}&center_id=${centerId}&depth=${depth}`;
    }
    return '/graph.php';
  });

  function readCssVar(name: string, fallback: string): string {
    const value = getComputedStyle(document.documentElement).getPropertyValue(name).trim();
    return value || fallback;
  }

  function truncateLabel(text: string, maxLen = 28): string {
    const trimmed = text.trim();
    if (trimmed.length <= maxLen) return trimmed;
    return `${trimmed.slice(0, maxLen - 1)}…`;
  }

  function buildElements(): ElementDefinition[] {
    const elements: ElementDefinition[] = [];
    const includedFolderIds = new Set<number>();

    if (groupByFolder && graphFolders.length > 0) {
      for (const folder of graphFolders) {
        includedFolderIds.add(folder.id);
      }
      for (const folder of graphFolders) {
        const parentKey = folder.parent_id !== null && includedFolderIds.has(folder.parent_id)
          ? `folder:${folder.parent_id}`
          : undefined;
        elements.push({
          data: {
            id: `folder:${folder.id}`,
            label: folder.name,
            isFolder: true,
            folderColor: folder.color ? `#${folder.color}` : readCssVar('--primary', '#0c58ab'),
            ...(parentKey ? { parent: parentKey } : {}),
          },
          classes: 'folder-compound',
        });
      }
    }

    for (const node of nodes) {
      const parentKey = groupByFolder && node.folder_id !== null && includedFolderIds.has(node.folder_id)
        ? `folder:${node.folder_id}`
        : undefined;
      const defaultColor = node.type === 'items' ? '#16a085' : '#0c58ab';
      const color = node.category_color ? `#${node.category_color}` : defaultColor;
      const classes = [
        node.type === 'items' ? 'node-resource' : 'node-experiment',
        ...(centerUid === node.uid ? ['node-center'] : []),
      ].join(' ');

      elements.push({
        data: {
          id: node.uid,
          label: truncateLabel(node.title || t('entity-default-title', 'Untitled')),
          fullTitle: node.title,
          nodeType: node.type,
          color,
          url: node.url,
          ...(parentKey ? { parent: parentKey } : {}),
        },
        classes,
      });
    }

    for (const edge of edges) {
      elements.push({
        data: {
          id: edge.id,
          source: edge.source,
          target: edge.target,
          relation: edge.relation,
        },
        classes: edge.relation === 'provenance' ? 'edge-provenance' : 'edge-link',
      });
    }

    return elements;
  }

  function buildLayoutOptions(chosen: LayoutMode): LayoutOptions {
    const animate = nodes.length <= 250;
    if (chosen === 'breadthfirst') {
      return {
        name: 'breadthfirst',
        directed: true,
        padding: 36,
        spacingFactor: 1.25,
        animate,
      };
    }
    if (chosen === 'concentric') {
      return {
        name: 'concentric',
        padding: 36,
        minNodeSpacing: 36,
        animate,
      };
    }
    if (chosen === 'circle') {
      return {
        name: 'circle',
        padding: 36,
        animate,
      };
    }
    if (chosen === 'grid') {
      return {
        name: 'grid',
        padding: 36,
        animate,
      };
    }
    return {
      name: 'cose',
      padding: 40,
      idealEdgeLength: () => 95,
      nodeOverlap: 20,
      nodeRepulsion: () => 6000,
      gravity: 0.35,
      animate,
    };
  }

  function renderCytoscape(): void {
    if (!canvasEl) return;

    if (cy) {
      cy.destroy();
      cy = null;
    }

    const fgColor = readCssVar('--mediumstrong', '#343434');
    const bgColor = readCssVar('--white', '#ffffff');
    const borderColor = readCssVar('--firstlevel', '#dbdbdb');
    const primaryColor = readCssVar('--primary', '#0c58ab');
    const edgeColor = readCssVar('--secondlevel', '#9aa0a6');

    const elements = buildElements();
    cy = cytoscape({
      container: canvasEl,
      elements,
      minZoom: 0.15,
      maxZoom: 3,
      style: [
        {
          selector: 'node',
          style: {
            'background-color': 'data(color)',
            'border-color': bgColor,
            'border-width': 2,
            color: fgColor,
            'font-size': 11,
            'font-weight': 600,
            label: 'data(label)',
            'text-valign': 'bottom',
            'text-halign': 'center',
            'text-margin-y': 5,
            'text-max-width': '120px',
            'text-wrap': 'ellipsis',
            'text-background-color': bgColor,
            'text-background-opacity': 0.85,
            'text-background-padding': '2px',
            'text-background-shape': 'roundrectangle',
            width: 30,
            height: 30,
          },
        },
        {
          selector: 'node.node-experiment',
          style: {
            shape: 'ellipse',
          },
        },
        {
          selector: 'node.node-resource',
          style: {
            shape: 'round-rectangle',
            width: 32,
            height: 26,
          },
        },
        {
          selector: 'node.node-center',
          style: {
            'border-color': primaryColor,
            'border-width': 4,
            width: 40,
            height: 40,
            'font-weight': 700,
          },
        },
        {
          selector: 'node.folder-compound',
          style: {
            'background-color': borderColor,
            'background-opacity': 0.2,
            'border-color': 'data(folderColor)',
            'border-style': 'dashed',
            'border-width': 2,
            color: fgColor,
            'font-size': 12,
            'font-weight': 700,
            padding: '18px',
            shape: 'round-rectangle',
            'text-valign': 'top',
            'text-halign': 'center',
            'text-margin-y': -6,
          },
        },
        {
          selector: 'edge.edge-link',
          style: {
            'curve-style': 'bezier',
            'line-color': edgeColor,
            'target-arrow-color': edgeColor,
            'target-arrow-shape': 'triangle',
            'arrow-scale': 0.85,
            width: 1.8,
            opacity: 0.85,
          },
        },
        {
          selector: 'edge.edge-provenance',
          style: {
            'curve-style': 'bezier',
            'line-color': primaryColor,
            'line-style': 'dashed',
            'target-arrow-color': primaryColor,
            'target-arrow-shape': 'vee',
            'arrow-scale': 0.85,
            width: 1.5,
            opacity: 0.75,
          },
        },
        {
          selector: '.is-dimmed',
          style: {
            opacity: 0.18,
          },
        },
        {
          selector: 'node.is-highlighted',
          style: {
            'border-color': primaryColor,
            'border-width': 3.5,
            opacity: 1,
          },
        },
        {
          selector: 'edge.is-highlighted',
          style: {
            'line-color': primaryColor,
            'target-arrow-color': primaryColor,
            width: 2.6,
            opacity: 1,
          },
        },
        {
          selector: 'node.is-search-match',
          style: {
            'border-color': '#f39c12',
            'border-width': 4,
          },
        },
      ],
    });

    cy.on('tap', 'node', event => {
      const target = event.target;
      if (target.data('isFolder')) return;
      selectNodeByUid(String(target.id()));
    });

    cy.on('dbltap', 'node', event => {
      const target = event.target;
      if (target.data('isFolder')) return;
      const url = target.data('url') as string | undefined;
      if (url) {
        window.location.assign(`/${url}`);
      }
    });

    cy.on('tap', event => {
      if (event.target === cy) {
        clearSelection();
      }
    });

    if (nodes.length > 0) {
      cy.layout(buildLayoutOptions(layoutMode)).run();
    }

    if (centerUid) {
      const center = nodes.find(n => n.uid === centerUid) ?? null;
      if (center && mode === 'global') {
        selectedNode = center;
        highlightNeighborhood(center.uid);
      }
    }
  }

  function highlightNeighborhood(uid: string): void {
    if (!cy) return;
    cy.elements().removeClass('is-dimmed is-highlighted');
    const el = cy.getElementById(uid);
    if (!el || el.empty()) return;
    const neighborhood = el.closedNeighborhood();
    cy.elements().not(neighborhood).not('.folder-compound').addClass('is-dimmed');
    neighborhood.addClass('is-highlighted');
  }

  function clearSelection(): void {
    selectedNode = null;
    cy?.elements().removeClass('is-dimmed is-highlighted');
  }

  function selectNodeByUid(uid: string): void {
    const found = nodes.find(n => n.uid === uid) ?? null;
    selectedNode = found;
    if (!found || !cy) return;
    highlightNeighborhood(uid);
    const el = cy.getElementById(uid);
    if (el && !el.empty()) {
      cy.animate({ center: { eles: el }, duration: 220 });
    }
  }

  function applySearchHighlight(focusFirst = false): void {
    if (!cy) return;
    cy.nodes().removeClass('is-search-match');
    const q = searchTerm.trim().toLocaleLowerCase();
    if (q === '') return;

    const matches = cy.nodes().filter(el => {
      if (el.data('isFolder')) return false;
      const title = String(el.data('fullTitle') ?? '').toLocaleLowerCase();
      return title.includes(q);
    });
    matches.addClass('is-search-match');
    if (focusFirst && matches.length > 0) {
      selectNodeByUid(String(matches[0].id()));
    }
  }

  async function fetchGraph(): Promise<void> {
    const seq = ++requestSeq;
    isLoading = true;
    errorMessage = '';

    const activeTypes: string[] = [];
    if (showExperiments) activeTypes.push('experiments');
    if (showItems) activeTypes.push('items');
    if (activeTypes.length === 0) {
      activeTypes.push('experiments', 'items');
      showExperiments = true;
      showItems = true;
    }

    const params: Record<string, string | number> = {
      types: activeTypes.join(','),
      include_provenance: includeProvenance ? 1 : 0,
      notifOnError: 0,
    };

    if (isLocalMode) {
      params['center_type'] = centerType;
      params['center_id'] = centerId;
      params['depth'] = depth;
      params['limit'] = mode === 'local' ? 120 : 300;
    } else {
      params['scope'] = scope;
      params['include_orphans'] = includeOrphans ? 1 : 0;
      params['limit'] = 300;
      if (selectedFolder !== '') {
        params['folder'] = selectedFolder;
        params['include_subfolders'] = 1;
      }
    }

    try {
      const data = await ApiC.getJson<GraphResponse>(Model.Graph, params);
      if (seq !== requestSeq) return;
      nodes = Array.isArray(data.nodes) ? data.nodes : [];
      edges = Array.isArray(data.edges) ? data.edges : [];
      graphFolders = Array.isArray(data.folders) ? data.folders : [];
      truncated = Boolean(data.meta?.truncated);
      centerUid = data.meta?.center_uid ?? null;
      selectedNode = null;
      renderCytoscape();
      if (searchTerm.trim() !== '') {
        applySearchHighlight(false);
      }
    } catch (err) {
      if (seq !== requestSeq) return;
      errorMessage = err instanceof Error ? err.message : t('error', 'Error');
      nodes = [];
      edges = [];
      graphFolders = [];
    } finally {
      if (seq === requestSeq) {
        isLoading = false;
      }
    }
  }

  function handleFocusNeighborhood(node: GraphNode): void {
    centerType = node.type;
    centerId = node.id;
    depth = 2;
    void fetchGraph();
  }

  function resetToGlobal(): void {
    centerType = '';
    centerId = 0;
    depth = 1;
    void fetchGraph();
  }

  function runLayout(): void {
    if (!cy || nodes.length === 0) return;
    cy.layout(buildLayoutOptions(layoutMode)).run();
  }

  function toggleGroupByFolder(): void {
    groupByFolder = !groupByFolder;
    renderCytoscape();
  }

  function zoomIn(): void {
    if (!cy) return;
    cy.zoom({ level: Math.min(3, cy.zoom() * 1.25), renderedPosition: { x: cy.width() / 2, y: cy.height() / 2 } });
  }

  function zoomOut(): void {
    if (!cy) return;
    cy.zoom({ level: Math.max(0.15, cy.zoom() / 1.25), renderedPosition: { x: cy.width() / 2, y: cy.height() / 2 } });
  }

  function fitGraph(): void {
    cy?.fit(undefined, 36);
  }

  function exportPng(): void {
    if (!cy) return;
    const dataUrl = cy.png({
      full: true,
      scale: 2,
      bg: readCssVar('--white', '#ffffff'),
    });
    const link = document.createElement('a');
    link.href = dataUrl;
    link.download = 'elabftw-relation-graph.png';
    link.click();
  }

  onMount(() => {
    void fetchGraph();
  });

  onDestroy(() => {
    cy?.destroy();
    cy = null;
  });
</script>

<div class='relation-graph-shell' class:is-local={mode === 'local'}>
  <div class='graph-toolbar'>
    {#if !isLocalMode}
      <div class='graph-toolbar-group'>
        <select
          class='form-control form-control-sm'
          aria-label={t('graph-scope', 'Scope')}
          bind:value={scope}
          onchange={() => void fetchGraph()}
        >
          {#if !isAnon}
            <option value='1'>{t('graph-scope-mine', 'My entries')}</option>
          {/if}
          <option value='2'>{t('graph-scope-team', 'Team')}</option>
          <option value='3'>{t('graph-scope-all', 'All readable')}</option>
        </select>

        {#if teamFolders.length > 0}
          <select
            class='form-control form-control-sm'
            aria-label={t('folders', 'Folders')}
            bind:value={selectedFolder}
            onchange={() => void fetchGraph()}
          >
            <option value=''>{t('graph-all-folders', 'All folders')}</option>
            {#each teamFolders as folder (folder.id)}
              <option value={String(folder.id)}>{folder.full_path}</option>
            {/each}
          </select>
        {/if}

        <label class='graph-toggle-pill'>
          <input type='checkbox' bind:checked={showExperiments} onchange={() => void fetchGraph()} />
          <i class='fas fa-flask fa-fw' aria-hidden='true'></i>
          <span>{t('team-switcher-experiments', 'Experiments')}</span>
        </label>

        <label class='graph-toggle-pill'>
          <input type='checkbox' bind:checked={showItems} onchange={() => void fetchGraph()} />
          <i class='fas fa-cubes-stacked fa-fw' aria-hidden='true'></i>
          <span>{t('team-switcher-resources', 'Resources')}</span>
        </label>

        <label class='graph-toggle-pill'>
          <input type='checkbox' bind:checked={includeOrphans} onchange={() => void fetchGraph()} />
          <span>{t('graph-show-unlinked', 'Show unlinked')}</span>
        </label>
      </div>
    {:else}
      <div class='graph-toolbar-group'>
        <label class='graph-depth-label'>
          <span>{t('graph-depth', 'Depth')}</span>
          <select
            class='form-control form-control-sm'
            bind:value={depth}
            onchange={() => void fetchGraph()}
          >
            <option value={1}>1 {t('graph-hop', 'hop')}</option>
            <option value={2}>2 {t('graph-hops', 'hops')}</option>
            <option value={3}>3 {t('graph-hops', 'hops')}</option>
          </select>
        </label>

        {#if mode === 'global'}
          <button type='button' class='btn btn-sm btn-secondary' onclick={resetToGlobal}>
            <i class='fas fa-arrow-left fa-fw mr-1' aria-hidden='true'></i>
            {t('graph-back-to-global', 'Full team graph')}
          </button>
        {:else}
          <a class='btn btn-sm btn-secondary' href={fullGraphUrl}>
            <i class='fas fa-up-right-from-square fa-fw mr-1' aria-hidden='true'></i>
            {t('graph-open-full', 'Open in full graph')}
          </a>
        {/if}
      </div>
    {/if}

    <div class='graph-toolbar-group graph-toolbar-right'>
      {#if graphFolders.length > 0}
        <label class='graph-toggle-pill'>
          <input type='checkbox' checked={groupByFolder} onchange={toggleGroupByFolder} />
          <i class='fas fa-folder-tree fa-fw' aria-hidden='true'></i>
          <span>{t('graph-group-by-folder', 'Group by folder')}</span>
        </label>
      {/if}

      <label class='graph-toggle-pill'>
        <input type='checkbox' bind:checked={includeProvenance} onchange={() => void fetchGraph()} />
        <span>{t('graph-show-provenance', 'Show copies')}</span>
      </label>

      <select
        class='form-control form-control-sm'
        aria-label={t('graph-layout', 'Layout')}
        bind:value={layoutMode}
        onchange={runLayout}
      >
        <option value='cose'>{t('graph-layout-force', 'Force-directed')}</option>
        <option value='breadthfirst'>{t('graph-layout-hierarchy', 'Hierarchical')}</option>
        <option value='concentric'>{t('graph-layout-concentric', 'Concentric')}</option>
        <option value='circle'>{t('graph-layout-circle', 'Circle')}</option>
        <option value='grid'>{t('graph-layout-grid', 'Grid')}</option>
      </select>

      {#if mode === 'global'}
        <input
          type='search'
          class='form-control form-control-sm graph-search-input'
          placeholder={t('graph-find-node', 'Find node…')}
          aria-label={t('graph-find-node', 'Find node…')}
          bind:value={searchTerm}
          oninput={() => applySearchHighlight(false)}
          onkeydown={(event) => {
            if (event.key === 'Enter') {
              event.preventDefault();
              applySearchHighlight(true);
            }
          }}
        />
      {/if}

      <div class='btn-group btn-group-sm' role='group' aria-label={t('graph-zoom-controls', 'Zoom controls')}>
        <button type='button' class='btn btn-secondary' title={t('graph-zoom-in', 'Zoom in')} aria-label={t('graph-zoom-in', 'Zoom in')} onclick={zoomIn}>
          <i class='fas fa-magnifying-glass-plus fa-fw' aria-hidden='true'></i>
        </button>
        <button type='button' class='btn btn-secondary' title={t('graph-zoom-out', 'Zoom out')} aria-label={t('graph-zoom-out', 'Zoom out')} onclick={zoomOut}>
          <i class='fas fa-magnifying-glass-minus fa-fw' aria-hidden='true'></i>
        </button>
        <button type='button' class='btn btn-secondary' title={t('graph-fit', 'Fit view')} aria-label={t('graph-fit', 'Fit view')} onclick={fitGraph}>
          <i class='fas fa-expand fa-fw' aria-hidden='true'></i>
        </button>
        <button type='button' class='btn btn-secondary' title={t('graph-export-png', 'Export PNG')} aria-label={t('graph-export-png', 'Export PNG')} onclick={exportPng}>
          <i class='fas fa-download fa-fw' aria-hidden='true'></i>
        </button>
      </div>
    </div>
  </div>

  <div class='graph-stage'>
    <div class='graph-canvas' bind:this={canvasEl}></div>

    {#if isLoading}
      <div class='graph-overlay'>
        <i class='fas fa-spinner fa-spin fa-fw mr-2' aria-hidden='true'></i>
        <span>{t('loading', 'Loading')}…</span>
      </div>
    {:else if errorMessage}
      <div class='graph-overlay graph-overlay-error'>
        <i class='fas fa-triangle-exclamation fa-fw mr-2' aria-hidden='true'></i>
        <span>{errorMessage}</span>
      </div>
    {:else if nodes.length === 0}
      <div class='graph-overlay'>
        <div class='graph-empty-state'>
          <i class='fas fa-diagram-project fa-2x mb-2' aria-hidden='true'></i>
          <p class='mb-2'>{t('graph-empty', 'No linked entries match the current filters.')}</p>
          {#if !isLocalMode && !includeOrphans}
            <button
              type='button'
              class='btn btn-sm btn-primary'
              onclick={() => {
                includeOrphans = true;
                void fetchGraph();
              }}
            >
              {t('graph-show-unlinked', 'Show unlinked')}
            </button>
          {/if}
        </div>
      </div>
    {/if}

    {#if selectedNode}
      <GraphInspector
        node={selectedNode}
        allNodes={nodes}
        allEdges={edges}
        onSelectNode={selectNodeByUid}
        onFocusNeighborhood={handleFocusNeighborhood}
        onClose={clearSelection}
      />
    {/if}
  </div>

  <div class='graph-footer'>
    <div class='graph-legend'>
      <span class='graph-legend-item'>
        <span class='graph-legend-shape is-experiment' aria-hidden='true'></span>
        {t('experiment', 'Experiment')}
      </span>
      <span class='graph-legend-item'>
        <span class='graph-legend-shape is-resource' aria-hidden='true'></span>
        {t('item', 'Resource')}
      </span>
      <span class='graph-legend-item'>
        <span class='graph-legend-line' aria-hidden='true'></span>
        {t('graph-link-edge', 'Link')}
      </span>
      {#if includeProvenance}
        <span class='graph-legend-item'>
          <span class='graph-legend-line is-dashed' aria-hidden='true'></span>
          {t('graph-provenance', 'Copy')}
        </span>
      {/if}
    </div>

    <div class='graph-stats'>
      <span>{nodes.length} {t('graph-nodes', 'nodes')} · {edges.length} {t('graph-edges', 'edges')}</span>
      {#if truncated}
        <span class='badge badge-warning ml-2'>{t('graph-truncated', 'Result truncated — narrow filters to see more')}</span>
      {/if}
    </div>
  </div>
</div>
