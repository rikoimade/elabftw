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
  import { onDestroy, onMount, untrack } from 'svelte';
  import { ApiC } from '../api';
  import i18next from '../i18n';
  import { Model } from '../interfaces';
  import type { FolderItem } from '../interfaces';
  import { notify } from '../notify';
  import type { GraphEdge, GraphFolder, GraphNode, GraphResponse } from '../graph';
  import GraphInspector from './GraphInspector.svelte';

  type LayoutMode = 'cose' | 'breadthfirst' | 'concentric' | 'circle' | 'grid';
  type CanvasToolMode = 'wire' | 'move';

  interface PendingWireDrag {
    sourceUids: string[];
    startX: number;
    startY: number;
  }

  interface ActiveWireDrag {
    sourceUids: string[];
    cursorX: number;
    cursorY: number;
    hoverTargetUid: string | null;
  }

  interface BoxSelectState {
    startX: number;
    startY: number;
    currentX: number;
    currentY: number;
    additive: boolean;
    active: boolean;
  }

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

  let stageEl = $state<HTMLDivElement | null>(null);
  let canvasEl = $state<HTMLDivElement | null>(null);
  let cy: Core | null = null;

  // Query state
  let scope = $state<string>('2');
  let showExperiments = $state<boolean>(true);
  let showItems = $state<boolean>(true);
  let selectedFolder = $state<string>(untrack(() => initialFolder));
  let includeOrphans = $state<boolean>(false);
  let includeProvenance = $state<boolean>(false);
  let groupByFolder = $state<boolean>(false);
  let layoutMode = $state<LayoutMode>('cose');
  let searchTerm = $state<string>('');

  // Local focus state (also used in global page when clicking "Focus neighborhood")
  let centerType = $state<string>(untrack(() => initialCenterType));
  let centerId = $state<number>(untrack(() => initialCenterId));
  let depth = $state<number>(untrack(() => initialDepth));

  // Loaded data
  let nodes = $state<GraphNode[]>([]);
  let edges = $state<GraphEdge[]>([]);
  let graphFolders = $state<GraphFolder[]>([]);
  let truncated = $state<boolean>(false);
  let centerUid = $state<string | null>(null);
  let selectedNode = $state<GraphNode | null>(null);
  let selectedEdge = $state<GraphEdge | null>(null);
  let selectedNodeUids = $state<string[]>([]);
  let isLoading = $state<boolean>(false);
  let errorMessage = $state<string>('');
  let requestSeq = 0;

  // Interactive wire-canvas state (default to Move / Pan for comfortable navigation)
  let toolMode = $state<CanvasToolMode>('move');
  let wireBidirectional = $state<boolean>(false);
  let activeWireDrag = $state<ActiveWireDrag | null>(null);
  let boxSelect = $state<BoxSelectState | null>(null);
  let spacePressed = $state<boolean>(false);
  let isMutatingLinks = $state<boolean>(false);

  // Non-reactive gesture tracking refs
  let pendingWireDrag: PendingWireDrag | null = null;
  let activePan: { lastX: number; lastY: number; moved: boolean } | null = null;
  let preClickSelectedUids = new Set<string>();
  let justFinishedDrag = false;
  let tempMoveNode = false;
  let suppressNextContextMenu = false;

  // Batch wire composer (1-to-N, N-to-1, N-to-M)
  let showBatchBar = $state<boolean>(false);
  let batchSourceUids = $state<string[]>([]);
  let batchTargetUids = $state<string[]>([]);

  // "+ Add entry" popover state
  let showAddNodePopover = $state<boolean>(false);
  let addNodeQuery = $state<string>('');
  let addNodeResults = $state<GraphNode[]>([]);
  let isSearchingAddNode = $state<boolean>(false);
  let addNodeTimer: number | undefined;

  const isLocalMode = $derived(mode === 'local' || (centerType !== '' && centerId > 0));
  const canEditCanvas = $derived(!isAnon);

  const nodesByUid = $derived.by(() => {
    const map = new Map<string, GraphNode>();
    for (const item of nodes) {
      map.set(item.uid, item);
    }
    return map;
  });

  const existingEdgeKeys = $derived.by(() => {
    const set = new Set<string>();
    for (const edge of edges) {
      if (edge.relation !== 'provenance') {
        set.add(`${edge.source}->${edge.target}`);
      }
    }
    return set;
  });

  const fullGraphUrl = $derived.by(() => {
    if (centerType && centerId > 0) {
      return `/graph.php?center_type=${encodeURIComponent(centerType)}&center_id=${centerId}&depth=${depth}`;
    }
    return '/graph.php';
  });

  const batchPreview = $derived.by(() => {
    const pairs = computeLinkPairs(batchSourceUids, batchTargetUids, wireBidirectional);
    const sCount = batchSourceUids.length;
    const tCount = batchTargetUids.length;
    let cardinality = '';
    if (sCount === 1 && tCount === 1) cardinality = '1 → 1';
    else if (sCount === 1 && tCount > 1) cardinality = `1 → ${tCount}`;
    else if (sCount > 1 && tCount === 1) cardinality = `${sCount} → 1`;
    else if (sCount > 1 && tCount > 1) cardinality = `${sCount} → ${tCount}`;
    if (cardinality && wireBidirectional) {
      cardinality = cardinality.replace('→', '↔');
    }
    return {
      newCount: pairs.creatable.length,
      readonlySkipped: pairs.readonlySkipped,
      cardinality,
    };
  });

  // Live SVG Bezier wires during drag (supports 1->1, 1->N, N->1, N->M previews)
  const previewWirePaths = $derived.by((): Array<{ key: string; d: string; snapped: boolean }> => {
    if (!activeWireDrag || !cy) return [];
    const { sourceUids, cursorX, cursorY, hoverTargetUid } = activeWireDrag;
    const targetUids = hoverTargetUid ? resolveDropTargets(sourceUids, hoverTargetUid) : [];
    const paths: Array<{ key: string; d: string; snapped: boolean }> = [];

    for (const srcUid of sourceUids) {
      const srcEl = cy.getElementById(srcUid);
      if (!srcEl || srcEl.empty()) continue;
      const p1 = srcEl.renderedPosition();

      if (targetUids.length > 0) {
        for (const tgtUid of targetUids) {
          if (tgtUid === srcUid) continue;
          const tgtEl = cy.getElementById(tgtUid);
          if (!tgtEl || tgtEl.empty()) continue;
          const p2 = tgtEl.renderedPosition();
          const dist = Math.hypot(p2.x - p1.x, p2.y - p1.y);
          const pad = Math.min(18, Math.max(0, dist - 8));
          const ux = dist > 0 ? (p2.x - p1.x) / dist : 0;
          const uy = dist > 0 ? (p2.y - p1.y) / dist : 0;
          const endX = p2.x - ux * pad;
          const endY = p2.y - uy * pad;
          paths.push({
            key: `${srcUid}->${tgtUid}`,
            d: buildBezierPath(p1.x, p1.y, endX, endY),
            snapped: true,
          });
        }
      } else {
        paths.push({
          key: `${srcUid}->cursor`,
          d: buildBezierPath(p1.x, p1.y, cursorX, cursorY),
          snapped: false,
        });
      }
    }

    return paths;
  });

  const activeWireBadge = $derived.by((): { x: number; y: number; text: string; snapped: boolean } | null => {
    if (!activeWireDrag) return null;
    const { sourceUids, cursorX, cursorY, hoverTargetUid } = activeWireDrag;
    const arrow = wireBidirectional ? '↔' : '→';
    if (hoverTargetUid) {
      const targetUids = resolveDropTargets(sourceUids, hoverTargetUid).filter(uid => !sourceUids.includes(uid));
      if (targetUids.length > 0) {
        const text = sourceUids.length === 1 && targetUids.length === 1
          ? `${truncateLabel(nodesByUid.get(sourceUids[0])?.title ?? '', 18)} ${arrow} ${truncateLabel(nodesByUid.get(targetUids[0])?.title ?? '', 18)}`
          : `${sourceUids.length} ${arrow} ${targetUids.length}`;
        return { x: cursorX + 14, y: cursorY - 14, text, snapped: true };
      }
    }
    const label = sourceUids.length > 1
      ? `${sourceUids.length} ${arrow} ?`
      : `${truncateLabel(nodesByUid.get(sourceUids[0])?.title ?? '', 18)} ${arrow}`;
    return { x: cursorX + 14, y: cursorY - 14, text: label, snapped: false };
  });

  const marqueeRect = $derived.by(() => {
    if (!boxSelect || !boxSelect.active) return null;
    return {
      left: Math.min(boxSelect.startX, boxSelect.currentX),
      top: Math.min(boxSelect.startY, boxSelect.currentY),
      width: Math.abs(boxSelect.currentX - boxSelect.startX),
      height: Math.abs(boxSelect.currentY - boxSelect.startY),
    };
  });

  const selectedEdgeMeta = $derived.by(() => {
    if (!selectedEdge) return null;
    const src = nodesByUid.get(selectedEdge.source) ?? null;
    const tgt = nodesByUid.get(selectedEdge.target) ?? null;
    const reverseEdge = selectedEdge.relation === 'provenance'
      ? null
      : (edges.find(e => e.relation !== 'provenance' && e.source === selectedEdge.target && e.target === selectedEdge.source) ?? null);
    return {
      edge: selectedEdge,
      src,
      tgt,
      reverseEdge,
      isBidirectional: reverseEdge !== null,
      canWriteSrc: Boolean(src?.has_write_access),
      canWriteTgt: Boolean(tgt?.has_write_access),
    };
  });

  function buildBezierPath(x1: number, y1: number, x2: number, y2: number): string {
    const dx = Math.abs(x2 - x1);
    const dy = Math.abs(y2 - y1);
    const offset = Math.max(36, Math.min(140, Math.hypot(dx, dy) * 0.35));
    const cx1 = x1 + (x2 >= x1 ? offset : -offset);
    const cx2 = x2 - (x2 >= x1 ? offset : -offset);
    return `M ${x1} ${y1} C ${cx1} ${y1}, ${cx2} ${y2}, ${x2} ${y2}`;
  }

  function readCssVar(name: string, fallback: string): string {
    const value = getComputedStyle(document.documentElement).getPropertyValue(name).trim();
    return value || fallback;
  }

  function truncateLabel(text: string, maxLen = 28): string {
    const trimmed = text.trim();
    if (trimmed.length <= maxLen) return trimmed;
    return `${trimmed.slice(0, maxLen - 1)}…`;
  }

  function relationForPair(src: GraphNode, tgt: GraphNode): { table: GraphEdge['relation']; prefix: string; subModel: string } {
    if (src.type === 'experiments' && tgt.type === 'experiments') {
      return { table: 'experiments2experiments', prefix: 'e2e', subModel: 'experiments_links' };
    }
    if (src.type === 'experiments' && tgt.type === 'items') {
      return { table: 'experiments2items', prefix: 'e2i', subModel: 'items_links' };
    }
    if (src.type === 'items' && tgt.type === 'experiments') {
      return { table: 'items2experiments', prefix: 'i2e', subModel: 'experiments_links' };
    }
    return { table: 'items2items', prefix: 'i2i', subModel: 'items_links' };
  }

  function computeLinkPairs(
    sourceUids: string[],
    targetUids: string[],
    bidirectional: boolean,
  ): { creatable: Array<{ src: GraphNode; tgt: GraphNode }>; readonlySkipped: number } {
    const creatable: Array<{ src: GraphNode; tgt: GraphNode }> = [];
    const queued = new Set<string>();
    let readonlySkipped = 0;

    const consider = (srcUid: string, tgtUid: string): void => {
      if (srcUid === tgtUid) return;
      const key = `${srcUid}->${tgtUid}`;
      if (existingEdgeKeys.has(key) || queued.has(key)) return;
      const src = nodesByUid.get(srcUid);
      const tgt = nodesByUid.get(tgtUid);
      if (!src || !tgt) return;
      if (!src.has_write_access) {
        readonlySkipped += 1;
        return;
      }
      queued.add(key);
      creatable.push({ src, tgt });
    };

    for (const sUid of sourceUids) {
      for (const tUid of targetUids) {
        consider(sUid, tUid);
        if (bidirectional) {
          consider(tUid, sUid);
        }
      }
    }

    return { creatable, readonlySkipped };
  }

  function resolveDropTargets(sourceUids: string[], hoverTargetUid: string): string[] {
    if (batchTargetUids.length > 1 && batchTargetUids.includes(hoverTargetUid)) {
      return batchTargetUids.filter(uid => !sourceUids.includes(uid));
    }
    if (
      selectedNodeUids.length > 1
      && selectedNodeUids.includes(hoverTargetUid)
      && !sourceUids.includes(hoverTargetUid)
    ) {
      return selectedNodeUids.filter(uid => !sourceUids.includes(uid));
    }
    return [hoverTargetUid];
  }

  function syncBatchNodeClasses(): void {
    if (!cy) return;
    cy.nodes().removeClass('is-batch-source is-batch-target');
    for (const uid of batchSourceUids) {
      cy.getElementById(uid).addClass('is-batch-source');
    }
    for (const uid of batchTargetUids) {
      cy.getElementById(uid).addClass('is-batch-target');
    }
  }

  function setToolMode(next: CanvasToolMode): void {
    if (next === 'wire' && !canEditCanvas) return;
    toolMode = next;
    activeWireDrag = null;
    pendingWireDrag = null;
    boxSelect = null;
    if (cy) {
      cy.autoungrabify(next === 'wire');
      cy.userPanningEnabled(next === 'move');
      cy.boxSelectionEnabled(next === 'move');
      cy.nodes().removeClass('is-wire-source is-wire-target is-marquee-hit');
    }
  }

  function findNodeAtStagePoint(x: number, y: number, excludeSingleSourceUids?: string[]): string | null {
    if (!cy) return null;
    let bestUid: string | null = null;
    let bestDist = Infinity;
    cy.nodes().forEach(el => {
      if (el.data('isFolder')) return;
      const uid = String(el.id());
      if (excludeSingleSourceUids && excludeSingleSourceUids.length === 1 && excludeSingleSourceUids[0] === uid) {
        return;
      }
      const pos = el.renderedPosition();
      const radius = Math.max(el.renderedOuterWidth(), el.renderedOuterHeight()) / 2 + 10;
      const dist = Math.hypot(x - pos.x, y - pos.y);
      if (dist <= radius && dist < bestDist) {
        bestDist = dist;
        bestUid = uid;
      }
    });
    return bestUid;
  }

  function highlightEdgePair(edge: GraphEdge): void {
    if (!cy) return;
    cy.elements().removeClass('is-dimmed is-highlighted');
    cy.getElementById(edge.id).addClass('is-highlighted');
    if (edge.relation !== 'provenance') {
      const rev = edges.find(e => e.relation !== 'provenance' && e.source === edge.target && e.target === edge.source);
      if (rev) {
        cy.getElementById(rev.id).addClass('is-highlighted');
      }
    }
  }

  function buildNodeElement(node: GraphNode, includedFolderIds: Set<number>): ElementDefinition {
    const parentKey = groupByFolder && node.folder_id !== null && includedFolderIds.has(node.folder_id)
      ? `folder:${node.folder_id}`
      : undefined;
    const defaultColor = node.type === 'items' ? '#16a085' : '#0c58ab';
    const color = node.category_color ? `#${node.category_color}` : defaultColor;
    const classes = [
      node.type === 'items' ? 'node-resource' : 'node-experiment',
      ...(centerUid === node.uid ? ['node-center'] : []),
      ...(node.has_write_access ? ['node-writable'] : ['node-readonly']),
    ].join(' ');

    return {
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
    };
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
      elements.push(buildNodeElement(node, includedFolderIds));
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

  function getStageCoords(nativeEvent: MouseEvent | PointerEvent | TouchEvent): { x: number; y: number } {
    const rect = stageEl?.getBoundingClientRect();
    let clientX = 0;
    let clientY = 0;
    if ('touches' in nativeEvent && nativeEvent.touches.length > 0) {
      clientX = nativeEvent.touches[0].clientX;
      clientY = nativeEvent.touches[0].clientY;
    } else if ('clientX' in nativeEvent) {
      clientX = nativeEvent.clientX;
      clientY = nativeEvent.clientY;
    }
    return {
      x: clientX - (rect?.left ?? 0),
      y: clientY - (rect?.top ?? 0),
    };
  }

  function emitChatGraphContext(uids: string[]): void {
    const active = uids.length === 1 ? (nodesByUid.get(uids[0]) ?? null) : null;
    window.dispatchEvent(new CustomEvent('elab:chat-context-change', {
      detail: {
        selectedUids: uids,
        activeNode: active ? { type: active.type, id: active.id, title: active.title } : null,
      },
    }));
  }

  function syncSelectedUidsFromCy(): void {
    if (!cy) {
      selectedNodeUids = [];
      emitChatGraphContext([]);
      return;
    }
    selectedNodeUids = cy
      .nodes(':selected')
      .filter(el => !el.data('isFolder'))
      .map(el => String(el.id()));
    emitChatGraphContext(selectedNodeUids);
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
    const greenColor = readCssVar('--green', '#27ae60');

    const elements = buildElements();
    cy = cytoscape({
      container: canvasEl,
      elements,
      minZoom: 0.15,
      maxZoom: 3,
      userPanningEnabled: toolMode === 'move',
      boxSelectionEnabled: toolMode === 'move',
      selectionType: 'single',
      autoungrabify: toolMode === 'wire',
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
          selector: 'node:selected',
          style: {
            'overlay-color': primaryColor,
            'overlay-opacity': 0.18,
            'overlay-padding': 6,
            'border-color': primaryColor,
            'border-width': 3,
          },
        },
        {
          selector: 'node.is-batch-source',
          style: {
            'border-color': primaryColor,
            'border-width': 4,
            'overlay-color': primaryColor,
            'overlay-opacity': 0.2,
            'overlay-padding': 7,
          },
        },
        {
          selector: 'node.is-batch-target',
          style: {
            'border-color': greenColor,
            'border-width': 4,
            'overlay-color': greenColor,
            'overlay-opacity': 0.22,
            'overlay-padding': 7,
          },
        },
        {
          selector: 'node.is-wire-source',
          style: {
            'border-color': primaryColor,
            'border-width': 4,
            'overlay-color': primaryColor,
            'overlay-opacity': 0.28,
            'overlay-padding': 8,
          },
        },
        {
          selector: 'node.is-wire-target',
          style: {
            'border-color': greenColor,
            'border-width': 4,
            'overlay-color': greenColor,
            'overlay-opacity': 0.3,
            'overlay-padding': 9,
          },
        },
        {
          selector: 'node.is-marquee-hit',
          style: {
            'border-color': primaryColor,
            'border-width': 3,
            'overlay-color': primaryColor,
            'overlay-opacity': 0.22,
            'overlay-padding': 7,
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
            'control-point-step-size': 36,
            'line-color': edgeColor,
            'target-arrow-color': edgeColor,
            'target-arrow-shape': 'triangle',
            'arrow-scale': 1.0,
            width: 2.4,
            opacity: 0.88,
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
          selector: 'edge:selected',
          style: {
            'line-color': primaryColor,
            'target-arrow-color': primaryColor,
            width: 3.4,
            opacity: 1,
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
            width: 2.8,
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

    cy.on('select unselect', 'node', () => {
      syncSelectedUidsFromCy();
    });

    // Empty-canvas mousedown: left-drag = marquee box selection (in Wire & Select mode);
    // Space+drag / middle-drag / right-drag = smooth canvas pan.
    cy.on('mousedown', event => {
      if (event.target !== cy) return;
      const orig = event.originalEvent as MouseEvent | undefined;
      if (!orig) return;

      if (spacePressed || orig.button === 1 || orig.button === 2) {
        orig.preventDefault();
        activePan = { lastX: orig.clientX, lastY: orig.clientY, moved: false };
        return;
      }

      if (orig.button === 0 && toolMode === 'wire') {
        const pos = getStageCoords(orig);
        boxSelect = {
          startX: pos.x,
          startY: pos.y,
          currentX: pos.x,
          currentY: pos.y,
          additive: Boolean(orig.shiftKey || orig.metaKey || orig.ctrlKey),
          active: false,
        };
      }
    });

    // Node mousedown: snapshot selection (for deterministic Shift+click), support Alt+drag to move,
    // and arm drag-to-wire so dragging from A to B connects A -> B.
    cy.on('mousedown', 'node', event => {
      const target = event.target;
      if (target.data('isFolder')) return;
      const orig = event.originalEvent as MouseEvent | undefined;
      preClickSelectedUids = new Set(selectedNodeUids);

      if (!orig || orig.button !== 0) return;

      // Shift/Cmd/Ctrl+click is reserved strictly for individual node selection toggling
      if (orig.shiftKey || orig.metaKey || orig.ctrlKey) return;

      // Space+drag pans even if initiated on top of a node
      if (spacePressed) {
        orig.preventDefault();
        activePan = { lastX: orig.clientX, lastY: orig.clientY, moved: false };
        return;
      }

      // In Wire & Select mode, Alt+drag temporarily unlocks node repositioning
      if (toolMode === 'wire' && orig.altKey) {
        tempMoveNode = true;
        cy?.autoungrabify(false);
        return;
      }

      if (!canEditCanvas) return;

      // In Wire & Select mode (default), dragging from a node connects a directional wire
      // In Move / Pan mode, Alt+drag also allows quick wiring
      const wantsWire = toolMode === 'wire' || (toolMode === 'move' && orig.altKey);
      if (!wantsWire) return;

      const uid = String(target.id());
      const sourceUids = selectedNodeUids.length > 1 && selectedNodeUids.includes(uid)
        ? [...selectedNodeUids]
        : [uid];

      const pos = getStageCoords(orig);
      pendingWireDrag = {
        sourceUids,
        startX: pos.x,
        startY: pos.y,
      };
    });

    cy.on('tap', 'node', event => {
      if (justFinishedDrag || activeWireDrag) return;
      const target = event.target;
      if (target.data('isFolder')) return;
      const uid = String(target.id());
      const orig = event.originalEvent as MouseEvent | undefined;

      if (orig?.shiftKey || orig?.metaKey || orig?.ctrlKey) {
        const next = new Set(preClickSelectedUids);
        if (next.has(uid)) {
          next.delete(uid);
        } else {
          next.add(uid);
        }
        // Apply after Cytoscape's synchronous tap/mouseup selection finishes so it never double-toggles
        window.setTimeout(() => {
          if (cy) {
            cy.batch(() => {
              cy.nodes().forEach(n => {
                if (n.data('isFolder')) return;
                if (next.has(String(n.id()))) {
                  n.select();
                } else {
                  n.unselect();
                }
              });
            });
            cy.elements().removeClass('is-dimmed is-highlighted');
            syncSelectedUidsFromCy();
          }
          selectedEdge = null;
          selectedNode = null;
        }, 0);
        return;
      }

      selectedEdge = null;
      selectNodeByUid(uid, false);
    });

    cy.on('tap', 'edge', event => {
      if (justFinishedDrag || activeWireDrag) return;
      const edgeId = String(event.target.id());
      const found = edges.find(e => e.id === edgeId) ?? null;
      selectedNode = null;
      selectedEdge = found;
      if (found) {
        highlightEdgePair(found);
      } else {
        cy?.elements().removeClass('is-dimmed is-highlighted');
      }
    });

    cy.on('dbltap', 'node', event => {
      if (justFinishedDrag || activeWireDrag) return;
      const orig = event.originalEvent as MouseEvent | undefined;
      if (orig?.shiftKey || orig?.metaKey || orig?.ctrlKey || orig?.altKey) return;
      const target = event.target;
      if (target.data('isFolder')) return;
      const url = target.data('url') as string | undefined;
      if (url) {
        window.location.assign(`/${url}`);
      }
    });

    cy.on('tap', event => {
      if (justFinishedDrag) return;
      if (event.target === cy) {
        clearSelection();
      }
    });

    if (nodes.length > 0) {
      cy.layout(buildLayoutOptions(layoutMode)).run();
    }

    syncBatchNodeClasses();

    if (centerUid) {
      const center = nodes.find(n => n.uid === centerUid) ?? null;
      if (center && mode === 'global') {
        selectedNode = center;
        highlightNeighborhood(center.uid);
      }
    }
  }

  function handleWindowPointerMove(event: PointerEvent): void {
    // 1. Space / middle / right-button canvas panning
    if (activePan && cy) {
      const dx = event.clientX - activePan.lastX;
      const dy = event.clientY - activePan.lastY;
      if (Math.hypot(dx, dy) > 1) {
        activePan.moved = true;
      }
      cy.panBy({ x: dx, y: dy });
      activePan.lastX = event.clientX;
      activePan.lastY = event.clientY;
      return;
    }

    // 2. Marquee box selection on empty canvas drag
    if (boxSelect) {
      const pos = getStageCoords(event);
      const active = boxSelect.active || Math.hypot(pos.x - boxSelect.startX, pos.y - boxSelect.startY) >= 5;
      boxSelect = {
        ...boxSelect,
        currentX: pos.x,
        currentY: pos.y,
        active,
      };
      if (active && cy) {
        const minX = Math.min(boxSelect.startX, pos.x);
        const maxX = Math.max(boxSelect.startX, pos.x);
        const minY = Math.min(boxSelect.startY, pos.y);
        const maxY = Math.max(boxSelect.startY, pos.y);
        cy.nodes().forEach(el => {
          if (el.data('isFolder')) return;
          const rp = el.renderedPosition();
          if (rp.x >= minX && rp.x <= maxX && rp.y >= minY && rp.y <= maxY) {
            el.addClass('is-marquee-hit');
          } else {
            el.removeClass('is-marquee-hit');
          }
        });
      }
      return;
    }

    // 3. Promote pending node drag into live directional wire once moved >= 6px
    if (pendingWireDrag) {
      const pos = getStageCoords(event);
      if (Math.hypot(pos.x - pendingWireDrag.startX, pos.y - pendingWireDrag.startY) >= 6) {
        const pending = pendingWireDrag;
        pendingWireDrag = null;
        const hasWritable = pending.sourceUids.some(sUid => nodesByUid.get(sUid)?.has_write_access);
        if (!hasWritable) {
          notify.error(t('graph-no-writable-source', 'You do not have write permission on the source entry.'));
          return;
        }
        if (toolMode === 'move') {
          cy?.autoungrabify(true);
        }
        const hoverUid = findNodeAtStagePoint(pos.x, pos.y, pending.sourceUids);
        activeWireDrag = {
          sourceUids: pending.sourceUids,
          cursorX: pos.x,
          cursorY: pos.y,
          hoverTargetUid: hoverUid,
        };
        cy?.nodes().removeClass('is-wire-source is-wire-target');
        for (const sUid of pending.sourceUids) {
          cy?.getElementById(sUid).addClass('is-wire-source');
        }
        if (hoverUid) {
          for (const tUid of resolveDropTargets(pending.sourceUids, hoverUid)) {
            cy?.getElementById(tUid).addClass('is-wire-target');
          }
        }
      }
      return;
    }

    // 4. Update active wire drag cursor & magnetic target snapping
    if (!activeWireDrag) return;
    const pos = getStageCoords(event);
    const hoverUid = findNodeAtStagePoint(pos.x, pos.y, activeWireDrag.sourceUids);
    if (hoverUid !== activeWireDrag.hoverTargetUid) {
      cy?.nodes().removeClass('is-wire-target');
      if (hoverUid) {
        for (const tUid of resolveDropTargets(activeWireDrag.sourceUids, hoverUid)) {
          cy?.getElementById(tUid).addClass('is-wire-target');
        }
      }
    }
    activeWireDrag = {
      ...activeWireDrag,
      cursorX: pos.x,
      cursorY: pos.y,
      hoverTargetUid: hoverUid,
    };
  }

  async function handleWindowPointerUp(): Promise<void> {
    if (tempMoveNode) {
      tempMoveNode = false;
      cy?.autoungrabify(toolMode === 'wire');
    }

    if (activePan) {
      if (activePan.moved) {
        suppressNextContextMenu = true;
        justFinishedDrag = true;
        window.setTimeout(() => {
          justFinishedDrag = false;
          suppressNextContextMenu = false;
        }, 50);
      }
      activePan = null;
      return;
    }

    if (boxSelect) {
      const box = boxSelect;
      boxSelect = null;
      cy?.nodes().removeClass('is-marquee-hit');
      if (box.active && cy) {
        justFinishedDrag = true;
        const minX = Math.min(box.startX, box.currentX);
        const maxX = Math.max(box.startX, box.currentX);
        const minY = Math.min(box.startY, box.currentY);
        const maxY = Math.max(box.startY, box.currentY);

        const hitUids: string[] = [];
        cy.nodes().forEach(el => {
          if (el.data('isFolder')) return;
          const rp = el.renderedPosition();
          if (rp.x >= minX && rp.x <= maxX && rp.y >= minY && rp.y <= maxY) {
            hitUids.push(String(el.id()));
          }
        });

        const nextSelected = box.additive
          ? new Set([...selectedNodeUids, ...hitUids])
          : new Set(hitUids);

        // Apply after Cytoscape's synchronous mouseup/tap background unselect finishes
        window.setTimeout(() => {
          if (cy) {
            cy.batch(() => {
              cy.nodes().forEach(el => {
                if (el.data('isFolder')) return;
                if (nextSelected.has(String(el.id()))) {
                  el.select();
                } else {
                  el.unselect();
                }
              });
            });
            cy.elements().removeClass('is-dimmed is-highlighted');
            syncSelectedUidsFromCy();
          }
          selectedEdge = null;
          selectedNode = selectedNodeUids.length === 1
            ? (nodesByUid.get(selectedNodeUids[0]) ?? null)
            : null;
          justFinishedDrag = false;
        }, 0);
      }
      return;
    }

    if (pendingWireDrag) {
      pendingWireDrag = null;
      return;
    }

    if (!activeWireDrag) return;
    const drag = activeWireDrag;
    activeWireDrag = null;
    justFinishedDrag = true;
    window.setTimeout(() => { justFinishedDrag = false; }, 50);

    if (cy) {
      cy.nodes().removeClass('is-wire-source is-wire-target');
      if (toolMode === 'move') {
        cy.autoungrabify(false);
      }
    }

    if (!drag.hoverTargetUid) {
      return;
    }

    const targetUids = resolveDropTargets(drag.sourceUids, drag.hoverTargetUid);
    await connectWires(drag.sourceUids, targetUids, wireBidirectional);
  }

  function handleWindowKeyDown(event: KeyboardEvent): void {
    const activeTag = (document.activeElement as HTMLElement | null)?.tagName;
    if (activeTag === 'INPUT' || activeTag === 'TEXTAREA' || activeTag === 'SELECT') {
      return;
    }

    if (event.code === 'Space') {
      if (!spacePressed) {
        spacePressed = true;
      }
      event.preventDefault();
      return;
    }

    if (event.key === 'Escape') {
      if (activeWireDrag || pendingWireDrag) {
        activeWireDrag = null;
        pendingWireDrag = null;
        cy?.nodes().removeClass('is-wire-source is-wire-target');
        if (toolMode === 'move') cy?.autoungrabify(false);
      } else if (boxSelect) {
        boxSelect = null;
        cy?.nodes().removeClass('is-marquee-hit');
      } else if (showAddNodePopover) {
        showAddNodePopover = false;
      } else {
        clearSelection();
      }
      return;
    }

    if (canEditCanvas && (event.key === 'w' || event.key === 'W')) {
      setToolMode('wire');
      return;
    }

    if (event.key === 'm' || event.key === 'M') {
      setToolMode('move');
      return;
    }

    if (
      canEditCanvas
      && selectedEdge
      && selectedEdge.relation !== 'provenance'
      && (event.key === 'Delete' || event.key === 'Backspace')
    ) {
      event.preventDefault();
      void disconnectEdgePair(selectedEdge);
    }
  }

  function handleWindowKeyUp(event: KeyboardEvent): void {
    if (event.code === 'Space') {
      spacePressed = false;
    }
  }

  function handleCanvasContextMenu(event: MouseEvent): void {
    if (suppressNextContextMenu || activePan) {
      event.preventDefault();
    }
  }

  async function connectWires(
    sourceUids: string[],
    targetUids: string[],
    bidirectional: boolean,
  ): Promise<void> {
    if (!canEditCanvas || isMutatingLinks) return;

    const { creatable, readonlySkipped } = computeLinkPairs(sourceUids, targetUids, bidirectional);
    if (creatable.length === 0) {
      if (readonlySkipped > 0) {
        notify.error(t('graph-no-writable-source', 'You do not have write permission on the source entry.'));
      } else {
        notify.error(t('graph-wire-already-exists', 'Selected connections already exist.'));
      }
      return;
    }

    isMutatingLinks = true;
    let createdCount = 0;
    const newEdges: GraphEdge[] = [];

    try {
      const results = await Promise.allSettled(
        creatable.map(async ({ src, tgt }) => {
          const rel = relationForPair(src, tgt);
          await ApiC.post(`${src.type}/${src.id}/${rel.subModel}/${tgt.id}`, {
            notifOnSaved: 0,
            notifOnError: 0,
          });
          return {
            id: `${rel.prefix}:${src.id}:${tgt.id}`,
            source: src.uid,
            target: tgt.uid,
            relation: rel.table,
          } satisfies GraphEdge;
        }),
      );

      for (const res of results) {
        if (res.status === 'fulfilled') {
          createdCount += 1;
          newEdges.push(res.value);
        }
      }

      if (newEdges.length > 0) {
        const deduped = newEdges.filter(ne => !edges.some(existing => existing.id === ne.id));
        edges = [...edges, ...deduped];
        if (cy) {
          cy.add(
            deduped.map(edge => ({
              data: {
                id: edge.id,
                source: edge.source,
                target: edge.target,
                relation: edge.relation,
              },
              classes: 'edge-link',
            })),
          );
        }
        notify.success(t('graph-connect-summary', 'Connected {{created, number}} link(s).', { created: createdCount }));
      } else {
        notify.error(t('graph-no-writable-source', 'You do not have write permission on the source entry.'));
      }
    } finally {
      isMutatingLinks = false;
    }
  }

  async function createSingleEdge(src: GraphNode, tgt: GraphNode): Promise<GraphEdge> {
    const rel = relationForPair(src, tgt);
    await ApiC.post(`${src.type}/${src.id}/${rel.subModel}/${tgt.id}`, {
      notifOnSaved: 0,
      notifOnError: 0,
    });
    const newEdge: GraphEdge = {
      id: `${rel.prefix}:${src.id}:${tgt.id}`,
      source: src.uid,
      target: tgt.uid,
      relation: rel.table,
    };
    if (!edges.some(existing => existing.id === newEdge.id)) {
      edges = [...edges, newEdge];
      if (cy && cy.getElementById(newEdge.id).empty()) {
        cy.add({
          data: {
            id: newEdge.id,
            source: newEdge.source,
            target: newEdge.target,
            relation: newEdge.relation,
          },
          classes: 'edge-link',
        });
      }
    }
    return newEdge;
  }

  async function removeSingleEdge(edge: GraphEdge): Promise<void> {
    const src = nodesByUid.get(edge.source);
    const tgt = nodesByUid.get(edge.target);
    if (!src || !tgt) return;
    const rel = relationForPair(src, tgt);
    await ApiC.delete(`${src.type}/${src.id}/${rel.subModel}/${tgt.id}`, { notifOnSaved: 0, notifOnError: 0 });
    edges = edges.filter(e => e.id !== edge.id);
    if (cy) {
      cy.getElementById(edge.id).remove();
    }
  }

  async function disconnectEdge(edge: GraphEdge): Promise<void> {
    if (!canEditCanvas || isMutatingLinks || edge.relation === 'provenance') return;
    const src = nodesByUid.get(edge.source);
    if (!src?.has_write_access) {
      notify.error(t('graph-no-writable-source', 'You do not have write permission on the source entry.'));
      return;
    }

    isMutatingLinks = true;
    try {
      await removeSingleEdge(edge);
      if (selectedEdge?.id === edge.id) {
        selectedEdge = null;
      }
      notify.success();
    } finally {
      isMutatingLinks = false;
    }
  }

  async function disconnectEdgePair(edge: GraphEdge): Promise<void> {
    if (!canEditCanvas || isMutatingLinks || edge.relation === 'provenance') return;
    const reverseEdge = edges.find(e => e.relation !== 'provenance' && e.source === edge.target && e.target === edge.source) ?? null;
    const targetsToDelete = [edge, ...(reverseEdge ? [reverseEdge] : [])].filter(
      e => nodesByUid.get(e.source)?.has_write_access,
    );
    if (targetsToDelete.length === 0) {
      notify.error(t('graph-no-writable-source', 'You do not have write permission on the source entry.'));
      return;
    }

    isMutatingLinks = true;
    try {
      for (const item of targetsToDelete) {
        await removeSingleEdge(item);
      }
      selectedEdge = null;
      cy?.elements().removeClass('is-dimmed is-highlighted');
      notify.success();
    } finally {
      isMutatingLinks = false;
    }
  }

  async function setEdgeOneWayForward(edge: GraphEdge): Promise<void> {
    if (!canEditCanvas || isMutatingLinks || edge.relation === 'provenance') return;
    const reverseEdge = edges.find(e => e.relation !== 'provenance' && e.source === edge.target && e.target === edge.source) ?? null;
    if (!reverseEdge) return;
    const tgt = nodesByUid.get(edge.target);
    if (!tgt?.has_write_access) {
      notify.error(t('graph-no-writable-source', 'You do not have write permission on the source entry.'));
      return;
    }

    isMutatingLinks = true;
    try {
      await removeSingleEdge(reverseEdge);
      selectedEdge = edge;
      highlightEdgePair(edge);
      notify.success(t('graph-wire-updated', 'Wire direction updated.'));
    } finally {
      isMutatingLinks = false;
    }
  }

  async function flipEdgeDirection(edge: GraphEdge): Promise<void> {
    if (!canEditCanvas || isMutatingLinks || edge.relation === 'provenance') return;
    const src = nodesByUid.get(edge.source);
    const tgt = nodesByUid.get(edge.target);
    if (!src || !tgt) return;

    const reverseEdge = edges.find(e => e.relation !== 'provenance' && e.source === edge.target && e.target === edge.source) ?? null;

    if (reverseEdge) {
      // Currently bidirectional: remove forward A -> B so only B -> A remains
      if (!src.has_write_access) {
        notify.error(t('graph-no-writable-source', 'You do not have write permission on the source entry.'));
        return;
      }
      isMutatingLinks = true;
      try {
        await removeSingleEdge(edge);
        selectedEdge = reverseEdge;
        highlightEdgePair(reverseEdge);
        notify.success(t('graph-wire-flipped', 'Wire direction flipped.'));
      } finally {
        isMutatingLinks = false;
      }
      return;
    }

    // Currently one-way A -> B: create B -> A first, then delete A -> B
    if (!src.has_write_access || !tgt.has_write_access) {
      notify.error(t('graph-no-writable-source', 'You do not have write permission on the source entry.'));
      return;
    }

    isMutatingLinks = true;
    try {
      const created = await createSingleEdge(tgt, src);
      await removeSingleEdge(edge);
      selectedEdge = created;
      highlightEdgePair(created);
      notify.success(t('graph-wire-flipped', 'Wire direction flipped.'));
    } catch {
      notify.error(t('graph-no-writable-source', 'You do not have write permission on the source entry.'));
    } finally {
      isMutatingLinks = false;
    }
  }

  async function setEdgeBidirectional(edge: GraphEdge): Promise<void> {
    if (!canEditCanvas || isMutatingLinks || edge.relation === 'provenance') return;
    const src = nodesByUid.get(edge.source);
    const tgt = nodesByUid.get(edge.target);
    if (!src || !tgt) return;
    if (existingEdgeKeys.has(`${edge.target}->${edge.source}`)) return;
    if (!tgt.has_write_access) {
      notify.error(t('graph-no-writable-source', 'You do not have write permission on the source entry.'));
      return;
    }

    isMutatingLinks = true;
    try {
      await createSingleEdge(tgt, src);
      selectedEdge = edge;
      highlightEdgePair(edge);
      notify.success(t('graph-wire-updated', 'Wire direction updated.'));
    } catch {
      notify.error(t('graph-no-writable-source', 'You do not have write permission on the source entry.'));
    } finally {
      isMutatingLinks = false;
    }
  }

  function setBatchSourcesFromSelection(): void {
    const writable = selectedNodeUids.filter(uid => nodesByUid.get(uid)?.has_write_access);
    if (writable.length === 0) {
      notify.error(t('graph-no-writable-source', 'You do not have write permission on the source entry.'));
      return;
    }
    const merged = Array.from(new Set([...batchSourceUids, ...writable]));
    batchSourceUids = merged;
    batchTargetUids = batchTargetUids.filter(uid => !merged.includes(uid));
    showBatchBar = true;
    syncBatchNodeClasses();
  }

  function setBatchTargetsFromSelection(): void {
    if (selectedNodeUids.length === 0) return;
    const merged = Array.from(new Set([...batchTargetUids, ...selectedNodeUids]));
    batchTargetUids = merged;
    batchSourceUids = batchSourceUids.filter(uid => !merged.includes(uid));
    showBatchBar = true;
    syncBatchNodeClasses();
  }

  function clearBatchGroups(): void {
    batchSourceUids = [];
    batchTargetUids = [];
    syncBatchNodeClasses();
  }

  async function executeBatchConnect(): Promise<void> {
    await connectWires(batchSourceUids, batchTargetUids, wireBidirectional);
    clearBatchGroups();
  }

  function searchEntriesToAdd(): void {
    window.clearTimeout(addNodeTimer);
    const q = addNodeQuery.trim();
    if (q.length < 1) {
      addNodeResults = [];
      return;
    }
    addNodeTimer = window.setTimeout(async () => {
      isSearchingAddNode = true;
      try {
        const res = await ApiC.getJson<GraphResponse>(Model.Graph, {
          scope: 3,
          q,
          include_orphans: 1,
          limit: 16,
          notifOnError: 0,
        });
        addNodeResults = (res.nodes ?? []).filter(n => !nodesByUid.has(n.uid));
      } catch {
        addNodeResults = [];
      } finally {
        isSearchingAddNode = false;
      }
    }, 220);
  }

  function addNodeToCanvas(node: GraphNode): void {
    if (nodesByUid.has(node.uid)) {
      selectNodeByUid(node.uid, true);
      showAddNodePopover = false;
      return;
    }

    nodes = [...nodes, node];
    addNodeResults = addNodeResults.filter(n => n.uid !== node.uid);

    if (!cy) {
      renderCytoscape();
    } else {
      const extent = cy.extent();
      const jitterX = (Math.random() - 0.5) * 90;
      const jitterY = (Math.random() - 0.5) * 90;
      const centerX = (extent.x1 + extent.x2) / 2 + jitterX;
      const centerY = (extent.y1 + extent.y2) / 2 + jitterY;
      const def = buildNodeElement(node, new Set<number>());
      def.position = { x: centerX, y: centerY };
      cy.add(def);
    }

    selectNodeByUid(node.uid, true);
    showAddNodePopover = false;
    addNodeQuery = '';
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
    selectedEdge = null;
    selectedNodeUids = [];
    emitChatGraphContext([]);
    cy?.elements().unselect().removeClass('is-dimmed is-highlighted');
  }

  function selectNodeByUid(uid: string, shouldCenter = true): void {
    const found = nodes.find(n => n.uid === uid) ?? null;
    selectedNode = found;
    selectedEdge = null;
    if (!found || !cy) return;
    highlightNeighborhood(uid);
    const el = cy.getElementById(uid);
    if (el && !el.empty()) {
      cy.nodes(':selected').unselect();
      el.select();
      syncSelectedUidsFromCy();
      if (shouldCenter) {
        cy.animate({ center: { eles: el }, duration: 220 });
      }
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
      selectNodeByUid(String(matches[0].id()), true);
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
      selectedEdge = null;
      selectedNodeUids = [];
      batchSourceUids = [];
      batchTargetUids = [];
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
    window.addEventListener('pointermove', handleWindowPointerMove);
    window.addEventListener('pointerup', handleWindowPointerUp);
    window.addEventListener('keydown', handleWindowKeyDown);
    window.addEventListener('keyup', handleWindowKeyUp);
  });

  onDestroy(() => {
    window.clearTimeout(addNodeTimer);
    window.removeEventListener('pointermove', handleWindowPointerMove);
    window.removeEventListener('pointerup', handleWindowPointerUp);
    window.removeEventListener('keydown', handleWindowKeyDown);
    window.removeEventListener('keyup', handleWindowKeyUp);
    cy?.destroy();
    cy = null;
  });
</script>

<div
  class='relation-graph-shell'
  class:is-local={mode === 'local'}
  class:is-wire-mode={toolMode === 'wire'}
  class:is-space-panning={spacePressed}
>
  <div class='graph-toolbar'>
    <div class='graph-toolbar-group'>
      {#if canEditCanvas}
        <div class='graph-mode-segmented' role='group' aria-label={t('graph-mode-move', 'Move / Pan')}>
          <button
            type='button'
            class='graph-mode-btn'
            class:is-active={toolMode === 'move'}
            aria-pressed={toolMode === 'move'}
            title={`${t('graph-mode-move', 'Move / Pan')} (M)`}
            onclick={() => setToolMode('move')}
          >
            <i class='fas fa-up-down-left-right fa-fw' aria-hidden='true'></i>
            <span>{t('graph-mode-move', 'Move / Pan')}</span>
          </button>
          <button
            type='button'
            class='graph-mode-btn'
            class:is-active={toolMode === 'wire'}
            aria-pressed={toolMode === 'wire'}
            title={`${t('graph-mode-wire', 'Wire & Select')} (W)`}
            onclick={() => setToolMode('wire')}
          >
            <i class='fas fa-bezier-curve fa-fw' aria-hidden='true'></i>
            <span>{t('graph-mode-wire', 'Wire & Select')}</span>
          </button>
        </div>

        <label class='graph-toggle-pill' title={t('graph-bidirectional', 'Two-way')}>
          <input type='checkbox' bind:checked={wireBidirectional} />
          <i class='fas fa-arrows-left-right fa-fw' aria-hidden='true'></i>
          <span>{wireBidirectional ? t('graph-bidirectional', 'Two-way') : t('graph-one-way', 'One-way')}</span>
        </label>

        <button
          type='button'
          class='btn btn-sm'
          class:btn-primary={showBatchBar}
          class:btn-secondary={!showBatchBar}
          onclick={() => { showBatchBar = !showBatchBar; }}
        >
          <i class='fas fa-diagram-next fa-fw mr-1' aria-hidden='true'></i>
          {t('graph-batch-wire', 'Batch wire')}{#if selectedNodeUids.length > 0}&nbsp;({selectedNodeUids.length}){/if}
        </button>

        {#if mode === 'global'}
          <div class='graph-add-node-wrap'>
            <button
              type='button'
              class='btn btn-sm btn-secondary'
              onclick={() => { showAddNodePopover = !showAddNodePopover; }}
            >
              <i class='fas fa-plus fa-fw mr-1' aria-hidden='true'></i>
              {t('graph-add-node', 'Add entry')}
            </button>
            {#if showAddNodePopover}
              <div class='graph-add-popover'>
                <input
                  type='search'
                  class='form-control form-control-sm'
                  placeholder={t('graph-add-node-placeholder', 'Search experiment or resource to place on canvas...')}
                  bind:value={addNodeQuery}
                  oninput={searchEntriesToAdd}
                />
                <div class='graph-add-results'>
                  {#if isSearchingAddNode}
                    <div class='graph-add-hint'>{t('loading', 'Loading')}…</div>
                  {:else if addNodeQuery.trim() === ''}
                    <div class='graph-add-hint'>{t('graph-add-node-placeholder', 'Search experiment or resource to place on canvas...')}</div>
                  {:else if addNodeResults.length === 0}
                    <div class='graph-add-hint'>{t('graph-no-links', 'None in current view')}</div>
                  {:else}
                    {#each addNodeResults as item (item.uid)}
                      <button type='button' class='graph-add-item' onclick={() => addNodeToCanvas(item)}>
                        <i class={`fas ${item.type === 'items' ? 'fa-cubes-stacked' : 'fa-flask'} fa-fw`} aria-hidden='true'></i>
                        <span class='graph-add-item-title'>{item.title}</span>
                      </button>
                    {/each}
                  {/if}
                </div>
              </div>
            {/if}
          </div>
        {/if}
      {/if}

      {#if !isLocalMode}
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
      {:else}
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
      {/if}
    </div>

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

  {#if canEditCanvas && showBatchBar}
    <div class='graph-batch-bar' id='graphBatchBar'>
      <div class='graph-batch-group'>
        <span class='graph-batch-pill is-source'>
          <i class='fas fa-circle-dot fa-fw' aria-hidden='true'></i>
          {t('graph-sources', 'Sources')}: <strong>{batchSourceUids.length}</strong>
        </span>
        <button
          type='button'
          class='btn btn-sm btn-secondary'
          disabled={selectedNodeUids.length === 0}
          onclick={setBatchSourcesFromSelection}
        >
          {t('graph-set-sources', 'Set as sources')} ({selectedNodeUids.length})
        </button>

        <i class='fas fa-arrow-right graph-batch-arrow' aria-hidden='true'></i>

        <span class='graph-batch-pill is-target'>
          <i class='fas fa-bullseye fa-fw' aria-hidden='true'></i>
          {t('graph-targets', 'Targets')}: <strong>{batchTargetUids.length}</strong>
        </span>
        <button
          type='button'
          class='btn btn-sm btn-secondary'
          disabled={selectedNodeUids.length === 0}
          onclick={setBatchTargetsFromSelection}
        >
          {t('graph-set-targets', 'Set as targets')} ({selectedNodeUids.length})
        </button>
      </div>

      <div class='graph-batch-group'>
        {#if batchPreview.cardinality}
          <span class='graph-cardinality-badge'>{batchPreview.cardinality}</span>
        {/if}
        <button
          type='button'
          class='btn btn-sm btn-primary'
          disabled={isMutatingLinks || batchPreview.newCount === 0}
          onclick={executeBatchConnect}
        >
          <i class='fas fa-plug fa-fw mr-1' aria-hidden='true'></i>
          {t('graph-batch-connect', 'Connect wires')} ({batchPreview.newCount})
        </button>
        {#if batchSourceUids.length > 0 || batchTargetUids.length > 0}
          <button type='button' class='btn btn-sm btn-ghost' onclick={clearBatchGroups}>
            {t('graph-clear-selection', 'Clear')}
          </button>
        {/if}
      </div>
    </div>
  {/if}

  {#if toolMode === 'wire' && canEditCanvas}
    <div class='graph-wire-banner'>
      <i class='fas fa-bezier-curve fa-fw' aria-hidden='true'></i>
      <span>{t('graph-wire-hint', 'Drag node to node to connect (direction sets source → target). Drag empty canvas to box-select. Shift+click to toggle nodes. Click any wire to edit direction. Alt+drag node to move, Space+drag to pan.')}</span>
    </div>
  {/if}

  <div
    class='graph-stage'
    role='application'
    aria-label={t('graph-mode-wire', 'Wire & Select')}
    bind:this={stageEl}
    oncontextmenu={handleCanvasContextMenu}
  >
    <div class='graph-canvas' bind:this={canvasEl}></div>

    {#if marqueeRect}
      <div
        class='graph-marquee-box'
        style={`left:${marqueeRect.left}px;top:${marqueeRect.top}px;width:${marqueeRect.width}px;height:${marqueeRect.height}px;`}
      ></div>
    {/if}

    {#if previewWirePaths.length > 0}
      <svg class='graph-wire-overlay' aria-hidden='true'>
        <defs>
          <marker id='graphWireArrow' viewBox='0 0 10 10' refX='8' refY='5' markerWidth='7' markerHeight='7' orient='auto-start-reverse'>
            <path class='graph-wire-head' d='M 0 1 L 10 5 L 0 9 z' />
          </marker>
          <marker id='graphWireArrowSnapped' viewBox='0 0 10 10' refX='8' refY='5' markerWidth='7' markerHeight='7' orient='auto-start-reverse'>
            <path class='graph-wire-head is-snapped' d='M 0 1 L 10 5 L 0 9 z' />
          </marker>
        </defs>
        {#each previewWirePaths as wire (wire.key)}
          <path
            class='graph-wire-path'
            class:is-snapped={wire.snapped}
            d={wire.d}
            marker-start={wireBidirectional ? (wire.snapped ? 'url(#graphWireArrowSnapped)' : 'url(#graphWireArrow)') : undefined}
            marker-end={wire.snapped ? 'url(#graphWireArrowSnapped)' : 'url(#graphWireArrow)'}
          />
        {/each}
      </svg>
    {/if}

    {#if activeWireBadge}
      <div
        class='graph-wire-drag-badge'
        class:is-snapped={activeWireBadge.snapped}
        style={`left:${activeWireBadge.x}px;top:${activeWireBadge.y}px;`}
      >
        {activeWireBadge.text}
      </div>
    {/if}

    {#if selectedEdgeMeta}
      {@const { edge, src, tgt, isBidirectional, canWriteSrc, canWriteTgt } = selectedEdgeMeta}
      <div class='graph-edge-bar' role='status'>
        <span class='graph-edge-bar-label'>
          <strong>{src?.title ?? edge.source}</strong>
          <i class={`fas ${isBidirectional ? 'fa-arrows-left-right' : 'fa-arrow-right'} mx-2`} aria-hidden='true'></i>
          <strong>{tgt?.title ?? edge.target}</strong>
        </span>
        {#if canEditCanvas && edge.relation !== 'provenance'}
          <div class='graph-edge-bar-actions'>
            <div class='graph-mode-segmented' role='group' aria-label={t('graph-dir-flip', 'Flip direction')}>
              <button
                type='button'
                class='graph-mode-btn'
                class:is-active={!isBidirectional}
                aria-pressed={!isBidirectional}
                disabled={isMutatingLinks || (!isBidirectional) || !canWriteTgt}
                title={t('graph-dir-forward', 'One-way')}
                onclick={() => void setEdgeOneWayForward(edge)}
              >
                <i class='fas fa-arrow-right fa-fw' aria-hidden='true'></i>
                <span>{t('graph-dir-forward', 'One-way')}</span>
              </button>
              <button
                type='button'
                class='graph-mode-btn'
                disabled={isMutatingLinks || (isBidirectional ? !canWriteSrc : (!canWriteSrc || !canWriteTgt))}
                title={t('graph-dir-flip', 'Flip direction')}
                onclick={() => void flipEdgeDirection(edge)}
              >
                <i class='fas fa-arrow-left fa-fw' aria-hidden='true'></i>
                <span>{t('graph-dir-flip', 'Flip direction')}</span>
              </button>
              <button
                type='button'
                class='graph-mode-btn'
                class:is-active={isBidirectional}
                aria-pressed={isBidirectional}
                disabled={isMutatingLinks || isBidirectional || !canWriteTgt}
                title={t('graph-dir-both', 'Both ways')}
                onclick={() => void setEdgeBidirectional(edge)}
              >
                <i class='fas fa-arrows-left-right fa-fw' aria-hidden='true'></i>
                <span>{t('graph-dir-both', 'Both ways')}</span>
              </button>
            </div>
            {#if canWriteSrc || (isBidirectional && canWriteTgt)}
              <button
                type='button'
                class='btn btn-sm btn-danger-ghost'
                disabled={isMutatingLinks}
                onclick={() => void disconnectEdgePair(edge)}
              >
                <i class='fas fa-link-slash fa-fw mr-1' aria-hidden='true'></i>
                {t('graph-disconnect-wire', 'Disconnect wire')}
              </button>
            {/if}
          </div>
        {/if}
        <button
          type='button'
          class='btn btn-sm btn-ghost'
          aria-label={t('close', 'Close')}
          onclick={() => {
            selectedEdge = null;
            cy?.elements().removeClass('is-dimmed is-highlighted');
          }}
        >
          <i class='fas fa-xmark fa-fw' aria-hidden='true'></i>
        </button>
      </div>
    {/if}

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
        canEdit={canEditCanvas}
        onSelectNode={(uid) => selectNodeByUid(uid, true)}
        onFocusNeighborhood={handleFocusNeighborhood}
        onDisconnectEdge={(edge) => void disconnectEdge(edge)}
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
