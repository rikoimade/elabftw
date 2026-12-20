/**
 * @author Nicolas CARPi / Deltablot
 * @copyright 2026 Nicolas CARPi
 * @see https://www.elabftw.net Official website
 * @license AGPL-3.0
 * @package elabftw
 */
import { mount } from 'svelte';
import { core } from './core';
import type { FolderItem } from './interfaces';
import RelationGraph from './components/RelationGraph.svelte';

export interface GraphNode {
  uid: string;
  id: number;
  type: 'experiments' | 'items';
  title: string;
  custom_id: string | null;
  category_title: string | null;
  category_color: string | null;
  status_title: string | null;
  status_color: string | null;
  folder_id: number | null;
  folder_name: string | null;
  folder_color: string | null;
  team: number;
  team_name: string | null;
  date: string | null;
  modified_at: string | null;
  owner: string;
  url: string;
  has_write_access: boolean;
}

export interface GraphEdge {
  id: string;
  source: string;
  target: string;
  relation: 'experiments2experiments' | 'experiments2items' | 'items2experiments' | 'items2items' | 'provenance';
}

export interface GraphFolder {
  id: number;
  parent_id: number | null;
  entity_type: 'experiments' | 'items';
  name: string;
  color: string | null;
  full_path: string;
}

export interface GraphResponse {
  nodes: GraphNode[];
  edges: GraphEdge[];
  folders: GraphFolder[];
  meta: {
    node_count: number;
    edge_count: number;
    truncated: boolean;
    center_uid: string | null;
  };
}

function mountGlobalGraph(root: HTMLElement): void {
  const params = new URLSearchParams(window.location.search);
  const centerType = params.get('center_type') ?? '';
  const centerId = Number(params.get('center_id') ?? '0');
  const depth = Number(params.get('depth') ?? '1');
  const folder = params.get('folder') ?? '';

  let teamFolders: FolderItem[] = [];
  try {
    const parsed: unknown = JSON.parse(root.dataset.folders ?? '[]');
    if (Array.isArray(parsed)) {
      teamFolders = parsed as FolderItem[];
    }
  } catch {
    teamFolders = [];
  }

  root.innerHTML = '';
  mount(RelationGraph, {
    target: root,
    props: {
      mode: 'global',
      initialCenterType: centerType,
      initialCenterId: Number.isFinite(centerId) && centerId > 0 ? centerId : 0,
      initialDepth: Number.isFinite(depth) && depth >= 1 && depth <= 3 ? depth : 1,
      initialFolder: folder,
      teamFolders,
      isAnon: core.isAnon,
    },
  });
}

function initLocalGraph(container: HTMLElement): void {
  const details = container.closest('details');
  let mounted = false;

  const doMount = (): void => {
    if (mounted) return;
    mounted = true;
    const centerType = container.dataset.centerType ?? '';
    const centerId = Number(container.dataset.centerId ?? '0');
    if (!centerType || !Number.isFinite(centerId) || centerId <= 0) {
      return;
    }
    container.innerHTML = '';
    mount(RelationGraph, {
      target: container,
      props: {
        mode: 'local',
        initialCenterType: centerType,
        initialCenterId: centerId,
        initialDepth: 1,
        isAnon: core.isAnon,
      },
    });
  };

  if (details) {
    if (details.open) {
      doMount();
    } else {
      details.addEventListener('toggle', () => {
        if (details.open) {
          doMount();
        }
      });
    }
  } else {
    doMount();
  }
}

const globalRoot = document.getElementById('relation-graph-root');
if (globalRoot) {
  mountGlobalGraph(globalRoot);
}

const localRoot = document.getElementById('entity-local-graph');
if (localRoot) {
  initLocalGraph(localRoot);
}
