/**
 * @author Nicolas CARPi / Deltablot
 * @copyright 2026 Nicolas CARPi
 * @see https://www.elabftw.net Official website
 * @license AGPL-3.0
 * @package elabftw
 */
import { mount, unmount } from 'svelte';
import DataPlotter from './components/DataPlotter.svelte';
import type { AttachedPlotFile } from './data-plotter-utils';

let mountedPlotter: Record<string, unknown> | null = null;
let mountedEl: HTMLElement | null = null;

export function mountDataPlotter(): void {
  const mountEl = document.getElementById('entity-data-plotter-mount');
  if (!mountEl) {
    return;
  }
  if (mountedEl === mountEl && mountEl.dataset.plotterMounted === '1') {
    return;
  }
  if (mountedPlotter) {
    void unmount(mountedPlotter);
    mountedPlotter = null;
  }

  let attachedFiles: AttachedPlotFile[] = [];
  try {
    const parsed: unknown = JSON.parse(mountEl.dataset.files ?? '[]');
    if (Array.isArray(parsed)) {
      attachedFiles = parsed as AttachedPlotFile[];
    }
  } catch {
    attachedFiles = [];
  }

  mountEl.dataset.plotterMounted = '1';
  mountedEl = mountEl;
  mountedPlotter = mount(DataPlotter, {
    target: mountEl,
    props: {
      attachedFiles,
      allowLocalUpload: false,
      compact: true,
    },
  });
}

mountDataPlotter();
