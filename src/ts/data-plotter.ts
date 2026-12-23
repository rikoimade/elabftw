/**
 * @author Nicolas CARPi / Deltablot
 * @copyright 2026 Nicolas CARPi
 * @see https://www.elabftw.net Official website
 * @license AGPL-3.0
 * @package elabftw
 */
import { mount } from 'svelte';
import DataPlotter from './components/DataPlotter.svelte';
import type { AttachedPlotFile } from './data-plotter-utils';

const mountEl = document.getElementById('entity-data-plotter-mount');
if (mountEl) {
  let attachedFiles: AttachedPlotFile[] = [];
  try {
    const parsed: unknown = JSON.parse(mountEl.dataset.files ?? '[]');
    if (Array.isArray(parsed)) {
      attachedFiles = parsed as AttachedPlotFile[];
    }
  } catch {
    attachedFiles = [];
  }

  mount(DataPlotter, {
    target: mountEl,
    props: {
      attachedFiles,
      allowLocalUpload: false,
      compact: true,
    },
  });
}
