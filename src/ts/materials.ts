/**
 * @author Nicolas CARPi / Deltablot
 * @copyright 2026 Nicolas CARPi
 * @see https://www.elabftw.net Official website
 * @license AGPL-3.0
 * @package elabftw
 */
import { mount } from 'svelte';
import MaterialsWorkbench from './components/MaterialsWorkbench.svelte';

const mountEl = document.getElementById('materials-workbench-root');
if (mountEl) {
  mount(MaterialsWorkbench, {
    target: mountEl,
  });
}
