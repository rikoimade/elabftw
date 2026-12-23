/**
 * @author Nicolas CARPi @ Deltablot
 * @copyright 2025 Nicolas CARPi
 * @see https://www.elabftw.net Official website
 * @license AGPL-3.0
 * @package elabftw
 */
import {
  isCrystalExtension,
  isStructureExtension,
  parseStructureMetadata,
  type CrystalMetadata,
} from './crystal-parser';

interface ThreeDmolViewer {
  addModel: (data: string, format: string, options?: Record<string, unknown>) => unknown;
  addUnitCell: (model?: unknown, spec?: Record<string, unknown>) => void;
  replicateUnitCell: (a: number, b?: number, c?: number, model?: unknown) => void;
  removeAllModels: () => void;
  removeAllShapes: () => void;
  removeAllLabels: () => void;
  setStyle: (sel: Record<string, unknown>, style: Record<string, unknown>) => ThreeDmolViewer;
  zoomTo: () => void;
  render: () => void;
}

interface ViewerState {
  viewer: ThreeDmolViewer;
  data: string;
  extension: string;
  styleName: string;
  supercell: number;
  showUnitCell: boolean;
}

const viewerStates = new Map<string, ViewerState>();

function buildStyleObject(styleName: string): Record<string, unknown> {
  const styles: Record<string, Record<string, unknown>> = {
    'ball-stick': { stick: { radius: 0.14 }, sphere: { scale: 0.28 } },
    cartoon: { cartoon: { color: 'spectrum' } },
    cross: { cross: {} },
    line: { line: {} },
    sphere: { sphere: {} },
    stick: { stick: {} },
  };
  return styles[styleName] ?? { stick: {} };
}

function renderState(state: ViewerState, resetZoom = false): void {
  const { viewer, data, extension, styleName, supercell, showUnitCell } = state;
  viewer.removeAllModels();
  viewer.removeAllShapes();
  viewer.removeAllLabels();

  const isCrystal = isCrystalExtension(extension);
  const model = viewer.addModel(
    data,
    extension,
    isCrystal ? { doAssembly: true, duplicateAssemblyAtoms: true } : undefined,
  );

  if (isCrystal && supercell > 1) {
    viewer.replicateUnitCell(supercell, supercell, supercell, model);
  }
  if (isCrystal && showUnitCell) {
    viewer.addUnitCell(model, {
      box: { color: '#0c58ab', radius: 0.06 },
      alabel: 'a',
      blabel: 'b',
      clabel: 'c',
    });
  }

  viewer.setStyle({}, buildStyleObject(styleName));
  if (resetZoom) {
    viewer.zoomTo();
  }
  viewer.render();
}

function renderMetadataCard(elementId: string, meta: CrystalMetadata | null): void {
  const container = document.getElementById(`${elementId}_meta`);
  if (!container) return;
  container.textContent = '';
  if (!meta) return;

  const items: Array<[string, string]> = [];
  if (meta.formula) items.push(['Formula', meta.formula]);
  if (meta.spaceGroup) items.push(['SG', meta.spaceGroup]);
  if (meta.a !== null && meta.b !== null && meta.c !== null) {
    items.push(['a,b,c', `${meta.a.toFixed(3)}, ${meta.b.toFixed(3)}, ${meta.c.toFixed(3)} Å`]);
  }
  if (meta.alpha !== null && meta.beta !== null && meta.gamma !== null) {
    items.push(['α,β,γ', `${meta.alpha.toFixed(1)}°, ${meta.beta.toFixed(1)}°, ${meta.gamma.toFixed(1)}°`]);
  }
  if (meta.volume !== null) {
    items.push(['V', `${meta.volume.toFixed(2)} Å³`]);
  }
  if (meta.atomCount !== null) {
    items.push(['Atoms', String(meta.atomCount)]);
  }

  for (const [label, value] of items) {
    const span = document.createElement('span');
    span.className = 'crystal-meta-item';
    const strong = document.createElement('strong');
    strong.textContent = `${label}: `;
    span.append(strong, document.createTextNode(value));
    container.append(span);
  }
}

export async function displayMoleculeViewer(): Promise<void> {
  const elements = document.querySelectorAll<HTMLElement>(
    '.viewer_3Dmoljs:not([data-initialized])',
  );

  if (elements.length === 0) {
    return;
  }

  const $3Dmol = await get3dmol();
  const isDark = document.documentElement.classList.contains('dark-mode')
    || document.documentElement.classList.contains('midnight');

  await Promise.all(Array.from(elements).map(async element => {
    element.dataset.initialized = '1';
    try {
      const href = element.dataset.href ?? '';
      const response = await fetch(href);
      if (!response.ok) {
        throw new Error(`Could not load molecule: ${response.status}`);
      }

      const molecule = await response.text();
      const extension = (new URL(
        href,
        window.location.href,
      ).searchParams.get('name')?.split('.').pop() ?? '').toLowerCase();

      const viewer = $3Dmol.createViewer(element, {
        backgroundColor: isDark ? '#1e242c' : 'white',
      }) as unknown as ThreeDmolViewer;

      $3Dmol.viewers[element.id] = viewer;

      const defaultStyle = extension === 'pdb'
        ? 'cartoon'
        : (isStructureExtension(extension) ? 'ball-stick' : 'stick');

      const state: ViewerState = {
        viewer,
        data: molecule,
        extension,
        styleName: defaultStyle,
        supercell: 1,
        showUnitCell: isCrystalExtension(extension),
      };
      viewerStates.set(element.id, state);
      renderState(state, true);

      const meta = parseStructureMetadata(molecule, extension);
      renderMetadataCard(element.id, meta);
    } catch (error) {
      delete element.dataset.initialized;
      throw error;
    }
  }));
}

export function setMoleculeStyle(divId: string, styleName: string): void {
  const state = viewerStates.get(divId);
  if (state) {
    state.styleName = styleName;
    state.viewer.setStyle({}, buildStyleObject(styleName));
    state.viewer.render();
    return;
  }
  void get3dmol().then(($3Dmol) => {
    const viewer = $3Dmol.viewers[divId] as unknown as ThreeDmolViewer | undefined;
    viewer?.setStyle({}, buildStyleObject(styleName)).render();
  });
}

export function setCrystalSupercell(divId: string, repeat: number): void {
  const state = viewerStates.get(divId);
  if (!state) return;
  const clamped = Math.max(1, Math.min(3, Math.round(repeat)));
  state.supercell = clamped;
  renderState(state, true);
}

export function toggleCrystalUnitCell(divId: string): boolean {
  const state = viewerStates.get(divId);
  if (!state) return false;
  state.showUnitCell = !state.showUnitCell;
  renderState(state, false);
  return state.showUnitCell;
}

export function resetMoleculeView(divId: string): void {
  const state = viewerStates.get(divId);
  if (!state) return;
  state.viewer.zoomTo();
  state.viewer.render();
}

export function get3dmol() {
  return import('3dmol');
}
