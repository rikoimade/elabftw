<script lang='ts'>
  /**
   * @author Nicolas CARPi / Deltablot
   * @copyright 2026 Nicolas CARPi
   * @see https://www.elabftw.net Official website
   * @license AGPL-3.0
   * @package elabftw
   */
  import DataPlotter from './DataPlotter.svelte';
  import { notify } from '../notify';
  import { XRAY_WAVELENGTHS } from '../data-plotter-utils';
  import {
    analyzeFormula,
    convertFromEv,
    generateReflections,
    toEv,
    type CrystalSystem,
    type UnitConversions,
  } from '../materials-calc';

  type TabId = 'formula' | 'xrd' | 'units' | 'plotter';

  interface PrecursorInput {
    id: number;
    formula: string;
    targetElement: string;
    purity: number;
    excess: number;
  }

  let activeTab = $state<TabId>('formula');

  // --- Tab 1: Formula & Precursor Batch + Solution Molarity ---
  let formulaInput = $state('LiNi0.8Mn0.1Co0.1O2');
  let targetMassG = $state(10);
  let nextPrecId = 4;
  let precursors = $state<PrecursorInput[]>([
    { id: 1, formula: 'Li2CO3', targetElement: 'Li', purity: 99.0, excess: 5.0 },
    { id: 2, formula: 'NiO', targetElement: 'Ni', purity: 99.5, excess: 0 },
    { id: 3, formula: 'MnO2', targetElement: 'Mn', purity: 99.0, excess: 0 },
    { id: 4, formula: 'Co3O4', targetElement: 'Co', purity: 99.5, excess: 0 },
  ]);

  const FORMULA_PRESETS = [
    { label: 'NMC811', formula: 'LiNi0.8Mn0.1Co0.1O2' },
    { label: 'BaTiO3', formula: 'BaTiO3' },
    { label: 'CsPbI2Br', formula: 'CsPbI2Br' },
    { label: 'YBCO', formula: 'YBa2Cu3O7' },
    { label: 'CuSO4·5H2O', formula: 'CuSO4·5H2O' },
  ];

  const formulaResult = $derived.by(() => {
    try {
      return { data: analyzeFormula(formulaInput), error: '' };
    } catch (err) {
      return { data: null, error: err instanceof Error ? err.message : 'Invalid formula' };
    }
  });

  const targetMoles = $derived(
    formulaResult.data && targetMassG > 0 ? targetMassG / formulaResult.data.molarMass : 0,
  );

  const precursorRows = $derived.by(() => {
    const target = formulaResult.data;
    if (!target || targetMassG <= 0) return [];
    return precursors.map(p => {
      try {
        const pData = analyzeFormula(p.formula);
        const targetStoich = target.counts[p.targetElement] ?? 0;
        const precStoich = pData.counts[p.targetElement] ?? 0;
        if (targetStoich <= 0) {
          return { ...p, molarMass: pData.molarMass, mmol: 0, massG: 0, error: `"${p.targetElement}" not in target` };
        }
        if (precStoich <= 0) {
          return { ...p, molarMass: pData.molarMass, mmol: 0, massG: 0, error: `"${p.targetElement}" not in precursor` };
        }
        const purity = Math.max(0.1, Math.min(100, p.purity || 100));
        const moles = targetMoles * (targetStoich / precStoich) * (1 + (p.excess || 0) / 100);
        const massG = (moles * pData.molarMass) / (purity / 100);
        return { ...p, molarMass: pData.molarMass, mmol: moles * 1000, massG, error: '' };
      } catch (err) {
        return { ...p, molarMass: 0, mmol: 0, massG: 0, error: err instanceof Error ? err.message : 'Invalid' };
      }
    });
  });

  const totalPrecursorMass = $derived(
    precursorRows.reduce((sum, r) => sum + (r.error ? 0 : r.massG), 0),
  );

  // Solution Molarity & Dilution
  let solMolarity = $state(0.5);
  let solVolumeMl = $state(50);
  const solMassG = $derived(
    formulaResult.data && solMolarity > 0 && solVolumeMl > 0
      ? solMolarity * (solVolumeMl / 1000) * formulaResult.data.molarMass
      : 0,
  );
  let dilC1 = $state(2.0);
  let dilC2 = $state(0.25);
  let dilV2Ml = $state(100);
  const dilV1Ml = $derived(dilC1 > 0 && dilC2 > 0 && dilV2Ml > 0 ? (dilC2 * dilV2Ml) / dilC1 : 0);

  function addPrecursorRow(): void {
    nextPrecId += 1;
    const firstEl = formulaResult.data?.elements[0]?.symbol ?? 'O';
    precursors = [...precursors, { id: nextPrecId, formula: '', targetElement: firstEl, purity: 99.0, excess: 0 }];
  }

  function removePrecursorRow(id: number): void {
    precursors = precursors.filter(p => p.id !== id);
  }

  async function copyFormulaMarkdown(): Promise<void> {
    const res = formulaResult.data;
    if (!res) return;
    const header = `**${res.formula}** — Molar mass: **${res.molarMass.toFixed(4)} g/mol** (Batch: ${targetMassG} g = ${(targetMoles * 1000).toFixed(3)} mmol)\n\n| Element | Stoich. | Atomic Mass (g/mol) | at.% | wt.% | Mass in ${targetMassG} g (g) |\n| --- | ---: | ---: | ---: | ---: | ---: |`;
    const rows = res.elements.map(
      el => `| ${el.symbol} (${el.name}) | ${el.stoich} | ${el.atomicMass.toFixed(4)} | ${el.atPercent.toFixed(2)} | ${el.wtPercent.toFixed(2)} | ${(targetMoles * el.massPerMol).toFixed(4)} |`,
    );
    await navigator.clipboard.writeText(`${header}\n${rows.join('\n')}`);
    notify.success('Formula breakdown table copied.');
  }

  async function copyPrecursorMarkdown(): Promise<void> {
    const res = formulaResult.data;
    if (!res || precursorRows.length === 0) return;
    const header = `**Precursor Batch for ${targetMassG} g ${res.formula}** (${(targetMoles * 1000).toFixed(3)} mmol)\n\n| Precursor | Supplies | M (g/mol) | Purity (%) | Excess (%) | mmol | Weigh (g) | Weigh (mg) |\n| --- | :---: | ---: | ---: | ---: | ---: | ---: | ---: |`;
    const rows = precursorRows
      .filter(r => !r.error && r.formula.trim() !== '')
      .map(
        r => `| ${r.formula} | ${r.targetElement} | ${r.molarMass.toFixed(3)} | ${r.purity} | ${r.excess} | ${r.mmol.toFixed(3)} | **${r.massG.toFixed(4)}** | ${(r.massG * 1000).toFixed(2)} |`,
      );
    await navigator.clipboard.writeText(`${header}\n${rows.join('\n')}`);
    notify.success('Precursor batch table copied.');
  }

  // --- Tab 2: XRD & Crystallography ---
  let xrdAnode = $state('CuKa1');
  let customLambda = $state(1.540598);
  let useCustomLambda = $state(false);
  let xrdMode = $state<'2theta' | 'd'>('2theta');
  let xrdTwoTheta = $state(28.442);
  let xrdDSpacing = $state(3.1356);
  let xrdOrder = $state(1);
  let scherrerFwhm = $state(0.25);
  let scherrerInstFwhm = $state(0.05);
  let scherrerK = $state(0.9);

  const activeLambda = $derived(
    useCustomLambda ? customLambda : (XRAY_WAVELENGTHS[xrdAnode]?.lambda ?? 1.540598),
  );

  const xrdResult = $derived.by(() => {
    if (activeLambda <= 0 || xrdOrder < 1) return null;
    let twoTheta = xrdTwoTheta;
    let d = xrdDSpacing;
    if (xrdMode === '2theta') {
      if (twoTheta <= 0 || twoTheta >= 180) return null;
      const sinT = Math.sin(((twoTheta / 2) * Math.PI) / 180);
      d = (xrdOrder * activeLambda) / (2 * sinT);
    } else {
      if (d <= 0) return null;
      const sinT = (xrdOrder * activeLambda) / (2 * d);
      if (sinT <= 0 || sinT > 1) return null;
      twoTheta = (2 * Math.asin(sinT) * 180) / Math.PI;
    }
    const thetaRad = ((twoTheta / 2) * Math.PI) / 180;
    const q = (2 * Math.PI) / d;
    let scherrerNm: number | null = null;
    let correctedFwhm = 0;
    if (scherrerFwhm > scherrerInstFwhm && scherrerFwhm > 0 && scherrerK > 0) {
      correctedFwhm = scherrerInstFwhm > 0
        ? Math.sqrt(scherrerFwhm ** 2 - scherrerInstFwhm ** 2)
        : scherrerFwhm;
      const betaRad = (correctedFwhm * Math.PI) / 180;
      const cosT = Math.cos(thetaRad);
      if (cosT > 0) {
        scherrerNm = ((scherrerK * activeLambda) / (betaRad * cosT)) / 10;
      }
    }
    return { twoTheta, theta: twoTheta / 2, d, q, scherrerNm, correctedFwhm };
  });

  // Lattice hkl generator
  let latticeSystem = $state<CrystalSystem>('cubic');
  let latA = $state(5.4309);
  let latB = $state(5.4309);
  let latC = $state(5.4309);
  let latMin2T = $state(10);
  let latMax2T = $state(90);

  const reflections = $derived(
    generateReflections(latticeSystem, latA, latB, latC, activeLambda, latMin2T, latMax2T, 5),
  );

  async function copyReflectionsMarkdown(): Promise<void> {
    if (reflections.length === 0) return;
    const header = `**Calculated XRD Reflections (${latticeSystem}, a=${latA} Å${latticeSystem !== 'cubic' ? `, c=${latC} Å` : ''}, λ=${activeLambda.toFixed(5)} Å)**\n\n| (h k l) | 2θ (°) | d (Å) | Q (Å⁻¹) |\n| :---: | ---: | ---: | ---: |`;
    const rows = reflections.map(r => `| (${r.h} ${r.k} ${r.l}) | ${r.twoTheta.toFixed(3)} | ${r.dSpacing.toFixed(4)} | ${r.q.toFixed(4)} |`);
    await navigator.clipboard.writeText(`${header}\n${rows.join('\n')}`);
    notify.success('Reflection table copied.');
  }

  // --- Tab 3: Spectroscopy & Thin Film ---
  let unitInputVal = $state(532);
  let unitInputType = $state<keyof UnitConversions>('nm');

  const unitResult = $derived.by(() => {
    const ev = toEv(unitInputVal, unitInputType);
    return ev !== null ? convertFromEv(ev) : null;
  });

  // Thin film sheet resistance Rs <-> resistivity rho
  let sheetResistance = $state(15);
  let filmThicknessNm = $state(100);
  const resistivityOhmCm = $derived(
    sheetResistance > 0 && filmThicknessNm > 0 ? sheetResistance * (filmThicknessNm * 1e-7) : 0,
  );
  const conductivitySCm = $derived(resistivityOhmCm > 0 ? 1 / resistivityOhmCm : 0);
</script>

<div class='mat-workbench'>
  <header class='mat-wb-header'>
    <div>
      <h2 class='mat-wb-title'><i class='fas fa-atom fa-fw mr-1' aria-hidden='true'></i>Materials Science Workbench</h2>
      <p class='mat-wb-subtitle mb-0'>Offline-first calculators & characterization plotter with Markdown table export for lab notebook entries.</p>
    </div>
    <div class='mat-wb-tabs' role='tablist' aria-label='Materials tools'>
      <button type='button' role='tab' class='mat-wb-tab' class:is-active={activeTab === 'formula'} aria-selected={activeTab === 'formula'} onclick={() => { activeTab = 'formula'; }}>
        <i class='fas fa-scale-balanced fa-fw' aria-hidden='true'></i>Formula & Batch
      </button>
      <button type='button' role='tab' class='mat-wb-tab' class:is-active={activeTab === 'xrd'} aria-selected={activeTab === 'xrd'} onclick={() => { activeTab = 'xrd'; }}>
        <i class='fas fa-wave-square fa-fw' aria-hidden='true'></i>XRD & Lattice
      </button>
      <button type='button' role='tab' class='mat-wb-tab' class:is-active={activeTab === 'units'} aria-selected={activeTab === 'units'} onclick={() => { activeTab = 'units'; }}>
        <i class='fas fa-arrows-left-right fa-fw' aria-hidden='true'></i>Units & Thin Film
      </button>
      <button type='button' role='tab' class='mat-wb-tab' class:is-active={activeTab === 'plotter'} aria-selected={activeTab === 'plotter'} onclick={() => { activeTab = 'plotter'; }}>
        <i class='fas fa-chart-line fa-fw' aria-hidden='true'></i>Data Plotter
      </button>
    </div>
  </header>

  {#if activeTab === 'formula'}
    <div class='mat-wb-grid'>
      <section class='mat-card'>
        <div class='mat-card-head'>
          <h3><i class='fas fa-flask fa-fw' aria-hidden='true'></i>Chemical Formula & at.% / wt.%</h3>
          {#if formulaResult.data}
            <button type='button' class='btn btn-xs btn-secondary' onclick={copyFormulaMarkdown}>
              <i class='fas fa-copy fa-fw mr-1' aria-hidden='true'></i>Copy table
            </button>
          {/if}
        </div>

        <div class='mat-preset-row mb-2'>
          {#each FORMULA_PRESETS as preset (preset.label)}
            <button type='button' class='mat-preset-pill' onclick={() => { formulaInput = preset.formula; }}>
              {preset.label}
            </button>
          {/each}
        </div>

        <div class='form-row'>
          <div class='form-group col-sm-8 mb-2'>
            <label for='matFormulaInput' class='small font-weight-bold mb-1'>Target formula (decimals, (), [], hydrates supported)</label>
            <input id='matFormulaInput' type='text' class='form-control form-control-sm' bind:value={formulaInput} placeholder='e.g. LiNi0.8Mn0.1Co0.1O2' />
          </div>
          <div class='form-group col-sm-4 mb-2'>
            <label for='matBatchMass' class='small font-weight-bold mb-1'>Target batch (g)</label>
            <input id='matBatchMass' type='number' step='any' min='0' class='form-control form-control-sm' bind:value={targetMassG} />
          </div>
        </div>

        {#if formulaResult.error}
          <div class='alert alert-danger py-1 px-2 small mb-0'>{formulaResult.error}</div>
        {:else if formulaResult.data}
          <div class='mat-kpi-strip'>
            <div class='mat-kpi-box'>
              <span class='mat-kpi-label'>Molar Mass</span>
              <strong>{formulaResult.data.molarMass.toFixed(4)} g/mol</strong>
            </div>
            <div class='mat-kpi-box'>
              <span class='mat-kpi-label'>Target Moles</span>
              <strong>{(targetMoles * 1000).toFixed(3)} mmol</strong>
            </div>
            <div class='mat-kpi-box'>
              <span class='mat-kpi-label'>Atoms / f.u.</span>
              <strong>{formulaResult.data.totalAtoms.toFixed(3)}</strong>
            </div>
          </div>

          <div class='table-responsive mt-2'>
            <table class='table table-sm mb-0 mat-table'>
              <thead>
                <tr>
                  <th>Element</th>
                  <th class='text-right'>Stoich.</th>
                  <th class='text-right'>at.%</th>
                  <th class='text-right'>wt.%</th>
                  <th class='text-right'>Mass (g)</th>
                </tr>
              </thead>
              <tbody>
                {#each formulaResult.data.elements as el (el.symbol)}
                  <tr>
                    <td><strong>{el.symbol}</strong> <span class='text-muted'>{el.name}</span></td>
                    <td class='text-right'>{el.stoich}</td>
                    <td class='text-right'>{el.atPercent.toFixed(2)}%</td>
                    <td class='text-right'><strong>{el.wtPercent.toFixed(2)}%</strong></td>
                    <td class='text-right'>{(targetMoles * el.massPerMol).toFixed(4)}</td>
                  </tr>
                {/each}
              </tbody>
            </table>
          </div>
        {/if}
      </section>

      <section class='mat-card'>
        <div class='mat-card-head'>
          <h3><i class='fas fa-scale-balanced fa-fw' aria-hidden='true'></i>Precursor Batch Weighing</h3>
          <div class='d-flex' style='gap: 6px;'>
            <button type='button' class='btn btn-xs btn-secondary' onclick={addPrecursorRow}>
              <i class='fas fa-plus fa-fw mr-1' aria-hidden='true'></i>Add
            </button>
            <button type='button' class='btn btn-xs btn-secondary' onclick={copyPrecursorMarkdown}>
              <i class='fas fa-copy fa-fw mr-1' aria-hidden='true'></i>Copy recipe
            </button>
          </div>
        </div>

        <div class='table-responsive'>
          <table class='table table-sm mb-2 mat-table'>
            <thead>
              <tr>
                <th>Precursor</th>
                <th>Element</th>
                <th>Purity %</th>
                <th>Excess %</th>
                <th class='text-right'>Weigh (g)</th>
                <th></th>
              </tr>
            </thead>
            <tbody>
              {#each precursorRows as row, idx (row.id)}
                <tr>
                  <td><input type='text' class='form-control form-control-sm mat-inline-input' aria-label='Precursor formula' bind:value={precursors[idx].formula} placeholder='e.g. BaCO3' /></td>
                  <td><input type='text' class='form-control form-control-sm mat-inline-input mat-w-el' aria-label='Target element' bind:value={precursors[idx].targetElement} placeholder='Ba' /></td>
                  <td><input type='number' step='0.1' min='1' max='100' class='form-control form-control-sm mat-inline-input mat-w-num' aria-label='Purity percent' bind:value={precursors[idx].purity} /></td>
                  <td><input type='number' step='0.5' min='-99' max='500' class='form-control form-control-sm mat-inline-input mat-w-num' aria-label='Excess percent' bind:value={precursors[idx].excess} /></td>
                  <td class='text-right align-middle'>
                    {#if row.error}
                      <span class='text-danger small'>{row.error}</span>
                    {:else}
                      <strong>{row.massG.toFixed(4)}</strong>
                      <div class='text-muted' style='font-size: 0.7rem;'>{row.mmol.toFixed(2)} mmol</div>
                    {/if}
                  </td>
                  <td class='align-middle'>
                    <button type='button' class='btn btn-xs btn-ghost text-danger' aria-label='Remove precursor' onclick={() => removePrecursorRow(row.id)}>
                      <i class='fas fa-trash-alt' aria-hidden='true'></i>
                    </button>
                  </td>
                </tr>
              {/each}
            </tbody>
          </table>
        </div>
        <div class='small text-muted'>
          Total precursor weight: <strong>{totalPrecursorMass.toFixed(4)} g</strong> ({(totalPrecursorMass * 1000).toFixed(1)} mg)
        </div>

        <hr class='my-3' />
        <h4 class='mat-subhead'>Solution Molarity & Dilution (using target M = {formulaResult.data ? formulaResult.data.molarMass.toFixed(3) : '—'} g/mol)</h4>
        <div class='form-row'>
          <div class='form-group col-4 mb-1'>
            <label for='solM' class='small mb-0'>Conc. (M)</label>
            <input id='solM' type='number' step='any' min='0' class='form-control form-control-sm' bind:value={solMolarity} />
          </div>
          <div class='form-group col-4 mb-1'>
            <label for='solV' class='small mb-0'>Volume (mL)</label>
            <input id='solV' type='number' step='any' min='0' class='form-control form-control-sm' bind:value={solVolumeMl} />
          </div>
          <div class='form-group col-4 mb-1 d-flex flex-column justify-content-end'>
            <span class='small text-muted'>Weigh solute:</span>
            <strong>{solMassG.toFixed(4)} g ({(solMassG * 1000).toFixed(1)} mg)</strong>
          </div>
        </div>
        <div class='form-row mt-2'>
          <div class='form-group col-3 mb-0'>
            <label for='dilC1' class='small mb-0'>Stock C1 (M)</label>
            <input id='dilC1' type='number' step='any' min='0' class='form-control form-control-sm' bind:value={dilC1} />
          </div>
          <div class='form-group col-3 mb-0'>
            <label for='dilC2' class='small mb-0'>Final C2 (M)</label>
            <input id='dilC2' type='number' step='any' min='0' class='form-control form-control-sm' bind:value={dilC2} />
          </div>
          <div class='form-group col-3 mb-0'>
            <label for='dilV2' class='small mb-0'>Final V2 (mL)</label>
            <input id='dilV2' type='number' step='any' min='0' class='form-control form-control-sm' bind:value={dilV2Ml} />
          </div>
          <div class='form-group col-3 mb-0 d-flex flex-column justify-content-end'>
            <span class='small text-muted'>Take stock V1:</span>
            <strong>{dilV1Ml.toFixed(2)} mL</strong>
          </div>
        </div>
      </section>
    </div>

  {:else if activeTab === 'xrd'}
    <div class='mat-wb-grid'>
      <section class='mat-card'>
        <div class='mat-card-head'>
          <h3><i class='fas fa-wave-square fa-fw' aria-hidden='true'></i>Bragg's Law & Scherrer Crystallite Size</h3>
        </div>

        <div class='form-row'>
          <div class='form-group col-sm-6 mb-2'>
            <label for='xrdAnodeSelect' class='small font-weight-bold mb-1'>X-ray source</label>
            <select id='xrdAnodeSelect' class='form-control form-control-sm' bind:value={xrdAnode} disabled={useCustomLambda}>
              {#each Object.entries(XRAY_WAVELENGTHS) as [key, info] (key)}
                <option value={key}>{info.label}</option>
              {/each}
            </select>
          </div>
          <div class='form-group col-sm-6 mb-2'>
            <label class='small font-weight-bold mb-1 d-flex align-items-center' style='gap: 6px;'>
              <input type='checkbox' bind:checked={useCustomLambda} /> Custom λ (Å)
            </label>
            <input type='number' step='0.0001' min='0.01' class='form-control form-control-sm' bind:value={customLambda} disabled={!useCustomLambda} aria-label='Custom wavelength in Angstroms' />
          </div>
        </div>

        <div class='form-row'>
          <div class='form-group col-sm-4 mb-2'>
            <label for='xrdModeSelect' class='small font-weight-bold mb-1'>Solve from</label>
            <select id='xrdModeSelect' class='form-control form-control-sm' bind:value={xrdMode}>
              <option value='2theta'>2θ (°) → d-spacing</option>
              <option value='d'>d-spacing (Å) → 2θ</option>
            </select>
          </div>
          {#if xrdMode === '2theta'}
            <div class='form-group col-sm-5 mb-2'>
              <label for='xrdTwoThetaIn' class='small font-weight-bold mb-1'>2θ (deg)</label>
              <input id='xrdTwoThetaIn' type='number' step='0.001' min='0.1' max='179.9' class='form-control form-control-sm' bind:value={xrdTwoTheta} />
            </div>
          {:else}
            <div class='form-group col-sm-5 mb-2'>
              <label for='xrdDIn' class='small font-weight-bold mb-1'>d-spacing (Å)</label>
              <input id='xrdDIn' type='number' step='0.001' min='0.1' class='form-control form-control-sm' bind:value={xrdDSpacing} />
            </div>
          {/if}
          <div class='form-group col-sm-3 mb-2'>
            <label for='xrdOrderIn' class='small font-weight-bold mb-1'>Order n</label>
            <input id='xrdOrderIn' type='number' step='1' min='1' max='10' class='form-control form-control-sm' bind:value={xrdOrder} />
          </div>
        </div>

        <div class='form-row'>
          <div class='form-group col-sm-4 mb-2'>
            <label for='schFwhm' class='small font-weight-bold mb-1'>Peak FWHM (°)</label>
            <input id='schFwhm' type='number' step='0.01' min='0' class='form-control form-control-sm' bind:value={scherrerFwhm} />
          </div>
          <div class='form-group col-sm-4 mb-2'>
            <label for='schInst' class='small font-weight-bold mb-1'>Instr. FWHM (°)</label>
            <input id='schInst' type='number' step='0.01' min='0' class='form-control form-control-sm' bind:value={scherrerInstFwhm} />
          </div>
          <div class='form-group col-sm-4 mb-2'>
            <label for='schK' class='small font-weight-bold mb-1'>Shape factor K</label>
            <input id='schK' type='number' step='0.01' min='0.1' max='2' class='form-control form-control-sm' bind:value={scherrerK} />
          </div>
        </div>

        {#if xrdResult}
          <div class='mat-kpi-strip'>
            <div class='mat-kpi-box'>
              <span class='mat-kpi-label'>2θ / θ</span>
              <strong>{xrdResult.twoTheta.toFixed(4)}° / {xrdResult.theta.toFixed(4)}°</strong>
            </div>
            <div class='mat-kpi-box'>
              <span class='mat-kpi-label'>d-spacing</span>
              <strong>{xrdResult.d.toFixed(5)} Å</strong>
            </div>
            <div class='mat-kpi-box'>
              <span class='mat-kpi-label'>Q (2π/d)</span>
              <strong>{xrdResult.q.toFixed(4)} Å⁻¹</strong>
            </div>
            {#if xrdResult.scherrerNm !== null}
              <div class='mat-kpi-box'>
                <span class='mat-kpi-label'>Crystallite Size D</span>
                <strong>{xrdResult.scherrerNm.toFixed(2)} nm</strong>
              </div>
            {/if}
          </div>
        {/if}
      </section>

      <section class='mat-card'>
        <div class='mat-card-head'>
          <h3><i class='fas fa-cubes fa-fw' aria-hidden='true'></i>Lattice d(hkl) / 2θ Reflection Generator</h3>
          {#if reflections.length > 0}
            <button type='button' class='btn btn-xs btn-secondary' onclick={copyReflectionsMarkdown}>
              <i class='fas fa-copy fa-fw mr-1' aria-hidden='true'></i>Copy table
            </button>
          {/if}
        </div>

        <div class='form-row'>
          <div class='form-group col-sm-4 mb-2'>
            <label for='latSys' class='small font-weight-bold mb-1'>System</label>
            <select id='latSys' class='form-control form-control-sm' bind:value={latticeSystem}>
              <option value='cubic'>Cubic (a)</option>
              <option value='tetragonal'>Tetragonal (a, c)</option>
              <option value='hexagonal'>Hexagonal (a, c)</option>
              <option value='orthorhombic'>Orthorhombic (a, b, c)</option>
            </select>
          </div>
          <div class='form-group col-sm-2 mb-2'>
            <label for='latA' class='small font-weight-bold mb-1'>a (Å)</label>
            <input id='latA' type='number' step='0.01' min='0.5' class='form-control form-control-sm' bind:value={latA} />
          </div>
          {#if latticeSystem === 'orthorhombic'}
            <div class='form-group col-sm-2 mb-2'>
              <label for='latB' class='small font-weight-bold mb-1'>b (Å)</label>
              <input id='latB' type='number' step='0.01' min='0.5' class='form-control form-control-sm' bind:value={latB} />
            </div>
          {/if}
          {#if latticeSystem !== 'cubic'}
            <div class='form-group col-sm-2 mb-2'>
              <label for='latC' class='small font-weight-bold mb-1'>c (Å)</label>
              <input id='latC' type='number' step='0.01' min='0.5' class='form-control form-control-sm' bind:value={latC} />
            </div>
          {/if}
          <div class='form-group col-sm-2 mb-2'>
            <label for='latMin' class='small font-weight-bold mb-1'>2θ min</label>
            <input id='latMin' type='number' step='1' min='1' max='170' class='form-control form-control-sm' bind:value={latMin2T} />
          </div>
          <div class='form-group col-sm-2 mb-2'>
            <label for='latMax' class='small font-weight-bold mb-1'>2θ max</label>
            <input id='latMax' type='number' step='1' min='5' max='179' class='form-control form-control-sm' bind:value={latMax2T} />
          </div>
        </div>

        <div class='table-responsive mat-scroll-table'>
          <table class='table table-sm mb-0 mat-table'>
            <thead>
              <tr>
                <th>(h k l)</th>
                <th class='text-right'>2θ (°)</th>
                <th class='text-right'>d (Å)</th>
                <th class='text-right'>Q (Å⁻¹)</th>
              </tr>
            </thead>
            <tbody>
              {#each reflections as r (`${r.h}_${r.k}_${r.l}`)}
                <tr>
                  <td><strong>({r.h} {r.k} {r.l})</strong></td>
                  <td class='text-right'>{r.twoTheta.toFixed(3)}</td>
                  <td class='text-right'>{r.dSpacing.toFixed(4)}</td>
                  <td class='text-right'>{r.q.toFixed(4)}</td>
                </tr>
              {/each}
            </tbody>
          </table>
        </div>
      </section>
    </div>

  {:else if activeTab === 'units'}
    <div class='mat-wb-grid'>
      <section class='mat-card'>
        <div class='mat-card-head'>
          <h3><i class='fas fa-arrows-left-right fa-fw' aria-hidden='true'></i>Spectroscopy & Energy Unit Converter</h3>
        </div>
        <div class='form-row'>
          <div class='form-group col-sm-7 mb-2'>
            <label for='unitVal' class='small font-weight-bold mb-1'>Value</label>
            <input id='unitVal' type='number' step='any' min='0' class='form-control form-control-sm' bind:value={unitInputVal} />
          </div>
          <div class='form-group col-sm-5 mb-2'>
            <label for='unitType' class='small font-weight-bold mb-1'>Input unit</label>
            <select id='unitType' class='form-control form-control-sm' bind:value={unitInputType}>
              <option value='eV'>eV (Electron-volts)</option>
              <option value='meV'>meV</option>
              <option value='nm'>nm (Wavelength)</option>
              <option value='um'>µm (Wavelength)</option>
              <option value='cm1'>cm⁻¹ (Wavenumber)</option>
              <option value='THz'>THz (Frequency)</option>
              <option value='kJmol'>kJ/mol</option>
              <option value='K'>K (E / kB)</option>
            </select>
          </div>
        </div>

        {#if unitResult}
          <div class='mat-kpi-strip'>
            <div class='mat-kpi-box'><span class='mat-kpi-label'>Energy (eV)</span><strong>{unitResult.eV.toFixed(5)} eV</strong></div>
            <div class='mat-kpi-box'><span class='mat-kpi-label'>meV</span><strong>{unitResult.meV.toFixed(2)} meV</strong></div>
            <div class='mat-kpi-box'><span class='mat-kpi-label'>Wavelength (nm)</span><strong>{unitResult.nm.toFixed(3)} nm</strong></div>
            <div class='mat-kpi-box'><span class='mat-kpi-label'>Wavelength (µm)</span><strong>{unitResult.um.toFixed(5)} µm</strong></div>
            <div class='mat-kpi-box'><span class='mat-kpi-label'>Wavenumber</span><strong>{unitResult.cm1.toFixed(2)} cm⁻¹</strong></div>
            <div class='mat-kpi-box'><span class='mat-kpi-label'>Frequency</span><strong>{unitResult.THz.toFixed(4)} THz</strong></div>
            <div class='mat-kpi-box'><span class='mat-kpi-label'>Molar Energy</span><strong>{unitResult.kJmol.toFixed(3)} kJ/mol</strong></div>
            <div class='mat-kpi-box'><span class='mat-kpi-label'>Thermal (E/kB)</span><strong>{unitResult.K.toFixed(1)} K</strong></div>
          </div>
        {/if}
      </section>

      <section class='mat-card'>
        <div class='mat-card-head'>
          <h3><i class='fas fa-layer-group fa-fw' aria-hidden='true'></i>Thin Film Sheet Resistance ↔ Resistivity</h3>
        </div>
        <div class='form-row'>
          <div class='form-group col-sm-6 mb-2'>
            <label for='filmRs' class='small font-weight-bold mb-1'>Sheet Resistance Rs (Ω/sq)</label>
            <input id='filmRs' type='number' step='any' min='0' class='form-control form-control-sm' bind:value={sheetResistance} />
          </div>
          <div class='form-group col-sm-6 mb-2'>
            <label for='filmThick' class='small font-weight-bold mb-1'>Film Thickness t (nm)</label>
            <input id='filmThick' type='number' step='any' min='0' class='form-control form-control-sm' bind:value={filmThicknessNm} />
          </div>
        </div>
        <div class='mat-kpi-strip'>
          <div class='mat-kpi-box'>
            <span class='mat-kpi-label'>Resistivity ρ</span>
            <strong>{resistivityOhmCm.toExponential(4)} Ω·cm</strong>
          </div>
          <div class='mat-kpi-box'>
            <span class='mat-kpi-label'>Resistivity (µΩ·cm)</span>
            <strong>{(resistivityOhmCm * 1e6).toFixed(2)} µΩ·cm</strong>
          </div>
          <div class='mat-kpi-box'>
            <span class='mat-kpi-label'>Conductivity σ</span>
            <strong>{conductivitySCm.toFixed(2)} S/cm</strong>
          </div>
        </div>
      </section>
    </div>

  {:else}
    <section class='mat-card'>
      <DataPlotter allowLocalUpload={true} compact={false} />
    </section>
  {/if}
</div>
