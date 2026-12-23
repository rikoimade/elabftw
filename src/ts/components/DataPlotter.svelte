<script lang='ts'>
  /**
   * @author Nicolas CARPi / Deltablot
   * @copyright 2026 Nicolas CARPi
   * @see https://www.elabftw.net Official website
   * @license AGPL-3.0
   * @package elabftw
   */
  import { notify } from '../notify';
  import {
    braggDSpacing,
    detectPeaks,
    exportSvgToPng,
    inferPreset,
    parseTabularText,
    PLOT_PRESETS,
    XRAY_WAVELENGTHS,
    type AttachedPlotFile,
    type DetectedPeak,
    type ParsedDataset,
  } from '../data-plotter-utils';
  import {
    parseInstrumentFile,
    type InstrumentMetadata,
  } from '../instrument-parsers';

  let {
    attachedFiles = [],
    allowLocalUpload = true,
    compact = false,
  } = $props<{
    attachedFiles?: AttachedPlotFile[];
    allowLocalUpload?: boolean;
    compact?: boolean;
  }>();

  const VB_W = 760;
  const VB_H = 340;
  const PAD_L = 62;
  const PAD_R = 18;
  const PAD_T = 18;
  const PAD_B = 46;
  const PLOT_W = VB_W - PAD_L - PAD_R;
  const PLOT_H = VB_H - PAD_T - PAD_B;

  let datasets = $state<ParsedDataset[]>([]);
  let metadataList = $state<InstrumentMetadata[]>([]);
  let loadedUrls = $state<Record<string, boolean>>({});
  let loadingUrl = $state<string | null>(null);
  let errorMessage = $state('');

  let presetId = $state('generic');
  let xAxisLabel = $state('X');
  let yAxisLabel = $state('Y');
  let normMode = $state<'none' | 'minmax' | 'max'>('none');
  let waterfallOffset = $state(0);
  let logY = $state(false);
  let reverseX = $state(false);
  let showPeaks = $state(true);
  let peakProminence = $state(0.08);
  let xrdAnode = $state('CuKa');
  let detectedLambda = $state<number | null>(null);

  let zoomRange = $state<[number, number] | null>(null);
  let dragStartX = $state<number | null>(null);
  let dragCurrentX = $state<number | null>(null);
  let hoverInfo = $state<{ x: number; y: number; svgX: number; svgY: number } | null>(null);
  let pasteText = $state('');
  let showPasteBox = $state(false);
  let svgEl = $state<SVGSVGElement | null>(null);

  const activePreset = $derived(PLOT_PRESETS[presetId] ?? PLOT_PRESETS.generic);
  const activeLambda = $derived(
    activePreset.isXrd
      ? (detectedLambda ?? XRAY_WAVELENGTHS[xrdAnode]?.lambda ?? 1.54184)
      : null,
  );

  function applyPreset(nextId: string): void {
    presetId = nextId;
    const p = PLOT_PRESETS[nextId] ?? PLOT_PRESETS.generic;
    xAxisLabel = p.xLabel;
    yAxisLabel = p.yLabel;
    reverseX = p.reverseX;
  }

  async function ingestBuffer(
    buffer: ArrayBuffer,
    filename: string,
    fileId: string,
    thumbUrl?: string,
  ): Promise<void> {
    const res = await parseInstrumentFile(buffer, filename, fileId, datasets.length);
    if (res.datasets.length > 0 && datasets.length === 0) {
      applyPreset(res.suggestedPreset);
      if (res.xLabel) xAxisLabel = res.xLabel;
      if (res.yLabel) yAxisLabel = res.yLabel;
      // Multi-curve Origin / stacked files look much clearer normalized & vertically stacked.
      if (res.datasets.length > 3) {
        normMode = 'minmax';
        waterfallOffset = 0.45;
        showPeaks = false;
      }
    }
    if (res.wavelengthAngstrom !== null) {
      detectedLambda = res.wavelengthAngstrom;
    }
    if (res.datasets.length > 0) {
      datasets = [...datasets, ...res.datasets];
    }
    if (res.metadata) {
      const enriched = thumbUrl ? { ...res.metadata, previewUrl: thumbUrl } : res.metadata;
      metadataList = [...metadataList.filter(m => m.fileId !== fileId), enriched];
    }
    zoomRange = null;
  }

  async function loadAttachedFile(file: AttachedPlotFile): Promise<void> {
    const filePrefix = `upload_${file.id}`;
    if (loadedUrls[file.url]) {
      datasets = datasets.filter(d => d.id !== filePrefix && !d.id.startsWith(`${filePrefix}_`));
      metadataList = metadataList.filter(m => m.fileId !== filePrefix);
      const next = { ...loadedUrls };
      delete next[file.url];
      loadedUrls = next;
      return;
    }
    loadingUrl = file.url;
    errorMessage = '';
    try {
      const resp = await fetch(file.url);
      if (!resp.ok) {
        throw new Error(`HTTP ${resp.status} loading ${file.name}`);
      }
      const buffer = await resp.arrayBuffer();
      await ingestBuffer(buffer, file.name, filePrefix, file.thumbUrl);
      loadedUrls = { ...loadedUrls, [file.url]: true };
    } catch (err) {
      errorMessage = err instanceof Error ? err.message : 'Failed to parse instrument/data file.';
    } finally {
      loadingUrl = null;
    }
  }

  async function handleLocalFiles(event: Event): Promise<void> {
    const input = event.target as HTMLInputElement;
    if (!input.files || input.files.length === 0) return;
    errorMessage = '';
    for (const file of Array.from(input.files)) {
      try {
        const buffer = await file.arrayBuffer();
        const fileId = `local_${Date.now()}_${Math.random().toString(36).slice(2, 6)}`;
        await ingestBuffer(buffer, file.name, fileId);
      } catch (err) {
        errorMessage = err instanceof Error ? err.message : `Could not parse ${file.name}`;
      }
    }
    input.value = '';
  }

  async function copyMetadataMarkdown(meta: InstrumentMetadata): Promise<void> {
    const header = `**Instrument Metadata — ${meta.filename}** (${meta.format})\n\n| Parameter | Value |\n| --- | --- |`;
    const rows = meta.entries.map(e => `| ${e.key} | ${e.value.replace(/\|/g, '\\|')} |`);
    await navigator.clipboard.writeText(`${header}\n${rows.join('\n')}`);
    notify.success('Instrument metadata table copied to clipboard.');
  }

  function removeMetadata(fileId: string): void {
    metadataList = metadataList.filter(m => m.fileId !== fileId);
    const match = fileId.match(/^upload_(\d+)$/);
    if (match) {
      const stillHasSeries = datasets.some(d => d.id === fileId || d.id.startsWith(`${fileId}_`));
      if (!stillHasSeries) {
        const matched = attachedFiles.find(f => f.id === Number(match[1]));
        if (matched && loadedUrls[matched.url]) {
          const next = { ...loadedUrls };
          delete next[matched.url];
          loadedUrls = next;
        }
      }
    }
  }

  function handlePasteLoad(): void {
    if (!pasteText.trim()) return;
    errorMessage = '';
    try {
      const parsed = parseTabularText(pasteText, `Pasted #${datasets.length + 1}`, datasets.length);
      if (datasets.length === 0) {
        applyPreset(inferPreset(parsed.name, parsed.columns));
      }
      datasets = [...datasets, parsed];
      pasteText = '';
      showPasteBox = false;
      zoomRange = null;
    } catch (err) {
      errorMessage = err instanceof Error ? err.message : 'Could not parse pasted text.';
    }
  }

  function loadDemoXrd(): void {
    const lines = ['2theta_deg,Intensity'];
    const peaks = [
      { pos: 28.44, amp: 1000, w: 0.16 },
      { pos: 47.30, amp: 550, w: 0.19 },
      { pos: 56.12, amp: 310, w: 0.21 },
      { pos: 69.13, amp: 120, w: 0.24 },
      { pos: 76.38, amp: 140, w: 0.25 },
    ];
    for (let x = 20; x <= 80; x += 0.08) {
      let y = 18 + Math.sin(x * 0.7) * 2.5;
      for (const pk of peaks) {
        const z = (x - pk.pos) / pk.w;
        y += pk.amp * Math.exp(-0.5 * z * z);
      }
      lines.push(`${x.toFixed(2)},${y.toFixed(2)}`);
    }
    const parsed = parseTabularText(lines.join('\n'), 'Si_standard_XRD.csv', datasets.length);
    applyPreset('xrd');
    datasets = [...datasets, parsed];
    zoomRange = null;
  }

  function removeDataset(id: string): void {
    datasets = datasets.filter(d => d.id !== id);
    const match = id.match(/^upload_(\d+)/);
    if (match) {
      const prefix = `upload_${match[1]}`;
      const stillPresent = datasets.some(d => d.id === prefix || d.id.startsWith(`${prefix}_`));
      if (!stillPresent) {
        const numId = Number(match[1]);
        const matched = attachedFiles.find(f => f.id === numId);
        if (matched) {
          const next = { ...loadedUrls };
          delete next[matched.url];
          loadedUrls = next;
        }
        metadataList = metadataList.filter(m => m.fileId !== prefix);
      }
    }
    if (datasets.length === 0) {
      zoomRange = null;
      detectedLambda = null;
    }
  }

  function toggleSeries(id: string): void {
    datasets = datasets.map(d => (d.id === id ? { ...d, visible: !d.visible } : d));
  }

  function updateCol(id: string, axis: 'xCol' | 'yCol', val: number): void {
    datasets = datasets.map(d => (d.id === id ? { ...d, [axis]: val } : d));
    zoomRange = null;
  }

  $effect(() => {
    const handler = (event: Event): void => {
      const detail = (event as CustomEvent<{ uploadId: number }>).detail;
      const target = attachedFiles.find(f => f.id === detail?.uploadId);
      if (target && !loadedUrls[target.url]) {
        void loadAttachedFile(target);
      }
    };
    window.addEventListener('elab-plot-upload', handler);
    return () => window.removeEventListener('elab-plot-upload', handler);
  });

  const processedSeries = $derived.by(() => {
    const visible = datasets.filter(d => d.visible);
    return visible.map((ds, seriesIdx) => {
      const rawPoints: Array<{ x: number; y: number }> = [];
      for (const row of ds.rows) {
        const x = row[ds.xCol];
        const y = row[ds.yCol];
        if (!Number.isFinite(x) || !Number.isFinite(y)) continue;
        if (zoomRange && (x < zoomRange[0] || x > zoomRange[1])) continue;
        rawPoints.push({ x, y });
      }
      rawPoints.sort((a, b) => a.x - b.x);

      let minY = Number.POSITIVE_INFINITY;
      let maxY = Number.NEGATIVE_INFINITY;
      for (const pt of rawPoints) {
        if (pt.y < minY) minY = pt.y;
        if (pt.y > maxY) maxY = pt.y;
      }
      const spanY = maxY - minY;
      const stepOffset = normMode === 'none'
        ? waterfallOffset * (spanY > 0 ? spanY : 1)
        : waterfallOffset;

      const points = rawPoints.map(pt => {
        let yVal = pt.y;
        if (normMode === 'minmax' && spanY > 0) {
          yVal = (pt.y - minY) / spanY;
        } else if (normMode === 'max' && maxY !== 0) {
          yVal = pt.y / Math.abs(maxY);
        }
        yVal += seriesIdx * stepOffset;
        return { x: pt.x, y: yVal, rawY: pt.y };
      });

      const plotPoints = logY
        ? points.filter(p => p.y > 0).map(p => ({ ...p, yPlot: Math.log10(p.y) }))
        : points.map(p => ({ ...p, yPlot: p.y }));

      const peaks = showPeaks
        ? detectPeaks(rawPoints, ds.name, peakProminence, activeLambda)
        : [];

      return { ds, points: plotPoints, peaks };
    });
  });

  const bounds = $derived.by(() => {
    let xMin = Number.POSITIVE_INFINITY;
    let xMax = Number.NEGATIVE_INFINITY;
    let yMin = Number.POSITIVE_INFINITY;
    let yMax = Number.NEGATIVE_INFINITY;

    for (const s of processedSeries) {
      for (const pt of s.points) {
        if (pt.x < xMin) xMin = pt.x;
        if (pt.x > xMax) xMax = pt.x;
        if (pt.yPlot < yMin) yMin = pt.yPlot;
        if (pt.yPlot > yMax) yMax = pt.yPlot;
      }
    }

    if (!Number.isFinite(xMin) || !Number.isFinite(yMin)) {
      return { xMin: 0, xMax: 1, yMin: 0, yMax: 1 };
    }
    if (xMax === xMin) {
      xMin -= 1;
      xMax += 1;
    }
    const yPad = (yMax - yMin) * 0.08 || 1;
    return { xMin, xMax, yMin: yMin - yPad * 0.3, yMax: yMax + yPad };
  });

  function mapX(x: number): number {
    const frac = (x - bounds.xMin) / (bounds.xMax - bounds.xMin);
    const oriented = reverseX ? 1 - frac : frac;
    return PAD_L + oriented * PLOT_W;
  }

  function unmapX(svgX: number): number {
    const oriented = (svgX - PAD_L) / PLOT_W;
    const frac = reverseX ? 1 - oriented : oriented;
    return bounds.xMin + frac * (bounds.xMax - bounds.xMin);
  }

  function mapY(y: number): number {
    const frac = (y - bounds.yMin) / (bounds.yMax - bounds.yMin);
    return PAD_T + (1 - frac) * PLOT_H;
  }

  function unmapY(svgY: number): number {
    const frac = 1 - (svgY - PAD_T) / PLOT_H;
    return bounds.yMin + frac * (bounds.yMax - bounds.yMin);
  }

  function makeTicks(min: number, max: number, count = 6): number[] {
    const out: number[] = [];
    for (let i = 0; i < count; i++) {
      out.push(min + ((max - min) * i) / (count - 1));
    }
    return out;
  }

  function formatTick(val: number): string {
    const abs = Math.abs(val);
    if (abs === 0) return '0';
    if (abs >= 10000 || abs < 0.01) return val.toExponential(1);
    if (abs >= 100) return val.toFixed(0);
    if (abs >= 10) return val.toFixed(1);
    return val.toFixed(2);
  }

  function buildPolyline(points: Array<{ x: number; yPlot: number }>): string {
    // Downsample gently if > 3000 points for crisp, smooth SVG rendering
    const step = points.length > 3000 ? Math.ceil(points.length / 3000) : 1;
    const coords: string[] = [];
    for (let i = 0; i < points.length; i += step) {
      coords.push(`${mapX(points[i].x).toFixed(1)},${mapY(points[i].yPlot).toFixed(1)}`);
    }
    if (step > 1 && points.length > 0) {
      const last = points[points.length - 1];
      coords.push(`${mapX(last.x).toFixed(1)},${mapY(last.yPlot).toFixed(1)}`);
    }
    return coords.join(' ');
  }

  const allPeaks = $derived.by((): DetectedPeak[] =>
    processedSeries.flatMap(s => s.peaks),
  );

  function getSvgCoords(event: MouseEvent): { svgX: number; svgY: number } | null {
    if (!svgEl) return null;
    const rect = svgEl.getBoundingClientRect();
    if (rect.width <= 0 || rect.height <= 0) return null;
    const svgX = ((event.clientX - rect.left) / rect.width) * VB_W;
    const svgY = ((event.clientY - rect.top) / rect.height) * VB_H;
    return { svgX, svgY };
  }

  function onSvgMouseMove(event: MouseEvent): void {
    const pt = getSvgCoords(event);
    if (!pt || pt.svgX < PAD_L || pt.svgX > VB_W - PAD_R || pt.svgY < PAD_T || pt.svgY > VB_H - PAD_B) {
      hoverInfo = null;
      return;
    }
    const yVal = unmapY(pt.svgY);
    hoverInfo = {
      x: unmapX(pt.svgX),
      y: logY ? 10 ** yVal : yVal,
      svgX: pt.svgX,
      svgY: pt.svgY,
    };
    if (dragStartX !== null) {
      dragCurrentX = pt.svgX;
    }
  }

  function onSvgMouseDown(event: MouseEvent): void {
    const pt = getSvgCoords(event);
    if (!pt || pt.svgX < PAD_L || pt.svgX > VB_W - PAD_R) return;
    dragStartX = pt.svgX;
    dragCurrentX = pt.svgX;
  }

  function onSvgMouseUp(): void {
    if (dragStartX !== null && dragCurrentX !== null && Math.abs(dragCurrentX - dragStartX) > 12) {
      const x1 = unmapX(dragStartX);
      const x2 = unmapX(dragCurrentX);
      zoomRange = [Math.min(x1, x2), Math.max(x1, x2)];
    }
    dragStartX = null;
    dragCurrentX = null;
  }

  async function copyPeaksMarkdown(): Promise<void> {
    if (allPeaks.length === 0) return;
    const header = activeLambda !== null
      ? '| Series | 2θ (°) | d-spacing (Å) | Intensity | Rel. (%) |\n| --- | ---: | ---: | ---: | ---: |'
      : `| Series | ${xAxisLabel} | ${yAxisLabel} | Rel. (%) |\n| --- | ---: | ---: | ---: |`;
    const rows = allPeaks.map(pk => (activeLambda !== null
      ? `| ${pk.seriesName} | ${pk.x.toFixed(3)} | ${pk.dSpacingAngstrom !== null ? pk.dSpacingAngstrom.toFixed(4) : '-'} | ${pk.y.toFixed(2)} | ${pk.relIntensity.toFixed(1)} |`
      : `| ${pk.seriesName} | ${pk.x.toFixed(3)} | ${pk.y.toFixed(3)} | ${pk.relIntensity.toFixed(1)} |`));
    await navigator.clipboard.writeText(`${header}\n${rows.join('\n')}`);
    notify.success('Peak table copied to clipboard.');
  }

  function handleExportPng(): void {
    if (!svgEl) return;
    const base = datasets[0]?.name.replace(/\.[^.]+$/, '') ?? 'characterization-plot';
    exportSvgToPng(svgEl, `${base}.png`);
  }
</script>

<div class='mat-plotter' class:is-compact={compact}>
  {#if attachedFiles.length > 0}
    <div class='mat-plotter-attachments'>
      <span class='mat-plotter-section-label'>Attached data files:</span>
      {#each attachedFiles as file (file.id)}
        <button
          type='button'
          class='btn btn-xs {loadedUrls[file.url] ? 'btn-primary' : 'btn-secondary'}'
          disabled={loadingUrl === file.url}
          onclick={() => loadAttachedFile(file)}
        >
          <i class='fas {loadingUrl === file.url ? 'fa-spinner fa-spin' : (loadedUrls[file.url] ? 'fa-check' : 'fa-chart-line')} fa-fw mr-1' aria-hidden='true'></i>{file.name}
        </button>
      {/each}
    </div>
  {/if}

  <div class='mat-plotter-toolbar'>
    <label class='mat-plotter-field'>
      <span>Preset</span>
      <select class='form-control form-control-sm' value={presetId} onchange={(e) => applyPreset((e.target as HTMLSelectElement).value)}>
        {#each Object.values(PLOT_PRESETS) as preset (preset.id)}
          <option value={preset.id}>{preset.label}</option>
        {/each}
      </select>
    </label>

    <label class='mat-plotter-field'>
      <span>Normalize</span>
      <select class='form-control form-control-sm' bind:value={normMode}>
        <option value='none'>Raw</option>
        <option value='minmax'>Min–Max [0, 1]</option>
        <option value='max'>Peak Max = 1</option>
      </select>
    </label>

    {#if datasets.length > 1}
      <label class='mat-plotter-field'>
        <span>Offset ({waterfallOffset.toFixed(2)})</span>
        <input type='range' min='0' max='1.5' step='0.05' bind:value={waterfallOffset} />
      </label>
    {/if}

    {#if activePreset.isXrd}
      <label class='mat-plotter-field'>
        <span>Anode</span>
        <select class='form-control form-control-sm' value={xrdAnode} onchange={(e) => { xrdAnode = (e.target as HTMLSelectElement).value; detectedLambda = null; }}>
          {#each Object.entries(XRAY_WAVELENGTHS) as [key, info] (key)}
            <option value={key}>{info.label}</option>
          {/each}
        </select>
        {#if detectedLambda !== null}
          <span class='badge badge-info' title='Wavelength read from instrument file'>λ = {detectedLambda.toFixed(5)} Å</span>
        {/if}
      </label>
    {/if}

    <label class='mat-plotter-check'>
      <input type='checkbox' bind:checked={logY} />
      <span>Log Y</span>
    </label>

    <label class='mat-plotter-check'>
      <input type='checkbox' bind:checked={reverseX} />
      <span>Reverse X</span>
    </label>

    <label class='mat-plotter-check'>
      <input type='checkbox' bind:checked={showPeaks} />
      <span>Peaks</span>
    </label>

    {#if allowLocalUpload}
      <label class='btn btn-sm btn-secondary mb-0'>
        <i class='fas fa-upload fa-fw mr-1' aria-hidden='true'></i>Load Data / Instrument File
        <input type='file' accept='.brml,.bmrl,.eva,.tif,.tiff,.xrdml,.ras,.uxd,.xye,.jdx,.dx,.vms,.opj,.opju,.csv,.tsv,.xy,.dat,.txt,.asc' multiple hidden onchange={handleLocalFiles} />
      </label>
      <button type='button' class='btn btn-sm btn-secondary' onclick={() => { showPasteBox = !showPasteBox; }}>
        <i class='fas fa-paste fa-fw mr-1' aria-hidden='true'></i>Paste XY
      </button>
      {#if datasets.length === 0}
        <button type='button' class='btn btn-sm btn-ghost' onclick={loadDemoXrd}>
          Demo Si XRD
        </button>
      {/if}
    {/if}

    {#if zoomRange !== null}
      <button type='button' class='btn btn-sm btn-secondary' onclick={() => { zoomRange = null; }}>
        <i class='fas fa-magnifying-glass-minus fa-fw mr-1' aria-hidden='true'></i>Reset zoom
      </button>
    {/if}

    {#if datasets.length > 0}
      <button type='button' class='btn btn-sm btn-primary ml-auto' onclick={handleExportPng}>
        <i class='fas fa-image fa-fw mr-1' aria-hidden='true'></i>Export PNG
      </button>
    {/if}
  </div>

  {#if showPasteBox}
    <div class='mat-plotter-paste'>
      <textarea
        class='form-control form-control-sm'
        rows='4'
        bind:value={pasteText}
        placeholder='Paste 2+ numeric columns (CSV, TSV, or space-separated XY data)...'
      ></textarea>
      <div class='mt-1'>
        <button type='button' class='btn btn-sm btn-primary' onclick={handlePasteLoad}>Plot pasted data</button>
        <button type='button' class='btn btn-sm btn-secondary ml-1' onclick={() => { showPasteBox = false; }}>Cancel</button>
      </div>
    </div>
  {/if}

  {#if errorMessage}
    <div class='alert alert-danger py-1 px-2 my-2 small'>{errorMessage}</div>
  {/if}

  {#if metadataList.length > 0}
    <div class='mat-inst-meta-stack'>
      {#each metadataList as meta (meta.fileId)}
        <div class='mat-inst-meta-card'>
          <div class='mat-inst-meta-head'>
            <div>
              <strong><i class='fas fa-microscope fa-fw mr-1' aria-hidden='true'></i>{meta.filename}</strong>
              <span class='mat-inst-badge ml-1'>{meta.format}</span>
            </div>
            <div class='d-flex align-items-center' style='gap: 6px;'>
              <button type='button' class='btn btn-xs btn-secondary' onclick={() => copyMetadataMarkdown(meta)}>
                <i class='fas fa-copy fa-fw mr-1' aria-hidden='true'></i>Copy metadata
              </button>
              <button type='button' class='mat-series-remove' aria-label='Dismiss metadata' onclick={() => removeMetadata(meta.fileId)}>
                <i class='fas fa-xmark' aria-hidden='true'></i>
              </button>
            </div>
          </div>
          <div class='mat-inst-meta-body'>
            {#if meta.previewUrl}
              <img class='mat-inst-preview-img' src={meta.previewUrl} alt={meta.filename} />
            {/if}
            <dl class='mat-inst-meta-grid mb-0'>
              {#each meta.entries as item (`${meta.fileId}_${item.key}`)}
                <div class='mat-inst-meta-cell'>
                  <dt>{item.key}</dt>
                  <dd>{item.value}</dd>
                </div>
              {/each}
            </dl>
          </div>
        </div>
      {/each}
    </div>
  {/if}

  {#if datasets.length > 0}
    <div class='mat-plotter-series-bar'>
      {#each datasets as ds (ds.id)}
        <div class='mat-series-chip'>
          <button
            type='button'
            class='mat-series-toggle'
            aria-pressed={ds.visible}
            onclick={() => toggleSeries(ds.id)}
            title='Toggle series visibility'
          >
            <span class='mat-series-swatch' style={`background:${ds.visible ? ds.color : 'var(--secondlevel)'}`}></span>
            <span class='mat-series-name'>{ds.name}</span>
          </button>
          {#if ds.columns.length > 2}
            <select
              class='mat-col-select'
              aria-label='X column'
              value={ds.xCol}
              onchange={(e) => updateCol(ds.id, 'xCol', Number((e.target as HTMLSelectElement).value))}
            >
              {#each ds.columns as col, idx (idx)}
                <option value={idx}>X: {col}</option>
              {/each}
            </select>
            <select
              class='mat-col-select'
              aria-label='Y column'
              value={ds.yCol}
              onchange={(e) => updateCol(ds.id, 'yCol', Number((e.target as HTMLSelectElement).value))}
            >
              {#each ds.columns as col, idx (idx)}
                <option value={idx}>Y: {col}</option>
              {/each}
            </select>
          {/if}
          <button type='button' class='mat-series-remove' aria-label={`Remove ${ds.name}`} onclick={() => removeDataset(ds.id)}>
            <i class='fas fa-xmark' aria-hidden='true'></i>
          </button>
        </div>
      {/each}
    </div>

    <div class='mat-plotter-canvas-wrap'>
      <!-- svelte-ignore a11y_no_noninteractive_element_interactions -->
      <svg
        bind:this={svgEl}
        class='mat-plotter-svg'
        viewBox={`0 0 ${VB_W} ${VB_H}`}
        role='img'
        aria-label='Characterization XY plot'
        onmousemove={onSvgMouseMove}
        onmouseleave={() => { hoverInfo = null; dragStartX = null; dragCurrentX = null; }}
        onmousedown={onSvgMouseDown}
        onmouseup={onSvgMouseUp}
      >
        {#each makeTicks(bounds.yMin, bounds.yMax, 5) as tick (tick)}
          {@const y = mapY(tick)}
          <line x1={PAD_L} y1={y} x2={VB_W - PAD_R} y2={y} stroke='var(--firstlevel)' stroke-dasharray='3,3' />
          <text x={PAD_L - 8} y={y + 4} text-anchor='end' class='mat-axis-tick'>
            {logY ? `10^${tick.toFixed(1)}` : formatTick(tick)}
          </text>
        {/each}

        {#each makeTicks(bounds.xMin, bounds.xMax, 6) as tick (tick)}
          {@const x = mapX(tick)}
          <line x1={x} y1={PAD_T} x2={x} y2={VB_H - PAD_B} stroke='var(--firstlevel)' stroke-dasharray='3,3' />
          <text x={x} y={VB_H - PAD_B + 16} text-anchor='middle' class='mat-axis-tick'>{formatTick(tick)}</text>
        {/each}

        <rect x={PAD_L} y={PAD_T} width={PLOT_W} height={PLOT_H} fill='none' stroke='var(--secondlevel)' stroke-width='1' />

        {#if dragStartX !== null && dragCurrentX !== null}
          <rect
            x={Math.min(dragStartX, dragCurrentX)}
            y={PAD_T}
            width={Math.abs(dragCurrentX - dragStartX)}
            height={PLOT_H}
            fill='var(--primary)'
            fill-opacity='0.14'
          />
        {/if}

        {#each processedSeries as item (item.ds.id)}
          {#if item.points.length > 0}
            <polyline
              fill='none'
              stroke={item.ds.color}
              stroke-width='1.75'
              stroke-linejoin='round'
              points={buildPolyline(item.points)}
            />
          {/if}
          {#if showPeaks}
            {#each item.peaks as pk (`${item.ds.id}_${pk.x}`)}
              {@const matchPt = item.points.find(p => p.x === pk.x)}
              {#if matchPt}
                {@const px = mapX(matchPt.x)}
                {@const py = mapY(matchPt.yPlot)}
                <circle cx={px} cy={py} r='3' fill={item.ds.color} />
                <text x={px} y={Math.max(PAD_T + 10, py - 6)} text-anchor='middle' class='mat-peak-label'>
                  {pk.x.toFixed(2)}
                </text>
              {/if}
            {/each}
          {/if}
        {/each}

        {#if hoverInfo}
          <line x1={hoverInfo.svgX} y1={PAD_T} x2={hoverInfo.svgX} y2={VB_H - PAD_B} stroke='var(--medium)' stroke-dasharray='2,2' />
          <line x1={PAD_L} y1={hoverInfo.svgY} x2={VB_W - PAD_R} y2={hoverInfo.svgY} stroke='var(--medium)' stroke-dasharray='2,2' />
        {/if}

        <text x={PAD_L + PLOT_W / 2} y={VB_H - 8} text-anchor='middle' class='mat-axis-label'>{xAxisLabel}</text>
        <text
          x='16'
          y={PAD_T + PLOT_H / 2}
          text-anchor='middle'
          transform={`rotate(-90 16 ${PAD_T + PLOT_H / 2})`}
          class='mat-axis-label'
        >
          {logY ? `log10(${yAxisLabel})` : yAxisLabel}
        </text>
      </svg>

      <div class='mat-plotter-status'>
        {#if hoverInfo}
          <span><strong>{xAxisLabel}:</strong> {hoverInfo.x.toFixed(4)}</span>
          <span><strong>{yAxisLabel}:</strong> {formatTick(hoverInfo.y)}</span>
          {#if activeLambda !== null}
            {@const d = braggDSpacing(hoverInfo.x, activeLambda)}
            {#if d !== null}
              <span><strong>d:</strong> {d.toFixed(4)} Å</span>
            {/if}
          {/if}
        {:else}
          <span>Drag horizontally on the plot to zoom X range. Hover for coordinates.</span>
        {/if}
      </div>
    </div>

    {#if showPeaks && allPeaks.length > 0}
      <div class='mat-peaks-panel'>
        <div class='mat-peaks-header'>
          <strong>Detected peaks ({allPeaks.length})</strong>
          <div class='d-flex align-items-center' style='gap: 8px;'>
            <label class='mat-plotter-field mb-0'>
              <span>Min prominence</span>
              <input type='range' min='0.02' max='0.4' step='0.02' bind:value={peakProminence} />
            </label>
            <button type='button' class='btn btn-xs btn-secondary' onclick={copyPeaksMarkdown}>
              <i class='fas fa-copy fa-fw mr-1' aria-hidden='true'></i>Copy table
            </button>
          </div>
        </div>
        <div class='table-responsive'>
          <table class='table table-sm mb-0 mat-peaks-table'>
            <thead>
              <tr>
                <th>Series</th>
                <th class='text-right'>{xAxisLabel}</th>
                {#if activeLambda !== null}
                  <th class='text-right'>d (Å)</th>
                {/if}
                <th class='text-right'>Raw Y</th>
                <th class='text-right'>Rel. (%)</th>
              </tr>
            </thead>
            <tbody>
              {#each allPeaks as pk, idx (`${pk.seriesName}_${pk.x}_${idx}`)}
                <tr>
                  <td>{pk.seriesName}</td>
                  <td class='text-right'>{pk.x.toFixed(3)}</td>
                  {#if activeLambda !== null}
                    <td class='text-right'>{pk.dSpacingAngstrom !== null ? pk.dSpacingAngstrom.toFixed(4) : '—'}</td>
                  {/if}
                  <td class='text-right'>{pk.y.toFixed(2)}</td>
                  <td class='text-right'>{pk.relIntensity.toFixed(1)}%</td>
                </tr>
              {/each}
            </tbody>
          </table>
        </div>
      </div>
    {/if}
  {:else if metadataList.length === 0}
    <div class='mat-plotter-empty'>
      {attachedFiles.length > 0
        ? 'Select one or more attached instrument or data files above to inspect metadata and plot curves.'
        : 'Load a native instrument file (.brml, .eva, .opj, .tif/.tiff TEM/SEM, .xrdml, .ras, .uxd, .jdx, .vms) or tabular file (.csv, .tsv, .xy, .xye, .dat) to inspect metadata and plot spectra/diffractograms.'}
    </div>
  {/if}
</div>
