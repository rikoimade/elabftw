/**
 * @author Nicolas CARPi / Deltablot
 * @copyright 2026 Nicolas CARPi
 * @see https://www.elabftw.net Official website
 * @license AGPL-3.0
 * @package elabftw
 */

export interface AttachedPlotFile {
  id: number;
  name: string;
  url: string;
}

export interface ParsedDataset {
  id: string;
  name: string;
  columns: string[];
  rows: number[][];
  xCol: number;
  yCol: number;
  visible: boolean;
  color: string;
}

export interface DetectedPeak {
  seriesName: string;
  x: number;
  y: number;
  relIntensity: number;
  dSpacingAngstrom: number | null;
}

export interface PlotPreset {
  id: string;
  label: string;
  xLabel: string;
  yLabel: string;
  reverseX: boolean;
  isXrd: boolean;
}

export const PLOT_PRESETS: Record<string, PlotPreset> = {
  generic: { id: 'generic', label: 'Generic XY', xLabel: 'X', yLabel: 'Y', reverseX: false, isXrd: false },
  xrd: { id: 'xrd', label: 'XRD', xLabel: '2θ (°)', yLabel: 'Intensity (a.u.)', reverseX: false, isXrd: true },
  uvvis: { id: 'uvvis', label: 'UV-Vis / PL', xLabel: 'Wavelength (nm)', yLabel: 'Absorbance / Intensity', reverseX: false, isXrd: false },
  raman: { id: 'raman', label: 'Raman', xLabel: 'Raman Shift (cm⁻¹)', yLabel: 'Intensity (a.u.)', reverseX: false, isXrd: false },
  ftir: { id: 'ftir', label: 'FTIR', xLabel: 'Wavenumber (cm⁻¹)', yLabel: 'Transmittance / Absorbance', reverseX: true, isXrd: false },
  xps: { id: 'xps', label: 'XPS', xLabel: 'Binding Energy (eV)', yLabel: 'Intensity (CPS)', reverseX: true, isXrd: false },
  tga: { id: 'tga', label: 'TGA / DSC', xLabel: 'Temperature (°C)', yLabel: 'Mass (%) / Heat Flow', reverseX: false, isXrd: false },
  iv: { id: 'iv', label: 'I-V / J-V', xLabel: 'Voltage (V)', yLabel: 'Current / Current Density', reverseX: false, isXrd: false },
};

export const XRAY_WAVELENGTHS: Record<string, { label: string; lambda: number }> = {
  CuKa: { label: 'Cu Kα (1.54184 Å)', lambda: 1.54184 },
  CuKa1: { label: 'Cu Kα1 (1.54060 Å)', lambda: 1.540598 },
  CoKa: { label: 'Co Kα (1.79026 Å)', lambda: 1.79026 },
  MoKa: { label: 'Mo Kα (0.71073 Å)', lambda: 0.71073 },
  CrKa: { label: 'Cr Kα (2.29100 Å)', lambda: 2.29100 },
};

export const SERIES_PALETTE = [
  '#0c58ab',
  '#0f766e',
  '#d97706',
  '#b91c1c',
  '#7c3aed',
  '#2563eb',
  '#059669',
  '#db2777',
];

function splitRow(line: string, delimiter: string): string[] {
  if (delimiter === 'ws') {
    return line.trim().split(/\s+/);
  }
  return line.split(delimiter).map(cell => cell.trim().replace(/^["']|["']$/g, ''));
}

function detectDelimiter(sampleLines: string[]): string {
  const candidates = [',', '\t', ';'];
  let bestDelim = 'ws';
  let bestScore = 0;

  for (const delim of candidates) {
    let score = 0;
    for (const line of sampleLines) {
      const parts = splitRow(line, delim);
      if (parts.length >= 2) {
        const numericCount = parts.filter(p => p !== '' && Number.isFinite(Number(p))).length;
        if (numericCount >= 2) score += numericCount;
      }
    }
    if (score > bestScore) {
      bestScore = score;
      bestDelim = delim;
    }
  }
  return bestDelim;
}

export function parseTabularText(text: string, name: string, colorIndex = 0): ParsedDataset {
  const rawLines = text.split(/\r?\n/);
  const nonEmpty: string[] = [];

  for (const raw of rawLines) {
    const trimmed = raw.trim();
    if (!trimmed) continue;
    if (/^(#|;|!|\/\/|%)/.test(trimmed)) continue;
    nonEmpty.push(trimmed);
  }

  const sampleForDelim = nonEmpty.slice(0, 40);
  const delimiter = detectDelimiter(sampleForDelim);

  let headerCandidates: string[] | null = null;
  const rows: number[][] = [];
  let maxCols = 0;

  for (const line of nonEmpty) {
    const parts = splitRow(line, delimiter);
    if (parts.length < 2) continue;
    const nums = parts.map(p => (p === '' ? Number.NaN : Number(p)));
    const finiteCount = nums.filter(n => Number.isFinite(n)).length;

    if (finiteCount >= 2 && finiteCount >= Math.ceil(parts.length * 0.7)) {
      rows.push(nums);
      if (nums.length > maxCols) maxCols = nums.length;
    } else if (rows.length === 0) {
      headerCandidates = parts;
    }
  }

  if (rows.length === 0 || maxCols < 2) {
    throw new Error(`No numeric XY columns found in "${name}".`);
  }

  const columns: string[] = [];
  for (let i = 0; i < maxCols; i++) {
    const candidate = headerCandidates?.[i]?.trim();
    columns.push(candidate && candidate.length <= 48 ? candidate : `Col ${i + 1}`);
  }

  return {
    id: `${name}_${Date.now()}_${Math.random().toString(36).slice(2, 7)}`,
    name,
    columns,
    rows,
    xCol: 0,
    yCol: 1,
    visible: true,
    color: SERIES_PALETTE[colorIndex % SERIES_PALETTE.length],
  };
}

export function inferPreset(name: string, columns: string[]): string {
  const haystack = `${name} ${columns.join(' ')}`.toLowerCase();
  if (/xrd|2theta|2\s*theta|two_theta|diffract|\.xy\b/.test(haystack)) return 'xrd';
  if (/ftir|infrared|wavenumber/.test(haystack)) return 'ftir';
  if (/raman/.test(haystack)) return 'raman';
  if (/xps|binding\s*energy/.test(haystack)) return 'xps';
  if (/uv[-_\s]?vis|absorbance|wavelength|photolum|pl_/.test(haystack)) return 'uvvis';
  if (/tga|dsc|thermograv|heat\s*flow|temperature/.test(haystack)) return 'tga';
  if (/\bi-?v\b|\bj-?v\b|voltage|current/.test(haystack)) return 'iv';
  return 'generic';
}

export function braggDSpacing(twoThetaDeg: number, wavelengthAngstrom: number): number | null {
  if (twoThetaDeg <= 0 || twoThetaDeg >= 180 || wavelengthAngstrom <= 0) return null;
  const sinTheta = Math.sin(((twoThetaDeg / 2) * Math.PI) / 180);
  if (sinTheta <= 0) return null;
  return wavelengthAngstrom / (2 * sinTheta);
}

export function detectPeaks(
  points: Array<{ x: number; y: number }>,
  seriesName: string,
  prominenceFraction: number,
  xrdWavelength: number | null,
  maxPeaks = 12,
): DetectedPeak[] {
  if (points.length < 3) return [];
  let minY = Number.POSITIVE_INFINITY;
  let maxY = Number.NEGATIVE_INFINITY;
  for (const pt of points) {
    if (pt.y < minY) minY = pt.y;
    if (pt.y > maxY) maxY = pt.y;
  }
  const span = maxY - minY;
  if (span <= 0) return [];

  const minProm = span * Math.max(0.01, prominenceFraction);
  const window = Math.max(1, Math.min(8, Math.floor(points.length / 80)));
  const candidates: Array<{ x: number; y: number; prominence: number }> = [];

  for (let i = window; i < points.length - window; i++) {
    const y = points[i].y;
    let isMax = true;
    let leftMin = y;
    let rightMin = y;

    for (let j = i - window; j <= i + window; j++) {
      if (j !== i && points[j].y > y) {
        isMax = false;
        break;
      }
    }
    if (!isMax) continue;

    for (let j = i - 1; j >= Math.max(0, i - window * 6); j--) {
      if (points[j].y < leftMin) leftMin = points[j].y;
      if (points[j].y > y) break;
    }
    for (let j = i + 1; j <= Math.min(points.length - 1, i + window * 6); j++) {
      if (points[j].y < rightMin) rightMin = points[j].y;
      if (points[j].y > y) break;
    }

    const prominence = y - Math.max(leftMin, rightMin);
    if (prominence >= minProm) {
      candidates.push({ x: points[i].x, y, prominence });
    }
  }

  candidates.sort((a, b) => b.y - a.y);
  const top = candidates.slice(0, maxPeaks).sort((a, b) => a.x - b.x);
  return top.map(p => ({
    seriesName,
    x: p.x,
    y: p.y,
    relIntensity: span > 0 ? ((p.y - minY) / span) * 100 : 100,
    dSpacingAngstrom: xrdWavelength !== null ? braggDSpacing(p.x, xrdWavelength) : null,
  }));
}

export function exportSvgToPng(svgEl: SVGSVGElement, filename: string): void {
  const clone = svgEl.cloneNode(true) as SVGSVGElement;
  const rect = svgEl.getBoundingClientRect();
  const width = Math.max(640, Math.round(rect.width));
  const height = Math.max(360, Math.round(rect.height));
  clone.setAttribute('width', String(width));
  clone.setAttribute('height', String(height));

  const bg = document.createElementNS('http://www.w3.org/2000/svg', 'rect');
  bg.setAttribute('x', '0');
  bg.setAttribute('y', '0');
  bg.setAttribute('width', String(width));
  bg.setAttribute('height', String(height));
  bg.setAttribute('fill', '#ffffff');
  clone.insertBefore(bg, clone.firstChild);

  const serializer = new XMLSerializer();
  const svgStr = serializer.serializeToString(clone);
  const svgBlob = new Blob([svgStr], { type: 'image/svg+xml;charset=utf-8' });
  const url = URL.createObjectURL(svgBlob);

  const img = new Image();
  img.onload = () => {
    const scale = 2;
    const canvas = document.createElement('canvas');
    canvas.width = width * scale;
    canvas.height = height * scale;
    const ctx = canvas.getContext('2d');
    if (ctx) {
      ctx.scale(scale, scale);
      ctx.drawImage(img, 0, 0, width, height);
      const link = document.createElement('a');
      link.download = filename.endsWith('.png') ? filename : `${filename}.png`;
      link.href = canvas.toDataURL('image/png');
      link.click();
    }
    URL.revokeObjectURL(url);
  };
  img.src = url;
}
