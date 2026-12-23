/**
 * @author Nicolas CARPi / Deltablot
 * @copyright 2026 Nicolas CARPi
 * @see https://www.elabftw.net Official website
 * @license AGPL-3.0
 * @package elabftw
 */

export interface CrystalMetadata {
  format: 'cif' | 'vasp' | 'xyz';
  formula: string | null;
  spaceGroup: string | null;
  a: number | null;
  b: number | null;
  c: number | null;
  alpha: number | null;
  beta: number | null;
  gamma: number | null;
  volume: number | null;
  atomCount: number | null;
}

const CRYSTAL_EXTENSIONS = new Set(['cif', 'mcif', 'vasp']);
const STRUCTURE_EXTENSIONS = new Set(['cif', 'mcif', 'vasp', 'xyz']);

export function isCrystalExtension(ext: string | undefined): boolean {
  return Boolean(ext && CRYSTAL_EXTENSIONS.has(ext.toLowerCase()));
}

export function isStructureExtension(ext: string | undefined): boolean {
  return Boolean(ext && STRUCTURE_EXTENSIONS.has(ext.toLowerCase()));
}

function parseCifFloat(raw: string | undefined): number | null {
  if (!raw) return null;
  // Strip crystallographic uncertainty parentheses, e.g. 5.4309(2) -> 5.4309
  const cleaned = raw.trim().replace(/\([^)]*\)/g, '');
  const val = Number.parseFloat(cleaned);
  return Number.isFinite(val) ? val : null;
}

function extractCifTag(text: string, tags: string[]): string | null {
  for (const tag of tags) {
    const escaped = tag.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
    const regex = new RegExp(`^\\s*${escaped}\\s+(.+?)\\s*$`, 'im');
    const match = text.match(regex);
    if (match?.[1]) {
      const val = match[1].trim().replace(/^['"]|['"]$/g, '').trim();
      if (val !== '' && val !== '?' && val !== '.') {
        return val;
      }
    }
  }
  return null;
}

export function computeCellVolume(
  a: number,
  b: number,
  c: number,
  alphaDeg: number,
  betaDeg: number,
  gammaDeg: number,
): number | null {
  if (a <= 0 || b <= 0 || c <= 0) return null;
  const toRad = (deg: number): number => (deg * Math.PI) / 180;
  const ca = Math.cos(toRad(alphaDeg));
  const cb = Math.cos(toRad(betaDeg));
  const cg = Math.cos(toRad(gammaDeg));
  const term = 1 - ca * ca - cb * cb - cg * cg + 2 * ca * cb * cg;
  if (term <= 0) return null;
  return a * b * c * Math.sqrt(term);
}

export function parseCifMetadata(text: string): CrystalMetadata {
  const formula = extractCifTag(text, [
    '_chemical_formula_sum',
    '_chemical_formula_structural',
    '_chemical_formula_iupac',
  ]);
  const spaceGroup = extractCifTag(text, [
    '_space_group_name_H-M_alt',
    '_symmetry_space_group_name_H-M',
    '_space_group_name_Hall',
  ]);

  const a = parseCifFloat(extractCifTag(text, ['_cell_length_a']) ?? undefined);
  const b = parseCifFloat(extractCifTag(text, ['_cell_length_b']) ?? undefined);
  const c = parseCifFloat(extractCifTag(text, ['_cell_length_c']) ?? undefined);
  const alpha = parseCifFloat(extractCifTag(text, ['_cell_angle_alpha']) ?? undefined);
  const beta = parseCifFloat(extractCifTag(text, ['_cell_angle_beta']) ?? undefined);
  const gamma = parseCifFloat(extractCifTag(text, ['_cell_angle_gamma']) ?? undefined);

  let volume = parseCifFloat(extractCifTag(text, ['_cell_volume']) ?? undefined);
  if (volume === null && a !== null && b !== null && c !== null && alpha !== null && beta !== null && gamma !== null) {
    volume = computeCellVolume(a, b, c, alpha, beta, gamma);
  }

  return {
    format: 'cif',
    formula,
    spaceGroup,
    a,
    b,
    c,
    alpha,
    beta,
    gamma,
    volume,
    atomCount: null,
  };
}

function vecNorm(v: [number, number, number]): number {
  return Math.hypot(v[0], v[1], v[2]);
}

function vecAngleDeg(u: [number, number, number], v: [number, number, number]): number | null {
  const nu = vecNorm(u);
  const nv = vecNorm(v);
  if (nu <= 0 || nv <= 0) return null;
  const dot = u[0] * v[0] + u[1] * v[1] + u[2] * v[2];
  const cos = Math.max(-1, Math.min(1, dot / (nu * nv)));
  return (Math.acos(cos) * 180) / Math.PI;
}

export function parseVaspMetadata(text: string): CrystalMetadata {
  const lines = text.split(/\r?\n/).map(line => line.trim());
  const scale = Number.parseFloat(lines[1] ?? '');
  const parseVec = (line: string | undefined): [number, number, number] | null => {
    if (!line) return null;
    const nums = line.split(/\s+/).map(Number);
    if (nums.length < 3 || nums.slice(0, 3).some(n => !Number.isFinite(n))) return null;
    const mult = Number.isFinite(scale) && scale > 0 ? scale : 1;
    return [nums[0] * mult, nums[1] * mult, nums[2] * mult];
  };

  const v1 = parseVec(lines[2]);
  const v2 = parseVec(lines[3]);
  const v3 = parseVec(lines[4]);

  let a: number | null = null;
  let b: number | null = null;
  let c: number | null = null;
  let alpha: number | null = null;
  let beta: number | null = null;
  let gamma: number | null = null;
  let volume: number | null = null;

  if (v1 && v2 && v3) {
    a = vecNorm(v1);
    b = vecNorm(v2);
    c = vecNorm(v3);
    alpha = vecAngleDeg(v2, v3);
    beta = vecAngleDeg(v1, v3);
    gamma = vecAngleDeg(v1, v2);
    // |v1 · (v2 × v3)|
    const crossX = v2[1] * v3[2] - v2[2] * v3[1];
    const crossY = v2[2] * v3[0] - v2[0] * v3[2];
    const crossZ = v2[0] * v3[1] - v2[1] * v3[0];
    volume = Math.abs(v1[0] * crossX + v1[1] * crossY + v1[2] * crossZ);
  }

  // VASP 5 has species names on line 5 and counts on line 6; VASP 4 has counts on line 5
  let formula: string | null = null;
  let atomCount: number | null = null;
  const line5Tokens = (lines[5] ?? '').split(/\s+/).filter(Boolean);
  const line6Tokens = (lines[6] ?? '').split(/\s+/).filter(Boolean);
  if (line5Tokens.length > 0 && line5Tokens.every(tok => /^[A-Z][a-z]?$/.test(tok))) {
    const counts = line6Tokens.map(tok => Number.parseInt(tok, 10)).filter(n => Number.isFinite(n) && n > 0);
    if (counts.length === line5Tokens.length) {
      formula = line5Tokens.map((sym, idx) => (counts[idx] === 1 ? sym : `${sym}${counts[idx]}`)).join('');
      atomCount = counts.reduce((acc, n) => acc + n, 0);
    }
  } else if (line5Tokens.length > 0 && line5Tokens.every(tok => /^\d+$/.test(tok))) {
    atomCount = line5Tokens.map(tok => Number.parseInt(tok, 10)).reduce((acc, n) => acc + n, 0);
  }

  return {
    format: 'vasp',
    formula,
    spaceGroup: null,
    a,
    b,
    c,
    alpha,
    beta,
    gamma,
    volume,
    atomCount,
  };
}

export function parseXyzMetadata(text: string): CrystalMetadata {
  const lines = text.split(/\r?\n/).map(line => line.trim()).filter(Boolean);
  const declaredCount = Number.parseInt(lines[0] ?? '', 10);
  const counts = new Map<string, number>();

  for (let i = 2; i < lines.length; i++) {
    const first = lines[i].split(/\s+/)[0];
    if (first && /^[A-Z][a-z]?$/.test(first)) {
      counts.set(first, (counts.get(first) ?? 0) + 1);
    }
  }

  const formula = counts.size > 0
    ? [...counts.entries()].map(([sym, n]) => (n === 1 ? sym : `${sym}${n}`)).join('')
    : null;
  const totalAtoms = counts.size > 0
    ? [...counts.values()].reduce((acc, n) => acc + n, 0)
    : (Number.isFinite(declaredCount) && declaredCount > 0 ? declaredCount : null);

  return {
    format: 'xyz',
    formula,
    spaceGroup: null,
    a: null,
    b: null,
    c: null,
    alpha: null,
    beta: null,
    gamma: null,
    volume: null,
    atomCount: totalAtoms,
  };
}

export function parseStructureMetadata(text: string, ext: string): CrystalMetadata | null {
  const lower = ext.toLowerCase();
  if (lower === 'cif' || lower === 'mcif') return parseCifMetadata(text);
  if (lower === 'vasp') return parseVaspMetadata(text);
  if (lower === 'xyz') return parseXyzMetadata(text);
  return null;
}
