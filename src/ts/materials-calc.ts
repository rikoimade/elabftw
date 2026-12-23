/**
 * @author Nicolas CARPi / Deltablot
 * @copyright 2026 Nicolas CARPi
 * @see https://www.elabftw.net Official website
 * @license AGPL-3.0
 * @package elabftw
 */

// Exact CODATA 2018/2022 SI constants
export const PLANCK_J_S = 6.62607015e-34;
export const SPEED_OF_LIGHT_M_S = 299792458;
export const ELEMENTARY_CHARGE_C = 1.602176634e-19;
export const AVOGADRO = 6.02214076e23;
export const BOLTZMANN_J_K = 1.380649e-23;
export const HC_EV_NM = ((PLANCK_J_S * SPEED_OF_LIGHT_M_S) / ELEMENTARY_CHARGE_C) * 1e9;

export interface ElementInfo {
  z: number;
  name: string;
  mass: number;
}

export const ELEMENTS: Record<string, ElementInfo> = {
  H: { z: 1, name: 'Hydrogen', mass: 1.008 },
  He: { z: 2, name: 'Helium', mass: 4.002602 },
  Li: { z: 3, name: 'Lithium', mass: 6.94 },
  Be: { z: 4, name: 'Beryllium', mass: 9.0121831 },
  B: { z: 5, name: 'Boron', mass: 10.81 },
  C: { z: 6, name: 'Carbon', mass: 12.011 },
  N: { z: 7, name: 'Nitrogen', mass: 14.007 },
  O: { z: 8, name: 'Oxygen', mass: 15.999 },
  F: { z: 9, name: 'Fluorine', mass: 18.998403163 },
  Ne: { z: 10, name: 'Neon', mass: 20.1797 },
  Na: { z: 11, name: 'Sodium', mass: 22.98976928 },
  Mg: { z: 12, name: 'Magnesium', mass: 24.305 },
  Al: { z: 13, name: 'Aluminum', mass: 26.9815385 },
  Si: { z: 14, name: 'Silicon', mass: 28.085 },
  P: { z: 15, name: 'Phosphorus', mass: 30.973761998 },
  S: { z: 16, name: 'Sulfur', mass: 32.06 },
  Cl: { z: 17, name: 'Chlorine', mass: 35.45 },
  Ar: { z: 18, name: 'Argon', mass: 39.948 },
  K: { z: 19, name: 'Potassium', mass: 39.0983 },
  Ca: { z: 20, name: 'Calcium', mass: 40.078 },
  Sc: { z: 21, name: 'Scandium', mass: 44.955908 },
  Ti: { z: 22, name: 'Titanium', mass: 47.867 },
  V: { z: 23, name: 'Vanadium', mass: 50.9415 },
  Cr: { z: 24, name: 'Chromium', mass: 51.9961 },
  Mn: { z: 25, name: 'Manganese', mass: 54.938044 },
  Fe: { z: 26, name: 'Iron', mass: 55.845 },
  Co: { z: 27, name: 'Cobalt', mass: 58.933194 },
  Ni: { z: 28, name: 'Nickel', mass: 58.6934 },
  Cu: { z: 29, name: 'Copper', mass: 63.546 },
  Zn: { z: 30, name: 'Zinc', mass: 65.38 },
  Ga: { z: 31, name: 'Gallium', mass: 69.723 },
  Ge: { z: 32, name: 'Germanium', mass: 72.63 },
  As: { z: 33, name: 'Arsenic', mass: 74.921595 },
  Se: { z: 34, name: 'Selenium', mass: 78.971 },
  Br: { z: 35, name: 'Bromine', mass: 79.904 },
  Kr: { z: 36, name: 'Krypton', mass: 83.798 },
  Rb: { z: 37, name: 'Rubidium', mass: 85.4678 },
  Sr: { z: 38, name: 'Strontium', mass: 87.62 },
  Y: { z: 39, name: 'Yttrium', mass: 88.90584 },
  Zr: { z: 40, name: 'Zirconium', mass: 91.224 },
  Nb: { z: 41, name: 'Niobium', mass: 92.90637 },
  Mo: { z: 42, name: 'Molybdenum', mass: 95.95 },
  Tc: { z: 43, name: 'Technetium', mass: 98 },
  Ru: { z: 44, name: 'Ruthenium', mass: 101.07 },
  Rh: { z: 45, name: 'Rhodium', mass: 102.9055 },
  Pd: { z: 46, name: 'Palladium', mass: 106.42 },
  Ag: { z: 47, name: 'Silver', mass: 107.8682 },
  Cd: { z: 48, name: 'Cadmium', mass: 112.414 },
  In: { z: 49, name: 'Indium', mass: 114.818 },
  Sn: { z: 50, name: 'Tin', mass: 118.71 },
  Sb: { z: 51, name: 'Antimony', mass: 121.76 },
  Te: { z: 52, name: 'Tellurium', mass: 127.6 },
  I: { z: 53, name: 'Iodine', mass: 126.90447 },
  Xe: { z: 54, name: 'Xenon', mass: 131.293 },
  Cs: { z: 55, name: 'Cesium', mass: 132.90545196 },
  Ba: { z: 56, name: 'Barium', mass: 137.327 },
  La: { z: 57, name: 'Lanthanum', mass: 138.90547 },
  Ce: { z: 58, name: 'Cerium', mass: 140.116 },
  Pr: { z: 59, name: 'Praseodymium', mass: 140.90766 },
  Nd: { z: 60, name: 'Neodymium', mass: 144.242 },
  Pm: { z: 61, name: 'Promethium', mass: 145 },
  Sm: { z: 62, name: 'Samarium', mass: 150.36 },
  Eu: { z: 63, name: 'Europium', mass: 151.964 },
  Gd: { z: 64, name: 'Gadolinium', mass: 157.25 },
  Tb: { z: 65, name: 'Terbium', mass: 158.92535 },
  Dy: { z: 66, name: 'Dysprosium', mass: 162.5 },
  Ho: { z: 67, name: 'Holmium', mass: 164.93033 },
  Er: { z: 68, name: 'Erbium', mass: 167.259 },
  Tm: { z: 69, name: 'Thulium', mass: 168.93422 },
  Yb: { z: 70, name: 'Ytterbium', mass: 173.045 },
  Lu: { z: 71, name: 'Lutetium', mass: 174.9668 },
  Hf: { z: 72, name: 'Hafnium', mass: 178.49 },
  Ta: { z: 73, name: 'Tantalum', mass: 180.94788 },
  W: { z: 74, name: 'Tungsten', mass: 183.84 },
  Re: { z: 75, name: 'Rhenium', mass: 186.207 },
  Os: { z: 76, name: 'Osmium', mass: 190.23 },
  Ir: { z: 77, name: 'Iridium', mass: 192.217 },
  Pt: { z: 78, name: 'Platinum', mass: 195.084 },
  Au: { z: 79, name: 'Gold', mass: 196.966569 },
  Hg: { z: 80, name: 'Mercury', mass: 200.592 },
  Tl: { z: 81, name: 'Thallium', mass: 204.38 },
  Pb: { z: 82, name: 'Lead', mass: 207.2 },
  Bi: { z: 83, name: 'Bismuth', mass: 208.9804 },
  Po: { z: 84, name: 'Polonium', mass: 209 },
  At: { z: 85, name: 'Astatine', mass: 210 },
  Rn: { z: 86, name: 'Radon', mass: 222 },
  Fr: { z: 87, name: 'Francium', mass: 223 },
  Ra: { z: 88, name: 'Radium', mass: 226 },
  Ac: { z: 89, name: 'Actinium', mass: 227 },
  Th: { z: 90, name: 'Thorium', mass: 232.0377 },
  Pa: { z: 91, name: 'Protactinium', mass: 231.03588 },
  U: { z: 92, name: 'Uranium', mass: 238.02891 },
  Np: { z: 93, name: 'Neptunium', mass: 237 },
  Pu: { z: 94, name: 'Plutonium', mass: 244 },
  Am: { z: 95, name: 'Americium', mass: 243 },
  Cm: { z: 96, name: 'Curium', mass: 247 },
  Bk: { z: 97, name: 'Berkelium', mass: 247 },
  Cf: { z: 98, name: 'Californium', mass: 251 },
  Es: { z: 99, name: 'Einsteinium', mass: 252 },
  Fm: { z: 100, name: 'Fermium', mass: 257 },
  Md: { z: 101, name: 'Mendelevium', mass: 258 },
  No: { z: 102, name: 'Nobelium', mass: 259 },
  Lr: { z: 103, name: 'Lawrencium', mass: 266 },
  Rf: { z: 104, name: 'Rutherfordium', mass: 267 },
  Db: { z: 105, name: 'Dubnium', mass: 268 },
  Sg: { z: 106, name: 'Seaborgium', mass: 269 },
  Bh: { z: 107, name: 'Bohrium', mass: 270 },
  Hs: { z: 108, name: 'Hassium', mass: 277 },
  Mt: { z: 109, name: 'Meitnerium', mass: 278 },
  Ds: { z: 110, name: 'Darmstadtium', mass: 281 },
  Rg: { z: 111, name: 'Roentgenium', mass: 282 },
  Cn: { z: 112, name: 'Copernicium', mass: 285 },
  Nh: { z: 113, name: 'Nihonium', mass: 286 },
  Fl: { z: 114, name: 'Flerovium', mass: 289 },
  Mc: { z: 115, name: 'Moscovium', mass: 290 },
  Lv: { z: 116, name: 'Livermorium', mass: 293 },
  Ts: { z: 117, name: 'Tennessine', mass: 294 },
  Og: { z: 118, name: 'Oganesson', mass: 294 },
};

export interface ElementBreakdown {
  symbol: string;
  name: string;
  z: number;
  atomicMass: number;
  stoich: number;
  atPercent: number;
  wtPercent: number;
  massPerMol: number;
}

export interface FormulaAnalysis {
  formula: string;
  molarMass: number;
  totalAtoms: number;
  counts: Record<string, number>;
  elements: ElementBreakdown[];
}

export interface ReflectionRow {
  h: number;
  k: number;
  l: number;
  dSpacing: number;
  twoTheta: number;
  q: number;
}

export type CrystalSystem = 'cubic' | 'tetragonal' | 'hexagonal' | 'orthorhombic';

function readNumber(str: string, state: { pos: number }): number {
  const start = state.pos;
  let hasDot = false;
  while (state.pos < str.length) {
    const ch = str[state.pos];
    if (ch >= '0' && ch <= '9') {
      state.pos++;
    } else if (ch === '.' && !hasDot && state.pos + 1 < str.length && str[state.pos + 1] >= '0' && str[state.pos + 1] <= '9') {
      hasDot = true;
      state.pos++;
    } else {
      break;
    }
  }
  if (state.pos === start) return 1;
  const num = Number.parseFloat(str.slice(start, state.pos));
  if (!Number.isFinite(num) || num <= 0) {
    throw new Error('Stoichiometric subscript must be positive.');
  }
  return num;
}

function parseGroup(str: string, state: { pos: number }, expectClose: boolean, closeChar = ''): Record<string, number> {
  const counts: Record<string, number> = {};
  while (state.pos < str.length) {
    const ch = str[state.pos];
    if (ch === '(' || ch === '[') {
      state.pos++;
      const sub = parseGroup(str, state, true, ch === '(' ? ')' : ']');
      const mult = readNumber(str, state);
      for (const [sym, cnt] of Object.entries(sub)) {
        counts[sym] = (counts[sym] ?? 0) + cnt * mult;
      }
      continue;
    }
    if (ch === ')' || ch === ']') {
      if (!expectClose || ch !== closeChar) {
        throw new Error(`Unmatched bracket "${ch}".`);
      }
      state.pos++;
      return counts;
    }
    if (ch >= 'A' && ch <= 'Z') {
      let sym = ch;
      state.pos++;
      if (state.pos < str.length && str[state.pos] >= 'a' && str[state.pos] <= 'z') {
        sym += str[state.pos];
        state.pos++;
      }
      if (!ELEMENTS[sym]) {
        throw new Error(`Unknown element "${sym}".`);
      }
      const mult = readNumber(str, state);
      counts[sym] = (counts[sym] ?? 0) + mult;
      continue;
    }
    throw new Error(`Unexpected character "${ch}" at position ${state.pos}.`);
  }
  if (expectClose) {
    throw new Error('Unclosed bracket in formula.');
  }
  return counts;
}

export function parseFormula(raw: string): Record<string, number> {
  const cleaned = raw.replace(/\s+/g, '');
  if (!cleaned) throw new Error('Enter a chemical formula.');
  const normalized = cleaned
    .replace(/[·•⋅*]/g, '|')
    .replace(/(?<!\d)\.|(?<=[A-Za-z)\]])\./g, '|');
  const segments = normalized.split(/\|+/).filter(Boolean);
  const total: Record<string, number> = {};

  for (const seg of segments) {
    let mult = 1;
    let body = seg;
    const match = seg.match(/^(\d+(?:\.\d+)?)(.+)$/);
    if (match) {
      mult = Number.parseFloat(match[1]);
      body = match[2];
    }
    const state = { pos: 0 };
    const sub = parseGroup(body, state, false);
    if (state.pos !== body.length) {
      throw new Error(`Unexpected token "${body.slice(state.pos)}".`);
    }
    for (const [sym, cnt] of Object.entries(sub)) {
      total[sym] = (total[sym] ?? 0) + cnt * mult;
    }
  }
  if (Object.keys(total).length === 0) {
    throw new Error('No elements found in formula.');
  }
  return total;
}

export function analyzeFormula(raw: string): FormulaAnalysis {
  const counts = parseFormula(raw);
  let molarMass = 0;
  let totalAtoms = 0;
  for (const [sym, stoich] of Object.entries(counts)) {
    molarMass += ELEMENTS[sym].mass * stoich;
    totalAtoms += stoich;
  }
  const elements: ElementBreakdown[] = Object.entries(counts)
    .map(([symbol, stoich]) => {
      const info = ELEMENTS[symbol];
      const massPerMol = info.mass * stoich;
      return {
        symbol,
        name: info.name,
        z: info.z,
        atomicMass: info.mass,
        stoich,
        atPercent: (stoich / totalAtoms) * 100,
        wtPercent: (massPerMol / molarMass) * 100,
        massPerMol,
      };
    })
    .sort((a, b) => b.wtPercent - a.wtPercent);

  return {
    formula: raw.trim(),
    molarMass,
    totalAtoms,
    counts,
    elements,
  };
}

export function generateReflections(
  system: CrystalSystem,
  a: number,
  b: number,
  c: number,
  lambda: number,
  twoThetaMin: number,
  twoThetaMax: number,
  maxIndex = 6,
): ReflectionRow[] {
  if (a <= 0 || lambda <= 0) return [];
  const bb = system === 'cubic' || system === 'tetragonal' || system === 'hexagonal' ? a : b;
  const cc = system === 'cubic' ? a : c;
  if (bb <= 0 || cc <= 0) return [];

  const seenD = new Map<string, ReflectionRow>();

  for (let h = 0; h <= maxIndex; h++) {
    for (let k = 0; k <= maxIndex; k++) {
      for (let l = 0; l <= maxIndex; l++) {
        if (h === 0 && k === 0 && l === 0) continue;
        if (system === 'cubic' && (h < k || k < l)) continue;
        if ((system === 'tetragonal' || system === 'hexagonal') && h < k) continue;

        let invD2: number;
        if (system === 'cubic') {
          invD2 = (h * h + k * k + l * l) / (a * a);
        } else if (system === 'tetragonal') {
          invD2 = (h * h + k * k) / (a * a) + (l * l) / (cc * cc);
        } else if (system === 'hexagonal') {
          invD2 = (4 / 3) * ((h * h + h * k + k * k) / (a * a)) + (l * l) / (cc * cc);
        } else {
          invD2 = (h * h) / (a * a) + (k * k) / (bb * bb) + (l * l) / (cc * cc);
        }

        if (invD2 <= 0) continue;
        const d = 1 / Math.sqrt(invD2);
        const sinTheta = lambda / (2 * d);
        if (sinTheta <= 0 || sinTheta >= 1) continue;
        const twoTheta = (2 * Math.asin(sinTheta) * 180) / Math.PI;
        if (twoTheta < twoThetaMin || twoTheta > twoThetaMax) continue;

        const key = `${h}_${k}_${l}`;
        seenD.set(key, {
          h,
          k,
          l,
          dSpacing: d,
          twoTheta,
          q: (2 * Math.PI) / d,
        });
      }
    }
  }

  return [...seenD.values()].sort((r1, r2) => r1.twoTheta - r2.twoTheta).slice(0, 60);
}

export interface UnitConversions {
  eV: number;
  meV: number;
  nm: number;
  um: number;
  cm1: number;
  THz: number;
  kJmol: number;
  K: number;
}

export function convertFromEv(ev: number): UnitConversions | null {
  if (!Number.isFinite(ev) || ev <= 0) return null;
  const joules = ev * ELEMENTARY_CHARGE_C;
  const nm = HC_EV_NM / ev;
  return {
    eV: ev,
    meV: ev * 1000,
    nm,
    um: nm / 1000,
    cm1: ev / ((100 * PLANCK_J_S * SPEED_OF_LIGHT_M_S) / ELEMENTARY_CHARGE_C),
    THz: (joules / PLANCK_J_S) / 1e12,
    kJmol: (joules * AVOGADRO) / 1000,
    K: joules / BOLTZMANN_J_K,
  };
}

export function toEv(value: number, unit: keyof UnitConversions): number | null {
  if (!Number.isFinite(value) || value <= 0) return null;
  const map: Record<keyof UnitConversions, () => number> = {
    eV: () => value,
    meV: () => value / 1000,
    nm: () => HC_EV_NM / value,
    um: () => HC_EV_NM / (value * 1000),
    cm1: () => (value * 100 * PLANCK_J_S * SPEED_OF_LIGHT_M_S) / ELEMENTARY_CHARGE_C,
    THz: () => (value * 1e12 * PLANCK_J_S) / ELEMENTARY_CHARGE_C,
    kJmol: () => (value * 1000) / (AVOGADRO * ELEMENTARY_CHARGE_C),
    K: () => (value * BOLTZMANN_J_K) / ELEMENTARY_CHARGE_C,
  };
  return map[unit]();
}
