/**
 * @author Nicolas CARPi / Deltablot
 * @copyright 2026 Nicolas CARPi
 * @see https://www.elabftw.net Official website
 * @license AGPL-3.0
 * @package elabftw
 */
import {
  inferPreset,
  parseTabularText,
  SERIES_PALETTE,
  type ParsedDataset,
} from './data-plotter-utils';

export interface MetadataEntry {
  key: string;
  value: string;
}

export interface InstrumentMetadata {
  fileId: string;
  filename: string;
  format: string;
  technique: string;
  sampleName: string | null;
  instrument: string | null;
  wavelengthAngstrom: number | null;
  previewUrl?: string | null;
  entries: MetadataEntry[];
}

export interface InstrumentParseResult {
  datasets: ParsedDataset[];
  metadata: InstrumentMetadata | null;
  suggestedPreset: string;
  wavelengthAngstrom: number | null;
  xLabel?: string;
  yLabel?: string;
}

const MAX_ZIP_ENTRIES = 200;
const MAX_DECOMPRESSED_BYTES = 25 * 1024 * 1024; // 25 MiB guard against zip bombs

const NATIVE_INSTRUMENT_EXTS = new Set([
  'brml',
  'bmrl',
  'eva',
  'xrdml',
  'ras',
  'uxd',
  'xye',
  'jdx',
  'dx',
  'vms',
  'opj',
  'opju',
  'tif',
  'tiff',
]);

export function isNativeInstrumentExtension(ext: string): boolean {
  return NATIVE_INSTRUMENT_EXTS.has(ext.toLowerCase());
}

function getExtension(filename: string): string {
  const parts = filename.toLowerCase().split('.');
  return parts.length > 1 ? parts[parts.length - 1] : '';
}

function decodeText(buffer: ArrayBuffer): string {
  try {
    return new TextDecoder('utf-8', { fatal: false }).decode(buffer);
  } catch {
    return new TextDecoder('latin1').decode(buffer);
  }
}

async function inflateRaw(compressed: Uint8Array): Promise<Uint8Array> {
  if (typeof DecompressionStream === 'undefined') {
    throw new Error('This browser does not support native ZIP decompression (DecompressionStream).');
  }
  const stream = new DecompressionStream('deflate-raw');
  const writer = stream.writable.getWriter();
  const reader = stream.readable.getReader();
  const safeCopy = new Uint8Array(compressed.byteLength);
  safeCopy.set(compressed);

  // Drain readable concurrently with writing so large XML entries never deadlock on backpressure.
  const writePromise = (async () => {
    try {
      await writer.write(safeCopy);
      await writer.close();
    } catch {
      // Reader cancellation will abort writer cleanly.
    }
  })();

  const readPromise = (async (): Promise<Uint8Array> => {
    const chunks: Uint8Array[] = [];
    let total = 0;

    while (true) {
      const { done, value } = await reader.read();
      if (done) break;
      if (value) {
        total += value.byteLength;
        if (total > MAX_DECOMPRESSED_BYTES) {
          await reader.cancel();
          throw new Error('Decompressed instrument archive exceeds 25 MB safety limit.');
        }
        chunks.push(value);
      }
    }

    const out = new Uint8Array(total);
    let offset = 0;
    for (const chunk of chunks) {
      out.set(chunk, offset);
      offset += chunk.byteLength;
    }
    return out;
  })();

  const [, inflated] = await Promise.all([writePromise, readPromise]);
  return inflated;
}

interface ZipEntryRecord {
  name: string;
  method: number;
  compSize: number;
  uncompSize: number;
  localHeaderOffset: number;
}

/**
 * Lightweight zero-dependency ZIP reader for Bruker .brml and Origin .opju archives (Stored & Deflate).
 */
async function readZipXmlEntries(
  buffer: ArrayBuffer,
  includePredicate?: (name: string) => boolean,
): Promise<Map<string, string>> {
  const bytes = new Uint8Array(buffer);
  const view = new DataView(buffer);
  if (bytes.length < 22) {
    throw new Error('Archive is too small to be a valid ZIP container.');
  }

  // Locate End of Central Directory record (signature 0x06054b50)
  const minOffset = Math.max(0, bytes.length - 65557);
  let eocdOffset = -1;
  for (let pos = bytes.length - 22; pos >= minOffset; pos--) {
    if (view.getUint32(pos, true) === 0x06054b50) {
      eocdOffset = pos;
      break;
    }
  }
  if (eocdOffset < 0) {
    throw new Error('Not a valid ZIP container (missing EOCD signature).');
  }

  const totalEntries = view.getUint16(eocdOffset + 10, true);
  const cdOffset = view.getUint32(eocdOffset + 16, true);
  const records: ZipEntryRecord[] = [];
  const nameDecoder = new TextDecoder('utf-8');

  let pos = cdOffset;
  const maxEntries = Math.min(totalEntries, MAX_ZIP_ENTRIES);
  for (let i = 0; i < maxEntries && pos + 46 <= bytes.length; i++) {
    if (view.getUint32(pos, true) !== 0x02014b50) break;
    const method = view.getUint16(pos + 10, true);
    let compSize = view.getUint32(pos + 20, true);
    let uncompSize = view.getUint32(pos + 24, true);
    const nameLen = view.getUint16(pos + 28, true);
    const extraLen = view.getUint16(pos + 30, true);
    const commentLen = view.getUint16(pos + 32, true);
    let localHeaderOffset = view.getUint32(pos + 42, true);

    const name = nameDecoder.decode(bytes.subarray(pos + 46, pos + 46 + nameLen));

    // Handle ZIP64 Extended Information extra field (tag 0x0001), used by Bruker DAVINCI .brml archives
    if (compSize === 0xffffffff || uncompSize === 0xffffffff || localHeaderOffset === 0xffffffff) {
      let exPos = pos + 46 + nameLen;
      const exEnd = Math.min(bytes.length, exPos + extraLen);
      while (exPos + 4 <= exEnd) {
        const tag = view.getUint16(exPos, true);
        const fieldLen = view.getUint16(exPos + 2, true);
        let cursor = exPos + 4;
        if (tag === 0x0001) {
          if (uncompSize === 0xffffffff && cursor + 8 <= exPos + 4 + fieldLen) {
            uncompSize = Number(view.getBigUint64(cursor, true));
            cursor += 8;
          }
          if (compSize === 0xffffffff && cursor + 8 <= exPos + 4 + fieldLen) {
            compSize = Number(view.getBigUint64(cursor, true));
            cursor += 8;
          }
          if (localHeaderOffset === 0xffffffff && cursor + 8 <= exPos + 4 + fieldLen) {
            localHeaderOffset = Number(view.getBigUint64(cursor, true));
          }
          break;
        }
        exPos += 4 + fieldLen;
      }
    }

    records.push({ name, method, compSize, uncompSize, localHeaderOffset });
    pos += 46 + nameLen + extraLen + commentLen;
  }

  const xmlMap = new Map<string, string>();
  let totalInflated = 0;

  for (const rec of records) {
    if (includePredicate) {
      if (!includePredicate(rec.name)) continue;
    } else if (!rec.name.toLowerCase().endsWith('.xml')) {
      continue;
    }
    if (rec.uncompSize > MAX_DECOMPRESSED_BYTES) continue;
    const lh = rec.localHeaderOffset;
    if (lh + 30 > bytes.length || view.getUint32(lh, true) !== 0x04034b50) continue;

    const lhNameLen = view.getUint16(lh + 26, true);
    const lhExtraLen = view.getUint16(lh + 28, true);
    const dataStart = lh + 30 + lhNameLen + lhExtraLen;
    const dataEnd = dataStart + rec.compSize;
    if (dataEnd > bytes.length) continue;

    const rawSlice = bytes.subarray(dataStart, dataEnd);
    let contentBytes: Uint8Array;
    if (rec.method === 0) {
      contentBytes = rawSlice;
    } else if (rec.method === 8) {
      contentBytes = await inflateRaw(rawSlice);
    } else {
      continue;
    }

    totalInflated += contentBytes.byteLength;
    if (totalInflated > MAX_DECOMPRESSED_BYTES) break;
    xmlMap.set(rec.name, new TextDecoder('utf-8', { fatal: false }).decode(contentBytes));
  }

  return xmlMap;
}

function findTagTextIgnoreNs(doc: Document, localNames: string[]): string | null {
  const targets = new Set(localNames.map(n => n.toLowerCase()));
  const all = doc.getElementsByTagName('*');
  for (let i = 0; i < all.length; i++) {
    const el = all[i];
    if (targets.has(el.localName.toLowerCase())) {
      const txt = el.textContent?.trim();
      if (txt) return txt;
    }
  }
  return null;
}

function findTagAttrIgnoreNs(doc: Document, localName: string, attrName: string): string | null {
  const target = localName.toLowerCase();
  const all = doc.getElementsByTagName('*');
  for (let i = 0; i < all.length; i++) {
    const el = all[i];
    if (el.localName.toLowerCase() === target) {
      const val = el.getAttribute(attrName)?.trim();
      if (val) return val;
    }
  }
  return null;
}

function pushMeta(entries: MetadataEntry[], key: string, value: string | null | undefined): void {
  const clean = value?.trim();
  if (!clean) return;
  if (entries.some(e => e.key === key && e.value === clean)) return;
  entries.push({ key, value: clean });
}

/**
 * Parse Bruker XRD .brml (also accepts .bmrl alias) ZIP+XML archives.
 * Handles both simplified and real Bruker AXS D8 DAVINCI archives cleanly.
 */
async function parseBrml(
  buffer: ArrayBuffer,
  filename: string,
  fileId: string,
  colorOffset: number,
): Promise<InstrumentParseResult> {
  // Prioritize DataContainer.xml, RawData*.xml, and experimentCollection.xml;
  // skip multi-MB MeasurementContainer/InstructionContainer unless needed.
  let xmlFiles = await readZipXmlEntries(buffer, name => {
    const lower = name.toLowerCase();
    return lower.includes('datacontainer')
      || lower.includes('rawdata')
      || lower.includes('experimentcollection');
  });
  if (xmlFiles.size === 0) {
    xmlFiles = await readZipXmlEntries(buffer);
  }
  if (xmlFiles.size === 0) {
    throw new Error(`No XML measurement files found inside "${filename}".`);
  }

  const domParser = new DOMParser();
  const entries: MetadataEntry[] = [];
  const datasets: ParsedDataset[] = [];

  let sampleName: string | null = null;
  let samplePosition: string | null = null;
  let instrument: string | null = null;
  let deviceDesc: string | null = null;
  let serialNo: string | null = null;
  let machineName: string | null = null;
  let wavelength: number | null = null;
  let wavelengthA2: number | null = null;
  let tubeMaterial: string | null = null;
  let tubeName: string | null = null;
  let voltageKv: string | null = null;
  let currentMa: string | null = null;
  let startedAt: string | null = null;
  let finishedAt: string | null = null;
  let user: string | null = null;
  let comment: string | null = null;
  let detector: string | null = null;
  let psdOpening: string | null = null;
  let goniometer: string | null = null;
  let radiusMm: string | null = null;
  let stageName: string | null = null;

  const sortedNames = [...xmlFiles.keys()].sort((a, b) => a.localeCompare(b));

  const readNumberVal = (doc: Document, tagNames: string[]): number | null => {
    for (const tag of tagNames) {
      const attrVal = findTagAttrIgnoreNs(doc, tag, 'Value');
      if (attrVal) {
        const n = Number.parseFloat(attrVal);
        if (Number.isFinite(n)) return n;
      }
      const txtVal = findTagTextIgnoreNs(doc, [tag]);
      if (txtVal) {
        const n = Number.parseFloat(txtVal);
        if (Number.isFinite(n)) return n;
      }
    }
    return null;
  };

  for (const name of sortedNames) {
    const xml = xmlFiles.get(name) ?? '';
    const doc = domParser.parseFromString(xml, 'application/xml');
    if (doc.querySelector('parsererror')) continue;

    // 1. Metadata tags & attributes (real Bruker DAVINCI + standard BRML)
    instrument ??= findTagTextIgnoreNs(doc, ['InstrumentName', 'DeviceName', 'GoniometerName']);
    deviceDesc ??= findTagTextIgnoreNs(doc, ['DeviceTypeDesc']);
    serialNo ??= findTagTextIgnoreNs(doc, ['SerialNo']);
    machineName ??= findTagAttrIgnoreNs(doc, 'Identifier', 'MachineName')
      ?? findTagTextIgnoreNs(doc, ['MachineName']);
    startedAt ??= findTagTextIgnoreNs(doc, ['TimeStampStarted', 'StartTime']);
    finishedAt ??= findTagTextIgnoreNs(doc, ['TimeStampFinished', 'EndTime']);
    tubeMaterial ??= findTagTextIgnoreNs(doc, ['TubeMaterial', 'AnodeMaterial', 'TargetMaterial']);
    tubeName ??= findTagAttrIgnoreNs(doc, 'Tube', 'VisibleName');
    goniometer ??= findTagTextIgnoreNs(doc, ['GoniometerType']);
    stageName ??= findTagAttrIgnoreNs(doc, 'Stage', 'VisibleName');
    radiusMm ??= findTagAttrIgnoreNs(doc, 'Radius', 'Value');

    const measSample = findTagAttrIgnoreNs(doc, 'MeasurementInfo', 'SampleName')
      ?? findTagTextIgnoreNs(doc, ['SampleName']);
    if (measSample && !sampleName) sampleName = measSample;
    samplePosition ??= findTagAttrIgnoreNs(doc, 'MeasurementInfo', 'SamplePosition');
    user ??= findTagAttrIgnoreNs(doc, 'MeasurementInfo', 'UserName')
      ?? findTagAttrIgnoreNs(doc, 'Identifier', 'UserName')
      ?? findTagTextIgnoreNs(doc, ['User', 'Owner', 'Operator']);
    comment ??= findTagAttrIgnoreNs(doc, 'MeasurementInfo', 'Comment')
      ?? findTagTextIgnoreNs(doc, ['Comment']);

    if (wavelength === null) {
      const wl = readNumberVal(doc, ['WaveLengthAlpha1', 'WaveLengthAverage', 'WaveLength', 'Wavelength']);
      if (wl !== null && wl > 0.1 && wl < 10) wavelength = wl;
    }
    if (wavelengthA2 === null) {
      const wl2 = readNumberVal(doc, ['WaveLengthAlpha2']);
      if (wl2 !== null && wl2 > 0.1 && wl2 < 10) wavelengthA2 = wl2;
    }
    if (!voltageKv) {
      const v = readNumberVal(doc, ['Voltage', 'GeneratorVoltage']);
      if (v !== null && v > 0) voltageKv = String(v);
    }
    if (!currentMa) {
      const c = readNumberVal(doc, ['Current', 'GeneratorCurrent']);
      if (c !== null && c > 0) currentMa = String(c);
    }

    // Detector & InfoItem inspection
    const allNodes = doc.getElementsByTagName('*');
    for (let i = 0; i < allNodes.length; i++) {
      const el = allNodes[i];
      const tag = el.localName;
      if (tag === 'InfoItem') {
        const k = el.getAttribute('Name')?.trim();
        const v = el.getAttribute('Value')?.trim();
        if (k && v && v !== '0' && v !== 'false') {
          if (k.toLowerCase() === 'samplename' && !sampleName) sampleName = v;
          if (k.toLowerCase() === 'sampleposition' && !samplePosition) samplePosition = v;
          if (k.toLowerCase() === 'user' && !user) user = v;
          if (k.toLowerCase() === 'comment' && !comment) comment = v;
        }
      } else if (tag === 'Detectors' && !detector) {
        const detInfo = el.querySelector('InfoData');
        const vis = detInfo?.getAttribute('VisibleName')?.trim()
          ?? detInfo?.getAttribute('SpecificName')?.trim();
        if (vis) detector = vis;
        const opening = el.querySelector('AngularOpening')?.getAttribute('Value')?.trim();
        if (opening && Number.isFinite(Number(opening))) {
          psdOpening = `${Number(opening).toFixed(2)}°`;
        }
      } else if ((tag === 'DetectorName' || tag === 'DetectorType') && !detector) {
        const txt = el.textContent?.trim();
        if (txt) detector = txt;
      }
    }

    // 2. Extract scan curves from RawData*.xml (or any XML containing <Datum>)
    if (!xml.includes('<Datum>')) continue;

    const scanInfoEl = doc.querySelector('ScanInformation');
    const scanType = scanInfoEl?.getAttribute('VisibleName')?.trim()
      ?? scanInfoEl?.getAttribute('ScanName')?.trim()
      ?? findTagTextIgnoreNs(doc, ['ScanName', 'ScanMode']);
    const scanMode = findTagTextIgnoreNs(doc, ['ScanModeVisibleName', 'ScanMode']);
    const timePerStep = findTagTextIgnoreNs(doc, ['TimePerStep']);
    const timePerStepEff = findTagTextIgnoreNs(doc, ['TimePerStepEffective']);
    const estTimeSec = findTagTextIgnoreNs(doc, ['EstimatedTime']);

    let scanStart: string | null = null;
    let scanStop: string | null = null;
    let scanStep: string | null = null;
    const axisNodes = doc.querySelectorAll('ScanAxisInfo');
    for (const axis of Array.from(axisNodes)) {
      const axisId = (axis.getAttribute('AxisId') ?? axis.getAttribute('AxisName') ?? '').toLowerCase();
      if (axisId.includes('twotheta') || scanStart === null) {
        scanStart = axis.querySelector('Start')?.textContent?.trim() ?? scanStart;
        scanStop = axis.querySelector('Stop')?.textContent?.trim() ?? scanStop;
        scanStep = axis.querySelector('Increment')?.textContent?.trim() ?? scanStep;
        if (axisId.includes('twotheta')) break;
      }
    }

    const rows: number[][] = [];
    for (let i = 0; i < allNodes.length; i++) {
      const el = allNodes[i];
      if (el.localName !== 'Datum') continue;
      const raw = el.textContent?.trim();
      if (!raw) continue;
      const parts = raw.split(',').map(p => Number.parseFloat(p.trim()));
      if (parts.length >= 5 && Number.isFinite(parts[2]) && Number.isFinite(parts[4])) {
        // Standard Bruker BRML Datum: TimePerStep, Status, 2Theta, Theta, Counts
        rows.push([parts[2], parts[4]]);
      } else if (parts.length === 4 && Number.isFinite(parts[2]) && Number.isFinite(parts[3])) {
        rows.push([parts[2], parts[3]]);
      } else if (parts.length >= 2 && Number.isFinite(parts[0]) && Number.isFinite(parts[1])) {
        rows.push([parts[0], parts[1]]);
      }
    }

    if (rows.length > 0) {
      const scanIdx = datasets.length + 1;
      const baseName = filename.replace(/\.[^.]+$/, '');
      const seriesLabel = scanIdx === 1 ? baseName : `${baseName} (Scan ${scanIdx})`;
      datasets.push({
        id: `${fileId}_scan_${scanIdx}`,
        name: seriesLabel,
        columns: ['2θ (°)', 'Intensity (counts)'],
        rows,
        xCol: 0,
        yCol: 1,
        visible: true,
        color: SERIES_PALETTE[(colorOffset + scanIdx - 1) % SERIES_PALETTE.length],
      });

      if (scanIdx === 1) {
        pushMeta(entries, 'Scan type', scanType);
        pushMeta(entries, 'Scan mode', scanMode);
        const startVal = scanStart ? Number(scanStart).toFixed(3) : rows[0][0].toFixed(3);
        const stopVal = scanStop ? Number(scanStop).toFixed(3) : rows[rows.length - 1][0].toFixed(3);
        pushMeta(entries, '2θ range', `${startVal}° – ${stopVal}°`);
        if (scanStep && Number.isFinite(Number(scanStep))) {
          pushMeta(entries, 'Step size', `${Number(scanStep).toFixed(5)}°`);
        }
        if (timePerStep) {
          const effSuffix = timePerStepEff && Number.isFinite(Number(timePerStepEff))
            ? ` (eff. ${Number(timePerStepEff).toFixed(1)} s)`
            : '';
          pushMeta(entries, 'Time / step', `${timePerStep} s${effSuffix}`);
        }
        if (estTimeSec && Number.isFinite(Number(estTimeSec))) {
          const mins = Number(estTimeSec) / 60;
          pushMeta(entries, 'Scan duration', mins >= 1 ? `${mins.toFixed(1)} min` : `${Number(estTimeSec).toFixed(0)} s`);
        }
        pushMeta(entries, 'Data points', String(rows.length));
      }
    }
  }

  const orderedEntries: MetadataEntry[] = [];
  const instDisplay = [deviceDesc, instrument].filter(Boolean).join(' · ') || 'Bruker XRD';
  pushMeta(orderedEntries, 'Sample', sampleName);
  pushMeta(orderedEntries, 'Sample position', samplePosition);
  pushMeta(orderedEntries, 'Instrument', instDisplay);
  pushMeta(orderedEntries, 'Serial No.', serialNo);
  pushMeta(orderedEntries, 'Workstation', machineName);
  pushMeta(orderedEntries, 'Anode / Tube', [tubeMaterial, tubeName].filter(Boolean).join(' · '));
  if (wavelength !== null) {
    pushMeta(
      orderedEntries,
      'Wavelength (λ)',
      wavelengthA2 !== null ? `Kα1 ${wavelength.toFixed(5)} Å · Kα2 ${wavelengthA2.toFixed(5)} Å` : `${wavelength.toFixed(5)} Å`,
    );
  }
  if (voltageKv || currentMa) {
    pushMeta(
      orderedEntries,
      'Generator',
      [voltageKv ? `${voltageKv} kV` : '', currentMa ? `${currentMa} mA` : ''].filter(Boolean).join(' / '),
    );
  }
  pushMeta(orderedEntries, 'Detector', [detector, psdOpening ? `opening ${psdOpening}` : ''].filter(Boolean).join(' · '));
  pushMeta(orderedEntries, 'Goniometer / Stage', [goniometer, radiusMm ? `R=${radiusMm} mm` : '', stageName].filter(Boolean).join(' · '));
  pushMeta(orderedEntries, 'Operator', user);
  if (startedAt) pushMeta(orderedEntries, 'Started', startedAt.replace('T', ' ').slice(0, 19));
  if (finishedAt) pushMeta(orderedEntries, 'Finished', finishedAt.replace('T', ' ').slice(0, 19));
  pushMeta(orderedEntries, 'Comment', comment);
  for (const e of entries) pushMeta(orderedEntries, e.key, e.value);

  return {
    datasets,
    metadata: {
      fileId,
      filename,
      format: 'Bruker BRML (XRD)',
      technique: 'X-Ray Diffraction (XRD)',
      sampleName,
      instrument: instDisplay,
      wavelengthAngstrom: wavelength,
      entries: orderedEntries,
    },
    suggestedPreset: 'xrd',
    wavelengthAngstrom: wavelength,
    xLabel: '2θ (°)',
    yLabel: 'Intensity (counts)',
  };
}

/**
 * Parse Malvern PANalytical .xrdml XML files.
 */
function parseXrdml(
  text: string,
  filename: string,
  fileId: string,
  colorOffset: number,
): InstrumentParseResult {
  const doc = new DOMParser().parseFromString(text, 'application/xml');
  if (doc.querySelector('parsererror')) {
    throw new Error(`Invalid XML in "${filename}".`);
  }

  const entries: MetadataEntry[] = [];
  const sampleName = findTagTextIgnoreNs(doc, ['name', 'id']);
  const comment = findTagTextIgnoreNs(doc, ['comment', 'entry']);
  const anode = findTagTextIgnoreNs(doc, ['anodeMaterial']);
  const kAlpha1 = findTagTextIgnoreNs(doc, ['kAlpha1']);
  const kAlpha2 = findTagTextIgnoreNs(doc, ['kAlpha2']);
  const kV = findTagTextIgnoreNs(doc, ['kV']);
  const mA = findTagTextIgnoreNs(doc, ['mA']);
  const countingTime = findTagTextIgnoreNs(doc, ['commonCountingTime']);
  const wavelength = kAlpha1 ? Number.parseFloat(kAlpha1) : null;

  pushMeta(entries, 'Sample', sampleName);
  pushMeta(entries, 'Anode', anode);
  if (kAlpha1) pushMeta(entries, 'Kα1 / Kα2', `${kAlpha1} Å${kAlpha2 ? ` / ${kAlpha2} Å` : ''}`);
  if (kV || mA) pushMeta(entries, 'Generator', [kV ? `${kV} kV` : '', mA ? `${mA} mA` : ''].filter(Boolean).join(' / '));
  if (countingTime) pushMeta(entries, 'Counting time', `${countingTime} s`);
  pushMeta(entries, 'Comment', comment);

  const datasets: ParsedDataset[] = [];
  const allEls = doc.getElementsByTagName('*');
  let scanIdx = 0;

  for (let i = 0; i < allEls.length; i++) {
    const el = allEls[i];
    if (el.localName.toLowerCase() !== 'datapoints') continue;

    let intensitiesText: string | null = null;
    let startPos: number | null = null;
    let endPos: number | null = null;
    let listPositions: number[] | null = null;

    const children = el.getElementsByTagName('*');
    for (let j = 0; j < children.length; j++) {
      const child = children[j];
      const tag = child.localName.toLowerCase();
      if (tag === 'intensities' || tag === 'counts') {
        intensitiesText = child.textContent?.trim() ?? null;
      } else if (tag === 'positions' && (child.getAttribute('axis')?.toLowerCase() === '2theta' || startPos === null)) {
        const sp = child.querySelector('startPosition')?.textContent?.trim();
        const ep = child.querySelector('endPosition')?.textContent?.trim();
        const lp = child.querySelector('listPositions')?.textContent?.trim();
        if (sp && ep) {
          startPos = Number.parseFloat(sp);
          endPos = Number.parseFloat(ep);
        } else if (lp) {
          listPositions = lp.split(/\s+/).map(Number).filter(n => Number.isFinite(n));
        }
      }
    }

    if (!intensitiesText) continue;
    const ys = intensitiesText.split(/\s+/).map(Number).filter(n => Number.isFinite(n));
    if (ys.length < 2) continue;

    const rows: number[][] = [];
    if (listPositions && listPositions.length === ys.length) {
      for (let k = 0; k < ys.length; k++) rows.push([listPositions[k], ys[k]]);
    } else if (startPos !== null && endPos !== null) {
      const step = (endPos - startPos) / (ys.length - 1);
      for (let k = 0; k < ys.length; k++) rows.push([startPos + k * step, ys[k]]);
      if (scanIdx === 0) {
        pushMeta(entries, '2θ range', `${startPos.toFixed(3)}° – ${endPos.toFixed(3)}°`);
        pushMeta(entries, 'Step size', `${step.toFixed(4)}°`);
      }
    } else {
      for (let k = 0; k < ys.length; k++) rows.push([k, ys[k]]);
    }

    scanIdx += 1;
    if (scanIdx === 1) pushMeta(entries, 'Data points', String(rows.length));
    const baseName = filename.replace(/\.[^.]+$/, '');
    datasets.push({
      id: `${fileId}_xrdml_${scanIdx}`,
      name: scanIdx === 1 ? baseName : `${baseName} (Scan ${scanIdx})`,
      columns: ['2θ (°)', 'Intensity (counts)'],
      rows,
      xCol: 0,
      yCol: 1,
      visible: true,
      color: SERIES_PALETTE[(colorOffset + scanIdx - 1) % SERIES_PALETTE.length],
    });
  }

  return {
    datasets,
    metadata: {
      fileId,
      filename,
      format: 'PANalytical XRDML',
      technique: 'X-Ray Diffraction (XRD)',
      sampleName,
      instrument: 'Malvern PANalytical XRD',
      wavelengthAngstrom: wavelength && Number.isFinite(wavelength) ? wavelength : null,
      entries,
    },
    suggestedPreset: 'xrd',
    wavelengthAngstrom: wavelength && Number.isFinite(wavelength) ? wavelength : null,
    xLabel: '2θ (°)',
    yLabel: 'Intensity (counts)',
  };
}

/**
 * Parse Rigaku .ras XRD files.
 */
function parseRigakuRas(
  text: string,
  filename: string,
  fileId: string,
  colorOffset: number,
): InstrumentParseResult {
  const lines = text.split(/\r?\n/);
  const headerMap = new Map<string, string>();
  const rows: number[][] = [];
  let inData = false;

  for (const raw of lines) {
    const line = raw.trim();
    if (!line) continue;
    if (line === '*RAS_INT_START') {
      inData = true;
      continue;
    }
    if (line === '*RAS_INT_END') {
      inData = false;
      continue;
    }
    if (inData) {
      const parts = line.split(/\s+/).map(Number);
      if (parts.length >= 2 && Number.isFinite(parts[0]) && Number.isFinite(parts[1])) {
        rows.push([parts[0], parts[1]]);
      }
      continue;
    }
    const m = line.match(/^\*([A-Z0-9_]+)\s+"?([^"]*)"?$/);
    if (m && m[2].trim() !== '') {
      headerMap.set(m[1], m[2].trim());
    }
  }

  const entries: MetadataEntry[] = [];
  const sampleName = headerMap.get('FILE_SAMPLE') ?? headerMap.get('MEAS_COND_SAMPLE') ?? null;
  const target = headerMap.get('HW_XG_TARGET_NAME') ?? null;
  const wlStr = headerMap.get('HW_XG_WAVE_LENGTH_ALPHA1') ?? headerMap.get('HW_XG_WAVE_LENGTH_AVERAGE') ?? null;
  const wavelength = wlStr ? Number.parseFloat(wlStr) : null;
  const kv = headerMap.get('MEAS_COND_XG_VOLTAGE');
  const ma = headerMap.get('MEAS_COND_XG_CURRENT');

  pushMeta(entries, 'Sample', sampleName);
  pushMeta(entries, 'Target / Anode', target);
  if (wavelength && Number.isFinite(wavelength)) pushMeta(entries, 'Wavelength (λ)', `${wavelength.toFixed(5)} Å`);
  if (kv || ma) pushMeta(entries, 'Generator', [kv ? `${kv} kV` : '', ma ? `${ma} mA` : ''].filter(Boolean).join(' / '));
  pushMeta(entries, 'Scan axis', headerMap.get('MEAS_SCAN_AXIS_X'));
  if (headerMap.has('MEAS_SCAN_START') && headerMap.has('MEAS_SCAN_STOP')) {
    pushMeta(entries, '2θ range', `${headerMap.get('MEAS_SCAN_START')}° – ${headerMap.get('MEAS_SCAN_STOP')}°`);
  }
  pushMeta(entries, 'Step size', headerMap.has('MEAS_SCAN_STEP') ? `${headerMap.get('MEAS_SCAN_STEP')}°` : null);
  pushMeta(entries, 'Scan speed', headerMap.get('MEAS_SCAN_SPEED'));
  pushMeta(entries, 'Started', headerMap.get('MEAS_SCAN_START_TIME'));
  pushMeta(entries, 'Operator', headerMap.get('FILE_OPERATOR'));
  pushMeta(entries, 'Data points', String(rows.length));

  const datasets: ParsedDataset[] = rows.length > 0
    ? [{
      id: `${fileId}_ras_1`,
      name: filename.replace(/\.[^.]+$/, ''),
      columns: ['2θ (°)', 'Intensity (counts)'],
      rows,
      xCol: 0,
      yCol: 1,
      visible: true,
      color: SERIES_PALETTE[colorOffset % SERIES_PALETTE.length],
    }]
    : [];

  return {
    datasets,
    metadata: {
      fileId,
      filename,
      format: 'Rigaku RAS (XRD)',
      technique: 'X-Ray Diffraction (XRD)',
      sampleName,
      instrument: 'Rigaku XRD',
      wavelengthAngstrom: wavelength && Number.isFinite(wavelength) ? wavelength : null,
      entries,
    },
    suggestedPreset: 'xrd',
    wavelengthAngstrom: wavelength && Number.isFinite(wavelength) ? wavelength : null,
    xLabel: '2θ (°)',
    yLabel: 'Intensity (counts)',
  };
}

/**
 * Parse Bruker / Siemens .uxd XRD files.
 */
function parseUxd(
  text: string,
  filename: string,
  fileId: string,
  colorOffset: number,
): InstrumentParseResult {
  const lines = text.split(/\r?\n/);
  const kvMap = new Map<string, string>();
  const rows: number[][] = [];
  let mode: 'header' | '2thetacounts' | 'counts' = 'header';
  let stepIdx = 0;

  for (const raw of lines) {
    const line = raw.trim();
    if (!line || line.startsWith(';')) continue;
    const upper = line.toUpperCase();
    if (upper.startsWith('_2THETACOUNTS')) {
      mode = '2thetacounts';
      continue;
    }
    if (upper.startsWith('_COUNTS')) {
      mode = 'counts';
      stepIdx = 0;
      continue;
    }
    if (line.startsWith('_')) {
      const m = line.match(/^_([A-Za-z0-9_]+)\s*=\s*(.+)$/);
      if (m) kvMap.set(m[1].toUpperCase(), m[2].trim().replace(/^['"]|['"]$/g, ''));
      continue;
    }

    if (mode === '2thetacounts') {
      const parts = line.split(/\s+/).map(Number);
      if (parts.length >= 2 && Number.isFinite(parts[0]) && Number.isFinite(parts[1])) {
        rows.push([parts[0], parts[1]]);
      }
    } else if (mode === 'counts') {
      const start = Number.parseFloat(kvMap.get('START') ?? '0');
      const step = Number.parseFloat(kvMap.get('STEPSIZE') ?? '0.02');
      const vals = line.split(/\s+/).map(Number).filter(n => Number.isFinite(n));
      for (const y of vals) {
        rows.push([start + stepIdx * step, y]);
        stepIdx += 1;
      }
    }
  }

  const entries: MetadataEntry[] = [];
  const sampleName = kvMap.get('SAMPLE') ?? null;
  const wlStr = kvMap.get('WL1') ?? kvMap.get('WAVELENGTH') ?? null;
  const wavelength = wlStr ? Number.parseFloat(wlStr) : null;

  pushMeta(entries, 'Sample', sampleName);
  pushMeta(entries, 'Anode', kvMap.get('ANODE'));
  if (wavelength && Number.isFinite(wavelength)) pushMeta(entries, 'Wavelength (λ)', `${wavelength.toFixed(5)} Å`);
  if (kvMap.has('KV') || kvMap.has('MA')) {
    pushMeta(entries, 'Generator', [kvMap.has('KV') ? `${kvMap.get('KV')} kV` : '', kvMap.has('MA') ? `${kvMap.get('MA')} mA` : ''].filter(Boolean).join(' / '));
  }
  pushMeta(entries, 'Drive', kvMap.get('DRIVE'));
  if (kvMap.has('STEPSIZE')) pushMeta(entries, 'Step size', `${kvMap.get('STEPSIZE')}°`);
  if (kvMap.has('STEPTIME')) pushMeta(entries, 'Step time', `${kvMap.get('STEPTIME')} s`);
  pushMeta(entries, 'Date', kvMap.get('DATEMEASURED'));
  pushMeta(entries, 'User', kvMap.get('USER'));
  pushMeta(entries, 'Data points', String(rows.length));

  const datasets: ParsedDataset[] = rows.length > 0
    ? [{
      id: `${fileId}_uxd_1`,
      name: filename.replace(/\.[^.]+$/, ''),
      columns: ['2θ (°)', 'Intensity (counts)'],
      rows,
      xCol: 0,
      yCol: 1,
      visible: true,
      color: SERIES_PALETTE[colorOffset % SERIES_PALETTE.length],
    }]
    : [];

  return {
    datasets,
    metadata: {
      fileId,
      filename,
      format: 'Bruker UXD (XRD)',
      technique: 'X-Ray Diffraction (XRD)',
      sampleName,
      instrument: 'Bruker / Siemens XRD',
      wavelengthAngstrom: wavelength && Number.isFinite(wavelength) ? wavelength : null,
      entries,
    },
    suggestedPreset: 'xrd',
    wavelengthAngstrom: wavelength && Number.isFinite(wavelength) ? wavelength : null,
    xLabel: '2θ (°)',
    yLabel: 'Intensity (counts)',
  };
}

/**
 * Parse JCAMP-DX (.jdx / .dx) spectroscopy files (FTIR, Raman, UV-Vis, NMR).
 */
function parseJcampDx(
  text: string,
  filename: string,
  fileId: string,
  colorOffset: number,
): InstrumentParseResult {
  const lines = text.split(/\r?\n/);
  const headers = new Map<string, string>();
  const dataLines: string[] = [];
  let dataMode: 'none' | 'xydata' | 'xypoints' = 'none';

  for (const raw of lines) {
    const line = raw.trim();
    if (!line || line.startsWith('$$')) continue;
    if (line.startsWith('##')) {
      const eq = line.indexOf('=');
      if (eq > 2) {
        const key = line.slice(2, eq).trim().toUpperCase();
        const val = line.slice(eq + 1).trim();
        headers.set(key, val);
        if (key === 'XYDATA') dataMode = 'xydata';
        else if (key === 'XYPOINTS' || key === 'PEAK TABLE') dataMode = 'xypoints';
        else if (key === 'END') dataMode = 'none';
        else dataMode = 'none';
      }
      continue;
    }
    if (dataMode !== 'none') {
      dataLines.push(line);
    }
  }

  const xFactor = Number.parseFloat(headers.get('XFACTOR') ?? '1') || 1;
  const yFactor = Number.parseFloat(headers.get('YFACTOR') ?? '1') || 1;
  const firstX = Number.parseFloat(headers.get('FIRSTX') ?? 'NaN');
  const lastX = Number.parseFloat(headers.get('LASTX') ?? 'NaN');
  const nPoints = Number.parseInt(headers.get('NPOINTS') ?? '0', 10);
  const deltaX = Number.parseFloat(headers.get('DELTAX') ?? 'NaN')
    || (Number.isFinite(firstX) && Number.isFinite(lastX) && nPoints > 1 ? (lastX - firstX) / (nPoints - 1) : 1);

  const rows: number[][] = [];
  if (headers.has('XYPOINTS')) {
    for (const line of dataLines) {
      const pairs = line.split(/[;\s]+/).filter(Boolean);
      for (const pair of pairs) {
        const xy = pair.split(',').map(Number);
        if (xy.length >= 2 && Number.isFinite(xy[0]) && Number.isFinite(xy[1])) {
          rows.push([xy[0] * xFactor, xy[1] * yFactor]);
        }
      }
    }
  } else {
    for (const line of dataLines) {
      const nums = line.replace(/,/g, ' ').split(/\s+/).map(Number).filter(n => Number.isFinite(n));
      if (nums.length < 2) continue;
      const rowX = nums[0] * xFactor;
      for (let j = 1; j < nums.length; j++) {
        rows.push([rowX + (j - 1) * deltaX, nums[j] * yFactor]);
      }
    }
  }

  const dataType = headers.get('DATA TYPE') ?? 'Spectroscopy';
  const xUnits = headers.get('XUNITS') ?? 'X';
  const yUnits = headers.get('YUNITS') ?? 'Y';
  const entries: MetadataEntry[] = [];
  const sampleName = headers.get('TITLE') ?? null;
  const instrument = headers.get('SPECTROMETER/DATA SYSTEM') ?? headers.get('ORIGIN') ?? null;

  pushMeta(entries, 'Title / Sample', sampleName);
  pushMeta(entries, 'Data type', dataType);
  pushMeta(entries, 'Instrument', instrument);
  pushMeta(entries, 'Owner', headers.get('OWNER'));
  pushMeta(entries, 'Date', headers.get('LONGDATE') ?? headers.get('DATE'));
  pushMeta(entries, 'X units', xUnits);
  pushMeta(entries, 'Y units', yUnits);
  if (Number.isFinite(firstX) && Number.isFinite(lastX)) {
    pushMeta(entries, 'X range', `${firstX} – ${lastX}`);
  }
  pushMeta(entries, 'Resolution', headers.get('RESOLUTION'));
  pushMeta(entries, 'Data points', String(rows.length));

  const preset = inferPreset(`${filename} ${dataType} ${xUnits}`, [xUnits, yUnits]);
  const datasets: ParsedDataset[] = rows.length > 0
    ? [{
      id: `${fileId}_jdx_1`,
      name: sampleName || filename.replace(/\.[^.]+$/, ''),
      columns: [xUnits, yUnits],
      rows,
      xCol: 0,
      yCol: 1,
      visible: true,
      color: SERIES_PALETTE[colorOffset % SERIES_PALETTE.length],
    }]
    : [];

  return {
    datasets,
    metadata: {
      fileId,
      filename,
      format: 'JCAMP-DX',
      technique: dataType,
      sampleName,
      instrument,
      wavelengthAngstrom: null,
      entries,
    },
    suggestedPreset: preset,
    wavelengthAngstrom: null,
    xLabel: xUnits,
    yLabel: yUnits,
  };
}

/**
 * Parse VAMAS (.vms, ISO 14976) XPS / AES spectroscopy files.
 */
function parseVamas(
  text: string,
  filename: string,
  fileId: string,
  colorOffset: number,
): InstrumentParseResult {
  const lines = text.split(/\r?\n/);
  let idx = 0;
  const nextLine = (): string => (idx < lines.length ? lines[idx++].trim() : '');

  const formatId = nextLine();
  if (!formatId.toUpperCase().includes('VAMAS')) {
    throw new Error(`"${filename}" does not start with a VAMAS header.`);
  }

  const institution = nextLine();
  const instrumentModel = nextLine();
  const operator = nextLine();
  const experimentId = nextLine();
  const numCommentLines = Number.parseInt(nextLine(), 10) || 0;
  const commentLines: string[] = [];
  for (let i = 0; i < numCommentLines && idx < lines.length; i++) {
    commentLines.push(nextLine());
  }
  const expMode = nextLine();
  const scanMode = nextLine();

  if (expMode === 'MAP' || expMode === 'MAPDP' || expMode === 'NORM' || expMode === 'SDP') {
    nextLine(); // number of spectral regions
  }
  if (expMode === 'MAP' || expMode === 'MAPDP') {
    nextLine(); // num analysis positions
    nextLine(); // discrete x
    nextLine(); // discrete y
  }
  const numExpVars = Number.parseInt(nextLine(), 10) || 0;
  for (let i = 0; i < numExpVars; i++) {
    nextLine(); // label
    nextLine(); // unit
  }
  const numEntriesInInclusion = Number.parseInt(nextLine(), 10) || 0;
  for (let i = 0; i < numEntriesInInclusion; i++) nextLine();
  const numManual = Number.parseInt(nextLine(), 10) || 0;
  for (let i = 0; i < numManual; i++) nextLine();
  const numFuture = Number.parseInt(nextLine(), 10) || 0;
  const numFutureBlock = Number.parseInt(nextLine(), 10) || 0;
  for (let i = 0; i < numFuture; i++) nextLine();
  const numBlocks = Math.min(20, Number.parseInt(nextLine(), 10) || 0);

  const entries: MetadataEntry[] = [];
  pushMeta(entries, 'Institution', institution);
  pushMeta(entries, 'Instrument', instrumentModel);
  pushMeta(entries, 'Operator', operator);
  pushMeta(entries, 'Experiment', experimentId);
  pushMeta(entries, 'Mode', `${expMode} / ${scanMode}`);
  if (commentLines.length > 0) pushMeta(entries, 'Comment', commentLines.slice(0, 3).join(' · '));
  pushMeta(entries, 'Regions / Blocks', String(numBlocks));

  const datasets: ParsedDataset[] = [];
  let sampleName: string | null = null;

  for (let b = 0; b < numBlocks && idx < lines.length; b++) {
    const blockId = nextLine();
    const sampleId = nextLine();
    if (!sampleName && sampleId) sampleName = sampleId;

    const year = nextLine();
    const month = nextLine();
    const day = nextLine();
    const hour = nextLine();
    const minute = nextLine();
    const second = nextLine();
    nextLine(); // GMT offset
    const bComments = Number.parseInt(nextLine(), 10) || 0;
    for (let i = 0; i < bComments; i++) nextLine();

    const technique = nextLine();
    if (expMode === 'MAP' || expMode === 'MAPDP') {
      nextLine();
      nextLine();
    }
    for (let i = 0; i < numExpVars; i++) nextLine();

    const sourceLabel = nextLine();
    const sourceEnergy = Number.parseFloat(nextLine());
    nextLine(); // source strength
    nextLine(); // beam width x
    nextLine(); // beam width y
    if (expMode === 'MAP' || expMode === 'MAPDP' || expMode === 'MAPSV' || expMode === 'MAPSVDP' || expMode === 'SEM') {
      nextLine();
      nextLine();
    }
    if (['AES', 'AES diff', 'AES dir', 'EDX', 'ELS', 'FABMS', 'FABMS energy spec', 'ISS', 'SIMS', 'SIMS energy spec', 'SNMS', 'SNMS energy spec', 'UPS', 'XPS'].includes(technique)) {
      nextLine(); // polar angle of incidence
      nextLine(); // azimuth
    }
    const analyzerMode = nextLine();
    const passEnergy = nextLine();
    if (technique === 'AES diff') nextLine();
    nextLine(); // magnification
    nextLine(); // work function
    nextLine(); // target bias
    nextLine(); // analysis width x
    nextLine(); // analysis width y
    nextLine(); // polar take-off
    nextLine(); // azimuth
    const speciesLabel = nextLine();
    const transitionLabel = nextLine();
    nextLine(); // particle charge
    const abscissaLabel = nextLine();
    const abscissaUnit = nextLine();
    const abscissaStart = Number.parseFloat(nextLine());
    const abscissaStep = Number.parseFloat(nextLine());
    const numCorrVars = Math.max(1, Number.parseInt(nextLine(), 10) || 1);
    for (let i = 0; i < numCorrVars; i++) {
      nextLine(); // label
      nextLine(); // unit
    }
    const signalMode = nextLine();
    nextLine(); // dwell time
    nextLine(); // num scans
    nextLine(); // time correction
    if (['AES diff', 'AES dir', 'EDX', 'ELS', 'ISS', 'UPS', 'XPS'].includes(technique)) {
      for (let i = 0; i < 7; i++) nextLine(); // sputter / sample normal params
    }
    nextLine(); // sample tilt polar
    nextLine(); // sample tilt azimuth
    nextLine(); // sample rotation
    const numAddParams = Number.parseInt(nextLine(), 10) || 0;
    for (let i = 0; i < numAddParams; i++) {
      nextLine();
      nextLine();
      nextLine();
    }
    for (let i = 0; i < numFutureBlock; i++) nextLine();

    const numOrdVals = Number.parseInt(nextLine(), 10) || 0;
    for (let i = 0; i < numCorrVars; i++) {
      nextLine(); // min ord
      nextLine(); // max ord
    }

    const rows: number[][] = [];
    const totalPoints = Math.floor(numOrdVals / numCorrVars);
    const isKinetic = abscissaLabel.toLowerCase().includes('kinetic') && Number.isFinite(sourceEnergy) && sourceEnergy > 100;

    for (let p = 0; p < totalPoints && idx < lines.length; p++) {
      const y = Number.parseFloat(nextLine());
      for (let extra = 1; extra < numCorrVars; extra++) nextLine();
      if (Number.isFinite(y) && Number.isFinite(abscissaStart) && Number.isFinite(abscissaStep)) {
        const rawX = abscissaStart + p * abscissaStep;
        const x = isKinetic ? sourceEnergy - rawX : rawX;
        rows.push([x, y]);
      }
    }

    if (b === 0) {
      pushMeta(entries, 'Sample', sampleName);
      pushMeta(entries, 'Technique', technique);
      pushMeta(entries, 'Source', `${sourceLabel}${Number.isFinite(sourceEnergy) ? ` (${sourceEnergy} eV)` : ''}`);
      pushMeta(entries, 'Analyzer / Pass E', `${analyzerMode} / ${passEnergy} eV`);
      pushMeta(entries, 'Signal mode', signalMode);
      if (year && month && day) pushMeta(entries, 'Date', `${year}-${month.padStart(2, '0')}-${day.padStart(2, '0')} ${hour.padStart(2, '0')}:${minute.padStart(2, '0')}:${second.padStart(2, '0')}`);
    }

    if (rows.length > 0) {
      const regionTitle = [speciesLabel, transitionLabel].filter(Boolean).join(' ') || blockId || `Region ${b + 1}`;
      datasets.push({
        id: `${fileId}_vms_${b}`,
        name: `${filename.replace(/\.[^.]+$/, '')} · ${regionTitle}`,
        columns: [`Binding Energy (${abscissaUnit || 'eV'})`, 'Intensity (CPS)'],
        rows,
        xCol: 0,
        yCol: 1,
        visible: b === 0,
        color: SERIES_PALETTE[(colorOffset + b) % SERIES_PALETTE.length],
      });
    }
  }

  return {
    datasets,
    metadata: {
      fileId,
      filename,
      format: 'VAMAS (ISO 14976)',
      technique: 'XPS / AES Spectroscopy',
      sampleName,
      instrument: instrumentModel || 'XPS Spectrometer',
      wavelengthAngstrom: null,
      entries,
    },
    suggestedPreset: 'xps',
    wavelengthAngstrom: null,
    xLabel: 'Binding Energy (eV)',
    yLabel: 'Intensity (CPS)',
  };
}

function decodeOriginText(bytes: Uint8Array): string {
  const str = new TextDecoder('latin1').decode(bytes);
  // Decode Origin \x(03B8) unicode escapes -> θ
  return str.replace(/\\x\(([0-9A-Fa-f]{4})\)/g, (_, hex: string) =>
    String.fromCodePoint(Number.parseInt(hex, 16)),
  );
}

function colLettersToIndex(col: string): number {
  let idx = 0;
  const upper = col.toUpperCase();
  for (let i = 0; i < upper.length; i++) {
    const code = upper.charCodeAt(i);
    if (code < 65 || code > 90) return -1;
    idx = idx * 26 + (code - 64);
  }
  return idx;
}

/**
 * Parse classic binary OriginLab .opj project files (CPYA format).
 * Extracts numeric worksheet columns, column labels/comments/units, and XY pairs.
 */
function parseOriginOpj(
  buffer: ArrayBuffer,
  filename: string,
  fileId: string,
  colorOffset: number,
): InstrumentParseResult {
  const bytes = new Uint8Array(buffer);
  const view = new DataView(buffer);

  let firstNl = -1;
  for (let i = 0; i < Math.min(bytes.length, 128); i++) {
    if (bytes[i] === 0x0a) {
      firstNl = i;
      break;
    }
  }
  if (firstNl < 4) {
    throw new Error(`"${filename}" is not a valid OriginLab .opj file.`);
  }
  const headerLine = new TextDecoder('latin1').decode(bytes.subarray(0, firstNl)).trim();
  if (!headerLine.startsWith('CPYA') && !headerLine.startsWith('CPY')) {
    throw new Error(`Unsupported Origin .opj header "${headerLine.slice(0, 20)}".`);
  }

  // Split framed binary sections: uint32_le size, '\n', <size bytes>, '\n'
  const sections: Array<{ offset: number; length: number }> = [];
  let pos = firstNl + 1;
  while (pos + 5 <= bytes.length && sections.length < 20000) {
    const sz = view.getUint32(pos, true);
    if (bytes[pos + 4] !== 0x0a) break;
    pos += 5;
    if (sz === 0) {
      sections.push({ offset: pos, length: 0 });
      continue;
    }
    if (pos + sz > bytes.length) break;
    sections.push({ offset: pos, length: sz });
    pos += sz + 1;
  }

  interface OpjColumn {
    book: string;
    colName: string;
    fullName: string;
    isX: boolean;
    values: number[];
    longName: string;
    units: string;
    comment: string;
  }

  const columns: OpjColumn[] = [];
  const colMetaByShort = new Map<string, { longName: string; units: string; comment: string }>();

  // 1. Collect spreadsheet column metadata (515-byte column header followed by \r\n-delimited label text)
  for (let i = 0; i < sections.length - 1; i++) {
    const sec = sections[i];
    if (sec.length !== 515) continue;
    const rawName = bytes.subarray(sec.offset + 0x12, sec.offset + 0x12 + 16);
    const nul = rawName.indexOf(0);
    const shortName = new TextDecoder('latin1').decode(nul >= 0 ? rawName.subarray(0, nul) : rawName).trim();
    if (!/^[A-Za-z][A-Za-z0-9]{0,12}$/.test(shortName)) continue;

    const labelSec = sections[i + 1];
    if (labelSec.length === 0 || labelSec.length > 4096) continue;
    const labelStr = decodeOriginText(bytes.subarray(labelSec.offset, labelSec.offset + labelSec.length))
      .replace(/\0+$/g, '');
    const parts = labelStr.split(/\r?\n/);
    colMetaByShort.set(shortName, {
      longName: (parts[0] ?? '').trim(),
      units: (parts[1] ?? '').trim(),
      comment: (parts[2] ?? '').trim(),
    });
  }

  // 2. Collect numeric dataset columns
  for (let i = 0; i < sections.length - 1; i++) {
    const hSec = sections[i];
    const dSec = sections[i + 1];
    if (hSec.length < 100 || hSec.length > 320 || dSec.length < 16) continue;

    const nameSlice = bytes.subarray(hSec.offset + 0x58, Math.min(hSec.offset + hSec.length, hSec.offset + 0x58 + 25));
    const nul = nameSlice.indexOf(0);
    const fullName = new TextDecoder('latin1').decode(nul >= 0 ? nameSlice.subarray(0, nul) : nameSlice).trim();
    const match = fullName.match(/^([A-Za-z][A-Za-z0-9]*)_([A-Za-z][A-Za-z0-9]*)$/);
    if (!match) continue;

    const dataType = view.getUint16(hSec.offset + 0x16, true);
    const nAllocated = view.getUint32(hSec.offset + 0x19, true);
    const nValid = view.getUint32(hSec.offset + 0x21, true);
    const valSize = bytes[hSec.offset + 0x3d];
    if (nAllocated === 0 || ![4, 8, 10].includes(valSize)) continue;
    if (dSec.length < nAllocated * valSize) continue;

    const rowCount = nValid > 0 && nValid <= nAllocated ? nValid : nAllocated;
    const values: number[] = [];
    for (let r = 0; r < rowCount; r++) {
      const off = dSec.offset + r * valSize;
      let val: number;
      if (valSize === 10) {
        val = view.getFloat64(off + 2, true);
      } else if (valSize === 8) {
        val = view.getFloat64(off, true);
      } else {
        val = view.getFloat32(off, true);
      }
      // Origin encodes missing cells as ~-1.23456789e-300
      if (!Number.isFinite(val) || Math.abs(val) > 1e300 || (val < 0 && Math.abs(val) < 1e-200)) {
        values.push(Number.NaN);
      } else {
        values.push(val);
      }
    }

    const colShort = match[2];
    const meta = colMetaByShort.get(colShort);
    columns.push({
      book: match[1],
      colName: colShort,
      fullName,
      isX: (dataType & 0xff00) === 0x5100,
      values,
      longName: meta?.longName ?? '',
      units: meta?.units ?? '',
      comment: meta?.comment ?? '',
    });
  }

  // Sort columns naturally by workbook then spreadsheet column order (A, B, C, ..., Z, AA...)
  columns.sort((a, b) => {
    const bookCmp = a.book.localeCompare(b.book);
    if (bookCmp !== 0) return bookCmp;
    const ia = colLettersToIndex(a.colName);
    const ib = colLettersToIndex(b.colName);
    if (ia > 0 && ib > 0) return ia - ib;
    return a.colName.localeCompare(b.colName);
  });

  // Extract template / history hints from embedded <OriginStorage> XML snippets
  const rawAscii = new TextDecoder('latin1').decode(bytes);
  const templateMatch = rawAscii.match(/<template[^>]*>([^<]{1,64})<\/template>/i);
  const templateName = templateMatch?.[1]?.trim() ?? null;
  const historyMatch = rawAscii.match(/\/\/--([^\r\n\\]{4,60})/);
  const historyHint = historyMatch?.[1]?.trim() ?? null;

  // Pair X columns with subsequent Y columns per workbook
  const datasets: ParsedDataset[] = [];
  const books = [...new Set(columns.map(c => c.book))];
  let globalXLabel = '';
  let globalYLabel = '';

  for (const book of books) {
    const bookCols = columns.filter(c => c.book === book);
    let currentX: OpjColumn | null = null;

    for (const col of bookCols) {
      if (col.isX || (currentX === null && col === bookCols[0])) {
        currentX = col;
        if (!globalXLabel && (col.longName || col.units)) {
          globalXLabel = col.longName && col.units
            ? `${col.longName} (${col.units})`
            : (col.longName || col.units);
        }
        continue;
      }
      if (!currentX) continue;
      if (!globalYLabel && (col.longName || col.units)) {
        globalYLabel = col.longName && col.units
          ? `${col.longName} (${col.units})`
          : (col.longName || col.units);
      }

      const len = Math.min(currentX.values.length, col.values.length);
      const rows: number[][] = [];
      for (let r = 0; r < len; r++) {
        const x = currentX.values[r];
        const y = col.values[r];
        if (Number.isFinite(x) && Number.isFinite(y)) {
          rows.push([x, y]);
        }
      }
      if (rows.length < 2) continue;

      const curveIdx = datasets.length;
      const seriesTitle = col.comment || col.longName || `${book}_${col.colName}`;
      datasets.push({
        id: `${fileId}_opj_${curveIdx}`,
        name: seriesTitle,
        columns: [globalXLabel || 'X', globalYLabel || 'Y'],
        rows,
        xCol: 0,
        yCol: 1,
        visible: true,
        color: SERIES_PALETTE[(colorOffset + curveIdx) % SERIES_PALETTE.length],
      });
    }
  }

  const entries: MetadataEntry[] = [];
  pushMeta(entries, 'Origin header', headerLine);
  pushMeta(entries, 'Workbooks', books.join(', '));
  pushMeta(entries, 'Template', templateName);
  pushMeta(entries, 'Curves extracted', String(datasets.length));
  if (datasets.length > 0) {
    pushMeta(entries, 'Sample names', datasets.map(d => d.name).join(', '));
    pushMeta(entries, 'Points / curve', String(datasets[0].rows.length));
    const firstRows = datasets[0].rows;
    pushMeta(entries, 'X range', `${firstRows[0][0].toFixed(2)} – ${firstRows[firstRows.length - 1][0].toFixed(2)}`);
  }
  pushMeta(entries, 'X axis', globalXLabel);
  pushMeta(entries, 'Y axis', globalYLabel);
  pushMeta(entries, 'History', historyHint);

  const preset = inferPreset(
    `${filename} ${templateName ?? ''} ${globalXLabel} ${globalYLabel}`,
    [globalXLabel, globalYLabel],
  );

  return {
    datasets,
    metadata: {
      fileId,
      filename,
      format: 'OriginLab Project (.opj)',
      technique: preset.toUpperCase(),
      sampleName: datasets.length === 1 ? datasets[0].name : `${datasets.length} curves`,
      instrument: 'OriginLab',
      wavelengthAngstrom: null,
      entries,
    },
    suggestedPreset: preset,
    wavelengthAngstrom: null,
    xLabel: globalXLabel || undefined,
    yLabel: globalYLabel || undefined,
  };
}

/**
 * Parse modern ZIP-based OriginLab .opju project archives (metadata summary).
 */
async function parseOriginOpju(
  buffer: ArrayBuffer,
  filename: string,
  fileId: string,
): Promise<InstrumentParseResult> {
  const xmlFiles = await readZipXmlEntries(buffer);
  const entries: MetadataEntry[] = [];
  pushMeta(entries, 'Archive XML entries', String(xmlFiles.size));
  const names = [...xmlFiles.keys()].slice(0, 12);
  if (names.length > 0) pushMeta(entries, 'Contents', names.join(', '));

  return {
    datasets: [],
    metadata: {
      fileId,
      filename,
      format: 'OriginLab Project (.opju)',
      technique: 'OriginLab Archive',
      sampleName: null,
      instrument: 'OriginLab',
      wavelengthAngstrom: null,
      entries,
    },
    suggestedPreset: inferPreset(filename, []),
    wavelengthAngstrom: null,
  };
}

/**
 * Parse Bruker DIFFRAC.EVA (.eva) ZIP+XML project files.
 * Extracts instrument/scan metadata and all <MeasuredY> XRD scan curves.
 */
async function parseBrukerEva(
  buffer: ArrayBuffer,
  filename: string,
  fileId: string,
  colorOffset: number,
): Promise<InstrumentParseResult> {
  const bytes = new Uint8Array(buffer);
  let xmlText: string;

  // Most .eva files are ZIP containers holding a single XML entry named *.eva
  if (bytes.length >= 4 && bytes[0] === 0x50 && bytes[1] === 0x4b && bytes[2] === 0x03 && bytes[3] === 0x04) {
    const entriesMap = await readZipXmlEntries(buffer, name => {
      const lower = name.toLowerCase();
      return lower.endsWith('.eva') || lower.endsWith('.xml');
    });
    xmlText = [...entriesMap.values()][0] ?? '';
  } else {
    xmlText = decodeText(buffer);
  }

  if (!xmlText.trim()) {
    throw new Error(`No XML payload found inside "${filename}".`);
  }

  const doc = new DOMParser().parseFromString(xmlText, 'application/xml');
  if (doc.querySelector('parsererror')) {
    throw new Error(`Invalid XML structure inside "${filename}".`);
  }

  const cleanEvaStr = (val: string | null): string | null => {
    if (!val) return null;
    const trimmed = val.trim();
    if (!trimmed || trimmed === '`´' || trimmed === '9999') return null;
    return trimmed;
  };

  const directChildText = (parent: Element, tagName: string): string | null => {
    for (const child of Array.from(parent.children)) {
      if (child.localName === tagName) {
        return cleanEvaStr(child.textContent);
      }
    }
    return null;
  };

  const userName = cleanEvaStr(findTagTextIgnoreNs(doc, ['UserName']));
  const workstation = cleanEvaStr(findTagTextIgnoreNs(doc, ['UserDomainName']));
  const pluginName = cleanEvaStr(findTagTextIgnoreNs(doc, ['PluginName']));
  const pluginVer = cleanEvaStr(findTagTextIgnoreNs(doc, ['PluginVersion']));
  const creationDate = cleanEvaStr(findTagTextIgnoreNs(doc, ['CreationDate']));

  const entries: MetadataEntry[] = [];
  const datasets: ParsedDataset[] = [];
  let wavelength: number | null = null;
  let primarySample: string | null = null;

  const measuredYNodes = Array.from(doc.getElementsByTagName('*')).filter(el => el.localName === 'MeasuredY');

  for (let i = 0; i < measuredYNodes.length; i++) {
    const yNode = measuredYNodes[i];
    const parent = yNode.parentElement;
    if (!parent) continue;

    const rawY = yNode.textContent?.trim() ?? '';
    const ys = rawY.split(/[\s,]+/).map(Number).filter(n => Number.isFinite(n));
    if (ys.length < 2) continue;

    const startStr = directChildText(parent, 'Start') ?? directChildText(parent, 'TwoTheta');
    const stepStr = directChildText(parent, 'StepSize');
    const start = startStr ? Number.parseFloat(startStr) : 0;
    const step = stepStr ? Number.parseFloat(stepStr) : 0.02;

    const rows: number[][] = [];
    for (let k = 0; k < ys.length; k++) {
      rows.push([start + k * step, ys[k]]);
    }

    const scanSample = directChildText(parent, 'SampleNameScan');
    const sourceFile = directChildText(parent, 'FileName');
    const scanName = sourceFile
      ? sourceFile.replace(/\.[^.]+$/, '')
      : (scanSample || `${filename.replace(/\.[^.]+$/, '')}${measuredYNodes.length > 1 ? ` #${i + 1}` : ''}`);

    datasets.push({
      id: `${fileId}_eva_${i + 1}`,
      name: scanName,
      columns: ['2θ (°)', 'Intensity (counts)'],
      rows,
      xCol: 0,
      yCol: 1,
      visible: true,
      color: SERIES_PALETTE[(colorOffset + i) % SERIES_PALETTE.length],
    });

    if (i === 0) {
      primarySample = scanSample;
      const ka1 = directChildText(parent, 'KA1') ?? directChildText(parent, 'KAActual');
      const ka2 = directChildText(parent, 'KA2');
      const kb = directChildText(parent, 'KB');
      if (ka1 && Number.isFinite(Number(ka1))) wavelength = Number.parseFloat(ka1);

      const kv = directChildText(parent, 'GeneratorkV');
      const ma = directChildText(parent, 'GeneratormA');
      const det = directChildText(parent, 'Detector');
      const detOpen = directChildText(parent, 'DetectorOpeningAngle');
      const divSlit = directChildText(parent, 'DivergenceSlit');
      const tStep = directChildText(parent, 'TimePerStep');
      const tPixel = directChildText(parent, 'TimePerStepPerPixel');

      pushMeta(entries, 'Sample', scanSample);
      pushMeta(entries, 'Sample position', directChildText(parent, 'SamplePosition'));
      pushMeta(entries, 'Source scan file', sourceFile);
      pushMeta(entries, 'Software', [pluginName, pluginVer].filter(Boolean).join(' '));
      pushMeta(entries, 'Workstation / User', [workstation, userName].filter(Boolean).join(' · '));
      pushMeta(entries, 'Created', creationDate);
      pushMeta(entries, 'Anode', directChildText(parent, 'Anode'));
      if (wavelength !== null) {
        const wlParts = [`Kα1 ${wavelength.toFixed(5)} Å`];
        if (ka2 && Number.isFinite(Number(ka2))) wlParts.push(`Kα2 ${Number(ka2).toFixed(5)} Å`);
        if (kb && Number.isFinite(Number(kb))) wlParts.push(`Kβ ${Number(kb).toFixed(5)} Å`);
        pushMeta(entries, 'Wavelength (λ)', wlParts.join(' · '));
      }
      pushMeta(entries, 'Kβ filter', directChildText(parent, 'KbFilter'));
      if (kv || ma) {
        pushMeta(entries, 'Generator', [kv ? `${kv} kV` : '', ma ? `${ma} mA` : ''].filter(Boolean).join(' / '));
      }
      pushMeta(entries, 'Geometry', directChildText(parent, 'Setting'));
      pushMeta(
        entries,
        'Detector',
        [det, detOpen && Number.isFinite(Number(detOpen)) ? `opening ${Number(detOpen).toFixed(2)}°` : ''].filter(Boolean).join(' · '),
      );
      if (divSlit && Number.isFinite(Number(divSlit)) && Number(divSlit) < 9000) {
        pushMeta(entries, 'Divergence slit', `${divSlit} mm`);
      }
      pushMeta(entries, 'Scan type', directChildText(parent, 'ScanType'));
      pushMeta(entries, 'Scan mode', directChildText(parent, 'ScanMode'));
      pushMeta(entries, '2θ range', `${rows[0][0].toFixed(3)}° – ${rows[rows.length - 1][0].toFixed(3)}°`);
      pushMeta(entries, 'Step size', `${step.toFixed(5)}°`);
      if (tStep) {
        pushMeta(entries, 'Time / step', `${tStep} s${tPixel ? ` (${tPixel} s/px)` : ''}`);
      }
      pushMeta(entries, 'Data points', String(rows.length));
    }
  }

  if (measuredYNodes.length > 1) {
    pushMeta(entries, 'Scans in EVA', String(datasets.length));
  }

  return {
    datasets,
    metadata: {
      fileId,
      filename,
      format: 'Bruker DIFFRAC.EVA (.eva)',
      technique: 'X-Ray Diffraction (XRD)',
      sampleName: primarySample,
      instrument: 'Bruker DIFFRAC.EVA',
      wavelengthAngstrom: wavelength,
      entries,
    },
    suggestedPreset: 'xrd',
    wavelengthAngstrom: wavelength,
    xLabel: '2θ (°)',
    yLabel: 'Intensity (counts)',
  };
}

function formatPhysicalMeters(meters: number): string {
  const abs = Math.abs(meters);
  if (abs === 0) return '0';
  if (abs < 1e-9) return `${(meters * 1e10).toFixed(3)} Å`;
  if (abs < 1e-6) return `${(meters * 1e9).toFixed(3)} nm`;
  if (abs < 1e-3) return `${(meters * 1e6).toFixed(2)} µm`;
  if (abs < 1) return `${(meters * 1e3).toFixed(2)} mm`;
  return `${meters.toFixed(3)} m`;
}

/**
 * Parse scientific microscopy TIFF metadata (Thermo Fisher / FEI Velox TEM/STEM tag 34683,
 * FEI Helios/Quanta/Nova SEM INI tag 34682, ZEISS SmartSEM tag 34118, and standard TIFF tags).
 */
function parseMicroscopyTiff(
  buffer: ArrayBuffer,
  filename: string,
  fileId: string,
): InstrumentParseResult {
  const view = new DataView(buffer);
  const bytes = new Uint8Array(buffer);
  if (bytes.length < 8) {
    throw new Error(`"${filename}" is too small to be a valid TIFF file.`);
  }

  const endianMarker = String.fromCharCode(bytes[0], bytes[1]);
  if (endianMarker !== 'II' && endianMarker !== 'MM') {
    throw new Error(`"${filename}" is not a valid TIFF file.`);
  }
  const le = endianMarker === 'II';
  const magic = view.getUint16(2, le);
  if (magic !== 42) {
    throw new Error(`Unsupported TIFF variant (magic=${magic}).`);
  }

  const typeSizes: Record<number, number> = {
    1: 1, 2: 1, 3: 2, 4: 4, 5: 8, 6: 1, 7: 1, 8: 2, 9: 4, 10: 8, 11: 4, 12: 8,
  };

  const tagValues = new Map<number, { type: number; count: number; rawInt: number; text: string | null }>();
  let ifdOffset = view.getUint32(4, le);
  let ifdGuard = 0;

  while (ifdOffset > 0 && ifdOffset + 2 <= bytes.length && ifdGuard < 4) {
    const count = view.getUint16(ifdOffset, le);
    let entryPos = ifdOffset + 2;

    for (let i = 0; i < count && entryPos + 12 <= bytes.length; i++) {
      const tag = view.getUint16(entryPos, le);
      const type = view.getUint16(entryPos + 2, le);
      const valCount = view.getUint32(entryPos + 4, le);
      const valOffset = view.getUint32(entryPos + 8, le);
      const byteLen = (typeSizes[type] ?? 1) * valCount;

      if (!tagValues.has(tag)) {
        let rawInt = valOffset;
        if (type === 3 && valCount === 1) {
          rawInt = view.getUint16(entryPos + 8, le);
        }
        let text: string | null = null;
        if ((type === 2 || type === 1 || type === 7) && byteLen > 4 && valOffset + byteLen <= bytes.length && byteLen <= 2 * 1024 * 1024) {
          text = new TextDecoder('utf-8', { fatal: false })
            .decode(bytes.subarray(valOffset, valOffset + byteLen))
            .replace(/\0+$/g, '')
            .trim();
        }
        tagValues.set(tag, { type, count: valCount, rawInt, text });
      }
      entryPos += 12;
    }

    ifdOffset = entryPos + 4 <= bytes.length ? view.getUint32(entryPos, le) : 0;
    ifdGuard += 1;
  }

  const entries: MetadataEntry[] = [];
  const imgW = tagValues.get(256)?.rawInt ?? null;
  const imgH = tagValues.get(257)?.rawInt ?? null;

  let formatLabel = 'Scientific TIFF';
  let technique = 'Microscopy (TIFF)';
  let instrumentLabel: string | null = null;

  // Parse FEI / Thermo Fisher INI tag 34682
  const feiIniText = tagValues.get(34682)?.text ?? null;
  const feiIni = new Map<string, string>();
  if (feiIniText) {
    let section = '';
    for (const rawLine of feiIniText.split(/\r?\n/)) {
      const line = rawLine.trim();
      if (!line) continue;
      if (line.startsWith('[') && line.endsWith(']')) {
        section = line.slice(1, -1).trim();
        continue;
      }
      const eq = line.indexOf('=');
      if (eq > 0) {
        const k = line.slice(0, eq).trim();
        const v = line.slice(eq + 1).trim();
        if (v) {
          feiIni.set(`${section}.${k}`, v);
          if (!feiIni.has(k)) feiIni.set(k, v);
        }
      }
    }
  }

  // 1. Thermo Fisher / FEI Velox XML (Tag 34683)
  const veloxXml = tagValues.get(34683)?.text ?? null;
  if (veloxXml && veloxXml.includes('<Metadata')) {
    const doc = new DOMParser().parseFromString(veloxXml, 'application/xml');
    if (!doc.querySelector('parsererror')) {
      formatLabel = 'Thermo Fisher / FEI Velox (TEM/STEM TIFF)';
      const opMode = findTagTextIgnoreNs(doc, ['OperatingMode']);
      technique = opMode ? `${opMode} Microscopy` : 'TEM / STEM Microscopy';

      const mfg = findTagTextIgnoreNs(doc, ['Manufacturer']);
      const model = findTagTextIgnoreNs(doc, ['InstrumentModel', 'InstrumentClass']);
      const instId = findTagTextIgnoreNs(doc, ['InstrumentID']);
      const sw = findTagTextIgnoreNs(doc, ['ApplicationSoftware']);
      const swVer = findTagTextIgnoreNs(doc, ['ApplicationSoftwareVersion']);
      instrumentLabel = [mfg, model].filter(Boolean).join(' · ') || 'Thermo Fisher TEM';

      pushMeta(entries, 'Instrument', [instrumentLabel, instId ? `#${instId}` : ''].filter(Boolean).join(' '));
      pushMeta(entries, 'Software', [sw, swVer].filter(Boolean).join(' '));
      const acqTime = findTagTextIgnoreNs(doc, ['AcquisitionStartDatetime']);
      if (acqTime) pushMeta(entries, 'Acquired', acqTime.replace('T', ' ').replace(/\.000Z$/, ' UTC'));

      const probeMode = findTagTextIgnoreNs(doc, ['ProbeMode']);
      const objMode = findTagTextIgnoreNs(doc, ['ObjectiveLensMode']);
      const projMode = findTagTextIgnoreNs(doc, ['ProjectorMode']);
      pushMeta(entries, 'Mode', [opMode, probeMode, objMode, projMode].filter(Boolean).join(' · '));
      pushMeta(entries, 'Source', findTagTextIgnoreNs(doc, ['SourceType']));

      const hvStr = findTagTextIgnoreNs(doc, ['AccelerationVoltage']);
      if (hvStr && Number.isFinite(Number(hvStr))) {
        const kv = Number(hvStr) >= 1000 ? Number(hvStr) / 1000 : Number(hvStr);
        pushMeta(entries, 'Accelerating voltage', `${kv.toFixed(kv % 1 === 0 ? 0 : 1)} kV`);
      }
      const extV = findTagTextIgnoreNs(doc, ['ExtractorVoltage']);
      if (extV && Number.isFinite(Number(extV))) {
        pushMeta(entries, 'Extractor / Spot / Gun', `${Number(extV).toFixed(0)} V · Spot ${findTagTextIgnoreNs(doc, ['SpotIndex']) ?? '?'} · Gun ${findTagTextIgnoreNs(doc, ['GunLensSetting']) ?? '?'}`);
      }
      const currStr = findTagTextIgnoreNs(doc, ['LastMeasuredScreenCurrent', 'ScreenCurrent']);
      if (currStr && Number.isFinite(Number(currStr)) && Number(currStr) > 0) {
        const pa = Number(currStr) * 1e12;
        pushMeta(entries, 'Screen current', pa >= 1000 ? `${(pa / 1000).toFixed(2)} nA` : `${pa.toFixed(1)} pA`);
      }

      // CustomProperties (e.g. StemMagnification)
      let stemMag: string | null = null;
      const customProps = doc.getElementsByTagName('*');
      for (let i = 0; i < customProps.length; i++) {
        const el = customProps[i];
        if (el.localName === 'CustomProperty' && el.getAttribute('name') === 'StemMagnification') {
          const v = Number(el.getAttribute('value'));
          if (Number.isFinite(v) && v > 0) {
            stemMag = v >= 1000 ? `${(v / 1000).toFixed(v % 1000 === 0 ? 0 : 1)} kx` : `${v.toFixed(0)}×`;
          }
        }
      }
      pushMeta(entries, 'Magnification', stemMag);

      if (imgW && imgH) pushMeta(entries, 'Image size', `${imgW} × ${imgH} px`);
      const pxW = Number.parseFloat(feiIni.get('Scan.PixelWidth') ?? feiIni.get('PixelWidth') ?? '');
      if (Number.isFinite(pxW) && pxW > 0) {
        pushMeta(entries, 'Pixel size', `${formatPhysicalMeters(pxW)} / px`);
      }

      const fovEl = Array.from(doc.getElementsByTagName('*')).find(el => el.localName === 'FullScanFieldOfView');
      const fovX = Number.parseFloat(fovEl?.querySelector('X')?.textContent ?? '');
      const fovY = Number.parseFloat(fovEl?.querySelector('Y')?.textContent ?? '');
      if (Number.isFinite(fovX) && fovX > 0) {
        pushMeta(entries, 'Field of view', `${formatPhysicalMeters(fovX)} × ${formatPhysicalMeters(Number.isFinite(fovY) ? fovY : fovX)}`);
      }

      const conv = Number.parseFloat(findTagTextIgnoreNs(doc, ['BeamConvergence']) ?? '');
      if (Number.isFinite(conv) && conv > 0) {
        pushMeta(entries, 'Convergence angle', `${(conv * 1000).toFixed(2)} mrad`);
      }
      const camLen = Number.parseFloat(findTagTextIgnoreNs(doc, ['CameraLength']) ?? '');
      if (Number.isFinite(camLen) && camLen > 0) {
        pushMeta(entries, 'Camera length', `${(camLen * 1000).toFixed(1)} mm`);
      }
      const defocus = Number.parseFloat(findTagTextIgnoreNs(doc, ['Defocus', 'STEMFocus']) ?? '');
      if (Number.isFinite(defocus) && defocus !== 0) {
        pushMeta(entries, 'Defocus', formatPhysicalMeters(defocus));
      }
      const dwell = Number.parseFloat(findTagTextIgnoreNs(doc, ['DwellTime']) ?? '');
      const frameT = Number.parseFloat(findTagTextIgnoreNs(doc, ['FrameTime']) ?? '');
      if (Number.isFinite(dwell) && dwell > 0) {
        pushMeta(
          entries,
          'Dwell / Frame time',
          `${(dwell * 1e6).toFixed(2)} µs${Number.isFinite(frameT) && frameT > 0 ? ` · ${frameT.toFixed(2)} s` : ''}`,
        );
      }

      // Active apertures (exclude Type="None")
      const apertureLabels: string[] = [];
      for (const ap of Array.from(doc.getElementsByTagName('*')).filter(el => el.localName === 'Aperture')) {
        const type = ap.querySelector('Type')?.textContent?.trim() ?? '';
        const name = ap.querySelector('Name')?.textContent?.trim() ?? '';
        const diam = Number.parseFloat(ap.querySelector('Diameter')?.textContent ?? '');
        if (name && type && type !== 'None' && Number.isFinite(diam) && diam > 0) {
          apertureLabels.push(`${name}: ${(diam * 1e6).toFixed(0)} µm`);
        }
      }
      if (apertureLabels.length > 0) pushMeta(entries, 'Apertures', apertureLabels.join(' · '));

      // Active inserted scanning detectors
      const detLabels: string[] = [];
      for (const det of Array.from(doc.getElementsByTagName('*')).filter(el => el.localName === 'ScanningDetector')) {
        const inserted = det.querySelector('Inserted')?.textContent?.trim() === 'true';
        const enabled = det.querySelector('Enabled')?.textContent?.trim() === 'true';
        const name = det.querySelector('DetectorName')?.textContent?.trim() ?? '';
        if (inserted && enabled && name) {
          const b = Number.parseFloat(det.querySelector('CollectionAngleRange Begin')?.textContent ?? '');
          const e = Number.parseFloat(det.querySelector('CollectionAngleRange End')?.textContent ?? '');
          const range = Number.isFinite(b) && Number.isFinite(e) && e > 0
            ? ` (${(b * 1000).toFixed(0)}–${(e * 1000).toFixed(1)} mrad)`
            : '';
          detLabels.push(`${name}${range}`);
        }
      }
      if (detLabels.length > 0) pushMeta(entries, 'Active detectors', detLabels.join(', '));

      // Stage & holder
      pushMeta(entries, 'Holder', findTagTextIgnoreNs(doc, ['HolderType']));
      const stageEl = Array.from(doc.getElementsByTagName('*')).find(el => el.localName === 'StagePosition');
      if (stageEl) {
        const sx = Number.parseFloat(stageEl.querySelector(':scope > X')?.textContent ?? '');
        const sy = Number.parseFloat(stageEl.querySelector(':scope > Y')?.textContent ?? '');
        const sz = Number.parseFloat(stageEl.querySelector(':scope > Z')?.textContent ?? '');
        const alpha = Number.parseFloat(stageEl.querySelector('Tilt > Alpha')?.textContent ?? '');
        const beta = Number.parseFloat(stageEl.querySelector('Tilt > Beta')?.textContent ?? '');
        if (Number.isFinite(sx) && Number.isFinite(sy)) {
          pushMeta(entries, 'Stage (X, Y, Z)', `${(sx * 1e6).toFixed(1)}, ${(sy * 1e6).toFixed(1)}${Number.isFinite(sz) ? `, ${(sz * 1e6).toFixed(1)}` : ''} µm`);
        }
        if (Number.isFinite(alpha) && Number.isFinite(beta)) {
          const toDeg = (rad: number): number => (rad * 180) / Math.PI;
          pushMeta(entries, 'Stage tilt (α, β)', `${toDeg(alpha).toFixed(2)}°, ${toDeg(beta).toFixed(2)}°`);
        }
      }
    }
  } else if (feiIni.size > 0) {
    // 2. FEI / Thermo Fisher SEM/FIB INI (Tag 34682)
    formatLabel = 'FEI / Thermo Fisher SEM (TIFF)';
    technique = 'SEM / FIB Microscopy';
    instrumentLabel = feiIni.get('System.SystemType') ?? 'FEI / Thermo Fisher SEM';
    pushMeta(entries, 'Instrument', instrumentLabel);
    pushMeta(entries, 'Date / Time', [feiIni.get('User.Date'), feiIni.get('User.Time')].filter(Boolean).join(' '));
    pushMeta(entries, 'User', feiIni.get('User.User'));
    const hv = Number.parseFloat(feiIni.get('Beam.HV') ?? feiIni.get('EBeam.HV') ?? '');
    if (Number.isFinite(hv) && hv > 0) pushMeta(entries, 'Accelerating voltage', `${(hv / 1000).toFixed(2)} kV`);
    const wd = Number.parseFloat(feiIni.get('EBeam.WD') ?? feiIni.get('Beam.WD') ?? '');
    if (Number.isFinite(wd) && wd > 0) pushMeta(entries, 'Working distance', `${(wd * 1000).toFixed(2)} mm`);
    const hfw = Number.parseFloat(feiIni.get('EBeam.HFW') ?? feiIni.get('Scan.HorFieldsize') ?? '');
    if (Number.isFinite(hfw) && hfw > 0) pushMeta(entries, 'Horizontal FOV', formatPhysicalMeters(hfw));
    const pxW = Number.parseFloat(feiIni.get('Scan.PixelWidth') ?? feiIni.get('PixelWidth') ?? '');
    if (Number.isFinite(pxW) && pxW > 0) pushMeta(entries, 'Pixel size', `${formatPhysicalMeters(pxW)} / px`);
    pushMeta(entries, 'Detector', feiIni.get('Detectors.Name') ?? feiIni.get('Det'));
    if (imgW && imgH) pushMeta(entries, 'Image size', `${imgW} × ${imgH} px`);
  } else if (tagValues.has(34118) && tagValues.get(34118)?.text) {
    // 3. ZEISS SmartSEM (Tag 34118)
    formatLabel = 'ZEISS SmartSEM (TIFF)';
    technique = 'SEM Microscopy';
    instrumentLabel = 'ZEISS SEM';
    const zeissText = tagValues.get(34118)?.text ?? '';
    const pickZeiss = (label: string): string | null => {
      const m = zeissText.match(new RegExp(`${label}\\s*=\\s*([^\\r\\n]+)`, 'i'));
      return m?.[1]?.trim() ?? null;
    };
    pushMeta(entries, 'Instrument', pickZeiss('SV_SERIAL_NUMBER') ?? 'ZEISS SEM');
    pushMeta(entries, 'EHT', pickZeiss('EHT'));
    pushMeta(entries, 'Magnification', pickZeiss('Mag'));
    pushMeta(entries, 'Working distance', pickZeiss('WD'));
    pushMeta(entries, 'Detector', pickZeiss('Signal A'));
    pushMeta(entries, 'Pixel size', pickZeiss('Image Pixel Size'));
    pushMeta(entries, 'Date', pickZeiss('Date'));
    if (imgW && imgH) pushMeta(entries, 'Image size', `${imgW} × ${imgH} px`);
  } else {
    // 4. Generic TIFF metadata fallback
    if (imgW && imgH) pushMeta(entries, 'Image size', `${imgW} × ${imgH} px`);
    pushMeta(entries, 'Make', tagValues.get(271)?.text);
    pushMeta(entries, 'Model', tagValues.get(272)?.text);
    pushMeta(entries, 'Software', tagValues.get(305)?.text);
    pushMeta(entries, 'Timestamp', tagValues.get(306)?.text);
    pushMeta(entries, 'Description', tagValues.get(270)?.text?.slice(0, 300));
  }

  return {
    datasets: [],
    metadata: {
      fileId,
      filename,
      format: formatLabel,
      technique,
      sampleName: filename.replace(/\.[^.]+$/, ''),
      instrument: instrumentLabel,
      wavelengthAngstrom: null,
      entries,
    },
    suggestedPreset: 'generic',
    wavelengthAngstrom: null,
  };
}

/**
 * Unified entry point for parsing native instrument files
 * (.brml/.bmrl, .eva, .opj/.opju, .tif/.tiff, .xrdml, .ras, .uxd, .jdx/.dx, .vms)
 * and standard tabular XY files (.csv, .tsv, .xy, .xye, .dat, .txt, .asc).
 */
export async function parseInstrumentFile(
  buffer: ArrayBuffer,
  filename: string,
  fileId: string,
  colorOffset = 0,
): Promise<InstrumentParseResult> {
  const ext = getExtension(filename);

  if (ext === 'brml' || ext === 'bmrl') {
    return parseBrml(buffer, filename, fileId, colorOffset);
  }
  if (ext === 'eva') {
    return parseBrukerEva(buffer, filename, fileId, colorOffset);
  }
  if (ext === 'tif' || ext === 'tiff') {
    return parseMicroscopyTiff(buffer, filename, fileId);
  }
  if (ext === 'opj') {
    return parseOriginOpj(buffer, filename, fileId, colorOffset);
  }
  if (ext === 'opju') {
    return parseOriginOpju(buffer, filename, fileId);
  }

  const text = decodeText(buffer);

  if (ext === 'xrdml') {
    return parseXrdml(text, filename, fileId, colorOffset);
  }
  if (ext === 'ras') {
    return parseRigakuRas(text, filename, fileId, colorOffset);
  }
  if (ext === 'uxd') {
    return parseUxd(text, filename, fileId, colorOffset);
  }
  if (ext === 'jdx' || ext === 'dx') {
    return parseJcampDx(text, filename, fileId, colorOffset);
  }
  if (ext === 'vms') {
    return parseVamas(text, filename, fileId, colorOffset);
  }

  // Fallback: standard tabular XY / CSV / TSV / DAT / XYE
  const parsed = parseTabularText(text, filename, colorOffset);
  parsed.id = fileId;
  const suggestedPreset = ext === 'xye' ? 'xrd' : inferPreset(filename, parsed.columns);

  // Also capture leading comment lines as lightweight metadata when present
  const commentEntries: MetadataEntry[] = [];
  for (const raw of text.split(/\r?\n/).slice(0, 20)) {
    const t = raw.trim();
    if (!t) continue;
    if (/^(#|;|!|\/\/)/.test(t)) {
      const cleaned = t.replace(/^(#|;|!|\/\/)+\s*/, '');
      const kv = cleaned.match(/^([^:=]{2,32})\s*[:=]\s*(.+)$/);
      if (kv) {
        pushMeta(commentEntries, kv[1].trim(), kv[2].trim());
      }
    } else {
      break;
    }
  }

  return {
    datasets: [parsed],
    metadata: commentEntries.length > 0
      ? {
        fileId,
        filename,
        format: ext.toUpperCase() || 'Tabular XY',
        technique: suggestedPreset.toUpperCase(),
        sampleName: null,
        instrument: null,
        wavelengthAngstrom: null,
        entries: commentEntries,
      }
      : null,
    suggestedPreset,
    wavelengthAngstrom: null,
  };
}
