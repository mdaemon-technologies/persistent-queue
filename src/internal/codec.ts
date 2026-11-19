// The record format shared by the journal and the checkpoint: one line per record,
// `<crc32 of the JSON, 8 lowercase hex digits> <JSON>\n`.
import { crc32 } from './crc32.js';

const NEWLINE = Buffer.from('\n');
const LF = 0x0a;
const SPACE = 0x20;
const CRC_DIGITS = 8;

/**
 * Encodes a value as one record line. Throws a TypeError for a value JSON cannot encode:
 * undefined, a function or symbol, a BigInt, or a cycle.
 */
export function encodeRecord(value: unknown): Buffer {
  let json: string | undefined;
  try {
    json = JSON.stringify(value);
  } catch (error) {
    throw new TypeError(`Cannot encode the record as JSON: ${(error as Error).message}`, { cause: error });
  }
  if (typeof json !== 'string')
    throw new TypeError(`Cannot encode ${typeof value} as JSON`);
  const body = Buffer.from(json, 'utf8');
  return Buffer.concat([Buffer.from(`${crc32(body).toString(16).padStart(8, '0')} `), body, NEWLINE]);
}

/** Where in a file the damage is: a byte offset, or a record number counting from 0 */
export interface CorruptionLocation {
  offset?: number;
  record?: number;
}

/**
 * Damage that isn't a torn write: a bad record with more data after it, or a record or
 * checkpoint whose content recovery can't use. Recovery must not guess, so it stops.
 */
export class CorruptionError extends Error {
  readonly code = 'ECORRUPT';
  readonly offset?: number;
  readonly record?: number;

  constructor(readonly path: string, reason: string, { offset, record }: CorruptionLocation = {}) {
    const at = offset !== undefined ? ` at byte ${offset}` : record !== undefined ? ` at record ${record + 1}` : '';
    super(`${path} is corrupt${at}: ${reason}`);
    this.name = 'CorruptionError';
    this.offset = offset;
    this.record = record;
  }
}

/** What decodeRecords found: the records, and the length of the bytes that hold them. */
export interface Decoded {
  records: unknown[];
  /** Bytes after this are a torn write, to be cut off before appending */
  validLength: number;
}

/**
 * Decodes record lines. A torn write at the end (a last line with no newline, or a damaged last
 * line) is left out, and validLength stops before it. A damaged line with anything after it
 * throws CorruptionError. `path` names the file in errors.
 */
export function decodeRecords(bytes: Uint8Array, path: string): Decoded {
  const records: unknown[] = [];
  let offset = 0;
  while (offset < bytes.length) {
    const end = bytes.indexOf(LF, offset);
    if (end === -1)
      break;
    const record = parseLine(bytes.subarray(offset, end));
    if (!record.ok) {
      if (end + 1 === bytes.length)
        break;
      throw new CorruptionError(path, record.reason, { offset });
    }
    records.push(record.value);
    offset = end + 1;
  }
  return { records, validLength: offset };
}

type Parsed = { ok: true; value: unknown } | { ok: false; reason: string };

function parseLine(line: Uint8Array): Parsed {
  if (line.length <= CRC_DIGITS + 1 || line[CRC_DIGITS] !== SPACE)
    return { ok: false, reason: 'not a record line' };
  const digits = Buffer.from(line.subarray(0, CRC_DIGITS)).toString('latin1');
  if (!/^[0-9a-f]{8}$/.test(digits))
    return { ok: false, reason: 'not a record line' };
  const body = line.subarray(CRC_DIGITS + 1);
  if (crc32(body) !== parseInt(digits, 16))
    return { ok: false, reason: 'checksum mismatch' };
  try {
    return { ok: true, value: JSON.parse(Buffer.from(body).toString('utf8')) };
  } catch {
    return { ok: false, reason: 'invalid JSON' };
  }
}
