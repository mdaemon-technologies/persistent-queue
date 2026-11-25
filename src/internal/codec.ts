// The record format shared by the journal and the checkpoint: one line per record,
// `<crc32 of the JSON, 8 lowercase hex digits> <JSON>\n`.
import { crc32 } from './crc32.js';
import { MAX_LINE_BYTES } from './format.js';

/** The newline that ends every record line */
export const LF = 0x0a;
const SPACE = 0x20;
const CRC_DIGITS = 8;
/** Where the JSON starts: after the CRC and its space */
const BODY = CRC_DIGITS + 1;

/**
 * Encodes a value as one record line. Throws a TypeError for a value JSON cannot encode:
 * undefined, a function or symbol, a BigInt, or a cycle; and for a line longer than
 * MAX_LINE_BYTES, which every reader would take for damage.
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
  return encodeJson(json);
}

/** The length of the record line of JSON this many bytes long: its checksum and space, the JSON and the newline */
const lineLength = (jsonBytes: number): number => BODY + jsonBytes + 1;

/** Whether a record of this JSON fits in a line, with its checksum and newline */
export function fitsInLine(json: string): boolean {
  return lineLength(Buffer.byteLength(json, 'utf8')) <= MAX_LINE_BYTES;
}

/**
 * The record line of a value's JSON, as JSON.stringify wrote it (the caller vouches for that).
 * Throws a TypeError for a line longer than MAX_LINE_BYTES.
 */
export function encodeJson(json: string): Buffer {
  const length = Buffer.byteLength(json, 'utf8');
  const size = lineLength(length);
  if (size > MAX_LINE_BYTES)
    throw new TypeError(`Cannot encode the record: its line would be longer than ${MAX_LINE_BYTES} bytes`);
  // One buffer for the whole line. Every byte of it is written below, so none of the memory it
  // reuses can reach the disk.
  const line = Buffer.allocUnsafe(size);
  line.write(json, BODY, 'utf8');
  line.write(crc32(line.subarray(BODY, BODY + length)).toString(16).padStart(CRC_DIGITS, '0'), 0, 'latin1');
  line[CRC_DIGITS] = SPACE;
  line[BODY + length] = LF;
  return line;
}

/**
 * String(value), for any value: one String can't convert (an object with no prototype, or whose
 * toString or Symbol.toPrimitive throws) is described as Object.prototype.toString does, or failing
 * that, by its type.
 */
export function safeString(value: unknown): string {
  try {
    return String(value);
  } catch {
    try {
      return Object.prototype.toString.call(value);
    } catch {
      // A revoked proxy, say
      return `[${typeof value}]`;
    }
  }
}

/**
 * A value from a damaged file, for an error message: its JSON, cut to 100 characters, or its type
 * if JSON can't write it (nested too deeply for the stack, say)
 */
export function describeValue(value: unknown): string {
  let json: string | undefined;
  try {
    json = JSON.stringify(value);
  } catch {
    // Described by its type below
  }
  if (json === undefined)
    return Array.isArray(value) ? 'an array' : value === undefined ? 'undefined' : `a${typeof value === 'object' ? 'n' : ''} ${typeof value}`;
  return json.length > 100 ? `${json.slice(0, 100)}...` : json;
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

/** A decoded record line, or why it is damaged */
export type Parsed = { ok: true; value: unknown } | { ok: false; reason: string };

/** Decodes one record line, without its newline */
export function decodeLine(line: Uint8Array): Parsed {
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
