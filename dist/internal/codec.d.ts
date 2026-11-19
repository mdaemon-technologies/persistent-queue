/**
 * Encodes a value as one record line. Throws a TypeError for a value JSON cannot encode:
 * undefined, a function or symbol, a BigInt, or a cycle.
 */
export declare function encodeRecord(value: unknown): Buffer;
/** Where in a file the damage is: a byte offset, or a record number counting from 0 */
export interface CorruptionLocation {
    offset?: number;
    record?: number;
}
/**
 * Damage that isn't a torn write: a bad record with more data after it, or a record or
 * checkpoint whose content recovery can't use. Recovery must not guess, so it stops.
 */
export declare class CorruptionError extends Error {
    readonly path: string;
    readonly code = "ECORRUPT";
    readonly offset?: number;
    readonly record?: number;
    constructor(path: string, reason: string, { offset, record }?: CorruptionLocation);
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
export declare function decodeRecords(bytes: Uint8Array, path: string): Decoded;
