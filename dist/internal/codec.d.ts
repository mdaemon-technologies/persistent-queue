/** The newline that ends every record line */
export declare const LF = 10;
/**
 * Encodes a value as one record line. Throws a TypeError for a value JSON cannot encode:
 * undefined, a function or symbol, a BigInt, or a cycle; and for a line longer than
 * MAX_LINE_BYTES, which every reader would take for damage.
 */
export declare function encodeRecord(value: unknown): Buffer;
/** Whether a record of this JSON fits in a line, with its checksum and newline */
export declare function fitsInLine(json: string): boolean;
/**
 * The record line of a value's JSON, as JSON.stringify wrote it (the caller vouches for that).
 * Throws a TypeError for a line longer than MAX_LINE_BYTES.
 */
export declare function encodeJson(json: string): Buffer;
/**
 * String(value), for any value: one String can't convert (an object with no prototype, or whose
 * toString or Symbol.toPrimitive throws) is described as Object.prototype.toString does, or failing
 * that, by its type.
 */
export declare function safeString(value: unknown): string;
/**
 * A value from a damaged file, for an error message: its JSON, cut to 100 characters, or its type
 * if JSON can't write it (nested too deeply for the stack, say)
 */
export declare function describeValue(value: unknown): string;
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
/** A decoded record line, or why it is damaged */
export type Parsed = {
    ok: true;
    value: unknown;
} | {
    ok: false;
    reason: string;
};
/** Decodes one record line, without its newline */
export declare function decodeLine(line: Uint8Array): Parsed;
