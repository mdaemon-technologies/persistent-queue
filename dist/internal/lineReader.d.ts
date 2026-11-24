import { type FileSystem } from './fileSystem.js';
/** What LineReader.next found */
export type Line = 
/** A line, without its newline; `end` is the offset just after the newline */
{
    kind: 'line';
    bytes: Buffer;
    offset: number;
    end: number;
}
/** A line longer than the limit, whose bytes were skipped */
 | {
    kind: 'long';
    offset: number;
    end: number;
}
/** The last line, with no newline after it: a torn write, or an unfinished file */
 | {
    kind: 'partial';
    offset: number;
};
export declare class LineReader {
    private readonly handle;
    private readonly chunk;
    /** The chunk being read, from `start` on */
    private buffer;
    private start;
    /** Where the next chunk starts in the file */
    private position;
    /** The file offset of the next unread byte */
    offset: number;
    private constructor();
    /**
     * Opens a regular file to read. Anything else is a CorruptionError naming it; other errors,
     * such as ENOENT, pass on.
     * @param chunk - Bytes read at a time, 1 MiB by default
     */
    static open(fs: FileSystem, file: string, { chunk }?: {
        chunk?: number;
    }): Promise<LineReader>;
    /** The next line, keeping its bytes only if there are at most `limit` of them; undefined at the end */
    next(limit: number): Promise<Line | undefined>;
    /** Whether the file ends where reading stopped */
    atEnd(): Promise<boolean>;
    close(): Promise<void>;
    /** Reads the next chunk; false at the end of the file */
    private fill;
}
/**
 * Reads a small file whole, reading no more than `limit` bytes and one more.
 * @returns Its bytes, or undefined if it has more than `limit`
 * @throws {CorruptionError} If it isn't a regular file
 */
export declare function readSmallFile(fs: FileSystem, file: string, limit: number): Promise<Uint8Array | undefined>;
/** What decodeRecords found */
export interface Decoded {
    records: unknown[];
    /** Bytes after this are a torn write */
    validLength: number;
    /** The file's length */
    size: number;
}
/**
 * Decodes the record lines from where a reader is to the end of its file. A torn write at the end
 * is left out, and validLength stops before it: a last line with no newline, a damaged last line,
 * or a damaged line that starts within `tornTail` bytes of the end, with everything after it. Any
 * other damaged line throws CorruptionError. A line of more than `limit` bytes is damaged. `path`
 * names the file in errors.
 */
export declare function decodeRecords(reader: LineReader, path: string, limit?: number, tornTail?: number): Promise<Decoded>;
