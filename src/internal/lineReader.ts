// Reads record files a chunk at a time, so a file of any size is read in bounded memory, and a
// line longer than a limit is skipped rather than kept.
import { CorruptionError, decodeLine } from './codec.js';
import { closeQuietly, errorCode, type FileSystem, type ReadHandle } from './fileSystem.js';

const LF = 0x0a;
/** Bytes read at a time */
const CHUNK = 1024 * 1024;

/** What LineReader.next found */
export type Line =
  /** A line, without its newline; `end` is the offset just after the newline */
  | { kind: 'line'; bytes: Buffer; offset: number; end: number }
  /** A line longer than the limit, whose bytes were skipped */
  | { kind: 'long'; offset: number; end: number }
  /** The last line, with no newline after it: a torn write, or an unfinished file */
  | { kind: 'partial'; offset: number };

/** Opens a file to read; anything but a regular file is a CorruptionError naming it */
async function openFile(fs: FileSystem, file: string): Promise<ReadHandle> {
  try {
    return await fs.openRead(file);
  } catch (error) {
    if (errorCode(error) === 'EFTYPE')
      throw new CorruptionError(file, 'it is not a regular file');
    throw error;
  }
}

export class LineReader {
  /** The chunk being read, from `start` on */
  private buffer = Buffer.alloc(0);
  private start = 0;
  /** Where the next chunk starts in the file */
  private position = 0;
  /** The file offset of the next unread byte */
  offset = 0;

  private constructor(private readonly handle: ReadHandle, private readonly chunk: number) {}

  /**
   * Opens a regular file to read. Anything else is a CorruptionError naming it; other errors,
   * such as ENOENT, pass on.
   * @param chunk - Bytes read at a time, 1 MiB by default
   */
  static async open(fs: FileSystem, file: string, { chunk = CHUNK }: { chunk?: number } = {}): Promise<LineReader> {
    return new LineReader(await openFile(fs, file), chunk);
  }

  /** The next line, keeping its bytes only if there are at most `limit` of them; undefined at the end */
  async next(limit: number): Promise<Line | undefined> {
    const offset = this.offset;
    const parts: Buffer[] = [];
    let length = 0;
    for (;;) {
      if (this.start >= this.buffer.length && !(await this.fill()))
        return length === 0 ? undefined : { kind: 'partial', offset };
      const newline = this.buffer.indexOf(LF, this.start);
      const stop = newline < 0 ? this.buffer.length : newline;
      const part = this.buffer.subarray(this.start, stop);
      length += part.length;
      if (length <= limit)
        parts.push(part);
      this.offset += part.length;
      this.start = stop;
      if (newline >= 0) {
        this.start++;
        this.offset++;
        if (length > limit)
          return { kind: 'long', offset, end: this.offset };
        return { kind: 'line', bytes: parts.length === 1 ? parts[0] : Buffer.concat(parts), offset, end: this.offset };
      }
    }
  }

  /** Whether the file ends where reading stopped */
  async atEnd(): Promise<boolean> {
    return this.start >= this.buffer.length && !(await this.fill());
  }

  close(): Promise<void> {
    return this.handle.close();
  }

  /** Reads the next chunk; false at the end of the file */
  private async fill(): Promise<boolean> {
    // A new buffer each time: the lines returned so far may still use the old one
    const buffer = Buffer.allocUnsafe(this.chunk);
    const count = await this.handle.read(buffer, this.position);
    this.position += count;
    this.buffer = buffer.subarray(0, count);
    this.start = 0;
    return count > 0;
  }
}

/**
 * Reads a small file whole, reading no more than `limit` bytes and one more.
 * @returns Its bytes, or undefined if it has more than `limit`
 * @throws {CorruptionError} If it isn't a regular file
 */
export async function readSmallFile(fs: FileSystem, file: string, limit: number): Promise<Uint8Array | undefined> {
  const handle = await openFile(fs, file);
  try {
    const buffer = Buffer.alloc(limit + 1);
    let length = 0;
    for (let count = -1; count !== 0 && length < buffer.length; length += count)
      count = await handle.read(buffer.subarray(length), length);
    return length > limit ? undefined : buffer.subarray(0, length);
  } finally {
    await closeQuietly(handle);
  }
}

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
export async function decodeRecords(reader: LineReader, path: string, limit = Infinity, tornTail = 0): Promise<Decoded> {
  const records: unknown[] = [];
  let validLength = reader.offset;
  for (let line = await reader.next(limit); line && line.kind !== 'partial'; line = await reader.next(limit)) {
    const decoded = line.kind === 'line' ? decodeLine(line.bytes) : { ok: false as const, reason: `a record line longer than ${limit} bytes` };
    if (!decoded.ok) {
      if (await endsWithin(reader, line.offset, tornTail))
        break;
      throw new CorruptionError(path, decoded.reason, { offset: line.offset });
    }
    records.push(decoded.value);
    validLength = line.end;
  }
  // Reading stopped at the end of the file, or at a torn write, which it read to the end
  return { records, validLength, size: reader.offset };
}

/**
 * Whether the file ends where the reader is, or within `tail` bytes of `offset`. Reads on, keeping
 * none of the bytes, to the end or until it passes the tail.
 */
async function endsWithin(reader: LineReader, offset: number, tail: number): Promise<boolean> {
  if (await reader.atEnd())
    return true;
  for (let line = await reader.next(0); line; line = await reader.next(0)) {
    if (reader.offset - offset > tail)
      return false;
  }
  return true;
}
