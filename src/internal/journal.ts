// The journal: the write-ahead log of changes since the last checkpoint, one record line per change.
import path from 'node:path';
import { decodeRecords, encodeRecord, type Decoded } from './codec.js';
import { closeQuietly, type FileHandle, type FileSystem } from './fileSystem.js';

/**
 * Reads a journal's records. A torn write at the end is left out, and `validLength` stops
 * before it (so it is below `size`, the file's length); damage anywhere else throws CorruptionError.
 */
export async function readJournal(fs: FileSystem, file: string): Promise<Decoded & { size: number }> {
  const bytes = await fs.readFile(file);
  return { ...decodeRecords(bytes, file), size: bytes.length };
}

interface Waiter {
  resolve(): void;
  reject(error: unknown): void;
}

/** Records waiting to be written to one journal file */
interface Segment {
  file: string;
  chunks: Uint8Array[];
  waiters: Waiter[];
  /** Settles when the file is created; absent for the file open() opened */
  created?: Waiter;
}

/**
 * Marks a promise as handled, so a caller that doesn't await it (an event listener, say) can't
 * cause an unhandled rejection; a caller that does still sees the rejection.
 */
function handled<T>(promise: Promise<T>): Promise<T> {
  promise.catch(() => undefined);
  return promise;
}

const segment = (file: string, created?: Waiter): Segment => ({ file, chunks: [], waiters: [], created });

/**
 * Appends records to a journal with group commit: the records appended while a flush is running,
 * or in the same tick, share one write and one datasync. Any failure stops the writer for good.
 */
export class JournalWriter {
  /** The file being written first; later ones are rotations waiting their turn */
  private segments: Segment[];
  private running = false;
  private loop: Promise<void> = Promise.resolve();
  private closing?: Promise<void>;
  private failed = false;
  private error: unknown;
  private fileBytes: number;
  private fileRecords = 0;
  /** The newest append's promise */
  private last: Promise<void> = Promise.resolve();

  private constructor(private readonly fs: FileSystem, private handle: FileHandle, file: string, size: number) {
    this.segments = [segment(file)];
    this.fileBytes = size;
  }

  /**
   * Opens a journal for appending, creating it if it is missing, and syncs its directory so the
   * file's name is durable before any record in it is acknowledged (on Windows, the first datasync
   * makes it durable, as NTFS logs metadata changes in order). With `truncateTo` (readJournal's
   * validLength), a torn tail is cut off, durably, first.
   */
  static async open(fs: FileSystem, file: string, { truncateTo }: { truncateTo?: number } = {}): Promise<JournalWriter> {
    const handle = await fs.open(file, 'a');
    try {
      let size = await handle.size();
      if (truncateTo !== undefined && size > truncateTo) {
        // An 'a' handle can't truncate on Windows. Appends through it still go to the new end.
        const repair = await fs.open(file, 'r+');
        try {
          await repair.truncate(truncateTo);
          await repair.datasync();
        } finally {
          await closeQuietly(repair);
        }
        size = truncateTo;
      }
      await fs.syncDir(path.dirname(file));
      return new JournalWriter(fs, handle, file, size);
    } catch (error) {
      await closeQuietly(handle);
      throw error;
    }
  }

  /** The error that stopped the writer, if one did */
  get failure(): unknown {
    return this.error;
  }

  /** The size of the newest journal file, counting records not yet written */
  get bytes(): number {
    return this.fileBytes;
  }

  /** The records appended to the newest journal file since it was opened */
  get records(): number {
    return this.fileRecords;
  }

  /**
   * Adds a record. Resolves once it is on disk. Throws a TypeError at once, writing nothing, for a
   * value JSON cannot encode.
   */
  append(record: unknown): Promise<void> {
    const line = encodeRecord(record);
    const refused = this.refusal();
    if (refused)
      return refused;
    const target = this.segments[this.segments.length - 1];
    const done = new Promise<void>((resolve, reject) => target.waiters.push({ resolve, reject }));
    target.chunks.push(line);
    this.fileBytes += line.length;
    this.fileRecords++;
    this.schedule();
    this.last = handled(done);
    return this.last;
  }

  /**
   * Resolves once every record appended so far is on disk; rejects with the failure that stopped
   * the writer. Batches settle in order, so the last append's promise stands for all of them.
   */
  sync(): Promise<void> {
    return this.failed ? handled(Promise.reject(this.error)) : this.last;
  }

  /**
   * Sends every later append to a new journal file. Resolves once the file exists (durably, except
   * on Windows, where its creation reaches the disk with the next datasync, before any record in
   * it is acknowledged). The
   * current file is finished (written, synced and closed) before the new one is created, so a
   * record in the new file on disk means the old one is complete. The new file must not exist:
   * if it does, the writer stops.
   */
  rotate(file: string): Promise<void> {
    const refused = this.refusal();
    if (refused)
      return refused;
    const created = new Promise<void>((resolve, reject) => this.segments.push(segment(file, { resolve, reject })));
    this.fileBytes = 0;
    this.fileRecords = 0;
    this.schedule();
    return handled(created);
  }

  /** Writes what is pending, then closes the file. Rejects with the failure that stopped the writer, if one did. */
  close(): Promise<void> {
    this.closing ??= handled(this.shutdown());
    return this.closing;
  }

  private async shutdown(): Promise<void> {
    await this.loop;
    if (this.failed)
      throw this.error;
    try {
      await this.handle.close();
    } catch (error) {
      this.failed = true;
      this.error = error;
      throw error;
    }
  }

  private refusal(): Promise<void> | undefined {
    if (this.failed)
      return handled(Promise.reject(this.error));
    if (this.closing)
      return handled(Promise.reject(new Error('The journal is closed')));
    return undefined;
  }

  private schedule(): void {
    if (this.running)
      return;
    this.running = true;
    // Start in a microtask, so the records appended in this tick share the first write
    this.loop = Promise.resolve().then(() => this.run());
  }

  private async run(): Promise<void> {
    try {
      while (!this.failed) {
        const [current, next] = this.segments;
        if (current.chunks.length > 0) {
          await this.flush(current);
        } else if (next) {
          await this.advance(next);
        } else {
          break;
        }
      }
    } finally {
      this.running = false;
    }
  }

  /** Writes and syncs what is buffered for the current file */
  private async flush(current: Segment): Promise<void> {
    const { chunks, waiters } = current;
    current.chunks = [];
    current.waiters = [];
    try {
      await this.handle.write(Buffer.concat(chunks));
      await this.handle.datasync();
    } catch (error) {
      await this.fail(error, waiters);
      return;
    }
    waiters.forEach(waiter => waiter.resolve());
  }

  /** Closes the finished file, then creates the next one and makes its name durable */
  private async advance(next: Segment): Promise<void> {
    try {
      await this.handle.close();
      this.segments.shift();
      this.handle = await this.fs.open(next.file, 'wx');
      await this.fs.syncDir(path.dirname(next.file));
    } catch (error) {
      await this.fail(error, []);
      return;
    }
    next.created?.resolve();
    next.created = undefined;
  }

  /**
   * Stops the writer for good, rejecting everything pending. A failed datasync is never retried:
   * the kernel may already have dropped the pages it couldn't write, so a later success would
   * prove nothing.
   */
  private async fail(error: unknown, inFlight: Waiter[]): Promise<void> {
    this.failed = true;
    this.error = error;
    const waiters = [...inFlight];
    for (const pending of this.segments) {
      waiters.push(...pending.waiters);
      if (pending.created)
        waiters.push(pending.created);
      pending.chunks = [];
      pending.waiters = [];
    }
    waiters.forEach(waiter => waiter.reject(error));
    await closeQuietly(this.handle);
  }
}
