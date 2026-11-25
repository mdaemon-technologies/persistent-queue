// The journal: the write-ahead log of changes since the last checkpoint, one record line per change.
import path from 'node:path';
import { encodeRecord } from './codec.js';
import { closeQuietly, type FileHandle, type FileReader, type FileSystem } from './fileSystem.js';
import { MAX_BATCH_BYTES, MAX_LINE_BYTES } from './format.js';
import { LineReader, decodeRecords, type Decoded } from './lineReader.js';
import { handled } from './promises.js';

/**
 * Reads a journal's records, a chunk at a time. A torn write at the end is left out, and
 * `validLength` stops before it (so it is below `size`, the file's length): damage in the last
 * line, or starting within MAX_BATCH_BYTES of the end, and everything after it. Damage anywhere
 * else, a line longer than MAX_LINE_BYTES included, throws CorruptionError, and so does a journal
 * that isn't a regular file.
 */
export async function readJournal(fs: FileReader, file: string): Promise<Decoded> {
  const reader = await LineReader.open(fs, file);
  try {
    return await decodeRecords(reader, file, MAX_LINE_BYTES, MAX_BATCH_BYTES);
  } finally {
    await closeQuietly(reader);
  }
}

/** A promise, already handled, and the means to settle it */
interface Deferred {
  promise: Promise<void>;
  resolve(): void;
  reject(error: unknown): void;
}

function deferred(): Deferred {
  let settle!: Pick<Deferred, 'resolve' | 'reject'>;
  const promise = handled(new Promise<void>((resolve, reject) => { settle = { resolve, reject }; }));
  return { promise, ...settle };
}

/** Record lines that will share one write and one datasync, and the promise each of their appends returned */
interface Batch {
  chunks: Uint8Array[];
  /** At most MAX_BATCH_BYTES, unless one line is longer */
  bytes: number;
  done: Deferred;
}

/** What the writer does with the file system: create journal files, and make their names durable */
type JournalFiles = Pick<FileSystem, 'open' | 'syncDir'>;

/** Records waiting to be written to one journal file */
interface Segment {
  file: string;
  /** Oldest first; an append joins the newest, or starts one when the newest is full */
  batches: Batch[];
  /** Settles when the file is created; absent for the file open() opened */
  created?: Deferred;
}

/**
 * Appends records to a journal with group commit: the records appended while a flush is running,
 * or in the same tick, share one write and one datasync, up to MAX_BATCH_BYTES of them. Any
 * failure stops the writer for good.
 */
export class JournalWriter {
  /** The file being written first; later ones are rotations waiting their turn */
  private segments: Segment[];
  private running = false;
  private loop: Promise<void> = Promise.resolve();
  private closing?: Promise<void>;
  private failed = false;
  private error: unknown;
  private fileBytes = 0;
  private fileRecords = 0;
  /** The newest append's promise */
  private last: Promise<void> = Promise.resolve();

  private constructor(private readonly fs: JournalFiles, private handle: FileHandle, file: string) {
    this.segments = [{ file, batches: [] }];
  }

  /**
   * Creates a journal, and syncs its directory so the file's name is durable before any record
   * in it is acknowledged (on Windows, the first datasync makes it durable, as NTFS logs metadata
   * changes in order). A journal is always new: if anything exists at `file`, a link included,
   * this fails with EEXIST and leaves it alone.
   */
  static async open(fs: JournalFiles, file: string): Promise<JournalWriter> {
    const handle = await fs.open(file, 'wx');
    try {
      await fs.syncDir(path.dirname(file));
      return new JournalWriter(fs, handle, file);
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
    return this.appendLine(encodeRecord(record));
  }

  /**
   * Adds a record line, as encodeRecord or encodeJson made it. Resolves once it is on disk. The
   * lines appended until the next flush starts share it, and so share one promise, as long as
   * they fit in MAX_BATCH_BYTES; the next line starts another batch.
   */
  appendLine(line: Uint8Array): Promise<void> {
    const refused = this.refusal();
    if (refused)
      return refused;
    const { batches } = this.segments[this.segments.length - 1];
    let batch = batches.at(-1);
    if (!batch || batch.bytes + line.length > MAX_BATCH_BYTES) {
      batch = { chunks: [], bytes: 0, done: deferred() };
      batches.push(batch);
    }
    batch.chunks.push(line);
    batch.bytes += line.length;
    this.fileBytes += line.length;
    this.fileRecords++;
    this.schedule();
    this.last = batch.done.promise;
    return this.last;
  }

  /**
   * Resolves once every record appended so far is on disk; rejects with the failure that stopped
   * the writer. Batches settle in order, so the last batch's promise stands for all of them.
   */
  sync(): Promise<void> {
    return this.failed ? this.rejection() : this.last;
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
    const created = deferred();
    this.segments.push({ file, batches: [], created });
    this.fileBytes = 0;
    this.fileRecords = 0;
    this.schedule();
    return created.promise;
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

  /** A promise, already handled, rejected with `error`: by default, the failure that stopped the writer */
  private rejection(error: unknown = this.error): Promise<void> {
    return handled(Promise.reject(error));
  }

  private refusal(): Promise<void> | undefined {
    if (this.failed)
      return this.rejection();
    if (this.closing)
      return this.rejection(new Error('The journal is closed'));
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
        const batch = current.batches.shift();
        if (batch) {
          await this.flush(batch);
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

  /** Writes and syncs the current file's oldest batch, which run() took off its list; later appends start the next one */
  private async flush(batch: Batch): Promise<void> {
    try {
      await this.handle.write(Buffer.concat(batch.chunks));
      await this.handle.datasync();
    } catch (error) {
      await this.fail(error, batch.done);
      return;
    }
    batch.done.resolve();
  }

  /** Closes the finished file, then creates the next one and makes its name durable */
  private async advance(next: Segment): Promise<void> {
    try {
      await this.handle.close();
      this.segments.shift();
      this.handle = await this.fs.open(next.file, 'wx');
      await this.fs.syncDir(path.dirname(next.file));
    } catch (error) {
      await this.fail(error);
      return;
    }
    next.created?.resolve();
    next.created = undefined;
  }

  /**
   * Stops the writer for good, rejecting everything pending: the batch being written, if any, then
   * each file's waiting batches and creation, in order. A failed datasync is never retried: the
   * kernel may already have dropped the pages it couldn't write, so a later success would prove
   * nothing.
   */
  private async fail(error: unknown, inFlight?: Deferred): Promise<void> {
    this.failed = true;
    this.error = error;
    inFlight?.reject(error);
    for (const pending of this.segments) {
      for (const batch of pending.batches)
        batch.done.reject(error);
      pending.batches = [];
      pending.created?.reject(error);
    }
    await closeQuietly(this.handle);
  }
}
