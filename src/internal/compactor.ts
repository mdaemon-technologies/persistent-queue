// Compaction: the queue's state becomes a new checkpoint, later changes go to a new journal, and the
// journals before it are deleted. Each checkpoint and the journal after it share a generation.
import type { Item, Snapshot } from '@mdaemon/process-queue';
import path from 'node:path';
import { encodeCheckpoint, writeCheckpoint, type EncodedCheckpoint } from './checkpoint.js';
import type { FileSystem } from './fileSystem.js';
import type { JournalWriter } from './journal.js';
import { CHECKPOINT_TEMP, journalName, journalPath, listJournals } from './layout.js';
import { handled } from './promises.js';

/** After an automatic compaction fails, the next waits this long, doubling to the maximum */
const BACKOFF_MIN = 1000;
const BACKOFF_MAX = 60_000;

/** What the compactor needs of the queue it compacts */
export interface CompactorHost {
  /** The queue's state now, as ProcessQueue.serialize() gives it */
  snapshot(): Snapshot<Item>;
  /** The disk failure that stopped the queue, if one did */
  failure(): { error: unknown } | undefined;
  /** Stops the queue for good: the journal failed */
  fail(error: unknown): void;
  /** Whether the queue is open, rather than closing or closed */
  isOpen(): boolean;
  /** An automatic compaction failed; it is tried again later */
  onError(error: unknown): void;
}

/** Compact automatically once the journal reaches either */
export interface CompactionThresholds {
  bytes: number;
  records: number;
}

/** 16 MiB, or 100,000 records */
export const DEFAULT_THRESHOLDS: Readonly<CompactionThresholds> = { bytes: 16 * 1024 * 1024, records: 100_000 };

const byteSize = ({ chunks }: EncodedCheckpoint) => chunks.reduce((total, chunk) => total + chunk.length, 0);

export class Compactor {
  /** The compaction running now; callers share it */
  private compacting?: Promise<void>;
  private scheduled = false;
  /** The checkpoint before the newest journal, which the compaction that started it failed to write */
  private unwritten?: EncodedCheckpoint;
  private backoff = 0;
  /** Tries an automatic compaction again, after one failed; none starts meanwhile */
  private retry?: ReturnType<typeof setTimeout>;

  /**
   * @param journal - The journal the queue writes; the compactor rotates it
   * @param generation - The current checkpoint's, and the journal's
   */
  constructor(
    private readonly fs: Pick<FileSystem, 'platform' | 'open' | 'rename' | 'syncDir' | 'unlink' | 'readdir'>,
    private readonly directory: string,
    private readonly journal: Pick<JournalWriter, 'bytes' | 'records' | 'rotate'>,
    private generation: number,
    private readonly thresholds: CompactionThresholds,
    private readonly host: CompactorHost,
  ) {}

  /**
   * Compacts now. Calls during a compaction share it. A failed checkpoint write rejects but isn't
   * fatal; a failed rotation is the journal failing, which fails the host.
   */
  compact(): Promise<void> {
    this.compacting ??= handled(this.compactNow().finally(() => { this.compacting = undefined; }));
    return this.compacting;
  }

  /** Starts a compaction soon, outside the caller's event, if the journal has grown enough */
  schedule(): void {
    if (this.scheduled || this.compacting || this.retry || !this.host.isOpen() || this.host.failure())
      return;
    if (this.journal.bytes < this.thresholds.bytes && this.journal.records < this.thresholds.records)
      return;
    this.scheduled = true;
    setImmediate(() => {
      this.scheduled = false;
      this.autoCompact();
    });
  }

  /** Tries a failed compaction no more */
  stopRetrying(): void {
    clearTimeout(this.retry);
    this.retry = undefined;
  }

  /** Waits for the compaction running, if any, whatever its outcome */
  async idle(): Promise<void> {
    await this.compacting?.catch(() => undefined);
  }

  /** Forgets the checkpoint a compaction failed to write: close() writes one of its own */
  dropUnwritten(): void {
    this.unwritten = undefined;
  }

  /** Writes the checkpoint of the queue as it is, once the journal is closed, then deletes the old files */
  async writeFinal(): Promise<void> {
    const generation = this.generation + 1;
    await writeCheckpoint(this.fs, this.directory, { generation, snapshot: this.host.snapshot() });
    this.generation = generation;
    await this.deleteOldFiles();
  }

  /** Deletes the journals before the current generation, and a leftover checkpoint temp file */
  async deleteOldFiles(): Promise<void> {
    // Best effort: what's left is deleted next time
    const old = (await listJournals(this.fs, this.directory).catch(() => [])).filter(generation => generation < this.generation);
    for (const file of [...old.map(journalName), CHECKPOINT_TEMP]) {
      await this.fs.unlink(path.join(this.directory, file)).catch(() => undefined);
    }
  }

  private async compactNow(): Promise<void> {
    // A checkpoint that failed to be written is written first, as it was. With the journal it
    // started, which holds every change since, it is the queue as it is, so no journal is started
    // for each try, however the queue changes, for as long as the disk stays full. Unless the
    // queue shrank: a disk short of room may fit it as it is now, in a journal of its own.
    let fresh: EncodedCheckpoint | undefined;
    if (this.unwritten) {
      if (this.journal.records > 0) {
        fresh = encodeCheckpoint({ generation: this.generation + 1, snapshot: this.host.snapshot() });
        if (byteSize(fresh) >= byteSize(this.unwritten))
          fresh = undefined;
      }
      if (!fresh) {
        await this.writeUnwritten(this.unwritten);
        if (this.journal.records === 0)
          return;
      }
    }
    // Together and synchronously, so no record falls between the snapshot and the new journal (a
    // fresh one was encoded with no await since). The snapshot is encoded now, as it is, rather
    // than copied: a copy overflows the stack for deep items.
    const generation = this.generation + 1;
    const checkpoint = fresh ?? encodeCheckpoint({ generation, snapshot: this.host.snapshot() });
    const rotated = this.journal.rotate(journalPath(this.directory, generation));
    this.generation = generation;
    try {
      await rotated;
    } catch (error) {
      this.host.fail(error);
      throw error;
    }
    this.unwritten = checkpoint;
    await this.writeUnwritten(checkpoint);
  }

  /** Writes the checkpoint for the current journal, then deletes the old files */
  private async writeUnwritten(checkpoint: EncodedCheckpoint): Promise<void> {
    // Until this is on disk, the previous checkpoint and journals still hold everything. Once the
    // journal fails, nothing more is written: the old files stay as they are.
    await writeCheckpoint(this.fs, this.directory, checkpoint, { abort: () => this.host.failure() });
    const failure = this.host.failure();
    if (failure)
      throw failure.error;
    this.unwritten = undefined;
    await this.deleteOldFiles();
    // A compaction that failed needs no retry now
    this.backoff = 0;
    this.stopRetrying();
  }

  /**
   * Compacts, unless the queue stopped. One that fails is tried again on a timer, after a second,
   * then after waits that double, up to a minute; the old journals hold everything meanwhile.
   */
  private autoCompact(): void {
    if (!this.host.isOpen() || this.host.failure())
      return;
    this.compact().catch(error => {
      // A failed rotation is the journal failing, which is fatal and reported as such
      if (this.host.failure())
        return;
      // Not while closing: close() is writing a checkpoint itself
      if (this.host.isOpen()) {
        this.backoff = Math.min(BACKOFF_MAX, Math.max(BACKOFF_MIN, this.backoff * 2));
        this.retry = setTimeout(() => {
          this.retry = undefined;
          this.autoCompact();
        }, this.backoff);
        // The timer alone shouldn't keep the process alive
        this.retry.unref?.();
      }
      this.host.onError(error);
    });
  }
}
