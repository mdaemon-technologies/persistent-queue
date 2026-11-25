import type { Item, Snapshot } from '@mdaemon/process-queue';
import type { FileSystem } from './fileSystem.js';
import type { JournalWriter } from './journal.js';
/** What the compactor needs of the queue it compacts */
export interface CompactorHost {
    /** The queue's state now, as ProcessQueue.serialize() gives it */
    snapshot(): Snapshot<Item>;
    /** The disk failure that stopped the queue, if one did */
    failure(): {
        error: unknown;
    } | undefined;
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
export declare const DEFAULT_THRESHOLDS: Readonly<CompactionThresholds>;
export declare class Compactor {
    private readonly fs;
    private readonly directory;
    private readonly journal;
    private generation;
    private readonly thresholds;
    private readonly host;
    /** The compaction running now; callers share it */
    private compacting?;
    private scheduled;
    /** The checkpoint before the newest journal, which the compaction that started it failed to write */
    private unwritten?;
    private backoff;
    /** Tries an automatic compaction again, after one failed; none starts meanwhile */
    private retry?;
    /**
     * @param journal - The journal the queue writes; the compactor rotates it
     * @param generation - The current checkpoint's, and the journal's
     */
    constructor(fs: Pick<FileSystem, 'platform' | 'open' | 'rename' | 'syncDir' | 'unlink' | 'readdir'>, directory: string, journal: Pick<JournalWriter, 'bytes' | 'records' | 'rotate'>, generation: number, thresholds: CompactionThresholds, host: CompactorHost);
    /**
     * Compacts now. Calls during a compaction share it. A failed checkpoint write rejects but isn't
     * fatal; a failed rotation is the journal failing, which fails the host.
     */
    compact(): Promise<void>;
    /** Starts a compaction soon, outside the caller's event, if the journal has grown enough */
    schedule(): void;
    /** Tries a failed compaction no more */
    stopRetrying(): void;
    /** Waits for the compaction running, if any, whatever its outcome */
    idle(): Promise<void>;
    /** Forgets the checkpoint a compaction failed to write: close() writes one of its own */
    dropUnwritten(): void;
    /** Writes the checkpoint of the queue as it is, once the journal is closed, then deletes the old files */
    writeFinal(): Promise<void>;
    /** Deletes the journals before the current generation, and a leftover checkpoint temp file */
    deleteOldFiles(): Promise<void>;
    private compactNow;
    /** Writes the checkpoint for the current journal, then deletes the old files */
    private writeUnwritten;
    /**
     * Compacts, unless the queue stopped. One that fails is tried again on a timer, after a second,
     * then after waits that double, up to a minute; the old journals hold everything meanwhile.
     */
    private autoCompact;
}
