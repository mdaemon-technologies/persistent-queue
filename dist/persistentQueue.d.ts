import type { Item, ItemID, ProcessQueueEvents, ProcessQueueOptions } from '@mdaemon/process-queue';
import { FORMAT_VERSION } from './internal/format.js';
export { FORMAT_VERSION };
export type { Item, ItemID };
/** Options for PersistentQueue.open: ProcessQueue's options, plus where the queue lives */
export interface PersistentQueueOptions<T extends Item> extends Omit<ProcessQueueOptions<T>, 'worker' | 'onListenerError'> {
    /** The queue's directory, made if it doesn't exist. One process at a time may open it. */
    directory: string;
    /**
     * Processes an item. It gets a copy of the item, and may run more than once for one item.
     * Without one, items are only taken with take() and takeMany().
     */
    worker?: (item: T) => Promise<void> | void;
    /** Open without starting the worker; call resume() to start */
    paused?: boolean;
    /** Called when an event handler throws, with the event's name; console.error by default */
    onListenerError?: (error: unknown, event: keyof PersistentQueueEvents<T>) => void;
}
/** An item taken with take() or takeMany() */
export interface Lease<T extends Item> {
    /** A copy of the item */
    readonly item: T;
    /**
     * Marks the item done. Resolves to true once that is on disk; false, changing nothing, if the
     * lease is stale: it timed out, the queue was cleared, or it was already acked or released.
     */
    ack(): Promise<boolean>;
    /**
     * Puts the item back in the queue, without counting a failure, and past maxSize if the queue
     * filled meanwhile. Resolves to true once that is on disk; false, changing nothing, if the lease
     * is stale. Rejects, and stops the queue, if the comparator throws.
     */
    release(): Promise<boolean>;
}
/** The events a PersistentQueue emits: ProcessQueue's, plus its own */
export type PersistentQueueEvents<T extends Item> = ProcessQueueEvents<T> & {
    /** Writing to disk failed: the queue stopped taking work, every call rejects, and it closes */
    fatal: (error: unknown) => void;
    /** An automatic compaction failed; the queue goes on, and tries again later */
    compactionError: (error: unknown) => void;
};
/** True if T is a union of more than one type */
type IsUnion<U, All = U> = U extends unknown ? ([All] extends [U] ? false : true) : never;
/**
 * The handler on, once and off take: the event's own signature, or, for a union of event names
 * (a variable), one that takes any of their arguments
 */
export type PersistentQueueListener<T extends Item, E extends keyof PersistentQueueEvents<T>> = IsUnion<E> extends false ? PersistentQueueEvents<T>[E] : (...args: unknown[]) => void;
/**
 * A durable job queue: a ProcessQueue whose every change is written to a journal on disk before
 * the call that made it resolves, and which recovers from that journal after a crash.
 */
export declare class PersistentQueue<T extends Item> {
    private readonly fs;
    private readonly options;
    private readonly queue;
    private readonly journal;
    private generation;
    private readonly limits;
    private readonly lock;
    private readonly thresholds;
    private state;
    private closing?;
    /** The compaction running now; callers share it */
    private compacting?;
    private compactionScheduled;
    private compactionBackoff;
    /** Tries an automatic compaction again, after one failed; none starts meanwhile */
    private compactionRetry?;
    /** The disk failure that stopped the queue, if one did */
    private failure?;
    /**
     * Rejects each pending onIdle() wait, when the queue fails or starts closing. One each, removed
     * as its wait ends: a promise that settles only then would keep a reaction for every call.
     */
    private readonly idleWaits;
    /** Checks for runs past processingTimeout */
    private timer?;
    private recording;
    /**
     * The user's handlers of each event, on() ones and once() ones. Each registration has a token, so
     * a handler removed and added again during an emit counts as a new one, as in ProcessQueue.
     */
    private readonly registry;
    /** Set while close() clears up, so no user handler sees it */
    private silenced;
    /** The current lease of each taken item; one that is gone, or replaced, is stale */
    private readonly leases;
    /** Ids being released: their ack is neither recorded nor reported as done */
    private readonly releasing;
    /** The 'paused' or 'resumed' that the queue's own pause or resume is emitting, which no user handler sees */
    private quietEvent?;
    /** Counts pause() calls, so a release can tell that a listener paused the queue meanwhile */
    private pauses;
    /** Set while a release holds the queue paused, with the pause() count then */
    private hold?;
    /** Counts clear() calls, so a take can tell that a listener cleared what it took */
    private clears;
    /** The clear() count when each item was last taken: a take leases only what no clear has released since */
    private readonly takenAt;
    /** User worker runs, including the time each waits for its take to reach the disk */
    private readonly running;
    /** Expired ids whose delete record was written early, before an 'expired' listener's put of the id; their own is skipped */
    private readonly deletedEarly;
    /** The item queueStored is queueing, and its JSON, for its put record; only during that call */
    private pendingPut?;
    /** The newest journal promise watched for a failure */
    private watched?;
    private constructor();
    /**
     * Opens a queue directory, making it if needed, and recovers the queue it holds. Processing
     * starts unless `paused` is set.
     */
    static open<T extends Item>(options: PersistentQueueOptions<T>): Promise<PersistentQueue<T>>;
    /** Recovers the snapshot the directory holds, and the highest generation in it (-1 for none) */
    private static load;
    /**
     * Records every change from now on, re-queues timed-out items, then starts processing unless
     * opened paused. These listeners come before any user listener.
     */
    private start;
    /**
     * Adds an item, or updates the queued item with its id. Resolves once the change is on disk.
     * @returns False if the id is in process or awaiting a retry, or the queue is full with 'drop-newest'
     * (or with 'drop-oldest', when only items awaiting a retry fill it)
     * @throws {TypeError} If the item can't be stored as JSON with a valid id
     * @throws {Error} If the queue is full with 'reject'
     */
    add(item: T): Promise<boolean>;
    /**
     * Adds items in order; each is checked before any is added. Resolves once all are on disk.
     * Not atomic: if the queue fills with 'reject', the items before it stay added.
     */
    addMany(items: T[]): Promise<boolean[]>;
    /**
     * Removes a queued item, or one awaiting a retry. Resolves once that is on disk.
     * @returns False if no such item is queued
     */
    remove(id: ItemID): Promise<boolean>;
    /**
     * Empties the queue, the in-process items and the retries; the dead letter queue stays.
     * Running workers go on, but their results are ignored. Resolves once that is on disk.
     */
    clear(): Promise<void>;
    /** Empties the dead letter queue. Resolves once that is on disk. */
    clearDeadLetterQueue(): Promise<void>;
    /** Whether an item with the id is queued (not in process, nor awaiting a retry) */
    has(id: ItemID): boolean;
    /** The number of queued items */
    size(): number;
    /**
     * Takes the next item, as the worker would, and resolves once that is on disk. Undefined when
     * nothing is queued, or the queue is paused.
     */
    take(): Promise<Lease<T> | undefined>;
    /**
     * Takes up to `count` items from the front of the queue, as the worker would, and resolves once
     * that is on disk. Empty when nothing is queued, or the queue is paused.
     * @throws {RangeError} If count isn't an integer >= 0
     */
    takeMany(count: number): Promise<Lease<T>[]>;
    /**
     * Resumes the queue a release holds paused, unless a listener paused it since, or the queue
     * failed or is closing, which pause it for good. A take() or takeMany() ends the hold early: no
     * user code runs before the released item is back, so any such call comes after it.
     */
    private endHold;
    /** Whether no clear() has released the item since it was taken */
    private stillTaken;
    private lease;
    /** Copies of the queued items, in processing order */
    getQueue(): T[];
    /** Copies of the items being processed */
    getInProcess(): T[];
    /** Copies of the items that failed for good, oldest first */
    getDeadLetterQueue(): T[];
    pause(): void;
    resume(): void;
    /**
     * Registers a handler for an event: ProcessQueue's (typed as its ProcessQueueEvents), or
     * 'fatal' or 'compactionError'. Registering a handler again changes nothing; on() and once()
     * registrations are separate, as in ProcessQueue.
     */
    on<E extends keyof PersistentQueueEvents<T>>(event: E, handler: PersistentQueueListener<T, E>): void;
    /** As on(), for the next emit only */
    once<E extends keyof PersistentQueueEvents<T>>(event: E, handler: PersistentQueueListener<T, E>): void;
    /** Removes a handler registered with on() or once(), or both */
    off<E extends keyof PersistentQueueEvents<T>>(event: E, handler: PersistentQueueListener<T, E>): void;
    private listen;
    /**
     * Calls an event's handlers as ProcessQueue's own event bus does: the on() handlers, then the
     * once() ones; a handler added during the emit is first called on the next one, and one removed
     * during it isn't called. Each handler's error goes to onListenerError, and the others still run.
     */
    private deliver;
    /**
     * What a release hides from the user's handlers: its item's done, and the moment ProcessQueue
     * sees an empty, idle queue before the item is back. A drop-oldest eviction hides that moment
     * too, before the new item is in.
     */
    private hidden;
    private call;
    /**
     * Pauses or resumes the queue for the wrapper's own purposes: the event it emits first is hidden
     * from the user's handlers. Only that one: resume() goes on to start workers, whose listeners may
     * pause or resume the queue themselves.
     */
    private quietly;
    /** Calls the handlers of one of the queue's own events */
    private emit;
    /**
     * Compacts now: the queue's state becomes a new checkpoint, later changes go to a new journal,
     * and the old journal is deleted. Calls during a compaction share it. A failed checkpoint
     * write rejects but isn't fatal; a failed journal is, as always.
     */
    compact(): Promise<void>;
    private compaction;
    private compactNow;
    /** Starts a compaction soon, outside ProcessQueue's event, if the journal has grown enough */
    private scheduleCompaction;
    /**
     * Compacts, unless the queue stopped. One that fails is tried again on a timer, after a second,
     * then after waits that double, up to a minute; the old journals hold everything meanwhile.
     */
    private autoCompact;
    /**
     * Resolves when nothing is queued, in process or awaiting a retry. Rejects if the queue fails
     * or closes first, since a stopped queue may never become idle.
     */
    onIdle(): Promise<void>;
    private idle;
    /** Rejects every pending onIdle() wait */
    private end;
    /** Nothing queued, in process or awaiting a retry */
    private isIdle;
    /**
     * Stops taking new work, waits for running workers, saves a checkpoint and releases the lock.
     * Every caller shares one promise. Until the workers settle, the queue's methods still work (a
     * worker may add a follow-up item), except resume(), compact() and onIdle(); take() finds nothing.
     */
    close(): Promise<void>;
    private shutdown;
    /**
     * Waits until everything recorded so far is on disk. Rejects if the queue failed meanwhile:
     * a record that couldn't be encoded is a failure the journal itself never sees.
     */
    private durable;
    /**
     * The wrapped worker: the user's runs only once the take is on disk, with a copy of the item, and
     * not at all if a clear() took the item away meanwhile. What it throws that isn't an Error becomes
     * one here, as ProcessQueue would make it with Error(String(value)): String can throw, and
     * ProcessQueue would then leave the item in process for good.
     */
    private work;
    /**
     * Queues a released in-process item again: a timed-out one, or one a lease released. The inner
     * queue has no limit, so it goes in past maxSize if the queue filled while it was out, and its
     * put record stands for the release too. Only a throwing comparator can stop it; ProcessQueue
     * offers no way to dead-letter the item, so that is fatal: nothing records the release, and the
     * item comes back after a restart.
     * @returns The comparator's error, if it threw
     */
    private requeue;
    /**
     * Adds a checked item within maxSize, as overflowStrategy says
     * @throws {Error} If the queue is full with 'reject', or the comparator throws
     */
    private addStored;
    /**
     * Queues a checked item, handing its JSON to the put record that queueing it writes. The record
     * is written in ProcessQueue's 'added', before any user listener can change the item, and the
     * JSON is forgotten when the call ends: a later put of the same object (released, or timed out)
     * encodes it as it is then. A comparator sees the item before 'added', and could change it, so
     * with one the record encodes the item whole.
     */
    private queueStored;
    /** A record's line; the put of the item queueStored is queueing reuses its JSON, once */
    private encode;
    private write;
    /**
     * Stops the queue for good after a disk failure: no user worker starts, every call rejects with
     * the error, 'fatal' is emitted once, and the queue closes.
     */
    private fail;
    /** Deletes the journals before the current generation, and a leftover checkpoint temp file */
    private deleteOldFiles;
    /**
     * Throws unless the queue is open, or close() is still waiting for running workers: they, and
     * other callers meanwhile, may still use it, as a worker adding a follow-up job does.
     * @param whileClosing - False for what would start work or wait for it: resume(), compact(), onIdle()
     */
    private checkOpen;
}
export default PersistentQueue;
