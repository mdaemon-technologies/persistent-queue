import ProcessQueue from '@mdaemon/process-queue';
import type { EventHandler, Item, ItemID, ProcessQueueEvent, ProcessQueueEvents, ProcessQueueOptions } from '@mdaemon/process-queue';
import { writeCheckpoint } from './internal/checkpoint.js';
import { encodeJson, encodeRecord, safeString } from './internal/codec.js';
import { Compactor, DEFAULT_THRESHOLDS, type CompactionThresholds } from './internal/compactor.js';
import { nodeFileSystem, type FileSystem } from './internal/fileSystem.js';
import { FORMAT_VERSION } from './internal/format.js';
import { EventRegistry, type AnyHandler } from './internal/events.js';
import { JournalWriter } from './internal/journal.js';
import { CHECKPOINT, checkDirectory, checkLinks, checkNotForeign, ensureDirectory, journalPath } from './internal/layout.js';
import { QueueLimits } from './internal/limits.js';
import { loadQueue, restoring } from './internal/loader.js';
import { acquireLock, type Lock, type LockOptions } from './internal/lock.js';
import { resolveOptions, toStored, type Resolved, type Stored } from './internal/options.js';
import { asList, putJson, recordEvents, type JournalRecord } from './internal/records.js';
import { handled } from './internal/promises.js';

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
  /**
   * Exceptions to the checks `open` makes on Linux and macOS of who could change the queue's
   * directory or its path (EINSECURE), for containers and volumes whose owners and modes they
   * refuse. Each lets more users change the queue: give only those your setup needs.
   */
  trust?: DirectoryTrust;
}

/** The exceptions to `open`'s directory checks that `trust` gives */
export interface DirectoryTrust {
  /**
   * Users whose directories, files and links count as root's do: the queue's directory and those
   * along its path may be theirs. For a tree another user owns (a volume mounted into a container
   * that runs as root, a deploy user's), or 65534, as a user namespace (Flatpak, rootless Podman,
   * LXC) shows the owners it doesn't map.
   */
  owners?: readonly number[];
  /**
   * Groups whose members may write the queue's directory, and link in those along its path the
   * group can write. For a Kubernetes fsGroup: with its default policy, each mount makes the
   * volume's directories writable by the group (mode 2770).
   */
  groups?: readonly number[];
  /**
   * Accepts directories other users can write, as the queue's directory and along its path. For a
   * Kubernetes emptyDir, which every user can write (mode 0777, with no sticky bit), in a container
   * whose users you trust. Directories other users own are still refused, unless in `owners`.
   */
  everyone?: boolean;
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
  /**
   * Emitted once, just after open resolves, if the newest journal ended in a torn write, which open
   * left out: a crash cut the last write short. Attach the handler as soon as open resolves.
   */
  tornWrite: (torn: TornWrite) => void;
};

/** The torn end of a journal that open left out */
export interface TornWrite {
  /** The journal's path */
  file: string;
  /** Where in it the torn end began */
  offset: number;
  /** How many bytes were left out */
  bytes: number;
}

/** True if T is a union of more than one type */
type IsUnion<U, All = U> = U extends unknown ? ([All] extends [U] ? false : true) : never;

/**
 * The handler on, once and off take: the event's own signature, or, for a union of event names
 * (a variable), one that takes any of their arguments
 */
export type PersistentQueueListener<T extends Item, E extends keyof PersistentQueueEvents<T>> =
  IsUnion<E> extends false ? PersistentQueueEvents<T>[E] : (...args: unknown[]) => void;

/** The events PersistentQueue emits itself, rather than ProcessQueue */
type OwnEvent = 'fatal' | 'compactionError' | 'tornWrite';
const OWN_EVENTS: readonly string[] = ['fatal', 'compactionError', 'tornWrite'] satisfies OwnEvent[];

/**
 * What tests can replace. Not part of the API.
 * @internal
 */
export interface Internals {
  fs?: FileSystem;
  lock?: LockOptions;
  /** Compact once the journal reaches this many bytes (default 16 MiB) */
  compactBytes?: number;
  /** Compact once the journal holds this many records (default 100,000) */
  compactRecords?: number;
}

const CLOSED = 'The queue is closed';

/**
 * A durable job queue: a ProcessQueue whose every change is written to a journal on disk before
 * the call that made it resolves, and which recovers from that journal after a crash.
 */
export class PersistentQueue<T extends Item> {
  private state: 'open' | 'closing' | 'closed' = 'open';
  private closing?: Promise<void>;
  /** Compacts, and owns the generations of the checkpoint and journal files */
  private readonly compactor: Compactor;
  /** The disk failure that stopped the queue, if one did */
  private failure?: { error: unknown };
  /**
   * Rejects each pending onIdle() wait, when the queue fails or starts closing. One each, removed
   * as its wait ends: a promise that settles only then would keep a reaction for every call.
   */
  private readonly idleWaits = new Set<(error: unknown) => void>();
  /** Checks for runs past processingTimeout */
  private timer?: ReturnType<typeof setInterval>;
  private recording = true;
  /** The user's handlers of each event */
  private readonly events: EventRegistry;
  /** Set while close() clears up, so no user handler sees it */
  private silenced = false;
  /** The current lease of each taken item; one that is gone, or replaced, is stale */
  private readonly leases = new Map<ItemID, object>();
  /** Ids being released: their ack is neither recorded nor reported as done */
  private readonly releasing = new Set<ItemID>();
  /** The 'paused' or 'resumed' that the queue's own pause or resume is emitting, which no user handler sees */
  private quietEvent?: 'paused' | 'resumed';
  /** Counts pause() calls, so a release can tell that a listener paused the queue meanwhile */
  private pauses = 0;
  /** The 'empty' and 'drain' hidden while an eviction ran, emitted after it if still so */
  private readonly hiddenWhileEvicting = new Set<'empty' | 'drain'>();
  /** Set while a release holds the queue paused, with the pause() count then */
  private hold?: { pauses: number };
  /** Counts clear() calls, so a take can tell that a listener cleared what it took */
  private clears = 0;
  /** The clear() count when each item was last taken: a take leases only what no clear has released since */
  private readonly takenAt = new WeakMap<T, number>();
  /** The current worker run of each item, until it times out: a run that timed out before it started doesn't start */
  private readonly currentRuns = new Map<ItemID, object>();
  /** User worker runs, including the time each waits for its take to reach the disk */
  private readonly running = new Set<Promise<void>>();
  /** Expired ids whose delete record was written early, before an 'expired' listener's put of the id; their own is skipped */
  private readonly deletedEarly = new Set<ItemID>();
  /** The item queueStored is queueing, and its JSON, for its put record; only during that call */
  private pendingPut?: Stored<T>;
  /** The newest journal promise watched for a failure */
  private watched?: Promise<void>;

  private constructor(
    fs: FileSystem,
    private readonly options: Resolved<T>,
    private readonly queue: ProcessQueue<T>,
    private readonly journal: JournalWriter,
    generation: number,
    private readonly limits: QueueLimits<T>,
    private readonly lock: Lock,
    thresholds: CompactionThresholds,
  ) {
    this.events = new EventRegistry(options.queueOptions.onListenerError as ((error: unknown, event: string) => void) | undefined);
    this.compactor = new Compactor(fs, options.directory, journal, generation, thresholds, {
      snapshot: () => this.queue.serialize(),
      failure: () => this.failure,
      fail: error => this.fail(error),
      isOpen: () => this.state === 'open',
      onError: error => this.emit('compactionError', error),
    });
  }

  /**
   * Opens a queue directory, making it if needed, and recovers the queue it holds. Processing
   * starts unless `paused` is set.
   */
  static open<T extends Item>(options: PersistentQueueOptions<T>): Promise<PersistentQueue<T>> {
    return PersistentQueue._open(options);
  }

  /**
   * open(), with parts that tests replace.
   * @internal
   */
  static async _open<T extends Item>(options: PersistentQueueOptions<T>, internals: Internals = {}): Promise<PersistentQueue<T>> {
    const given = resolveOptions(options);
    const fs = internals.fs ?? nodeFileSystem;
    // The path is checked before anything is made through a link already planted in it, and again
    // once the directory exists: a link planted in the time between can only have had empty
    // directories made through it, and is refused before the path is resolved to where it points.
    const { trust } = given;
    await checkLinks(fs, given.directory, { trust });
    await ensureDirectory(fs, given.directory);
    await checkLinks(fs, given.directory, { mustExist: true, trust });
    // Resolved once, then checked and used: a link repointed later can't move the queue. Where a link
    // of this user's leads is checked too.
    const directory = await fs.realpath(given.directory);
    await checkLinks(fs, directory, { mustExist: true, trust });
    const resolved = { ...given, directory };
    await checkDirectory(fs, directory, trust);
    // Before the lock too: taking a foreign directory's `lock` over would delete it
    const names = await fs.readdir(directory);
    checkNotForeign(directory, names, names.includes(CHECKPOINT));
    const lock = await acquireLock(fs, directory, internals.lock);
    let queue: ProcessQueue<T> | undefined;
    let journal: JournalWriter | undefined;
    try {
      const { snapshot, generation: last, torn } = await loadQueue<T>(fs, directory, resolved.queueOptions);
      // The queue needs its worker before the PersistentQueue that runs it exists; nothing runs until then
      const owner: { queue?: PersistentQueue<T> } = {};
      const worker = resolved.worker && ((item: T) => owner.queue!.work(item));
      queue = restoring(directory, () => ProcessQueue.deserialize<T>(snapshot, { ...resolved.queueOptions, maxSize: Infinity, worker }));
      // Restored retries have live timers; paused, one that fires starts no unrecorded work
      queue.pause();
      // An item being admitted, evicted before it was queued, was never recorded: only its 'removed' is emitted
      const onEvictIncoming = (item: T) => owner.queue!.deliver('removed', [item]);
      const limits = new QueueLimits(queue, { ...resolved, comparator: resolved.queueOptions.comparator, onEvictIncoming });
      limits.restore(snapshot);

      // A fresh generation: the recovered state becomes its checkpoint, and a new journal follows it
      const generation = last + 1;
      // Encoded before the first await, as the snapshot is now
      await writeCheckpoint(fs, directory, { generation, snapshot: queue.serialize() });
      journal = await JournalWriter.open(fs, journalPath(directory, generation));
      const thresholds = { bytes: internals.compactBytes ?? DEFAULT_THRESHOLDS.bytes, records: internals.compactRecords ?? DEFAULT_THRESHOLDS.records };
      const self = new PersistentQueue(fs, resolved, queue, journal, generation, limits, lock, thresholds);
      owner.queue = self;
      await self.compactor.deleteOldFiles();
      self.start();
      // After open resolves, so a handler attached then hears it
      if (torn)
        setImmediate(() => self.emit('tornWrite', torn));
      return self;
    } catch (error) {
      queue?.clear();
      await journal?.close().catch(() => undefined);
      await lock.release().catch(() => undefined);
      throw error;
    }
  }

  /**
   * Records every change from now on, re-queues timed-out items, then starts processing unless
   * opened paused. These listeners come before any user listener.
   */
  private start(): void {
    recordEvents(this.queue, (record, expired) => this.write(record, expired));
    // When each item is taken, before any user listener can clear it. Not when take() starts:
    // ProcessQueue expires items first, and a clear by an 'expired' listener comes before the take.
    this.queue.on('processing', taken => {
      for (const item of asList(taken))
        this.takenAt.set(item, this.clears);
    });
    // A lease is stale once its item finished, timed out, or was cleared
    this.queue.on('done', item => {
      if (item)
        this.leases.delete(item.id);
      else
        this.leases.clear();
    });
    // ProcessQueue only releases a timed-out item; it goes back in the queue
    this.queue.on('timeout', item => {
      this.leases.delete(item.id);
      this.currentRuns.delete(item.id);
      this.requeue(item);
    });
    const timeout = this.options.queueOptions.processingTimeout ?? 0;
    if (timeout > 0) {
      const interval = Math.min(1000, Math.max(10, timeout / 2));
      this.timer = setInterval(() => this.queue.checkProcessingTimeouts(), interval);
      // The timer alone shouldn't keep the process alive
      this.timer.unref?.();
    }
    if (!this.options.paused)
      this.queue.resume();
  }

  /**
   * Adds an item, or updates the queued item with its id. Resolves once the change is on disk.
   * @returns False if the id is in process or awaiting a retry, or the queue is full with 'drop-newest'
   * (or with 'drop-oldest', when only items awaiting a retry fill it)
   * @throws {TypeError} If the item can't be stored as JSON with a valid id
   * @throws {Error} If the queue is full with 'reject'
   */
  async add(item: T): Promise<boolean> {
    this.checkOpen();
    const added = this.addStored(toStored(item));
    await this.durable();
    return added;
  }

  /**
   * Adds items in order; each is checked before any is added. Resolves once all are on disk.
   * Not atomic: if the queue fills with 'reject', the items before it stay added.
   */
  async addMany(items: T[]): Promise<boolean[]> {
    this.checkOpen();
    if (!Array.isArray(items))
      throw new TypeError('PersistentQueue: addMany takes an array');
    const stored = items.map(toStored);
    const results: boolean[] = [];
    try {
      for (const item of stored)
        results.push(this.addStored(item));
    } finally {
      await this.durable();
    }
    return results;
  }

  /**
   * Removes a queued item, or one awaiting a retry. Resolves once that is on disk.
   * @returns False if no such item is queued
   */
  async remove(id: ItemID): Promise<boolean> {
    this.checkOpen();
    const removed = this.queue.removeFromQueue(id);
    await this.durable();
    return removed;
  }

  /**
   * Empties the queue, the in-process items and the retries; the dead letter queue stays.
   * Running workers go on, but their results are ignored. Resolves once that is on disk.
   */
  async clear(): Promise<void> {
    this.checkOpen();
    // ProcessQueue emits nothing for it, and must not act before it is recorded
    this.write({ op: 'clear' });
    this.leases.clear();
    this.clears++;
    this.queue.clear();
    await this.durable();
  }

  /** Empties the dead letter queue. Resolves once that is on disk. */
  async clearDeadLetterQueue(): Promise<void> {
    this.checkOpen();
    this.write({ op: 'clearDead' });
    this.queue.clearDeadLetterQueue();
    await this.durable();
  }

  /** Whether an item with the id is queued (not in process, nor awaiting a retry) */
  has(id: ItemID): boolean {
    this.checkOpen();
    return this.queue.has(id);
  }

  /** The number of queued items */
  size(): number {
    this.checkOpen();
    return this.queue.length();
  }

  /**
   * Takes the next item, as the worker would, and resolves once that is on disk. Undefined when
   * nothing is queued, or the queue is paused.
   */
  async take(): Promise<Lease<T> | undefined> {
    this.checkOpen();
    this.endHold();
    const item = this.queue.getNextItem();
    if (!item)
      return undefined;
    // A listener that cleared the queue during the take released the item: there is nothing to lease
    const lease = this.stillTaken(item) ? this.lease(item) : undefined;
    await this.durable();
    return lease;
  }

  /**
   * Takes up to `count` items from the front of the queue, as the worker would, and resolves once
   * that is on disk. Empty when nothing is queued, or the queue is paused.
   * @throws {RangeError} If count isn't an integer >= 0
   */
  async takeMany(count: number): Promise<Lease<T>[]> {
    this.checkOpen();
    if (!Number.isInteger(count) || count < 0)
      throw new RangeError('PersistentQueue: takeMany needs an integer count >= 0');
    if (count === 0)
      return [];
    this.endHold();
    const taken = this.queue.processBatch(count);
    // A listener that cleared the queue during the take released the items: there is nothing to lease
    const leases = taken.filter(item => this.stillTaken(item)).map(item => this.lease(item));
    await this.durable();
    return leases;
  }

  /**
   * Resumes the queue a release holds paused, unless a listener paused it since, or the queue
   * failed or is closing, which pause it for good. A take() or takeMany() ends the hold early: no
   * user code runs before the released item is back, so any such call comes after it.
   */
  private endHold(): void {
    const { hold } = this;
    this.hold = undefined;
    if (hold && this.pauses === hold.pauses && this.queue.isPaused() && this.state === 'open' && !this.failure)
      this.quietly('resumed', () => this.queue.resume());
  }

  /** Whether no clear() has released the item since it was taken */
  private stillTaken(item: T): boolean {
    return this.takenAt.get(item) === this.clears;
  }

  private lease(item: T): Lease<T> {
    const { id } = item;
    const token = {};
    this.leases.set(id, token);
    return {
      item: structuredClone(item),
      ack: async () => {
        if (!this.endLease(id, token))
          return false;
        this.queue.doneProcessing(id);
        await this.durable();
        return true;
      },
      release: async () => {
        if (!this.endLease(id, token))
          return false;
        // ProcessQueue has no way to put an in-process item back, so it is released, then queued.
        // The release's ack isn't recorded: the put for an in-process id stands for both, in one
        // record a torn write can't split. Paused meanwhile, the queue starts no worker when the
        // item is released, so no listener runs before the item is back: one that compacted would
        // save the queue without it, and one that cleared or added it would be undone.
        const holding = !this.queue.isPaused();
        if (holding) {
          this.quietly('paused', () => this.queue.pause());
          this.hold = { pauses: this.pauses };
        }
        let error: unknown;
        try {
          this.releasing.add(id);
          try {
            this.queue.doneProcessing(id);
          } finally {
            this.releasing.delete(id);
          }
          error = this.requeue(item);
        } finally {
          if (holding)
            this.endHold();
        }
        if (error !== undefined)
          throw error;
        await this.durable();
        return true;
      },
    };
  }

  /**
   * Ends a lease, if it is the item's current one
   * @returns False if it is stale
   * @throws Unless the queue is open, or closing with workers still running
   */
  private endLease(id: ItemID, token: object): boolean {
    this.checkOpen();
    if (this.leases.get(id) !== token)
      return false;
    this.leases.delete(id);
    return true;
  }

  /** Copies of the queued items, in processing order */
  getQueue(): T[] {
    this.checkOpen();
    return structuredClone(this.queue.getQueue());
  }

  /** Copies of the items being processed */
  getInProcess(): T[] {
    this.checkOpen();
    return structuredClone(this.queue.getInProcess());
  }

  /** Copies of the items that failed for good, oldest first */
  getDeadLetterQueue(): T[] {
    this.checkOpen();
    return structuredClone(this.queue.getDeadLetterQueue());
  }

  pause(): void {
    this.checkOpen();
    this.pauses++;
    this.queue.pause();
  }

  resume(): void {
    this.checkOpen(false);
    this.queue.resume();
  }

  /**
   * Registers a handler for an event: ProcessQueue's (typed as its ProcessQueueEvents), or
   * 'fatal', 'compactionError' or 'tornWrite'. Registering a handler again changes nothing; on() and once()
   * registrations are separate, as in ProcessQueue.
   */
  on<E extends keyof PersistentQueueEvents<T>>(event: E, handler: PersistentQueueListener<T, E>): void {
    this.listen('on', event, handler as AnyHandler);
  }

  /** As on(), for the next emit only */
  once<E extends keyof PersistentQueueEvents<T>>(event: E, handler: PersistentQueueListener<T, E>): void {
    this.listen('once', event, handler as AnyHandler);
  }

  /** Removes a handler registered with on() or once(), or both */
  off<E extends keyof PersistentQueueEvents<T>>(event: E, handler: PersistentQueueListener<T, E>): void {
    this.events.remove(event, handler as AnyHandler);
  }

  private listen(mode: 'on' | 'once', event: string, handler: AnyHandler): void {
    // One listener per ProcessQueue event, after the queue's own, delivers it to the user's handlers
    if (this.events.add(mode, event, handler) && !OWN_EVENTS.includes(event))
      this.queue.on(event as ProcessQueueEvent, ((...args: unknown[]) => this.deliver(event, args)) as EventHandler<T>);
  }

  /** Calls an event's handlers, unless it is one the user's handlers don't see */
  private deliver(event: string, args: unknown[]): void {
    if (!this.events.has(event) || this.silenced || this.hidden(event, args))
      return;
    // After a disk failure nothing is saved, and a worker it stopped would be reported as failed:
    // only the queue's own events are emitted
    if (this.failure && !OWN_EVENTS.includes(event))
      return;
    this.events.emit(event, args);
  }

  /**
   * What a release hides from the user's handlers: its item's done, and the moment ProcessQueue
   * sees an empty, idle queue before the item is back. A drop-oldest eviction hides that moment
   * too, before the new item is in.
   */
  private hidden(event: string, args: unknown[]): boolean {
    if (event === this.quietEvent) {
      this.quietEvent = undefined;
      return true;
    }
    if (event === 'done')
      return this.releasing.size > 0 && args[0] !== undefined && this.releasing.has((args[0] as T).id);
    if (event !== 'empty' && event !== 'drain')
      return false;
    if (this.releasing.size > 0)
      return true;
    if (!this.limits.evicting) {
      // Emitted for real: the copy hidden while an eviction ran isn't emitted again
      this.hiddenWhileEvicting.delete(event);
      return false;
    }
    this.hiddenWhileEvicting.add(event);
    return true;
  }

  /**
   * Pauses or resumes the queue for the wrapper's own purposes: the event it emits first is hidden
   * from the user's handlers. Only that one: resume() goes on to start workers, whose listeners may
   * pause or resume the queue themselves.
   */
  private quietly(event: 'paused' | 'resumed', change: () => void): void {
    // Only if a user handler would see it: else the flag would outlast the emit, and could hide a
    // listener's own pause or resume, by a handler it registered meanwhile
    this.quietEvent = this.events.has(event) ? event : undefined;
    try {
      change();
    } finally {
      this.quietEvent = undefined;
    }
  }

  /** Calls the handlers of one of the queue's own events */
  private emit(event: OwnEvent, value: unknown): void {
    this.deliver(event, [value]);
  }

  /**
   * Compacts now: the queue's state becomes a new checkpoint, later changes go to a new journal,
   * and the old journal is deleted. Calls during a compaction share it. A failed checkpoint
   * write rejects but isn't fatal; a failed journal is, as always.
   */
  compact(): Promise<void> {
    return this.unlessClosed(() => this.compactor.compact());
  }

  /**
   * Resolves when nothing is queued, in process or awaiting a retry. Rejects if the queue fails
   * or closes first, since a stopped queue may never become idle.
   */
  onIdle(): Promise<void> {
    return this.unlessClosed(() => this.idle());
  }

  /** Runs what would start work or wait for it, or rejects as checkOpen(false) throws */
  private unlessClosed(run: () => Promise<void>): Promise<void> {
    try {
      this.checkOpen(false);
    } catch (error) {
      return handled(Promise.reject(error));
    }
    return run();
  }

  private idle(): Promise<void> {
    return new Promise<void>((resolve, reject) => {
      const stop = (error: unknown) => {
        this.idleWaits.delete(stop);
        reject(error);
      };
      this.idleWaits.add(stop);
      const wait = () => {
        void this.queue.onIdle().then(() => {
          // Ended meanwhile, by a failure or close()
          if (!this.idleWaits.has(stop))
            return;
          // ProcessQueue can look idle for a moment inside release(), before the item is back
          if (!this.isIdle())
            return wait();
          this.idleWaits.delete(stop);
          resolve();
        });
      };
      wait();
    });
  }

  /** Rejects every pending onIdle() wait */
  private end(error: unknown): void {
    for (const stop of [...this.idleWaits])
      stop(error);
  }

  /** Nothing queued, in process or awaiting a retry */
  private isIdle(): boolean {
    return this.queue.length() === 0 && this.queue.processSize() === 0 &&
      !this.queue.serialize().itemState.some(state => state.retryAt !== undefined);
  }

  /**
   * Stops taking new work, waits for running workers, saves a checkpoint and releases the lock.
   * Every caller shares one promise. Until the workers settle, the queue's methods still work (a
   * worker may add a follow-up item), except resume(), compact() and onIdle(); take() finds nothing.
   */
  close(): Promise<void> {
    this.closing ??= this.shutdown();
    return this.closing;
  }

  private async shutdown(): Promise<void> {
    this.state = 'closing';
    this.end(new Error(CLOSED));
    clearInterval(this.timer);
    this.compactor.stopRetrying();
    this.queue.pause();
    await this.compactor.idle();
    while (this.running.size > 0)
      await Promise.allSettled([...this.running]);
    this.recording = false;
    // close() writes a checkpoint of its own
    this.compactor.dropUnwritten();
    try {
      // After a failure the journal can't be trusted: nothing more is written
      if (this.failure) {
        await this.journal.close().catch(() => undefined);
        return;
      }
      await this.journal.close();
      await this.compactor.writeFinal();
    } finally {
      // Clears ProcessQueue's retry timers, which would keep the process alive; no user handler sees it
      this.silenced = true;
      this.queue.clear();
      this.state = 'closed';
      await this.lock.release().catch(() => undefined);
    }
  }

  /**
   * Waits until everything recorded so far is on disk. Rejects if the queue failed meanwhile:
   * a record that couldn't be encoded is a failure the journal itself never sees.
   */
  private async durable(): Promise<void> {
    await this.journal.sync();
    if (this.failure)
      throw this.failure.error;
  }

  /**
   * The wrapped worker: the user's runs only once the take is on disk, with a copy of the item, and
   * not at all if a clear() took the item away meanwhile, or it timed out. What it throws that isn't an Error becomes
   * one here, as ProcessQueue would make it with Error(String(value)): String can throw, and
   * ProcessQueue would then leave the item in process for good.
   */
  private work(item: T): Promise<void> {
    const clears = this.clears;
    const token = {};
    this.currentRuns.set(item.id, token);
    const run = (async () => {
      await this.durable();
      // Cleared, or timed out (and maybe taken again) while its take was being written
      if (this.clears !== clears || this.currentRuns.get(item.id) !== token)
        return;
      try {
        await this.options.worker!(structuredClone(item));
      } catch (error) {
        throw error instanceof Error ? error : new Error(safeString(error));
      }
    })();
    this.running.add(run);
    const forget = () => {
      this.running.delete(run);
      if (this.currentRuns.get(item.id) === token)
        this.currentRuns.delete(item.id);
    };
    run.then(forget, forget);
    return run;
  }

  /**
   * Queues a released in-process item again: a timed-out one, or one a lease released. The inner
   * queue has no limit, so it goes in past maxSize if the queue filled while it was out, and its
   * put record stands for the release too. Only a throwing comparator can stop it; ProcessQueue
   * offers no way to dead-letter the item, so that is fatal: nothing records the release, and the
   * item comes back after a restart.
   * @returns The comparator's error, if it threw
   */
  private requeue(item: T): unknown {
    try {
      // Never refused: the id was just released, and the inner queue has no limit
      this.queue.queueItem(item);
      return undefined;
    } catch (error) {
      this.fail(error);
      return error;
    }
  }

  /**
   * Adds a checked item within maxSize, as overflowStrategy says
   * @throws {Error} If the queue is full with 'reject', or the comparator throws
   */
  private addStored(stored: Stored<T>): boolean {
    try {
      return this.admitAndQueue(stored);
    } finally {
      // ProcessQueue emits neither while it evicts for a new item, which is in by then; but a
      // 'removed' listener's clear() empties the queue, new item and all, and then it is so
      if (!this.limits.evicting && this.hiddenWhileEvicting.size > 0) {
        const hidden = this.hiddenWhileEvicting;
        const empty = hidden.has('empty') && this.queue.length() === 0;
        const drain = hidden.has('drain') && this.isIdle();
        hidden.clear();
        if (empty)
          this.deliver('empty', []);
        if (drain)
          this.deliver('drain', []);
      }
    }
  }

  private admitAndQueue(stored: Stored<T>): boolean {
    const { id } = stored.item;
    // ProcessQueue takes every expired item out, then emits 'expired' for each. One that expired
    // with the item a listener is handling 'expired' for is gone, but its delete record would come
    // after this put, and undo it after a restart: it is written now, and its own is skipped.
    if (this.limits.removalPending(id)) {
      this.write({ op: 'delete', id });
      this.deletedEarly.add(id);
    }
    const before = this.limits.present(id);
    const clears = this.clears;
    if (!this.limits.admit(stored.item))
      return false;
    // A 'removed' listener's add evicted it, as ProcessQueue's would, which has it in by then
    if (this.limits.wasEvicted(stored.item))
      return true;
    // ProcessQueue emits 'removed' once the new item is in. So if a 'removed' listener added the id
    // while admit() evicted for it, that add updated the item, and the listener's item stands; if it
    // cleared the queue, it cleared the item too.
    if ((!before && this.limits.present(id)) || this.clears !== clears)
      return true;
    return this.queueStored(stored);
  }

  /**
   * Queues a checked item, handing its JSON to the put record that queueing it writes. The record
   * is written in ProcessQueue's 'added', before any user listener can change the item, and the
   * JSON is forgotten when the call ends: a later put of the same object (released, or timed out)
   * encodes it as it is then. A comparator sees the item before 'added', and could change it, so
   * with one the record encodes the item whole.
   */
  private queueStored(stored: Stored<T>): boolean {
    if (this.options.queueOptions.comparator)
      return this.queue.queueItem(stored.item);
    this.pendingPut = stored;
    try {
      return this.queue.queueItem(stored.item);
    } finally {
      this.pendingPut = undefined;
    }
  }

  /** A record's line; the put of the item queueStored is queueing reuses its JSON, once */
  private encode(record: JournalRecord): Buffer {
    const pending = this.pendingPut;
    if (record.op === 'put' && pending !== undefined && record.item === pending.item) {
      this.pendingPut = undefined;
      return encodeJson(putJson(pending.json, record.at));
    }
    try {
      return encodeRecord(record);
    } catch (error) {
      // An item 0.1.0 took, of up to a whole line, leaves no room for the error's message; without
      // it the dead record is shorter than the item's put record was. An id of nearly a whole line
      // leaves none for a retry record's time: it is recorded as queued again at once, which is
      // shorter than its put record was, and runs it sooner after a crash rather than losing it.
      // Anything else rethrows.
      if (record.op === 'dead' && record.error !== '')
        return encodeRecord({ ...record, error: '' });
      if (record.op === 'retry')
        return encodeRecord({ op: 'requeue', id: record.id, attempt: record.attempt });
      throw error;
    }
  }

  private write(record: JournalRecord, expired = false): void {
    // After a failure the journal has a hole; nothing after it may be written
    if (!this.recording || this.failure)
      return;
    // A released item's ack: its put follows, and stands for both
    if (record.op === 'ack' && this.releasing.has(record.id))
      return;
    // An expired item's delete, already written before a listener's put of its id
    if (expired && record.op === 'delete' && this.deletedEarly.delete(record.id))
      return;
    this.limits.observe(record);
    try {
      const written = this.journal.appendLine(this.encode(record));
      // The records of one batch share a promise: each is watched once, not once per record. A
      // refusal is a new promise each time, so it is always watched.
      if (written !== this.watched) {
        this.watched = written;
        written.catch(error => this.fail(error));
      }
    } catch (error) {
      // A record JSON can't encode; items are checked before they reach the queue, so this is a bug
      this.fail(error);
      return;
    }
    this.compactor.schedule();
  }

  /**
   * Stops the queue for good after a disk failure: no user worker starts, every call rejects with
   * the error, 'fatal' is emitted once, and the queue closes.
   */
  private fail(error: unknown): void {
    if (this.failure)
      return;
    this.failure = { error };
    this.end(error);
    this.queue.pause();
    this.emit('fatal', error);
    void this.close();
  }

  /**
   * Throws unless the queue is open, or close() is still waiting for running workers: they, and
   * other callers meanwhile, may still use it, as a worker adding a follow-up job does.
   * @param whileClosing - False for what would start work or wait for it: resume(), compact(), onIdle()
   */
  private checkOpen(whileClosing = true): void {
    if (this.failure)
      throw this.failure.error;
    if (this.state === 'open' || (whileClosing && this.state === 'closing' && this.recording))
      return;
    throw new Error(CLOSED);
  }
}

export default PersistentQueue;
