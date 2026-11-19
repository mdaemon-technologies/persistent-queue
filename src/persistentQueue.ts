import ProcessQueue from '@mdaemon/process-queue';
import type { EventHandler, Item, ItemID, ProcessQueueEvent, ProcessQueueEvents, ProcessQueueOptions } from '@mdaemon/process-queue';
import path from 'node:path';
import { readCheckpoint, writeCheckpoint } from './internal/checkpoint.js';
import { CorruptionError } from './internal/codec.js';
import { nodeFileSystem, type FileSystem } from './internal/fileSystem.js';
import { FORMAT_VERSION } from './internal/format.js';
import { JournalWriter, readJournal } from './internal/journal.js';
import { CHECKPOINT, CHECKPOINT_TEMP, ensureDirectory, journalName, listJournals } from './internal/layout.js';
import { QueueLimits } from './internal/limits.js';
import { acquireLock, type Lock, type LockOptions } from './internal/lock.js';
import { isItem, recordEvents, type JournalRecord } from './internal/records.js';
import { recover } from './internal/recovery.js';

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
export type PersistentQueueListener<T extends Item, E extends keyof PersistentQueueEvents<T>> =
  IsUnion<E> extends false ? PersistentQueueEvents<T>[E] : (...args: unknown[]) => void;

/** The events PersistentQueue emits itself, rather than ProcessQueue */
type OwnEvent = 'fatal' | 'compactionError';
const OWN_EVENTS: readonly string[] = ['fatal', 'compactionError'] satisfies OwnEvent[];

// eslint-disable-next-line @typescript-eslint/no-explicit-any -- a registry of handlers of every event's signature
type AnyHandler = (...args: any[]) => void;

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

const COMPACT_BYTES = 16 * 1024 * 1024;
const COMPACT_RECORDS = 100_000;
/** After an automatic compaction fails, the next waits this long, doubling to the maximum */
const COMPACT_BACKOFF_MIN = 1000;
const COMPACT_BACKOFF_MAX = 60_000;

/** Marks a promise as handled; a caller that awaits it still sees the rejection */
function handled<V>(promise: Promise<V>): Promise<V> {
  promise.catch(() => undefined);
  return promise;
}

type Resolved<T extends Item> = {
  directory: string;
  worker?: (item: T) => Promise<void> | void;
  paused: boolean;
  maxSize: number;
  overflowStrategy: NonNullable<ProcessQueueOptions<T>['overflowStrategy']>;
  emplace: boolean;
  /** Passed to ProcessQueue as given */
  queueOptions: Omit<PersistentQueueOptions<T>, 'directory' | 'worker' | 'paused'>;
};

/** Checks the options before anything touches the disk; ProcessQueue checks its own */
function resolveOptions<T extends Item>(options: PersistentQueueOptions<T>): Resolved<T> {
  if (typeof options !== 'object' || options === null)
    throw new TypeError('PersistentQueue: options must be an object');
  const { directory, worker, paused = false, ...queueOptions } = options;
  if (typeof directory !== 'string' || directory === '')
    throw new TypeError('PersistentQueue: options.directory must be a non-empty string');
  if (worker !== undefined && typeof worker !== 'function')
    throw new TypeError('PersistentQueue: options.worker must be a function when given');
  // ProcessQueue validates its options as it is constructed
  new ProcessQueue<T>({ ...queueOptions, worker });
  return {
    directory: path.resolve(directory),
    worker,
    paused,
    maxSize: queueOptions.maxSize ?? 1000,
    overflowStrategy: queueOptions.overflowStrategy ?? 'reject',
    emplace: queueOptions.emplace ?? false,
    queueOptions,
  };
}

/**
 * An item as it is stored: its JSON form, so the queue in memory and on disk always agree.
 * @throws {TypeError} If JSON can't encode it, or its JSON form has no valid id
 */
function toStored<T extends Item>(item: T): T {
  let stored: unknown;
  try {
    stored = JSON.parse(JSON.stringify(item) ?? 'null');
  } catch (error) {
    throw new TypeError(`PersistentQueue: the item can't be stored as JSON: ${(error as Error).message}`, { cause: error });
  }
  if (!isItem(stored))
    throw new TypeError('PersistentQueue: an item must be an object whose JSON form has a valid id (a non-empty string or a finite number)');
  return stored as T;
}

const CLOSED = 'The queue is closed';

/**
 * Runs a step of restoring the queue, naming the directory in any error but a CorruptionError
 * (which names its file): the comparator's, or ProcessQueue's own checks of the restored snapshot
 */
function restoring<V>(directory: string, step: () => V): V {
  try {
    return step();
  } catch (error) {
    if (error instanceof CorruptionError)
      throw error;
    throw new Error(`PersistentQueue: can't restore the queue in ${directory}: ${(error as Error)?.message ?? String(error)}`, { cause: error });
  }
}

/**
 * A durable job queue: a ProcessQueue whose every change is written to a journal on disk before
 * the call that made it resolves, and which recovers from that journal after a crash.
 */
export class PersistentQueue<T extends Item> {
  private state: 'open' | 'closing' | 'closed' = 'open';
  private closing?: Promise<void>;
  /** The compaction running now; callers share it */
  private compacting?: Promise<void>;
  private compactionScheduled = false;
  private compactionBackoff = 0;
  /** No automatic compaction before this time, after one failed */
  private compactAfter = 0;
  /** The disk failure that stopped the queue, if one did */
  private failure?: { error: unknown };
  /** Rejects when the queue fails or starts closing, ending every onIdle() wait */
  private readonly ended: Promise<never>;
  private end!: (error: unknown) => void;
  /** Checks for runs past processingTimeout */
  private timer?: ReturnType<typeof setInterval>;
  private recording = true;
  /**
   * The user's handlers of each event, on() ones and once() ones. Each registration has a token, so
   * a handler removed and added again during an emit counts as a new one, as in ProcessQueue.
   */
  private readonly registry = new Map<string, { on: Map<AnyHandler, symbol>; once: Map<AnyHandler, symbol> }>();
  /** Set while close() clears up, so no user handler sees it */
  private silenced = false;
  /** The current lease of each taken item; one that is gone, or replaced, is stale */
  private readonly leases = new Map<ItemID, object>();
  /** Ids being released: their ack is neither recorded nor reported as done */
  private readonly releasing = new Set<ItemID>();
  /** Counts clear() calls, so a take can tell that a listener cleared what it took */
  private clears = 0;
  /** User worker runs, including the time each waits for its take to reach the disk */
  private readonly running = new Set<Promise<void>>();

  private constructor(
    private readonly fs: FileSystem,
    private readonly options: Resolved<T>,
    private readonly queue: ProcessQueue<T>,
    private readonly journal: JournalWriter,
    private generation: number,
    private readonly limits: QueueLimits<T>,
    private readonly lock: Lock,
    private readonly thresholds: { bytes: number; records: number },
  ) {
    this.ended = handled(new Promise<never>((_, reject) => { this.end = reject; }));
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
    const resolved = resolveOptions(options);
    const fs = internals.fs ?? nodeFileSystem;
    const { directory } = resolved;
    await ensureDirectory(fs, directory);
    const lock = await acquireLock(fs, directory, internals.lock);
    let queue: ProcessQueue<T> | undefined;
    let journal: JournalWriter | undefined;
    try {
      const { snapshot, generation: last } = await PersistentQueue.load<T>(fs, resolved);
      // The queue needs its worker before the PersistentQueue that runs it exists; nothing runs until then
      const owner: { queue?: PersistentQueue<T> } = {};
      const worker = resolved.worker && ((item: T) => owner.queue!.work(item));
      queue = restoring(directory, () => ProcessQueue.deserialize<T>(snapshot, { ...resolved.queueOptions, maxSize: Infinity, worker }));
      // Restored retries have live timers; paused, one that fires starts no unrecorded work
      queue.pause();
      const limits = new QueueLimits(queue, resolved);
      limits.restore(snapshot);

      // A fresh generation: the recovered state becomes its checkpoint, and a new journal follows it
      const generation = last + 1;
      await writeCheckpoint(fs, directory, { generation, snapshot: structuredClone(queue.serialize()) });
      journal = await JournalWriter.open(fs, path.join(directory, journalName(generation)));
      const thresholds = { bytes: internals.compactBytes ?? COMPACT_BYTES, records: internals.compactRecords ?? COMPACT_RECORDS };
      const self = new PersistentQueue(fs, resolved, queue, journal, generation, limits, lock, thresholds);
      owner.queue = self;
      await self.deleteOldFiles();
      self.start();
      return self;
    } catch (error) {
      queue?.clear();
      await journal?.close().catch(() => undefined);
      await lock.release().catch(() => undefined);
      throw error;
    }
  }

  /** Recovers the snapshot the directory holds, and the highest generation in it (-1 for none) */
  private static async load<T extends Item>(fs: FileSystem, options: Resolved<T>) {
    const { directory } = options;
    const checkpoint = await readCheckpoint(fs, directory);
    const generations = await listJournals(fs, directory);
    const checkpointFile = path.join(directory, CHECKPOINT);
    if (!checkpoint && generations.length > 0)
      throw new CorruptionError(checkpointFile, 'the checkpoint is missing, but journals exist');
    const base = checkpoint?.generation ?? 0;
    const replayed = generations.filter(generation => generation >= base);
    const journals: { file: string; records: unknown[] }[] = [];
    for (const [index, generation] of replayed.entries()) {
      const file = path.join(directory, journalName(generation));
      // Journal `base` may be missing when nothing follows it: a crash before it was created
      if (generation !== base + index)
        throw new CorruptionError(file, `journal ${base + index} is missing`);
      const { records, validLength, size } = await readJournal(fs, file);
      // Only the newest journal can have a torn write: rotation finishes the old one first
      if (validLength < size && index < replayed.length - 1)
        throw new CorruptionError(file, 'a journal before the newest has a damaged end', { offset: validLength });
      journals.push({ file, records });
    }
    const snapshot = restoring(directory, () => recover<T>({
      checkpoint: checkpoint && { file: checkpointFile, snapshot: checkpoint.snapshot },
      journals,
      options: options.queueOptions,
    }));
    // No limit check: taken items are unbounded, and come back to the queue after a restart. The
    // inner queue has no limit, so nothing is dropped; new adds wait until the queue drains.
    // An item in process when the queue stopped was interrupted: its worker run, or its taker, is
    // gone. It goes back to the front of the queue, as deserialize does with a worker, also for a
    // queue without one.
    const restored = { ...snapshot, queue: [...snapshot.inProcess, ...snapshot.queue], inProcess: [] };
    return { snapshot: restored, generation: Math.max(checkpoint?.generation ?? -1, ...generations) };
  }

  /**
   * Records every change from now on, re-queues timed-out items, then starts processing unless
   * opened paused. These listeners come before any user listener.
   */
  private start(): void {
    recordEvents(this.queue, record => this.write(record));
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
   * @throws {TypeError} If the item can't be stored as JSON with a valid id
   * @throws {Error} If the queue is full with 'reject'
   */
  async add(item: T): Promise<boolean> {
    this.checkOpen();
    const stored = toStored(item);
    const added = this.limits.admit(stored) && this.queue.queueItem(stored);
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
        results.push(this.limits.admit(item) && this.queue.queueItem(item));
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
    const clears = this.clears;
    const item = this.queue.getNextItem();
    if (!item)
      return undefined;
    // A listener that cleared the queue during the take released the item: there is nothing to lease
    const lease = this.clears === clears ? this.lease(item) : undefined;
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
    const clears = this.clears;
    const taken = this.queue.processBatch(count);
    // A listener that cleared the queue during the take released the items: there is nothing to lease
    const leases = this.clears === clears ? taken.map(item => this.lease(item)) : [];
    await this.durable();
    return leases;
  }

  private lease(item: T): Lease<T> {
    const { id } = item;
    const token = {};
    this.leases.set(id, token);
    return {
      item: structuredClone(item),
      ack: async () => {
        this.checkOpen();
        if (this.leases.get(id) !== token)
          return false;
        this.leases.delete(id);
        this.queue.doneProcessing(id);
        await this.durable();
        return true;
      },
      release: async () => {
        this.checkOpen();
        if (this.leases.get(id) !== token)
          return false;
        this.leases.delete(id);
        // ProcessQueue has no way to put an in-process item back, so it is released, then queued.
        // The release's ack isn't recorded: the put for an in-process id stands for both, in one
        // record a torn write can't split.
        this.releasing.add(id);
        try {
          this.queue.doneProcessing(id);
        } finally {
          this.releasing.delete(id);
        }
        const error = this.requeue(item);
        if (error !== undefined)
          throw error;
        await this.durable();
        return true;
      },
    };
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
    this.queue.pause();
  }

  resume(): void {
    this.checkOpen();
    this.queue.resume();
  }

  /**
   * Registers a handler for an event: ProcessQueue's (typed as its ProcessQueueEvents), or
   * 'fatal' or 'compactionError'. Registering a handler again changes nothing; on() and once()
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
    const registered = this.registry.get(event);
    registered?.on.delete(handler as AnyHandler);
    registered?.once.delete(handler as AnyHandler);
  }

  private listen(mode: 'on' | 'once', event: string, handler: AnyHandler): void {
    let registered = this.registry.get(event);
    if (!registered) {
      registered = { on: new Map(), once: new Map() };
      this.registry.set(event, registered);
      // One listener per ProcessQueue event, after the queue's own, delivers it to the user's handlers
      if (!OWN_EVENTS.includes(event))
        this.queue.on(event as ProcessQueueEvent, ((...args: unknown[]) => this.deliver(event, args)) as EventHandler<T>);
    }
    if (!registered[mode].has(handler))
      registered[mode].set(handler, Symbol(event));
  }

  /**
   * Calls an event's handlers as ProcessQueue's own event bus does: the on() handlers, then the
   * once() ones; a handler added during the emit is first called on the next one, and one removed
   * during it isn't called. Each handler's error goes to onListenerError, and the others still run.
   */
  private deliver(event: string, args: unknown[]): void {
    const registered = this.registry.get(event);
    if (!registered || this.silenced || this.hidden(event, args))
      return;
    const always = [...registered.on];
    const once = [...registered.once];
    for (const [handler, token] of always) {
      if (registered.on.get(handler) === token)
        this.call(event, handler, args);
    }
    for (const [handler, token] of once) {
      if (registered.once.get(handler) !== token)
        continue;
      registered.once.delete(handler);
      this.call(event, handler, args);
    }
  }

  /**
   * What a release hides from the user's handlers: its item's done, and the moment ProcessQueue
   * sees an empty, idle queue before the item is back
   */
  private hidden(event: string, args: unknown[]): boolean {
    if (this.releasing.size === 0)
      return false;
    if (event === 'done')
      return args[0] !== undefined && this.releasing.has((args[0] as T).id);
    return event === 'empty' || event === 'drain';
  }

  private call(event: string, handler: AnyHandler, args: unknown[]): void {
    try {
      handler(...args);
    } catch (listenerError) {
      const report = this.options.queueOptions.onListenerError ?? ((thrown: unknown) => console.error(`PersistentQueue: "${event}" listener threw`, thrown));
      try {
        report(listenerError, event as keyof PersistentQueueEvents<T>);
      } catch {
        // The reporter failed too; there is nowhere left to report it
      }
    }
  }

  /** Calls the handlers of one of the queue's own events */
  private emit(event: OwnEvent, error: unknown): void {
    this.deliver(event, [error]);
  }

  /**
   * Compacts now: the queue's state becomes a new checkpoint, later changes go to a new journal,
   * and the old journal is deleted. Calls during a compaction share it. A failed checkpoint
   * write rejects but isn't fatal; a failed journal is, as always.
   */
  compact(): Promise<void> {
    try {
      this.checkOpen();
    } catch (error) {
      return handled(Promise.reject(error));
    }
    return this.compaction();
  }

  private compaction(): Promise<void> {
    this.compacting ??= handled(this.compactNow().finally(() => { this.compacting = undefined; }));
    return this.compacting;
  }

  private async compactNow(): Promise<void> {
    // Together and synchronously, so no record falls between the snapshot and the new journal
    const snapshot = structuredClone(this.queue.serialize());
    const generation = this.generation + 1;
    const rotated = this.journal.rotate(path.join(this.options.directory, journalName(generation)));
    this.generation = generation;
    try {
      await rotated;
    } catch (error) {
      this.fail(error);
      throw error;
    }
    // Until this is on disk, the previous checkpoint and journals still hold everything
    await writeCheckpoint(this.fs, this.options.directory, { generation, snapshot });
    await this.deleteOldFiles();
  }

  /** Starts a compaction soon, outside ProcessQueue's event, if the journal has grown enough */
  private scheduleCompaction(): void {
    if (this.compactionScheduled || this.compacting || this.state !== 'open' || this.failure)
      return;
    if (this.journal.bytes < this.thresholds.bytes && this.journal.records < this.thresholds.records)
      return;
    if (Date.now() < this.compactAfter)
      return;
    this.compactionScheduled = true;
    setImmediate(() => {
      this.compactionScheduled = false;
      if (this.state !== 'open' || this.failure)
        return;
      this.compaction().then(
        () => { this.compactionBackoff = 0; },
        error => {
          // A failed rotation is the journal failing, which is fatal and reported as such
          if (this.failure)
            return;
          this.compactionBackoff = Math.min(COMPACT_BACKOFF_MAX, Math.max(COMPACT_BACKOFF_MIN, this.compactionBackoff * 2));
          this.compactAfter = Date.now() + this.compactionBackoff;
          this.emit('compactionError', error);
        },
      );
    });
  }

  /**
   * Resolves when nothing is queued, in process or awaiting a retry. Rejects if the queue fails
   * or closes first, since a stopped queue may never become idle.
   */
  onIdle(): Promise<void> {
    try {
      this.checkOpen();
    } catch (error) {
      return handled(Promise.reject(error));
    }
    return this.idle();
  }

  private async idle(): Promise<void> {
    // ProcessQueue can look idle for a moment inside release(), before the item is back
    for (;;) {
      await Promise.race([this.queue.onIdle(), this.ended]);
      if (this.isIdle())
        return;
    }
  }

  /** Nothing queued, in process or awaiting a retry */
  private isIdle(): boolean {
    return this.queue.length() === 0 && this.queue.processSize() === 0 &&
      !this.queue.serialize().itemState.some(state => state.retryAt !== undefined);
  }

  /**
   * Stops taking new work, waits for running workers, saves a checkpoint and releases the lock.
   * Every caller shares one promise.
   */
  close(): Promise<void> {
    this.closing ??= this.shutdown();
    return this.closing;
  }

  private async shutdown(): Promise<void> {
    this.state = 'closing';
    this.end(new Error(CLOSED));
    clearInterval(this.timer);
    this.queue.pause();
    await this.compacting?.catch(() => undefined);
    while (this.running.size > 0)
      await Promise.allSettled([...this.running]);
    this.recording = false;
    try {
      // After a failure the journal can't be trusted: nothing more is written
      if (this.failure) {
        await this.journal.close().catch(() => undefined);
        return;
      }
      await this.journal.close();
      const generation = this.generation + 1;
      await writeCheckpoint(this.fs, this.options.directory, { generation, snapshot: structuredClone(this.queue.serialize()) });
      this.generation = generation;
      await this.deleteOldFiles();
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

  /** The wrapped worker: the user's runs only once the take is on disk, with a copy of the item */
  private work(item: T): Promise<void> {
    const run = (async () => {
      await this.durable();
      await this.options.worker!(structuredClone(item));
    })();
    this.running.add(run);
    const forget = () => { this.running.delete(run); };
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

  private write(record: JournalRecord): void {
    // After a failure the journal has a hole; nothing after it may be written
    if (!this.recording || this.failure)
      return;
    // A released item's ack: its put follows, and stands for both
    if (record.op === 'ack' && this.releasing.has(record.id))
      return;
    this.limits.observe(record);
    try {
      this.journal.append(record).catch(error => this.fail(error));
    } catch (error) {
      // A record JSON can't encode; items are checked before they reach the queue, so this is a bug
      this.fail(error);
      return;
    }
    this.scheduleCompaction();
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

  /** Deletes the journals before the current generation, and a leftover checkpoint temp file */
  private async deleteOldFiles(): Promise<void> {
    const { directory } = this.options;
    // Best effort: what's left is deleted next time
    const old = (await listJournals(this.fs, directory).catch(() => [])).filter(generation => generation < this.generation);
    for (const file of [...old.map(journalName), CHECKPOINT_TEMP]) {
      await this.fs.unlink(path.join(directory, file)).catch(() => undefined);
    }
  }

  private checkOpen(): void {
    if (this.failure)
      throw this.failure.error;
    if (this.state !== 'open')
      throw new Error(CLOSED);
  }
}

export default PersistentQueue;
