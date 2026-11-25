// QueueLimits enforces maxSize and overflowStrategy outside ProcessQueue, so the wrapper can queue
// a timed-out item past the limit. Differential tests check that it admits, refuses and evicts
// exactly as ProcessQueue's own queueItem does.
import ProcessQueue, { type ItemID, type OverflowStrategy, type ProcessQueueOptions, type Snapshot } from '@mdaemon/process-queue';
import fc from 'fast-check';
import { QueueLimits } from './limits';
import { recordEvents, type JournalRecord } from './records';

type Job = { id: number; p: number; v: number };
const byPriority = (a: Job, b: Job) => a.p - b.p;
const flush = () => new Promise(resolve => setImmediate(resolve));

interface Config {
  emplace: boolean;
  comparator?: (a: Job, b: Job) => number;
  maxSize: number;
  overflowStrategy: OverflowStrategy;
  concurrency: number;
  maxRetries: number;
  retryDelay: number;
  /** ProcessQueue's ttl in ms; 0 for none */
  ttl?: number;
}

type Command =
  | { type: 'add'; id: number; p: number }
  | { type: 'remove'; id: number }
  | { type: 'settle'; index: number; ok: boolean }
  | { type: 'advance'; ms: number }
  /** Adds these ids from the next 'expired' listener call, as a user's listener may */
  | { type: 'addOnExpiry'; ids: number[] }
  | { type: 'pause' | 'resume' | 'clear' | 'restore' };

const anyConfig: fc.Arbitrary<Config> = fc.record({
  emplace: fc.boolean(),
  comparator: fc.option(fc.constant(byPriority), { nil: undefined }),
  maxSize: fc.integer({ min: 1, max: 4 }),
  overflowStrategy: fc.constantFrom<OverflowStrategy>('reject', 'drop-oldest', 'drop-newest'),
  concurrency: fc.integer({ min: 1, max: 2 }),
  maxRetries: fc.integer({ min: 0, max: 2 }),
  retryDelay: fc.constantFrom(0, 20),
  ttl: fc.constantFrom(0, 0, 25),
});

// A retry that re-enters by its timer has no recorded arrival, so drop-oldest may pick another
// victim than ProcessQueue does (a documented difference): only compare it without timers
const config = anyConfig.map(cfg => (cfg.retryDelay > 0 && cfg.overflowStrategy === 'drop-oldest' ? { ...cfg, overflowStrategy: 'reject' as const } : cfg));

const id = fc.integer({ min: 1, max: 6 });
const command: fc.Arbitrary<Command> = fc.oneof(
  { arbitrary: fc.record({ type: fc.constant('add' as const), id, p: fc.integer({ min: 0, max: 2 }) }), weight: 8 },
  { arbitrary: fc.record({ type: fc.constant('remove' as const), id }), weight: 1 },
  { arbitrary: fc.record({ type: fc.constant('settle' as const), index: fc.nat(), ok: fc.boolean() }), weight: 5 },
  { arbitrary: fc.record({ type: fc.constant('advance' as const), ms: fc.integer({ min: 1, max: 30 }) }), weight: 2 },
  { arbitrary: fc.constantFrom(...(['pause', 'resume', 'clear', 'restore'] as const)).map(type => ({ type })), weight: 3 },
  { arbitrary: fc.record({ type: fc.constant('addOnExpiry' as const), ids: fc.array(id, { minLength: 1, maxLength: 4 }) }), weight: 1 },
);

/** A queue with a worker the test settles */
function harness(options: ProcessQueueOptions<Job>) {
  const runs: { resolve: () => void; reject: (error: Error) => void }[] = [];
  const worker = () => new Promise<void>((resolve, reject) => { runs.push({ resolve, reject }); });
  return { runs, options: { ...options, worker } };
}

/** What an add did: its result, or the error it threw */
const attempt = (add: () => boolean) => {
  try {
    return add();
  } catch (error) {
    return (error as Error).message;
  }
};

/**
 * QueueLimits as it was before it kept arrivals in order (1.0.0 development, 2026-11-23): a
 * counter per arrival, and a scan of the queue for the earliest on every eviction. The tests
 * check that QueueLimits still admits, refuses and evicts exactly as this does. It has since been
 * given QueueLimits' fix for an expired item's late delete record (an 'expired' listener may queue
 * its id again first), so the two don't differ over that.
 */
class ReferenceLimits {
  private readonly awaiting = new Set<ItemID>();
  private readonly arrivals = new Map<ItemID, number>();
  private nextArrival = 0;

  constructor(private readonly queue: ProcessQueue<Job>, private readonly options: Config) {}

  restore({ queue, inProcess = [], itemState = [] }: Snapshot<Job>): void {
    const retrying = new Set(itemState.filter(state => state.retryAt !== undefined).map(state => state.id));
    const ready = [...inProcess, ...queue.filter(item => !retrying.has(item.id))];
    retrying.forEach(id => this.awaiting.add(id));
    const byArrival = this.options.emplace || this.options.comparator ? ready : [...ready].reverse();
    byArrival.forEach(item => this.arrive(item.id));
  }

  observe(record: JournalRecord): void {
    switch (record.op) {
      case 'put':
        this.awaiting.delete(record.item.id);
        if (!(this.options.emplace && this.arrivals.has(record.item.id)))
          this.arrive(record.item.id);
        break;
      case 'requeue':
        this.arrive(record.id);
        break;
      case 'retry':
        this.awaiting.add(record.id);
        break;
      case 'take':
        record.ids.forEach(id => this.leave(id));
        break;
      case 'delete':
        if (!(this.queue.has(record.id) || this.queue.isProcessing(record.id)))
          this.leave(record.id);
        break;
      case 'dead':
        this.leave(record.item.id);
        break;
      case 'clear':
        this.awaiting.clear();
        this.arrivals.clear();
        break;
    }
  }

  removalPending(id: ItemID): boolean {
    return this.arrivals.has(id) && !this.queue.has(id) && !this.queue.isProcessing(id);
  }

  admit(item: Job): boolean {
    const { id } = item;
    if (this.queue.isProcessing(id) || this.isAwaiting(id) || this.queue.has(id))
      return true;
    this.awaiting.forEach(each => this.isAwaiting(each));
    if (this.queue.length() + this.awaiting.size < this.options.maxSize)
      return true;
    switch (this.options.overflowStrategy) {
      case 'reject':
        throw new Error('Queue size limit reached');
      case 'drop-newest':
        return false;
      case 'drop-oldest': {
        const oldest = this.oldest();
        if (oldest === undefined)
          return false;
        this.queue.removeFromQueue(oldest);
        return true;
      }
    }
  }

  private isAwaiting(id: ItemID): boolean {
    if (!this.awaiting.has(id))
      return false;
    if (this.queue.has(id) || this.queue.isProcessing(id)) {
      this.awaiting.delete(id);
      return false;
    }
    return true;
  }

  private oldest(): ItemID | undefined {
    let oldest: ItemID | undefined;
    let earliest = Infinity;
    for (const { id } of this.queue.getQueue()) {
      if (!this.arrivals.has(id))
        this.arrive(id);
      const arrival = this.arrivals.get(id)!;
      if (arrival < earliest) {
        earliest = arrival;
        oldest = id;
      }
    }
    return oldest;
  }

  private arrive(id: ItemID): void {
    this.arrivals.set(id, this.nextArrival++);
  }

  private leave(id: ItemID): void {
    this.awaiting.delete(id);
    this.arrivals.delete(id);
  }
}

/** What enforces maxSize for a side: QueueLimits, or a stand-in for it */
interface Limits {
  admit(item: Job): boolean;
  observe(record: JournalRecord): void;
  restore(snapshot: Snapshot<Job>): void;
  removalPending(id: ItemID): boolean;
}

type MakeLimits = (queue: ProcessQueue<Job>, cfg: Config) => Limits;

/**
 * A queue to compare: ProcessQueue enforcing its own maxSize, or, given `makeLimits`, one with no
 * limit and the limits enforced around it, as PersistentQueue does
 */
function side(cfg: Config, makeLimits?: MakeLimits) {
  const { runs, options } = harness(makeLimits ? { ...cfg, maxSize: Infinity } : { ...cfg });
  let queue = new ProcessQueue<Job>(options);
  let limits: Limits | undefined;
  const attach = () => {
    const current = makeLimits?.(queue, cfg);
    if (current)
      recordEvents(queue, record => current.observe(record));
    limits = current;
  };
  attach();
  // As PersistentQueue.addStored: an expired item's removal, if its record is still to come, is
  // recorded before the add (its late record is then ignored, as the id is queued again)
  const add = (item: Job) => attempt(() => {
    if (limits?.removalPending(item.id))
      limits.observe({ op: 'delete', id: item.id });
    return (limits ? limits.admit(item) : true) && queue.queueItem({ ...item });
  });
  /** What the adds made by 'expired' listeners returned */
  const late: unknown[] = [];
  return {
    runs,
    late,
    get queue() {
      return queue;
    },
    add,
    // After the queue's own listeners, as a user's: in it, items expiring with this one are gone
    // from the queue, though their records are still to come
    addOnExpiry(items: Job[]) {
      queue.once('expired', () => items.forEach(item => late.push(add(item))));
    },
    clear() {
      queue.clear();
      limits?.observe({ op: 'clear' });
    },
    // A restart: the queue comes back from its own snapshot, paused, as open() leaves it
    restart() {
      runs.length = 0;
      const snapshot = queue.serialize();
      // The old queue is gone, as after a restart: its retry timers must not fire
      queue.clear();
      queue = ProcessQueue.deserialize(snapshot, options);
      attach();
      limits?.restore(snapshot);
    },
  };
}

type Side = ReturnType<typeof side>;

/** Runs the commands on both sides, which must agree after each one */
async function compare(commands: Command[], expected: Side, actual: Side) {
  const sides = [expected, actual];
  let version = 0;
  for (const step of commands) {
    switch (step.type) {
      case 'add': {
        const item = { id: step.id, p: step.p, v: version++ };
        expect(actual.add(item)).toEqual(expected.add(item));
        break;
      }
      case 'remove':
        expect(actual.queue.removeFromQueue(step.id)).toBe(expected.queue.removeFromQueue(step.id));
        break;
      case 'addOnExpiry': {
        const items = step.ids.map(id => ({ id, p: 0, v: version++ }));
        sides.forEach(each => each.addOnExpiry(items));
        break;
      }
      case 'settle':
        for (const { runs } of sides) {
          if (runs.length === 0)
            continue;
          const [run] = runs.splice(step.index % runs.length, 1);
          if (step.ok)
            run.resolve();
          else
            run.reject(new Error('failed'));
        }
        await flush();
        break;
      case 'advance':
        vi.advanceTimersByTime(step.ms);
        await flush();
        break;
      case 'pause':
        sides.forEach(each => each.queue.pause());
        break;
      case 'resume':
        sides.forEach(each => each.queue.resume());
        break;
      case 'clear':
        sides.forEach(each => each.clear());
        break;
      case 'restore':
        sides.forEach(each => each.restart());
        break;
    }
    expect(actual.late).toEqual(expected.late);
    expect(actual.queue.serialize()).toEqual(expected.queue.serialize());
  }
  sides.forEach(each => each.queue.clear());
}

const withFakeTimers = async (run: () => Promise<void>) => {
  vi.useFakeTimers({ toFake: ['Date', 'setTimeout', 'clearTimeout'] });
  try {
    await run();
  } finally {
    vi.useRealTimers();
  }
};

describe('QueueLimits', () => {
  test('present() is whether an id is queued or in process', () => {
    const queue = new ProcessQueue<{ id: number }>();
    const limits = new QueueLimits(queue, { maxSize: 10, overflowStrategy: 'reject', emplace: false });
    queue.queueItem({ id: 1 });
    queue.queueItem({ id: 2 });
    // Newest first, as ProcessQueue queues by default
    expect(queue.getNextItem()).toEqual({ id: 2 });
    expect([1, 2, 3].map(id => limits.present(id))).toEqual([true, true, false]);
  });

  test('admits, refuses and evicts as ProcessQueue does', async () => {
    await fc.assert(fc.asyncProperty(config, fc.array(command, { maxLength: 50, size: 'max' }), (cfg, commands) =>
      withFakeTimers(() => compare(commands, side(cfg), side(cfg, (queue, options) => new QueueLimits(queue, options))))), { numRuns: 500 });
  }, 120000);

  // Found by the property above, which failed now and then: ProcessQueue takes every expired item
  // out, then emits 'expired' for each, so a listener's add of an id expiring later in the batch
  // came before that id's delete record, which made QueueLimits forget it had arrived
  test("agrees with ProcessQueue when an 'expired' listener adds an id expiring with the item", async () => {
    const cfg: Config = { emplace: false, comparator: undefined, maxSize: 3, overflowStrategy: 'drop-oldest', concurrency: 1, maxRetries: 0, retryDelay: 0, ttl: 25 };
    const commands: Command[] = [
      { type: 'addOnExpiry', ids: [2, 4, 1] },
      { type: 'add', id: 1, p: 0 },
      { type: 'add', id: 2, p: 0 },
      { type: 'add', id: 3, p: 0 },
      { type: 'advance', ms: 26 },
      { type: 'settle', index: 0, ok: false },
      { type: 'add', id: 3, p: 0 },
      { type: 'add', id: 5, p: 0 },
    ];
    await withFakeTimers(() => compare(commands, side(cfg), side(cfg, (queue, options) => new QueueLimits(queue, options))));
  });

  // With emplace, a put of an id still recorded as queued keeps its arrival, as an update in place:
  // PersistentQueue records the expired item's removal first (see addStored), and so does side()
  test("agrees with ProcessQueue, with emplace, when an 'expired' listener adds an id expiring with the item", async () => {
    const cfg: Config = { emplace: true, comparator: undefined, maxSize: 3, overflowStrategy: 'drop-oldest', concurrency: 1, maxRetries: 0, retryDelay: 0, ttl: 25 };
    const commands: Command[] = [
      { type: 'addOnExpiry', ids: [4] },
      { type: 'add', id: 1, p: 0 },
      { type: 'add', id: 5, p: 0 },
      { type: 'add', id: 4, p: 0 },
      { type: 'advance', ms: 26 },
      { type: 'add', id: 2, p: 0 },
      { type: 'add', id: 3, p: 0 },
      { type: 'add', id: 5, p: 0 },
    ];
    await withFakeTimers(() => compare(commands, side(cfg), side(cfg, (queue, options) => new QueueLimits(queue, options))));
  });

  // Found by the property below: the reference copy, too, forgot the arrival of an id an 'expired'
  // listener queued again before that id's own expired item's delete record
  test("agrees with its reference copy when an 'expired' listener adds an id expiring with the item", async () => {
    const cfg: Config = { emplace: false, comparator: undefined, maxSize: 2, overflowStrategy: 'drop-oldest', concurrency: 1, maxRetries: 0, retryDelay: 0, ttl: 25 };
    const commands: Command[] = [
      { type: 'addOnExpiry', ids: [3] },
      { type: 'add', id: 2, p: 0 },
      { type: 'add', id: 1, p: 0 },
      { type: 'settle', index: 0, ok: false },
      { type: 'add', id: 3, p: 0 },
      { type: 'add', id: 2, p: 0 },
      { type: 'advance', ms: 26 },
      { type: 'resume' },
      { type: 'add', id: 4, p: 0 },
      { type: 'add', id: 5, p: 0 },
    ];
    await withFakeTimers(() => compare(
      commands,
      side(cfg, (queue, options) => new ReferenceLimits(queue, options)),
      side(cfg, (queue, options) => new QueueLimits(queue, options)),
    ));
    // ProcessQueue, enforcing its own limit, evicts the same item
    await withFakeTimers(() => compare(commands, side(cfg), side(cfg, (queue, options) => new QueueLimits(queue, options))));
  });

  // Every config, drop-oldest with retry timers included: there, ProcessQueue's own choice of
  // victim differs by design, but QueueLimits' must not change
  test('admits, refuses and evicts as its reference copy does', async () => {
    await fc.assert(fc.asyncProperty(anyConfig, fc.array(command, { maxLength: 50, size: 'max' }), (cfg, commands) =>
      withFakeTimers(() => compare(
        commands,
        side(cfg, (queue, options) => new ReferenceLimits(queue, options)),
        side(cfg, (queue, options) => new QueueLimits(queue, options)),
      ))), { numRuns: 1000 });
  }, 120000);

  describe('the count', () => {
    let queue: ProcessQueue<Job>;

    beforeEach(() => {
      vi.useFakeTimers({ toFake: ['Date', 'setTimeout', 'clearTimeout'] });
      queue = new ProcessQueue<Job>({ maxSize: Infinity, maxRetries: 1, retryDelay: 100, worker: () => Promise.reject(new Error('x')) });
    });

    afterEach(() => {
      queue.clear();
      vi.useRealTimers();
    });

    const limitsOf = (maxSize: number) => {
      const limits = new QueueLimits(queue, { maxSize, overflowStrategy: 'reject', emplace: false });
      recordEvents(queue, record => limits.observe(record));
      return limits;
    };

    test('counts an item awaiting a retry, as ProcessQueue does', async () => {
      const limits = limitsOf(1);
      queue.queueItem({ id: 1, p: 0, v: 0 });
      await flush();
      expect(queue.has(1)).toBe(false);
      expect(() => limits.admit({ id: 2, p: 0, v: 0 })).toThrow('Queue size limit reached');
      // queueItem refuses an id awaiting a retry, whatever the limit
      expect(limits.admit({ id: 1, p: 0, v: 0 })).toBe(true);
    });

    // Its timer fired with no event: it is now queued, and counted once, not twice
    test('counts a retry whose timer fired once', async () => {
      const limits = limitsOf(2);
      queue.queueItem({ id: 1, p: 0, v: 0 });
      await flush();
      queue.pause();
      vi.advanceTimersByTime(100);
      expect(queue.has(1)).toBe(true);
      expect(limits.admit({ id: 2, p: 0, v: 0 })).toBe(true);
      queue.queueItem({ id: 2, p: 0, v: 0 });
      expect(() => limits.admit({ id: 3, p: 0, v: 0 })).toThrow('Queue size limit reached');
    });
  });

  // A retry that re-entered with no record has no known arrival; it counts as the newest
  test('with drop-oldest, evicts a fired retry only after the items whose arrival it knows', async () => {
    vi.useFakeTimers({ toFake: ['Date', 'setTimeout', 'clearTimeout'] });
    const queue = new ProcessQueue<Job>({ maxSize: Infinity, maxRetries: 1, retryDelay: 100, emplace: true, worker: () => Promise.reject(new Error('x')) });
    try {
      const limits = new QueueLimits(queue, { maxSize: 2, overflowStrategy: 'drop-oldest', emplace: true });
      recordEvents(queue, record => limits.observe(record));
      queue.queueItem({ id: 1, p: 0, v: 0 });
      await flush();
      queue.pause();
      queue.queueItem({ id: 2, p: 0, v: 0 });
      vi.advanceTimersByTime(100);
      expect(queue.getQueue().map(item => item.id)).toEqual([1, 2]);

      expect(limits.admit({ id: 3, p: 0, v: 0 })).toBe(true);
      expect(queue.getQueue().map(item => item.id)).toEqual([1]);
    } finally {
      queue.clear();
      vi.useRealTimers();
    }
  });

  // Arrivals are kept in order: finding the oldest needs no pass over the queue, so evicting n
  // items from a full queue isn't quadratic
  test('with drop-oldest, evicts without copying the queue', () => {
    const queue = new ProcessQueue<Job>({ maxSize: Infinity });
    const limits = new QueueLimits(queue, { maxSize: 3, overflowStrategy: 'drop-oldest', emplace: false });
    recordEvents(queue, record => limits.observe(record));
    for (const id of [1, 2, 3])
      queue.queueItem({ id, p: 0, v: 0 });
    const getQueue = vi.spyOn(queue, 'getQueue');

    expect(limits.admit({ id: 4, p: 0, v: 0 })).toBe(true);
    queue.queueItem({ id: 4, p: 0, v: 0 });
    expect(limits.admit({ id: 5, p: 0, v: 0 })).toBe(true);
    expect(queue.getQueue().map(item => item.id).sort()).toEqual([3, 4]);
    expect(getQueue).toHaveBeenCalledTimes(1);
  });

  // ProcessQueue takes every expired item out of the queue, then emits 'expired' for each: a
  // listener of the first sees the others' arrivals still recorded. They must not hide a retry
  // that re-entered unrecorded, which is the oldest to evict.
  test("with drop-oldest, an 'expired' listener's add evicts a fired retry, as the reference does", () => {
    const scenario = (makeLimits: MakeLimits) => {
      vi.useFakeTimers({ toFake: ['Date', 'setTimeout', 'clearTimeout'] });
      try {
        const now = Date.now();
        const snapshot: Snapshot<Job> = {
          queue: [{ id: 1, p: 0, v: 0 }, { id: 2, p: 0, v: 0 }, { id: 3, p: 0, v: 0 }],
          itemState: [{ id: 1, attempts: 1, retryAt: now + 10 }, { id: 2, enqueuedAt: now - 1000 }, { id: 3, enqueuedAt: now - 1000 }],
        };
        const cfg: Config = { emplace: false, maxSize: 1, overflowStrategy: 'drop-oldest', concurrency: 1, maxRetries: 1, retryDelay: 10 };
        const queue = ProcessQueue.deserialize<Job>(snapshot, { maxSize: Infinity, ttl: 100 });
        const limits = makeLimits(queue, cfg);
        limits.restore(snapshot);
        recordEvents(queue, record => limits.observe(record));
        // Item 1's retry re-enters, with no record
        vi.advanceTimersByTime(10);
        let admitted: boolean | undefined;
        queue.once('expired', () => {
          admitted = limits.admit({ id: 4, p: 0, v: 0 });
        });
        queue.getNextItem();
        const after = queue.serialize();
        queue.clear();
        return { admitted, after };
      } finally {
        vi.useRealTimers();
      }
    };
    const expected = scenario((queue, cfg) => new ReferenceLimits(queue, cfg));
    expect(expected.admitted).toBe(true);
    expect(scenario((queue, cfg) => new QueueLimits(queue, cfg))).toEqual(expected);
  });

  // Every recorded arrival is a queued id; if one ever weren't, an eviction must still evict
  test('with drop-oldest, passes over an arrival whose id is not queued', () => {
    const queue = new ProcessQueue<Job>({ maxSize: Infinity });
    const limits = new QueueLimits(queue, { maxSize: 2, overflowStrategy: 'drop-oldest', emplace: false });
    limits.observe({ op: 'put', item: { id: 9 }, at: 0 });
    recordEvents(queue, record => limits.observe(record));
    queue.queueItem({ id: 1, p: 0, v: 0 });
    queue.queueItem({ id: 2, p: 0, v: 0 });

    expect(limits.admit({ id: 3, p: 0, v: 0 })).toBe(true);
    expect(queue.getQueue().map(item => item.id)).toEqual([2]);
  });

  test('with drop-oldest, refuses a new item when only retries fill the queue', async () => {
    vi.useFakeTimers({ toFake: ['Date', 'setTimeout', 'clearTimeout'] });
    const queue = new ProcessQueue<Job>({ maxSize: Infinity, maxRetries: 1, retryDelay: 100, worker: () => Promise.reject(new Error('x')) });
    try {
      const limits = new QueueLimits(queue, { maxSize: 1, overflowStrategy: 'drop-oldest', emplace: false });
      recordEvents(queue, record => limits.observe(record));
      queue.queueItem({ id: 1, p: 0, v: 0 });
      await flush();
      expect(limits.admit({ id: 2, p: 0, v: 0 })).toBe(false);
    } finally {
      queue.clear();
      vi.useRealTimers();
    }
  });

  // The count checks every retry against the queue: an add to a queue with room needs no lookups
  test('admits a new item without looking it up while the queue is under maxSize', () => {
    const queue = new ProcessQueue<Job>({ maxSize: Infinity });
    const limits = new QueueLimits(queue, { maxSize: 3, overflowStrategy: 'reject', emplace: false });
    recordEvents(queue, record => limits.observe(record));
    queue.queueItem({ id: 1, p: 0, v: 0 });
    const has = vi.spyOn(queue, 'has');
    const isProcessing = vi.spyOn(queue, 'isProcessing');

    expect(limits.admit({ id: 2, p: 0, v: 0 })).toBe(true);
    expect(has).not.toHaveBeenCalled();
    expect(isProcessing).not.toHaveBeenCalled();

    // At the limit, an id already queued is still told apart from a new one
    queue.queueItem({ id: 2, p: 0, v: 0 });
    queue.queueItem({ id: 3, p: 0, v: 0 });
    expect(limits.admit({ id: 3, p: 0, v: 1 })).toBe(true);
    expect(() => limits.admit({ id: 4, p: 0, v: 0 })).toThrow('Queue size limit reached');
  });

  test('restores awaiting retries from a snapshot', () => {
    const queue = new ProcessQueue<Job>({ maxSize: Infinity });
    const limits = new QueueLimits(queue, { maxSize: 1, overflowStrategy: 'reject', emplace: false });
    limits.restore({ queue: [{ id: 1, p: 0, v: 0 }], itemState: [{ id: 1, attempts: 1, retryAt: Date.now() + 60000 }] });
    expect(() => limits.admit({ id: 2, p: 0, v: 0 })).toThrow('Queue size limit reached');
  });
});
