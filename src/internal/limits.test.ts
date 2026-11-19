// QueueLimits enforces maxSize and overflowStrategy outside ProcessQueue, so the wrapper can queue
// a timed-out item past the limit. Differential tests check that it admits, refuses and evicts
// exactly as ProcessQueue's own queueItem does.
import ProcessQueue, { type OverflowStrategy, type ProcessQueueOptions } from '@mdaemon/process-queue';
import fc from 'fast-check';
import { QueueLimits } from './limits';
import { recordEvents } from './records';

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
}

type Command =
  | { type: 'add'; id: number; p: number }
  | { type: 'remove'; id: number }
  | { type: 'settle'; index: number; ok: boolean }
  | { type: 'advance'; ms: number }
  | { type: 'pause' | 'resume' | 'clear' | 'restore' };

const config: fc.Arbitrary<Config> = fc.record({
  emplace: fc.boolean(),
  comparator: fc.option(fc.constant(byPriority), { nil: undefined }),
  maxSize: fc.integer({ min: 1, max: 4 }),
  overflowStrategy: fc.constantFrom<OverflowStrategy>('reject', 'drop-oldest', 'drop-newest'),
  concurrency: fc.integer({ min: 1, max: 2 }),
  maxRetries: fc.integer({ min: 0, max: 2 }),
  retryDelay: fc.constantFrom(0, 20),
// A retry that re-enters by its timer has no recorded arrival, so drop-oldest may pick another
// victim than ProcessQueue does (a documented difference): only compare it without timers
}).map(cfg => (cfg.retryDelay > 0 && cfg.overflowStrategy === 'drop-oldest' ? { ...cfg, overflowStrategy: 'reject' as const } : cfg));

const id = fc.integer({ min: 1, max: 6 });
const command: fc.Arbitrary<Command> = fc.oneof(
  { arbitrary: fc.record({ type: fc.constant('add' as const), id, p: fc.integer({ min: 0, max: 2 }) }), weight: 8 },
  { arbitrary: fc.record({ type: fc.constant('remove' as const), id }), weight: 1 },
  { arbitrary: fc.record({ type: fc.constant('settle' as const), index: fc.nat(), ok: fc.boolean() }), weight: 5 },
  { arbitrary: fc.record({ type: fc.constant('advance' as const), ms: fc.integer({ min: 1, max: 30 }) }), weight: 2 },
  { arbitrary: fc.constantFrom(...(['pause', 'resume', 'clear', 'restore'] as const)).map(type => ({ type })), weight: 3 },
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

async function compare(cfg: Config, commands: Command[]) {
  const reference = harness({ ...cfg });
  const limited = harness({ ...cfg, maxSize: Infinity });
  let plain = new ProcessQueue<Job>(reference.options);
  let inner = new ProcessQueue<Job>(limited.options);
  let limits = new QueueLimits(inner, cfg);
  const attach = () => recordEvents(inner, record => limits.observe(record));
  attach();
  let version = 0;

  for (const step of commands) {
    switch (step.type) {
      case 'add': {
        const item = { id: step.id, p: step.p, v: version++ };
        const expected = attempt(() => plain.queueItem({ ...item }));
        const actual = attempt(() => limits.admit(item) && inner.queueItem({ ...item }));
        expect(actual).toEqual(expected);
        break;
      }
      case 'remove':
        expect(inner.removeFromQueue(step.id)).toBe(plain.removeFromQueue(step.id));
        break;
      case 'settle':
        for (const { runs } of [reference, limited]) {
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
        plain.pause();
        inner.pause();
        break;
      case 'resume':
        plain.resume();
        inner.resume();
        break;
      case 'clear':
        plain.clear();
        inner.clear();
        limits.observe({ op: 'clear' });
        break;
      // A restart: both queues come back from their own snapshots, paused, as open() leaves them
      case 'restore': {
        reference.runs.length = 0;
        limited.runs.length = 0;
        const snapshot = inner.serialize();
        const plainSnapshot = plain.serialize();
        // The old queues are gone, as after a restart: their retry timers must not fire
        plain.clear();
        inner.clear();
        plain = ProcessQueue.deserialize(plainSnapshot, reference.options);
        inner = ProcessQueue.deserialize(snapshot, limited.options);
        limits = new QueueLimits(inner, cfg);
        limits.restore(snapshot);
        attach();
        break;
      }
    }
    expect(inner.serialize()).toEqual(plain.serialize());
  }
  plain.clear();
  inner.clear();
}

describe('QueueLimits', () => {
  test('admits, refuses and evicts as ProcessQueue does', async () => {
    await fc.assert(fc.asyncProperty(config, fc.array(command, { maxLength: 50, size: 'max' }), async (cfg, commands) => {
      vi.useFakeTimers({ toFake: ['Date', 'setTimeout', 'clearTimeout'] });
      try {
        await compare(cfg, commands);
      } finally {
        vi.useRealTimers();
      }
    }), { numRuns: 500 });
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

  test('restores awaiting retries from a snapshot', () => {
    const queue = new ProcessQueue<Job>({ maxSize: Infinity });
    const limits = new QueueLimits(queue, { maxSize: 1, overflowStrategy: 'reject', emplace: false });
    limits.restore({ queue: [{ id: 1, p: 0, v: 0 }], itemState: [{ id: 1, attempts: 1, retryAt: Date.now() + 60000 }] });
    expect(() => limits.admit({ id: 2, p: 0, v: 0 })).toThrow('Queue size limit reached');
  });
});
