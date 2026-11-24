// Crash testing: generated workloads on the in-memory file system crash after any file operation,
// at any point of open, compaction or close too. The disk then restarts with what a crash may
// leave, and the reopened queue must keep the delivery guarantees.
import type { ItemID, OverflowStrategy } from '@mdaemon/process-queue';
import fc from 'fast-check';
import { readCheckpoint } from './internal/checkpoint';
import type { Lease, PersistentQueue, PersistentQueueOptions } from './persistentQueue';
import { MemoryFileSystem, lostStart, tornWrite, zeroFilled, type CrashOutcome } from './testing/memoryFileSystem';
import { QUEUE_DIR, controlledWorker, openQueue, settle, type Job } from './testHelpers';

interface Config {
  platform: 'linux' | 'win32';
  /** Without a worker, the queue is pull-only: items move only through take() */
  worker: boolean;
  emplace: boolean;
  comparator: boolean;
  concurrency: number;
  maxRetries: number;
  retryDelay: number;
  processingTimeout: number;
  ttl: number;
  maxSize: number;
  overflowStrategy: OverflowStrategy;
}

type Command =
  | { type: 'add'; id: number; p: number }
  | { type: 'addMany'; ids: number[] }
  | { type: 'remove'; id: number }
  | { type: 'settle'; index: number; ok: boolean }
  | { type: 'advance'; ms: number }
  | { type: 'pause' | 'resume' | 'clear' | 'clearDead' | 'compact' }
  // The pull API: take, then ack or release a lease
  | { type: 'take' }
  | { type: 'ack' | 'release'; index: number };

const config: fc.Arbitrary<Config> = fc.record({
  platform: fc.constantFrom<Config['platform']>('linux', 'win32'),
  worker: fc.oneof({ arbitrary: fc.constant(true), weight: 3 }, { arbitrary: fc.constant(false), weight: 1 }),
  emplace: fc.boolean(),
  comparator: fc.boolean(),
  concurrency: fc.integer({ min: 1, max: 3 }),
  maxRetries: fc.integer({ min: 0, max: 2 }),
  retryDelay: fc.constantFrom(0, 20),
  processingTimeout: fc.constantFrom(0, 30),
  ttl: fc.constantFrom(0, 60),
  maxSize: fc.oneof(fc.constant(Infinity), fc.integer({ min: 2, max: 6 })),
  overflowStrategy: fc.constantFrom<OverflowStrategy>('reject', 'drop-oldest', 'drop-newest'),
});

const id = fc.integer({ min: 1, max: 8 });
const command: fc.Arbitrary<Command> = fc.oneof(
  { arbitrary: fc.record({ type: fc.constant('add' as const), id, p: fc.integer({ min: 0, max: 2 }) }), weight: 8 },
  { arbitrary: fc.record({ type: fc.constant('addMany' as const), ids: fc.array(id, { minLength: 1, maxLength: 3 }) }), weight: 2 },
  { arbitrary: fc.record({ type: fc.constant('remove' as const), id }), weight: 1 },
  { arbitrary: fc.record({ type: fc.constant('settle' as const), index: fc.nat(), ok: fc.boolean() }), weight: 8 },
  { arbitrary: fc.record({ type: fc.constant('advance' as const), ms: fc.integer({ min: 1, max: 40 }) }), weight: 3 },
  { arbitrary: fc.constantFrom(...(['pause', 'resume', 'clear', 'clearDead', 'compact'] as const)).map(type => ({ type })), weight: 3 },
  { arbitrary: fc.constant({ type: 'take' as const }), weight: 3 },
  { arbitrary: fc.record({ type: fc.constantFrom('ack' as const, 'release' as const), index: fc.nat() }), weight: 3 },
);

/** The file operation the crash comes after: about 20 belong to open, the rest to the workload */
const crashPoint = fc.oneof({ arbitrary: fc.nat({ max: 25 }), weight: 1 }, { arbitrary: fc.integer({ min: 20, max: 100 }), weight: 3 });

/** What a crash leaves beyond what was synced */
const outcome: fc.Arbitrary<CrashOutcome> = fc.record({
  metadata: fc.oneof(fc.constant(0), fc.integer({ min: 1, max: 5 }), fc.constant(Infinity)),
  data: fc.constantFrom('synced', 'torn', 'zero', 'current', 'lostStart'),
}).map(({ metadata, data }) => ({
  metadata,
  data: { synced: undefined, torn: tornWrite(0.5), zero: zeroFilled, current: tornWrite(1), lostStart: lostStart(0.5) }[data],
}));

/**
 * What the guarantees say must hold after a crash, from the queue's events. The test's listeners
 * run after the recorder's, so each event's record is already appended when they see it.
 */
class Expectations {
  /** Events seen so far; a durability wait that began at seq m makes every event up to m durable */
  seq = 0;
  durableUpTo = 0;
  /** Ids an add made durable that nothing may have removed since: queued, or dead-lettered */
  readonly mustSurvive = new Set<ItemID>();
  /** Ids put since anything removed them, waiting for their add to resolve */
  readonly candidates = new Set<ItemID>();
  /** Ids that failed since the last clearDeadLetterQueue() */
  readonly failed = new Set<ItemID>();
  /** Each finished id's done event, until it is put again */
  readonly done = new Map<ItemID, number>();
  /** Retry attempts seen per id, since anything made ProcessQueue forget them */
  readonly attempts = new Map<ItemID, { attempt: number; seq: number }[]>();

  /** Once the disk has crashed, nothing more can reach it: later events change no expectation */
  constructor(private readonly crashed: () => boolean) {}

  watch(queue: PersistentQueue<Job>): void {
    const on: PersistentQueue<Job>['on'] = (event, handler) => {
      queue.on(event, ((...args: unknown[]) => {
        if (!this.crashed())
          (handler as (...a: unknown[]) => void)(...args);
      }) as typeof handler);
    };
    on('added', item => {
      this.seq++;
      this.candidates.add(item.id);
      this.done.delete(item.id);
    });
    on('done', item => {
      this.seq++;
      if (!item)
        return;
      this.forget(item.id);
      this.done.set(item.id, this.seq);
    });
    on('removed', item => { this.seq++; this.forget(item.id); });
    on('expired', item => { this.seq++; this.forget(item.id); });
    // A timed-out item comes back either way: durably in process, or queued again
    on('timeout', item => { this.seq++; this.attempts.delete(item.id); });
    on('failed', item => {
      this.seq++;
      this.failed.add(item.id);
      this.attempts.delete(item.id);
    });
    on('error', (item, _error, retry) => {
      this.seq++;
      if (!retry)
        return;
      const seen = this.attempts.get(item.id) ?? [];
      seen.push({ attempt: retry.attempt, seq: this.seq });
      this.attempts.set(item.id, seen);
    });
  }

  /** The queued copy may legitimately be gone */
  forget(itemId: ItemID): void {
    this.mustSurvive.delete(itemId);
    this.candidates.delete(itemId);
    this.attempts.delete(itemId);
  }

  /** Runs a call that resolves once its changes are durable, and records what it proved */
  async durable<V>(call: () => Promise<V>, resolved?: (value: V) => void): Promise<void> {
    const mark = this.seq;
    let value: V;
    try {
      value = await call();
    } catch {
      return;
    }
    this.durableUpTo = Math.max(this.durableUpTo, mark);
    resolved?.(value);
  }

  /**
   * A worker started on `itemId`. The queue runs it only once its take is on disk, so the disk
   * knows the item: it must survive until something removes it, even if its add hasn't resolved.
   */
  started(itemId: ItemID): void {
    if (!this.crashed())
      this.mustSurvive.add(itemId);
  }

  /** An add of `itemId` resolved true: its put is durable, unless something removed it meanwhile */
  added(itemId: ItemID): void {
    if (this.candidates.has(itemId))
      this.mustSurvive.add(itemId);
  }

  clear(): void {
    this.mustSurvive.clear();
    this.candidates.clear();
    this.attempts.clear();
  }

  clearDead(): void {
    this.failed.forEach(itemId => this.mustSurvive.delete(itemId));
    this.failed.clear();
  }

  /** Ids whose completion is durable: they must not be queued or in process again */
  mustBeGone(): ItemID[] {
    return [...this.done].filter(([, seq]) => seq <= this.durableUpTo).map(([itemId]) => itemId);
  }

  /** The highest durable attempt count per id */
  floors(): Map<ItemID, number> {
    const floors = new Map<ItemID, number>();
    this.attempts.forEach((seen, itemId) => {
      const durable = seen.filter(entry => entry.seq <= this.durableUpTo).map(entry => entry.attempt);
      if (durable.length > 0)
        floors.set(itemId, Math.max(...durable));
    });
    return floors;
  }
}

async function crashAndCheck(cfg: Config, commands: Command[], crashAt: number, crash: CrashOutcome) {
  const fs = new MemoryFileSystem({ platform: cfg.platform });
  const { runs, worker: controlled } = controlledWorker();
  const leases: Lease<Job>[] = [];
  const expect_ = new Expectations(() => fs.crashed);
  const worker = (item: Job) => {
    expect_.started(item.id);
    return controlled(item);
  };
  const options: Partial<PersistentQueueOptions<Job>> = {
    worker: cfg.worker ? worker : undefined,
    emplace: cfg.emplace,
    comparator: cfg.comparator ? (a, b) => (a.p ?? 0) - (b.p ?? 0) : undefined,
    concurrency: cfg.concurrency,
    maxRetries: cfg.maxRetries,
    retryDelay: cfg.retryDelay,
    processingTimeout: cfg.processingTimeout,
    ttl: cfg.ttl,
    maxSize: cfg.maxSize,
    overflowStrategy: cfg.overflowStrategy,
  };
  fs.crashAfter(crashAt);

  let queue: PersistentQueue<Job> | undefined;
  try {
    queue = await openQueue(fs, options, { lock: { sleep: async () => undefined } });
  } catch {
    // The crash came during open
  }
  if (queue) {
    expect_.watch(queue);
    const pending: Promise<void>[] = [];
    const live = queue;
    for (const step of commands) {
      if (fs.crashed)
        break;
      try {
        switch (step.type) {
          case 'add':
            pending.push(expect_.durable(() => live.add({ id: step.id, p: step.p }), added => {
              if (added)
                expect_.added(step.id);
            }));
            break;
          case 'addMany':
            pending.push(expect_.durable(() => live.addMany(step.ids.map(itemId => ({ id: itemId }))), results => {
              step.ids.forEach((itemId, index) => {
                if (results[index])
                  expect_.added(itemId);
              });
            }));
            break;
          case 'remove':
            expect_.forget(step.id);
            pending.push(expect_.durable(() => live.remove(step.id)));
            break;
          case 'settle':
            if (runs.length > 0) {
              const [run] = runs.splice(step.index % runs.length, 1);
              if (step.ok)
                run.resolve();
              else
                run.reject(new Error('worker failed'));
            }
            break;
          case 'advance':
            vi.advanceTimersByTime(step.ms);
            break;
          case 'pause':
            live.pause();
            break;
          case 'resume':
            live.resume();
            break;
          case 'clear':
            expect_.clear();
            pending.push(expect_.durable(() => live.clear()));
            break;
          case 'clearDead':
            expect_.clearDead();
            pending.push(expect_.durable(() => live.clearDeadLetterQueue()));
            break;
          case 'compact':
            pending.push(expect_.durable(() => live.compact()));
            break;
          // Its take is on disk once take() resolves: it must survive, as a worker's item must
          case 'take':
            pending.push(expect_.durable(() => live.take(), lease => {
              if (!lease)
                return;
              expect_.started(lease.item.id);
              leases.push(lease);
            }));
            break;
          case 'ack':
          case 'release':
            if (leases.length > 0) {
              const [lease] = leases.splice(step.index % leases.length, 1);
              // A release counts no failure: ProcessQueue forgets the item's attempts, as on a timeout
              if (step.type === 'release')
                expect_.attempts.delete(lease.item.id);
              pending.push(expect_.durable(() => (step.type === 'ack' ? lease.ack() : lease.release())));
            }
            break;
        }
      } catch {
        // A call on a queue that has failed or closed
      }
      await settle();
    }
    await Promise.all(pending);
    if (!fs.crashed)
      fs.crash();
    // Let the crashed queue fail and close, so nothing of it lingers
    runs.forEach(run => run.resolve());
    await queue.close().catch(() => undefined);
  }

  // A torn or zero-filled tail, or a half-finished compaction, is always recoverable
  const disk = fs.restart(crash);
  // A crash between creating the lock and syncing its pid leaves it empty; with fake timers, its
  // grace period mustn't wait on setTimeout
  const recovered = await openQueue(disk, { ...options, paused: true }, { lock: { sleep: async () => undefined } });
  try {
    // What recovery restored, as open wrote it to the new checkpoint: the queue there includes items
    // awaiting a retry, which getQueue() leaves out (as ProcessQueue's does)
    const { snapshot } = (await readCheckpoint(disk, QUEUE_DIR))!;
    const restored = snapshot as { queue: Job[]; inProcess: Job[]; deadLetterQueue: Job[]; itemState: { id: ItemID; attempts?: number }[] };
    // open puts interrupted items back in the queue
    expect(restored.inProcess).toEqual([]);
    const queued = restored.queue.map(item => item.id);
    const dead = restored.deadLetterQueue.map(item => item.id);
    expect(new Set(queued).size).toBe(queued.length);
    for (const itemId of expect_.mustSurvive) {
      expect([...queued, ...dead], `resolved add of ${itemId}`).toContain(itemId);
    }
    for (const itemId of expect_.mustBeGone()) {
      expect(queued, `durably finished ${itemId}`).not.toContain(itemId);
    }
    const attempts = new Map(restored.itemState.map(state => [state.id, state.attempts ?? 0]));
    for (const [itemId, floor] of expect_.floors()) {
      if (queued.includes(itemId))
        expect(attempts.get(itemId) ?? 0, `attempts of ${itemId}`).toBeGreaterThanOrEqual(floor);
    }
  } finally {
    await recovered.close();
  }
}

describe('a crash at any point', () => {
  beforeEach(() => {
    vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout', 'setInterval', 'clearInterval', 'Date'] });
  });

  afterEach(() => {
    vi.useRealTimers();
  });

  test('keeps every resolved add, never brings back a durably finished item, and never lowers attempts', async () => {
    await fc.assert(
      fc.asyncProperty(config, fc.array(command, { maxLength: 40, size: 'max' }), crashPoint, outcome, crashAndCheck),
      // CRASH_SEED and CRASH_PATH replay a counterexample fast-check reported
      {
        numRuns: Number(process.env.CRASH_RUNS ?? 300),
        ...(process.env.CRASH_SEED && { seed: Number(process.env.CRASH_SEED), path: process.env.CRASH_PATH }),
      },
    );
  }, 300000);
});
