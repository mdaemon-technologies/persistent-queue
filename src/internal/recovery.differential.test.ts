// Differential tests: a live ProcessQueue runs generated commands while recordEvents writes its
// records; after every command, recovering from the last checkpoint and the records since must
// give the state ProcessQueue's own serialize() reports, and deserialize must accept it.
import ProcessQueue, { type ItemID, type ItemState, type OverflowStrategy, type Snapshot } from '@mdaemon/process-queue';
import fc from 'fast-check';
import { recordEvents, type JournalRecord } from './records';
import { recover } from './recovery';

type Job = { id: number; p: number; v: number };

interface Config {
  emplace: boolean;
  comparator?: (a: Job, b: Job) => number;
  maxSize: number;
  overflowStrategy: OverflowStrategy;
  concurrency: number;
  maxRetries: number;
  retryDelay: number | ((attempt: number) => number);
  ttl: number;
  processingTimeout: number;
  maxDeadLetterSize: number;
}

type Command =
  | { type: 'add'; id: number; p: number }
  | { type: 'remove'; id: number }
  | { type: 'settle'; index: number; ok: boolean }
  | { type: 'advance'; ms: number }
  | { type: 'timeouts' | 'overrun' | 'pause' | 'resume' | 'clear' | 'clearDead' | 'checkpoint' }
  // The pull API, as PersistentQueue does it: take items, then ack or release one
  | { type: 'take'; count: number }
  | { type: 'ackTaken' | 'releaseTaken'; index: number };

const byPriority = (a: Job, b: Job) => a.p - b.p;

const config: fc.Arbitrary<Config> = fc.record({
  emplace: fc.boolean(),
  comparator: fc.option(fc.constant(byPriority), { nil: undefined }),
  maxSize: fc.oneof(fc.constant(Infinity), fc.integer({ min: 1, max: 5 })),
  overflowStrategy: fc.constantFrom<OverflowStrategy>('reject', 'drop-oldest', 'drop-newest'),
  concurrency: fc.integer({ min: 1, max: 3 }),
  maxRetries: fc.integer({ min: 0, max: 2 }),
  retryDelay: fc.constantFrom<Config['retryDelay']>(0, 20, attempt => (attempt % 2 === 1 ? 15 : 0)),
  ttl: fc.constantFrom(0, 60),
  processingTimeout: fc.constantFrom(0, 30),
  maxDeadLetterSize: fc.constantFrom(0, 2, 1000),
});

const id = fc.integer({ min: 1, max: 6 });
const simple = (type: 'timeouts' | 'overrun' | 'pause' | 'resume' | 'clear' | 'clearDead' | 'checkpoint', weight: number) =>
  ({ arbitrary: fc.constant({ type }), weight });

// Weighted so that the rarer paths come up often: a failure while paused (a requeued item's
// position shows only then), and a retried item timing out (its attempts are forgotten)
const command: fc.Arbitrary<Command> = fc.oneof(
  { arbitrary: fc.record({ type: fc.constant('add' as const), id, p: fc.integer({ min: 0, max: 2 }) }), weight: 8 },
  { arbitrary: fc.record({ type: fc.constant('remove' as const), id }), weight: 1 },
  { arbitrary: fc.record({ type: fc.constant('settle' as const), index: fc.nat(), ok: fc.boolean() }), weight: 8 },
  { arbitrary: fc.record({ type: fc.constant('advance' as const), ms: fc.integer({ min: 1, max: 50 }) }), weight: 3 },
  simple('overrun', 3),
  simple('pause', 3),
  simple('resume', 2),
  simple('timeouts', 1),
  simple('clear', 1),
  simple('clearDead', 1),
  simple('checkpoint', 2),
  { arbitrary: fc.record({ type: fc.constant('take' as const), count: fc.integer({ min: 1, max: 2 }) }), weight: 3 },
  { arbitrary: fc.record({ type: fc.constantFrom('ackTaken' as const, 'releaseTaken' as const), index: fc.nat() }), weight: 3 },
);

const clone = <T>(value: T): T => JSON.parse(JSON.stringify(value));
// Lets worker results, which ProcessQueue handles in promise callbacks, take effect
const flush = () => new Promise(resolve => setImmediate(resolve));

const statesOf = (snapshot: Snapshot<Job>) => new Map((snapshot.itemState ?? []).map(state => [state.id, state]));
const sortedIds = (items: Job[]) => items.map(item => item.id).sort((a, b) => a - b);
const byId = (items: Job[]) => new Map(items.map(item => [item.id, item]));

/**
 * Compares the recovered snapshot with ProcessQueue's own. Ids in `fired` are retries whose
 * timers fired with no record: only their position, and a leftover retryAt, may differ.
 */
function expectSameState(recovered: Required<Snapshot<Job>>, actual: Required<Snapshot<Job>>, fired: ReadonlySet<ItemID>, cfg: Config) {
  expect(recovered.inProcess).toEqual(actual.inProcess);
  expect(recovered.deadLetterQueue).toEqual(actual.deadLetterQueue);
  expect(sortedIds(recovered.queue)).toEqual(sortedIds(actual.queue));
  expect(byId(recovered.queue)).toEqual(byId(actual.queue));

  const recoveredStates = statesOf(recovered);
  const actualStates = statesOf(actual);
  for (const { id } of [...actual.queue, ...actual.inProcess]) {
    const want: Partial<ItemState> = actualStates.get(id) ?? { id };
    const got: Partial<ItemState> = recoveredStates.get(id) ?? { id };
    if (fired.has(id)) {
      expect({ ...got, retryAt: undefined }).toEqual({ ...want, retryAt: undefined });
    } else {
      expect(got).toEqual(want);
    }
  }

  // Order: the retries awaiting their timers, then the ready items, leaving out the fired ones
  const order = (snapshot: Snapshot<Job>, states: Map<ItemID, ItemState>) => {
    const ids = snapshot.queue.map(item => item.id).filter(id => !fired.has(id));
    return [ids.filter(id => states.get(id)?.retryAt !== undefined), ids.filter(id => states.get(id)?.retryAt === undefined)];
  };
  // With emplace and a comparator, updates in place leave the queue unsorted, so where the
  // fired retries sit changes where later items go
  if (!(cfg.emplace && cfg.comparator && fired.size > 0)) {
    expect(order(recovered, recoveredStates)).toEqual(order(actual, actualStates));
  }
}

/**
 * Restores a recovered snapshot as PersistentQueue.open does: interrupted items (a worker's or a
 * taker's) go back to the front of the queue, and the inner queue has no maxSize, since takers can
 * hold any number of items
 */
function restore(recovered: Required<Snapshot<Job>>, cfg: Config) {
  const moved = { ...recovered, queue: [...recovered.inProcess, ...recovered.queue], inProcess: [] };
  return ProcessQueue.deserialize(moved, { ...cfg, maxSize: Infinity, worker: () => undefined });
}

/** Runs the commands, checking recovery after each; returns the last checkpoint and records */
async function run(cfg: Config, commands: Command[]) {
  const runs: { resolve: () => void; reject: (error: Error) => void }[] = [];
  const queue = new ProcessQueue<Job>({
    ...cfg,
    worker: () => new Promise<void>((resolve, reject) => { runs.push({ resolve, reject }); }),
  });
  let records: JournalRecord[] = [];
  let checkpoint: Snapshot<Job> | undefined;
  // A released item's ack isn't recorded: the put that follows stands for both
  let releasing: ItemID | undefined;
  recordEvents(queue, record => {
    if (record.op === 'ack' && record.id === releasing)
      return;
    records.push(clone(record));
  });
  /** Items taken with the pull API, still in process */
  const taken = new Map<ItemID, Job>();
  queue.on('done', item => {
    if (item)
      taken.delete(item.id);
    else
      taken.clear();
  });
  queue.on('timeout', item => {
    taken.delete(item.id);
  });
  // The wrapper's duty: queue a timed-out item again, or record that it couldn't
  queue.on('timeout', item => {
    let queued = false;
    try {
      queued = queue.queueItem(item);
    } catch {
      // A full queue with 'reject'
    }
    if (!queued)
      records.push({ op: 'release', id: item.id });
  });

  const fired = new Set<ItemID>();
  const awaitingIds = () => new Set((queue.serialize().itemState).filter(state => state.retryAt !== undefined).map(state => state.id));
  let version = 0;

  for (const step of commands) {
    switch (step.type) {
      case 'add':
        try {
          queue.queueItem({ id: step.id, p: step.p, v: version++ });
        } catch {
          // A full queue with 'reject'
        }
        break;
      case 'take':
        // ProcessQueue's processBatch, which takeMany() calls
        queue.processBatch(step.count).forEach(item => taken.set(item.id, item));
        break;
      case 'ackTaken':
      case 'releaseTaken': {
        const ids = [...taken.keys()];
        if (ids.length === 0)
          break;
        const id = ids[step.index % ids.length];
        const item = taken.get(id)!;
        taken.delete(id);
        if (step.type === 'ackTaken') {
          queue.doneProcessing(id);
        } else {
          releasing = id;
          queue.doneProcessing(id);
          releasing = undefined;
          // This queue enforces maxSize itself, unlike PersistentQueue's, so the item can be refused:
          // record the release on its own then, as the timeout listener does
          let queued = false;
          try {
            queued = queue.queueItem(item);
          } catch {
            // A full queue with 'reject'
          }
          if (!queued)
            records.push({ op: 'release', id });
        }
        break;
      }
      case 'remove':
        queue.removeFromQueue(step.id);
        break;
      case 'settle':
        if (runs.length > 0) {
          const [settled] = runs.splice(step.index % runs.length, 1);
          if (step.ok)
            settled.resolve();
          else
            settled.reject(new Error('worker failed'));
          await flush();
        }
        break;
      case 'advance': {
        const before = awaitingIds();
        vi.advanceTimersByTime(step.ms);
        before.forEach(awaiting => {
          if (queue.has(awaiting))
            fired.add(awaiting);
        });
        await flush();
        break;
      }
      case 'timeouts':
        queue.checkProcessingTimeouts();
        break;
      // Every run so far overruns the processing timeout, as the wrapper's timer would find
      case 'overrun': {
        const before = awaitingIds();
        vi.advanceTimersByTime(cfg.processingTimeout + 1);
        before.forEach(awaiting => {
          if (queue.has(awaiting))
            fired.add(awaiting);
        });
        queue.checkProcessingTimeouts();
        await flush();
        break;
      }
      case 'pause':
        queue.pause();
        break;
      case 'resume':
        queue.resume();
        break;
      // The wrapper records these itself, before calling ProcessQueue
      case 'clear':
        taken.clear();
        records.push({ op: 'clear' });
        queue.clear();
        break;
      case 'clearDead':
        records.push({ op: 'clearDead' });
        queue.clearDeadLetterQueue();
        break;
      // As compaction does: a snapshot, and the records after it in a new journal
      case 'checkpoint':
        checkpoint = clone(queue.serialize());
        records = [];
        break;
    }
    // A fired retry is certain again once it leaves the queue
    fired.forEach(firedId => {
      if (!queue.has(firedId))
        fired.delete(firedId);
    });

    const recovered = recover<Job>({
      checkpoint: checkpoint && { file: 'checkpoint', snapshot: clone(checkpoint) },
      journals: [{ file: 'journal', records: clone(records) }],
      options: cfg,
    });
    expectSameState(recovered, clone(queue.serialize()), fired, cfg);
    expect(() => restore(recovered, cfg)).not.toThrow();
  }
  queue.clear();
  return { checkpoint, records };
}

describe('recover, against a live ProcessQueue', () => {
  beforeEach(() => {
    vi.useFakeTimers({ toFake: ['Date', 'setTimeout', 'clearTimeout'], now: 1_000_000 });
  });

  afterEach(() => {
    vi.useRealTimers();
  });

  test('rebuilds the state serialize() reports, after every command', async () => {
    await fc.assert(fc.asyncProperty(config, fc.array(command, { maxLength: 60, size: 'max' }), async (cfg, commands) => {
      vi.setSystemTime(1_000_000);
      await run(cfg, commands);
    }), { numRuns: 600 });
  }, 120000);

  // A crash can cut the journal after any record
  test('rebuilds a state deserialize accepts from every prefix of the records', async () => {
    await fc.assert(fc.asyncProperty(config, fc.array(command, { maxLength: 60, size: 'max' }), async (cfg, commands) => {
      vi.setSystemTime(1_000_000);
      const { checkpoint, records } = await run(cfg, commands);
      for (let cut = 0; cut <= records.length; cut++) {
        const recovered = recover<Job>({
          checkpoint: checkpoint && { file: 'checkpoint', snapshot: clone(checkpoint) },
          journals: [{ file: 'journal', records: records.slice(0, cut) }],
          options: cfg,
        });
        expect(() => restore(recovered, cfg)).not.toThrow();
      }
    }), { numRuns: 200 });
  }, 120000);
});
