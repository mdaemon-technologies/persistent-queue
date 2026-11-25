import { dirname, join, resolve } from 'node:path';
import { setFlagsFromString } from 'node:v8';
import { runInNewContext } from 'node:vm';
import PersistentQueue, { FORMAT_VERSION, PersistentQueue as Named } from './persistentQueue';
import { readCheckpoint } from './internal/checkpoint';
import { encodeJson, encodeRecord } from './internal/codec';
import { MAX_LINE_BYTES } from './internal/format';
import { CHECKPOINT } from './internal/layout';
import { MemoryFileSystem, fsError, lostStart } from './testing/memoryFileSystem';
import { QUEUE_DIR, controlledWorker, listing, lockFiles, openQueue, settle, type Job } from './testHelpers';

describe('FORMAT_VERSION', () => {
  // Each change to the checkpoint or journal format bumps it, and the queue refuses directories in a newer format
  // 1.0.0 writes format 2, a checkpoint of many records; 0.1.0 wrote format 1, which 1.0.0 still reads
  test('is format 2', () => {
    expect(FORMAT_VERSION).toBe(2);
  });
});

describe('exports', () => {
  test('the class is the default export and a named one', () => {
    expect(Named).toBe(PersistentQueue);
    expect(typeof PersistentQueue.open).toBe('function');
  });
});

describe('PersistentQueue', () => {
  let fs: MemoryFileSystem;

  beforeEach(() => {
    fs = new MemoryFileSystem();
  });

  describe('open', () => {
    test('makes a new queue directory durably, with checkpoint 0, journal 0 and the lock', async () => {
      const queue = await openQueue(fs);
      expect(await listing(fs)).toEqual(['checkpoint', 'journal.0.log', 'lock.<token>']);
      // The lock too: a stale one is taken over
      expect(await listing(fs.restart())).toEqual(['checkpoint', 'journal.0.log', 'lock.<token>']);
      await queue.close();
    });

    test('starts processing, unless opened paused', async () => {
      const { runs, worker } = controlledWorker();
      const paused = await openQueue(fs, { worker, paused: true });
      await paused.add({ id: 1 });
      await settle();
      expect(runs).toEqual([]);
      paused.resume();
      await settle();
      expect(runs.map(run => run.item)).toEqual([{ id: 1 }]);
      runs[0].resolve();
      await paused.close();
    });
  });

  describe('add', () => {
    test('resolves once the item is on disk, and a crash after that keeps it', async () => {
      const queue = await openQueue(fs, { paused: true });
      expect(await queue.add({ id: 1, n: 5 })).toBe(true);
      fs.crash();

      const after = await openQueue(fs.restart(), { paused: true });
      expect(after.getQueue()).toEqual([{ id: 1, n: 5 }]);
      await after.close();
    });

    test('stores the JSON form of the item, so memory and disk agree', async () => {
      const queue = await openQueue(fs, { paused: true });
      const when = new Date(0);
      await queue.add({ id: 1, when, skip: undefined } as unknown as Job);
      expect(queue.getQueue()).toEqual([{ id: 1, when: when.toJSON() }]);
      await queue.close();
    });

    test.each([
      ['an item JSON cannot encode', { id: 1, n: 1n }],
      ['an item without an id', { n: 1 }],
      ['an item whose id JSON turns into null', { id: Infinity }],
      ['something that is not an object', 5],
    ])('rejects %s with a TypeError, and writes nothing', async (_, item) => {
      const queue = await openQueue(fs, { paused: true });
      const before = fs.contents(join(QUEUE_DIR, 'journal.0.log'));
      await expect(queue.add(item as any)).rejects.toBeInstanceOf(TypeError);
      expect(fs.contents(join(QUEUE_DIR, 'journal.0.log'))).toBe(before);
      await queue.close();
    });

    test('returns what ProcessQueue returns: false for an id that is in process', async () => {
      const { runs, worker } = controlledWorker();
      const queue = await openQueue(fs, { worker });
      await queue.add({ id: 1 });
      await settle();
      expect(await queue.add({ id: 1, n: 2 })).toBe(false);
      runs[0].resolve();
      await queue.close();
    });

    test('keeps a copy: changing the object afterwards changes nothing', async () => {
      const queue = await openQueue(fs, { paused: true });
      const item = { id: 1, n: 1 };
      await queue.add(item);
      item.n = 2;
      expect(queue.getQueue()).toEqual([{ id: 1, n: 1 }]);
      await queue.close();
    });

    // Checking an item makes its JSON; its put record reuses it rather than encode the item again
    test('add and addMany encode each item as JSON once', async () => {
      const queue = await openQueue(fs, { paused: true });
      const items = [{ id: 1, n: 1 }, { id: 2, n: 2 }, { id: 3, n: 3 }];
      const stringify = vi.spyOn(JSON, 'stringify');
      try {
        await queue.add(items[0]);
        await queue.addMany(items.slice(1));
        const calls = stringify.mock.calls.map(([value]) => value);
        expect(calls.filter(value => items.includes(value))).toEqual(items);
        expect(calls.filter(value => (value as { op?: unknown })?.op === 'put')).toEqual([]);
      } finally {
        stringify.mockRestore();
      }
      await queue.close();
    });

    // Records written together share one promise, and the queue watches it for a failure once
    test('addMany sets up as many failure handlers for 1,000 items as for 10', async () => {
      const queue = await openQueue(fs, { paused: true, maxSize: Infinity });
      const handlers = async (count: number, from: number) => {
        const items = Array.from({ length: count }, (_, n) => ({ id: from + n }));
        const spy = vi.spyOn(Promise.prototype, 'catch');
        try {
          await queue.addMany(items);
          return spy.mock.calls.length;
        } finally {
          spy.mockRestore();
        }
      };
      expect(await handlers(1000, 0)).toBe(await handlers(10, 1000));
      await queue.close();
    });

    test('writes the same journal bytes as encoding each record whole', async () => {
      const queue = await openQueue(fs, { paused: true });
      await queue.add({ id: 'é😀', n: 1 });
      await queue.addMany([{ id: 2, p: -0 }, { id: 1, n: 2 }]);
      const journal = fs.contents(join(QUEUE_DIR, 'journal.0.log'))!;
      const records = journal.trim().split('\n').map(line => JSON.parse(line.slice(9)));
      expect(records.map(record => record.op)).toEqual(['put', 'put', 'put']);
      expect(journal).toBe(Buffer.concat(records.map(encodeRecord)).toString());
      await queue.close();
    });

    // ProcessQueue calls the comparator with the new item before it emits 'added': the record must
    // hold the item as the comparator left it, as memory does, not the JSON made before
    test('records an item a comparator changed while placing it, as it is in memory', async () => {
      const comparator = (a: Job, b: Job) => {
        a.n = (a.n ?? 0) + 1;
        return (a.p ?? 0) - (b.p ?? 0);
      };
      const queue = await openQueue(fs, { paused: true, comparator });
      await queue.add({ id: 1, p: 1 });
      await queue.add({ id: 2, p: 2 });
      const inMemory = queue.getQueue();
      expect(inMemory.some(item => item.n !== undefined)).toBe(true);
      // A crash, so the journal is replayed rather than a checkpoint read
      fs.crash();

      const after = await openQueue(fs.restart(), { paused: true, comparator: (a: Job, b: Job) => (a.p ?? 0) - (b.p ?? 0) });
      expect(after.getQueue()).toEqual(inMemory);
      await after.close();
      await queue.close().catch(() => undefined);
    });

    // A listener that adds while the first add's put is written: each put holds its own item
    test("an add from an 'added' listener records both items", async () => {
      const queue = await openQueue(fs, { paused: true });
      queue.on('added', item => {
        if (item.id === 1)
          void queue.add({ id: 2, n: 2 });
      });
      await queue.add({ id: 1, n: 1 });
      await queue.add({ id: 3, n: 3 });
      const journal = fs.contents(join(QUEUE_DIR, 'journal.0.log'))!;
      const records = journal.trim().split('\n').map(line => JSON.parse(line.slice(9)));
      expect(records.map(record => record.item)).toEqual([{ id: 1, n: 1 }, { id: 2, n: 2 }, { id: 3, n: 3 }]);
      expect(journal).toBe(Buffer.concat(records.map(encodeRecord)).toString());
      await queue.close();
    });

    // A listener gets the stored item itself, and may change it: when it is put again (released,
    // or timed out), the record holds it as it is then, as memory does
    test('a later put of the same item, which a listener changed, records it as it is now', async () => {
      const queue = await openQueue(fs, { worker: undefined });
      queue.on('added', item => {
        (item as Job).n = 99;
      });
      await queue.add({ id: 1, n: 1 });
      const lease = await queue.take();
      await lease!.release();
      await queue.close();

      const after = await openQueue(fs.restart(), { paused: true, worker: undefined });
      expect(after.getQueue()).toEqual([{ id: 1, n: 99 }]);
      await after.close();
    });
  });

  describe('the worker', () => {
    // So the take is durable: a crash during the run means the item runs again, never that it is lost
    test('is called only once the item is recorded as taken on disk, with a copy of the item', async () => {
      const seen: unknown[] = [];
      let stored: Job | undefined;
      const queue = await openQueue(fs, {
        paused: true,
        worker: item => {
          stored = item;
          const journal = fs.restart().contents(join(QUEUE_DIR, 'journal.0.log')) ?? '';
          seen.push(journal.includes('"op":"take"'));
          item.n = 99;
        },
      });
      await queue.add({ id: 1, n: 1 });
      queue.resume();
      await queue.onIdle();
      expect(seen).toEqual([true]);
      expect(stored).toEqual({ id: 1, n: 99 });
      await queue.close();
    });

    // process-queue 3.1.0 held a failed item nowhere while retryDelay ran: adding its id again was
    // accepted, and while that copy ran beside the pending retry, a compaction wrote the id twice,
    // so the directory could never be opened again (ECORRUPT). 3.2.0 keeps the item in process
    // meanwhile, so the add is refused.
    test('a retryDelay that adds its failing item again cannot make a checkpoint that never opens', async () => {
      let readded: Promise<boolean> | undefined;
      let finish!: () => void;
      const hold = new Promise<void>(resolve => { finish = resolve; });
      let runs = 0;
      const queue: PersistentQueue<Job> = await openQueue(fs, {
        worker: () => (runs++ === 0 ? Promise.reject(new Error('failed')) : hold),
        maxRetries: 1,
        retryDelay: () => {
          readded ??= queue.add({ id: 1, n: 2 });
          return 60_000;
        },
      });
      await queue.add({ id: 1, n: 1 });
      await vi.waitFor(() => expect(readded).toBeDefined());
      expect(await readded).toBe(false);
      await queue.compact();
      const checkpoint = await readCheckpoint(fs, QUEUE_DIR);
      expect((checkpoint?.snapshot as { queue: Job[] }).queue).toEqual([{ id: 1, n: 1 }]);
      fs.crash();

      const after = await openQueue(fs.restart(), { paused: true });
      await after.close();
      finish();
      await queue.close().catch(() => undefined);
    });

    test('an item whose worker finished is not run again after a crash', async () => {
      const worker = vi.fn();
      const queue = await openQueue(fs, { worker });
      await queue.add({ id: 1 });
      await queue.onIdle();
      await settle();
      expect(worker).toHaveBeenCalledTimes(1);
      fs.crash();

      const again = vi.fn();
      const after = await openQueue(fs.restart(), { worker: again });
      await settle();
      expect(again).not.toHaveBeenCalled();
      await after.close();
    });

    test('an item whose worker was interrupted by a crash runs again after recovery', async () => {
      const { runs, worker } = controlledWorker();
      const queue = await openQueue(fs, { worker });
      await queue.add({ id: 1, n: 3 });
      await settle();
      expect(runs).toHaveLength(1);
      fs.crash();

      const second = controlledWorker();
      const after = await openQueue(fs.restart(), { worker: second.worker });
      await settle();
      expect(second.runs.map(run => run.item)).toEqual([{ id: 1, n: 3 }]);
      second.runs[0].resolve();
      await after.close();
      runs[0].resolve();
    });
  });

  describe('remove, clear and the queries', () => {
    /** Reopens the crashed disk paused, to see what was durable */
    const recovered = async () => {
      fs.crash();
      const after = await openQueue(fs.restart(), { paused: true });
      return after;
    };

    test('remove resolves with whether it removed the item, once that is on disk', async () => {
      const queue = await openQueue(fs, { paused: true });
      await queue.addMany([{ id: 1 }, { id: 2 }]);
      expect(await queue.remove(1)).toBe(true);
      expect(await queue.remove(9)).toBe(false);
      const after = await recovered();
      expect(after.getQueue()).toEqual([{ id: 2 }]);
      await after.close();
    });

    // The worker starts once its take is on disk; a clear() before then took the item away
    test('clear stops a worker that has not started yet: one waiting for its take to reach the disk', async () => {
      const { runs, worker } = controlledWorker();
      const queue = await openQueue(fs, { worker });
      const added = queue.add({ id: 1 });
      expect(queue.getInProcess()).toEqual([{ id: 1 }]);
      await queue.clear();
      await added;
      await settle();
      expect(runs).toEqual([]);
      // A later item still runs
      await queue.add({ id: 2 });
      await settle();
      expect(runs.map(run => run.item)).toEqual([{ id: 2 }]);
      runs[0].resolve();
      await queue.close();
    });

    test('clear empties the queue, in-process items and retries, durably; the dead letters stay', async () => {
      const { runs, worker } = controlledWorker();
      const queue = await openQueue(fs, { worker, maxRetries: 0 });
      await queue.add({ id: 1 });
      await settle();
      runs[0].reject(new Error('boom'));
      await settle();
      await queue.addMany([{ id: 2 }, { id: 3 }]);
      await settle();
      await queue.clear();
      expect([queue.size(), queue.getInProcess().length, queue.getDeadLetterQueue()]).toEqual([0, 0, [{ id: 1 }]]);
      const after = await recovered();
      expect([after.getQueue(), after.getInProcess(), after.getDeadLetterQueue()]).toEqual([[], [], [{ id: 1 }]]);
      await after.close();
      runs.forEach(run => run.resolve());
    });

    test('clearDeadLetterQueue empties the dead letters, durably', async () => {
      const queue = await openQueue(fs, { worker: () => Promise.reject(new Error('boom')) });
      await queue.add({ id: 1 });
      await queue.onIdle();
      expect(queue.getDeadLetterQueue()).toEqual([{ id: 1 }]);
      await queue.clearDeadLetterQueue();
      expect(queue.getDeadLetterQueue()).toEqual([]);
      const after = await recovered();
      expect(after.getDeadLetterQueue()).toEqual([]);
      await after.close();
    });

    test('has and size report queued items; getInProcess reports running ones', async () => {
      const { runs, worker } = controlledWorker();
      const queue = await openQueue(fs, { worker });
      await queue.addMany([{ id: 1 }, { id: 2 }, { id: 3 }]);
      await settle();
      expect([queue.has(1), queue.has(2), queue.size()]).toEqual([false, true, 2]);
      expect(queue.getInProcess()).toEqual([{ id: 1 }]);
      runs[0].resolve();
      await settle();
      runs.slice(1).forEach(run => run.resolve());
      await queue.close();
    });

    test('the queries return copies', async () => {
      const queue = await openQueue(fs, { paused: true });
      await queue.add({ id: 1, n: 1 });
      queue.getQueue()[0].n = 2;
      expect(queue.getQueue()).toEqual([{ id: 1, n: 1 }]);
      await queue.close();
    });
  });

  describe('maxSize', () => {
    test('with reject, a new item beyond it rejects, and nothing is written', async () => {
      const queue = await openQueue(fs, { paused: true, maxSize: 2 });
      await queue.addMany([{ id: 1 }, { id: 2 }]);
      const journal = fs.contents(join(QUEUE_DIR, 'journal.0.log'));
      await expect(queue.add({ id: 3 })).rejects.toThrow('Queue size limit reached');
      expect(fs.contents(join(QUEUE_DIR, 'journal.0.log'))).toBe(journal);
      // An update is not a new item
      expect(await queue.add({ id: 1, n: 1 })).toBe(true);
      await queue.close();
    });

    test('with drop-newest, a new item beyond it is refused', async () => {
      const queue = await openQueue(fs, { paused: true, maxSize: 1, overflowStrategy: 'drop-newest' });
      expect(await queue.addMany([{ id: 1 }, { id: 2 }])).toEqual([true, false]);
      await queue.close();
    });

    test('with drop-oldest, the oldest item makes room, durably', async () => {
      const queue = await openQueue(fs, { paused: true, maxSize: 2, overflowStrategy: 'drop-oldest' });
      await queue.addMany([{ id: 1 }, { id: 2 }, { id: 3 }]);
      expect(queue.getQueue()).toEqual([{ id: 3 }, { id: 2 }]);
      fs.crash();
      const after = await openQueue(fs.restart(), { paused: true, maxSize: 2, overflowStrategy: 'drop-oldest' });
      expect(after.getQueue()).toEqual([{ id: 3 }, { id: 2 }]);
      await after.close();
    });

    // The item is queued first, and the oldest evicted only once it is in
    test('with drop-oldest, an add the comparator rejects evicts nothing', async () => {
      const comparator = (a: Job, b: Job) => {
        if (a.id === 'bad' || b.id === 'bad')
          throw new Error('comparator');
        return 0;
      };
      const options = { paused: true, maxSize: 2, overflowStrategy: 'drop-oldest', comparator } as const;
      const queue = await openQueue(fs, options);
      await queue.addMany([{ id: 'a' }, { id: 'b' }]);
      await expect(queue.add({ id: 'bad' })).rejects.toThrow('comparator');
      expect(queue.getQueue()).toEqual([{ id: 'a' }, { id: 'b' }]);
      fs.crash();
      const after = await openQueue(fs.restart(), options);
      expect(after.getQueue()).toEqual([{ id: 'a' }, { id: 'b' }]);
      await after.close();
    });

    // ProcessQueue refuses an add whose comparator changes the queue as it places the item, before
    // it evicts. The check placing it ahead of time skipped that, so the oldest item was evicted.
    test('with drop-oldest, an add whose comparator changes the queue evicts nothing', async () => {
      let changed = false;
      // Called only once the queue below is open
      const comparator = (a: Job) => {
        if (a.id === 'c' && !changed) {
          changed = true;
          void queue.remove('b');
        }
        return 0;
      };
      const options = { paused: true, maxSize: 2, overflowStrategy: 'drop-oldest', comparator } as const;
      const queue = await openQueue(fs, options);
      await queue.addMany([{ id: 'a' }, { id: 'b' }]);
      await expect(queue.add({ id: 'c' })).rejects.toThrow('the comparator changed the queue');
      expect(queue.getQueue()).toEqual([{ id: 'a' }]);
      fs.crash();
      const after = await openQueue(fs.restart(), options);
      expect(after.getQueue()).toEqual([{ id: 'a' }]);
      await after.close();
    });

    // ProcessQueue counts only what moves items in its order: queueing, taking, removing, clearing
    test.each([
      ['clears the dead letters', {}, (queue: PersistentQueue<Job>): void => { void queue.clearDeadLetterQueue(); }, [{ id: 'b' }, { id: 'c' }]],
      ['updates a queued item in place, with emplace', { emplace: true }, (queue: PersistentQueue<Job>): void => { void queue.add({ id: 'b', p: 2 }); }, [{ id: 'b', p: 2 }, { id: 'c' }]],
    ])('with drop-oldest, an add whose comparator %s evicts and goes in, as in ProcessQueue', async (_, extra, change, expected) => {
      let changed = false;
      // Called only once the queue below is open
      const comparator = (a: Job) => {
        if (a.id === 'c' && !changed) {
          changed = true;
          change(queue);
        }
        return 0;
      };
      const options = { paused: true, maxSize: 2, overflowStrategy: 'drop-oldest', comparator, ...extra } as const;
      const queue = await openQueue(fs, options);
      await queue.addMany([{ id: 'a' }, { id: 'b' }]);
      expect(await queue.add({ id: 'c' })).toBe(true);
      await settle();
      expect(queue.getQueue()).toEqual(expected);
      fs.crash();
      const after = await openQueue(fs.restart(), options);
      expect(after.getQueue()).toEqual(expected);
      await after.close();
    });

    test('with drop-oldest, a listener that adds as an item is evicted keeps the queue within maxSize', async () => {
      const queue = await openQueue(fs, { paused: true, maxSize: 2, overflowStrategy: 'drop-oldest' });
      const events: string[] = [];
      queue.on('added', item => events.push(`added ${item.id}`));
      queue.on('removed', item => {
        events.push(`removed ${item.id}`);
        if (item.id === 1)
          void queue.add({ id: 4 });
      });
      await queue.addMany([{ id: 1 }, { id: 2 }]);
      await queue.add({ id: 3 });
      await settle();
      expect(queue.getQueue()).toEqual([{ id: 3 }, { id: 4 }]);
      // While item 3's eviction is reported, item 3 counts as queued: item 4 evicts item 2 for itself
      expect(events).toEqual(['added 1', 'added 2', 'removed 1', 'removed 2', 'added 4', 'added 3']);
      fs.crash();
      const after = await openQueue(fs.restart(), { paused: true, maxSize: 2, overflowStrategy: 'drop-oldest' });
      expect(after.getQueue()).toEqual([{ id: 3 }, { id: 4 }]);
      await after.close();
    });

    // In ProcessQueue the new item is in when 'removed' fires, so with nothing else queued, the
    // listener's add evicts it; here it was refused, as the new item wasn't queued yet
    test("with drop-oldest, a 'removed' listener's add evicts the item being added when nothing else is queued", async () => {
      const queue = await openQueue(fs, { paused: true, maxSize: 1, overflowStrategy: 'drop-oldest' });
      await queue.add({ id: 'x' });
      const events: string[] = [];
      queue.on('added', item => events.push(`added ${item.id}`));
      queue.on('removed', item => events.push(`removed ${item.id}`));
      let nested: Promise<boolean> | undefined;
      queue.once('removed', () => {
        nested = queue.add({ id: 'b' });
      });
      expect(await queue.add({ id: 'a' })).toBe(true);
      expect(await nested).toBe(true);
      expect(queue.getQueue()).toEqual([{ id: 'b' }]);
      // As ProcessQueue's, but for the 'added' it emits for the new item once it was evicted
      expect(events).toEqual(['removed x', 'removed a', 'added b']);
      fs.crash();
      const after = await openQueue(fs.restart(), { paused: true, maxSize: 1, overflowStrategy: 'drop-oldest' });
      expect(after.getQueue()).toEqual([{ id: 'b' }]);
      await after.close();
    });

    // ProcessQueue emits 'removed' once the new item is in; the queue is never empty, nor idle
    test('with drop-oldest, evicting the only queued item emits neither empty nor drain', async () => {
      const queue = await openQueue(fs, { paused: true, maxSize: 1, overflowStrategy: 'drop-oldest' });
      const events: string[] = [];
      for (const event of ['added', 'removed', 'empty', 'drain'] as const)
        queue.on(event, () => events.push(event));
      await queue.add({ id: 1 });
      await queue.add({ id: 2 });
      expect(events).toEqual(['added', 'removed', 'added']);
      expect(queue.getQueue()).toEqual([{ id: 2 }]);
      await queue.close();
    });

    // ProcessQueue's restore gives a comparator's queue its arrivals in queue order: the first is the oldest
    test('with drop-oldest and a comparator, a reopened queue evicts its first item, as ProcessQueue does', async () => {
      const options = { paused: true, maxSize: 2, overflowStrategy: 'drop-oldest', comparator: (a: Job, b: Job) => (a.p ?? 0) - (b.p ?? 0) } as const;
      const queue = await openQueue(fs, options);
      await queue.addMany([{ id: 1, p: 1 }, { id: 2, p: 2 }]);
      await queue.close();
      const after = await openQueue(fs, options);
      await after.add({ id: 3, p: 0 });
      expect(after.getQueue()).toEqual([{ id: 3, p: 0 }, { id: 2, p: 2 }]);
      await after.close();
    });

    test('addMany checks every item before adding any', async () => {
      const queue = await openQueue(fs, { paused: true });
      await expect(queue.addMany([{ id: 1 }, { n: 1 } as any])).rejects.toBeInstanceOf(TypeError);
      expect(queue.size()).toBe(0);
      await expect(queue.addMany('nope' as any)).rejects.toThrow('addMany takes an array');
      await queue.close();
    });

    test('when addMany fills the queue with reject, the items before stay, durably', async () => {
      const queue = await openQueue(fs, { paused: true, maxSize: 2 });
      await expect(queue.addMany([{ id: 1 }, { id: 2 }, { id: 3 }])).rejects.toThrow('Queue size limit reached');
      fs.crash();
      const after = await openQueue(fs.restart(), { paused: true, maxSize: 2 });
      expect(after.getQueue()).toEqual([{ id: 2 }, { id: 1 }]);
      await after.close();
    });

    // Nothing is dropped on open: the inner queue has no limit. New adds wait until it drains.
    test('open accepts a directory holding more than maxSize + concurrency items', async () => {
      const queue = await openQueue(fs, { paused: true });
      await queue.addMany([{ id: 1 }, { id: 2 }, { id: 3 }]);
      await queue.close();
      const smaller = await openQueue(fs, { paused: true, maxSize: 1, concurrency: 1 });
      expect(smaller.size()).toBe(3);
      await expect(smaller.add({ id: 4 })).rejects.toThrow('Queue size limit reached');
      await smaller.close();
    });
  });

  describe('processingTimeout', () => {
    beforeEach(() => {
      vi.useFakeTimers({ toFake: ['setInterval', 'clearInterval', 'setTimeout', 'clearTimeout', 'Date'] });
    });

    afterEach(() => {
      vi.useRealTimers();
    });

    test('queues a run that overruns it again, durably, as SQS does', async () => {
      const { runs, worker } = controlledWorker();
      const queue = await openQueue(fs, { worker, processingTimeout: 100 });
      await queue.add({ id: 1 });
      await settle();
      expect(runs).toHaveLength(1);
      vi.advanceTimersByTime(160);
      await settle();
      // The first run may still be going; the item runs again
      expect(runs.map(run => run.item)).toEqual([{ id: 1 }, { id: 1 }]);
      runs.forEach(run => run.resolve());
      await queue.close();
    });

    // Decided 2026-11-19: never lose a timed-out item to a queue that filled while it ran
    test('queues it past maxSize when the queue filled meanwhile', async () => {
      const { runs, worker } = controlledWorker();
      const queue = await openQueue(fs, { worker, processingTimeout: 100, maxSize: 1 });
      await queue.add({ id: 1 });
      await settle();
      await queue.add({ id: 2 });
      queue.pause();
      vi.advanceTimersByTime(160);
      expect(queue.getQueue().map(item => item.id).sort()).toEqual([1, 2]);
      await expect(queue.add({ id: 3 })).rejects.toThrow('Queue size limit reached');
      await settle();
      fs.crash();

      const after = await openQueue(fs.restart(), { paused: true, maxSize: 1 });
      expect(after.getQueue().map(item => item.id).sort()).toEqual([1, 2]);
      await after.close();
      runs.forEach(run => run.resolve());
    });

    // ProcessQueue has already released it; losing it silently would break at-least-once
    test('a timed-out item whose re-queue throws is fatal, and stays on disk to run again', async () => {
      const { runs, worker } = controlledWorker();
      let armed = false;
      const comparator = (a: Job, b: Job) => {
        if (armed && (a.id === 1 || b.id === 1))
          throw new Error('comparator broke');
        return 0;
      };
      const queue = await openQueue(fs, { worker, processingTimeout: 100, comparator });
      const fatal = vi.fn();
      queue.on('fatal', fatal);
      await queue.addMany([{ id: 1 }, { id: 2 }]);
      await settle();
      armed = true;
      vi.advanceTimersByTime(160);
      expect(fatal).toHaveBeenCalledWith(expect.objectContaining({ message: 'comparator broke' }));
      runs.forEach(run => run.resolve());
      await queue.close();

      const after = await openQueue(fs.restart(), { paused: true });
      expect(after.getQueue().map(item => item.id).sort()).toEqual([1, 2]);
      await after.close();
    });

    test('checks every half timeout, at least every 10 ms and at most every second', async () => {
      const spy = vi.spyOn(globalThis, 'setInterval');
      try {
        for (const [timeout, interval] of [[100, 50], [4, 10], [10000, 1000]]) {
          const queue = await openQueue(new MemoryFileSystem(), { processingTimeout: timeout });
          expect(spy.mock.calls.at(-1)?.[1]).toBe(interval);
          await queue.close();
        }
      } finally {
        spy.mockRestore();
      }
    });

    test('has no timer without a timeout, and close stops it', async () => {
      const queue = await openQueue(fs);
      expect(vi.getTimerCount()).toBe(0);
      await queue.close();
      const timed = await openQueue(fs, { processingTimeout: 50 });
      expect(vi.getTimerCount()).toBe(1);
      await timed.close();
      expect(vi.getTimerCount()).toBe(0);
    });
  });

  describe('events', () => {
    test("on passes ProcessQueue's events, after they are recorded", async () => {
      const queue = await openQueue(fs, { paused: true });
      const added: unknown[] = [];
      queue.on('added', item => {
        added.push(item);
        // Re-entrant: recorded after the put that led to it
        if (item.id === 1)
          void queue.add({ id: 2 });
      });
      await queue.add({ id: 1 });
      await settle();
      expect(added).toEqual([{ id: 1 }, { id: 2 }]);
      const journal = fs.contents(join(QUEUE_DIR, 'journal.0.log'))!;
      expect(journal.indexOf('"id":1')).toBeLessThan(journal.indexOf('"id":2'));
      await queue.close();
    });

    test('off removes a handler, once fires once, and the same handler registers once', async () => {
      const queue = await openQueue(fs, { paused: true });
      const always = vi.fn();
      const one = vi.fn();
      const removed = vi.fn();
      queue.on('added', always);
      queue.on('added', always);
      queue.once('added', one);
      queue.on('added', removed);
      queue.off('added', removed);
      await queue.addMany([{ id: 1 }, { id: 2 }]);
      expect([always.mock.calls.length, one.mock.calls.length, removed.mock.calls.length]).toEqual([2, 1, 0]);
      // off for a handler never registered, or one already fired, does nothing
      queue.off('added', vi.fn());
      queue.off('added', one);
      await queue.close();
    });

    // As in ProcessQueue, on() and once() registrations are separate
    test('a handler can be registered with both once and on', async () => {
      const queue = await openQueue(fs, { paused: true });
      const handler = vi.fn();
      const fatal = vi.fn();
      queue.once('added', handler);
      queue.on('added', handler);
      queue.once('fatal', fatal);
      queue.on('fatal', fatal);
      await queue.addMany([{ id: 1 }, { id: 2 }]);
      expect(handler).toHaveBeenCalledTimes(3);
      // off removes both
      queue.off('added', handler);
      await queue.add({ id: 3 });
      expect(handler).toHaveBeenCalledTimes(3);
      fs.inject(operation => (operation.name === 'datasync' ? new Error('EIO') : undefined));
      await queue.add({ id: 4 }).catch(() => undefined);
      await queue.close();
      expect(fatal).toHaveBeenCalledTimes(2);
    });

    test('off cancels a once handler that has not fired', async () => {
      const queue = await openQueue(fs, { paused: true });
      const one = vi.fn();
      queue.once('added', one);
      queue.off('added', one);
      await queue.add({ id: 1 });
      expect(one).not.toHaveBeenCalled();
      await queue.close();
    });

    test('nothing reaches a handler once close() is clearing up', async () => {
      const queue = await openQueue(fs, { paused: true });
      await queue.add({ id: 1 });
      const empty = vi.fn();
      const drain = vi.fn();
      queue.on('empty', empty);
      queue.once('drain', drain);
      await queue.close();
      expect(empty).not.toHaveBeenCalled();
      expect(drain).not.toHaveBeenCalled();
    });

    test('an error a handler throws goes to onListenerError', async () => {
      const onListenerError = vi.fn();
      const queue = await openQueue(fs, { paused: true, onListenerError });
      const error = new Error('listener broke');
      queue.on('added', () => { throw error; });
      expect(await queue.add({ id: 1 })).toBe(true);
      expect(onListenerError).toHaveBeenCalledWith(error, 'added');
      await queue.close();
    });
  });

  describe('when the disk fails', () => {
    const eio = () => Object.assign(new Error('EIO: i/o error'), { code: 'EIO' });

    test('the call rejects, fatal is emitted once, later calls reject, and the queue closes', async () => {
      const queue = await openQueue(fs, { paused: true });
      await queue.add({ id: 1 });
      const fatal = vi.fn();
      queue.on('fatal', fatal);
      const error = eio();
      const remove = fs.inject(operation => (operation.name === 'datasync' ? error : undefined));
      await expect(queue.add({ id: 2 })).rejects.toBe(error);
      await expect(queue.add({ id: 3 })).rejects.toBe(error);
      expect(() => queue.size()).toThrow(error);
      expect(() => queue.resume()).toThrow(error);
      await queue.close();
      expect(fatal.mock.calls).toEqual([[error]]);
      remove();

      // What reached the disk before the failure survives a crash; the rejected add does not
      const after = await openQueue(fs.restart(), { paused: true });
      expect(after.getQueue()).toEqual([{ id: 1 }]);
      await after.close();
    });

    // As with any database: a write whose sync failed may still sit in the page cache, so until
    // a crash it can be read back. A rejected add's outcome is unknown.
    test('without a crash, the lock is free, and a rejected add may still be there', async () => {
      const queue = await openQueue(fs, { paused: true });
      const remove = fs.inject(operation => (operation.name === 'datasync' ? eio() : undefined));
      await expect(queue.add({ id: 1 })).rejects.toThrow('EIO');
      await queue.close();
      remove();
      expect(await lockFiles(fs)).toEqual([]);
      const after = await openQueue(fs, { paused: true });
      expect(after.getQueue()).toEqual([{ id: 1 }]);
      await after.close();
    });

    test('a pending onIdle() rejects with the error, and so does a later one', async () => {
      const queue = await openQueue(fs, { paused: true });
      await queue.add({ id: 1 });
      const idle = queue.onIdle();
      const error = eio();
      fs.inject(operation => (operation.name === 'datasync' ? error : undefined));
      await queue.add({ id: 2 }).catch(() => undefined);
      await expect(idle).rejects.toBe(error);
      await expect(queue.onIdle()).rejects.toBe(error);
      await queue.close();
    });

    test('a worker waiting for its take to reach the disk never starts', async () => {
      const worker = vi.fn();
      const queue = await openQueue(fs, { worker });
      fs.inject(operation => (operation.name === 'datasync' ? eio() : undefined));
      await expect(queue.add({ id: 1 })).rejects.toThrow('EIO');
      await queue.close();
      expect(worker).not.toHaveBeenCalled();
    });

    // A worker whose take never reached the disk fails with the disk's error, and ProcessQueue would
    // report the item as failed; it runs again after a restart. Nothing after the failure is saved,
    // so no event after it is reported but fatal.
    test('only fatal is emitted after the failure: not the error and failure of a worker it stopped', async () => {
      const queue = await openQueue(fs, { worker: vi.fn() });
      const seen: string[] = [];
      for (const event of ['fatal', 'error', 'failed', 'done', 'paused', 'drain', 'empty'] as const)
        queue.on(event, () => seen.push(event));
      fs.inject(operation => (operation.name === 'datasync' ? eio() : undefined));
      await queue.add({ id: 1 }).catch(() => undefined);
      await queue.close();
      // The worker took the item, emptying the queue, before the write of the take failed
      expect(seen).toEqual(['empty', 'fatal']);
      const after = await openQueue(fs.restart(), { paused: true });
      expect(after.getDeadLetterQueue()).toEqual([]);
      await after.close();
    });

    // Listeners get the queue's own items; one that makes an item unencodable stops the queue
    // rather than let a record go unwritten
    test('a record that cannot be encoded is fatal too', async () => {
      const queue = await openQueue(fs, { worker: () => Promise.reject(new Error('boom')) });
      const fatal = vi.fn();
      queue.on('fatal', fatal);
      queue.on('processing', item => { (item as any).big = 1n; });
      await queue.add({ id: 1 }).catch(() => undefined);
      await vi.waitFor(() => expect(fatal).toHaveBeenCalledWith(expect.any(TypeError)));
      await queue.close();
    });

    // The journal itself is healthy then, so waiting for it alone would let work go on
    test('after a record that cannot be encoded, no waiting worker starts and a pending add rejects', async () => {
      vi.useFakeTimers({ toFake: ['setInterval', 'clearInterval', 'Date'] });
      try {
        const { runs, worker } = controlledWorker();
        const queue = await openQueue(fs, { worker, concurrency: 2, processingTimeout: 50 });
        let first: Job | undefined;
        queue.on('processing', item => { first ??= item as Job; });
        await queue.add({ id: 1 });
        await vi.waitFor(() => expect(runs).toHaveLength(1))
        ;(first as any).big = 1n;
        // In one tick: item 2's run waits for its take to reach the disk, then the timed-out
        // item 1 is queued again, and its record can't be encoded
        const pending = queue.add({ id: 2 });
        vi.advanceTimersByTime(60);
        await expect(pending).rejects.toBeInstanceOf(TypeError);
        await settle();
        expect(runs.map(run => run.item.id)).toEqual([1]);
        runs[0].resolve();
        await queue.close();
      } finally {
        vi.useRealTimers();
      }
    });

    test('once and off work for fatal too', async () => {
      const queue = await openQueue(fs, { paused: true });
      const once = vi.fn();
      const removed = vi.fn();
      queue.once('fatal', once);
      queue.once('fatal', once);
      queue.on('fatal', removed);
      queue.off('fatal', removed);
      fs.inject(operation => (operation.name === 'datasync' ? eio() : undefined));
      await queue.add({ id: 1 }).catch(() => undefined);
      await queue.close();
      expect([once.mock.calls.length, removed.mock.calls.length]).toEqual([1, 0]);
    });

    test("a fatal handler's error goes to onListenerError, or console.error by default", async () => {
      const onListenerError = vi.fn();
      const queue = await openQueue(fs, { paused: true, onListenerError });
      const thrown = new Error('handler broke');
      queue.on('fatal', () => { throw thrown; });
      fs.inject(operation => (operation.name === 'datasync' ? eio() : undefined));
      await queue.add({ id: 1 }).catch(() => undefined);
      await queue.close();
      expect(onListenerError).toHaveBeenCalledWith(thrown, 'fatal');

      const other = new MemoryFileSystem();
      const plain = await openQueue(other, { paused: true });
      plain.on('fatal', () => { throw thrown; });
      const consoleError = vi.spyOn(console, 'error').mockImplementation(() => undefined);
      try {
        other.inject(operation => (operation.name === 'datasync' ? eio() : undefined));
        await plain.add({ id: 1 }).catch(() => undefined);
        await plain.close();
        expect(consoleError).toHaveBeenCalledWith('PersistentQueue: "fatal" listener threw', thrown);
      } finally {
        consoleError.mockRestore();
      }
    });

    test('a reporter that throws too is ignored', async () => {
      const queue = await openQueue(fs, { paused: true, onListenerError: () => { throw new Error('reporter broke'); } });
      queue.on('fatal', () => { throw new Error('handler broke'); });
      fs.inject(operation => (operation.name === 'datasync' ? eio() : undefined));
      await queue.add({ id: 1 }).catch(() => undefined);
      await expect(queue.close()).resolves.toBeUndefined();
    });
  });

  describe('compaction', () => {
    const files = (disk = fs) => listing(disk);

    test('compact() moves to a new journal, writes its checkpoint, and deletes the old journal', async () => {
      const queue = await openQueue(fs, { paused: true });
      await queue.addMany([{ id: 1 }, { id: 2 }]);
      await queue.compact();
      expect(await files()).toEqual(['checkpoint', 'journal.1.log', 'lock.<token>']);
      await queue.add({ id: 3 });
      fs.crash();

      const after = await openQueue(fs.restart(), { paused: true });
      expect(after.getQueue()).toEqual([{ id: 3 }, { id: 2 }, { id: 1 }]);
      await after.close();
    });

    test('calls during a compaction share it', async () => {
      const queue = await openQueue(fs, { paused: true });
      const first = queue.compact();
      expect(queue.compact()).toBe(first);
      await first;
      await queue.compact();
      expect(await files()).toEqual(['checkpoint', 'journal.2.log', 'lock.<token>']);
      await queue.close();
    });

    test('runs by itself once the journal passes the record or byte threshold', async () => {
      const byRecords = await openQueue(fs, { paused: true }, { compactRecords: 3 });
      await byRecords.addMany([{ id: 1 }, { id: 2 }]);
      await settle();
      expect(await files()).toContain('journal.0.log');
      await byRecords.add({ id: 3 });
      await settle();
      await settle();
      expect(await files()).toEqual(['checkpoint', 'journal.1.log', 'lock.<token>']);
      await byRecords.close();

      const disk = new MemoryFileSystem();
      const byBytes = await openQueue(disk, { paused: true }, { compactBytes: 100 });
      await byBytes.add({ id: 1, text: 'x'.repeat(40) } as Job);
      await byBytes.add({ id: 2, text: 'x'.repeat(40) } as Job);
      await settle();
      await settle();
      expect(await files(disk)).toEqual(['checkpoint', 'journal.1.log', 'lock.<token>']);
      await byBytes.close();
    });

    test('a failed checkpoint is not fatal: compact() rejects, and the queue goes on', async () => {
      const queue = await openQueue(fs, { paused: true });
      await queue.add({ id: 1 });
      const error = new Error('ENOSPC');
      const remove = fs.inject(operation => (operation.name === 'rename' ? error : undefined));
      await expect(queue.compact()).rejects.toBe(error);
      remove();
      await queue.add({ id: 2 });
      await queue.compact();
      fs.crash();
      const after = await openQueue(fs.restart(), { paused: true });
      expect(after.getQueue()).toEqual([{ id: 2 }, { id: 1 }]);
      await after.close();
    });

    describe('an automatic one that fails', () => {
      beforeEach(() => {
        vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout', 'Date'] });
      });

      afterEach(() => {
        vi.useRealTimers();
      });

      const settled = async () => {
        await settle();
        await settle();
      };

      /** A queue whose automatic compaction failed once, with the fault still there until removed */
      async function failedOnce() {
        const queue = await openQueue(fs, { paused: true }, { compactRecords: 1 });
        const failures = vi.fn();
        queue.on('compactionError', failures);
        const error = new Error('ENOSPC');
        const remove = fs.inject(operation => (operation.name === 'rename' ? error : undefined));
        await queue.add({ id: 1 });
        await settled();
        expect(failures.mock.calls).toEqual([[error]]);
        return { queue, failures, remove };
      }

      test('emits compactionError, and is tried again after a second, with no further change', async () => {
        const { queue, remove } = await failedOnce();
        remove();
        vi.advanceTimersByTime(999);
        await settled();
        expect(await files()).toEqual(['checkpoint', 'journal.0.log', 'journal.1.log', 'lock.<token>']);
        vi.advanceTimersByTime(1);
        await settled();
        expect(await files()).toEqual(['checkpoint', 'journal.1.log', 'lock.<token>']);
        await queue.close();
      });

      test('waits twice as long after each failure, then starts again from a second', async () => {
        const { queue, failures, remove } = await failedOnce();
        vi.advanceTimersByTime(1000);
        await settled();
        expect(failures).toHaveBeenCalledTimes(2);
        vi.advanceTimersByTime(1999);
        await settled();
        expect(failures).toHaveBeenCalledTimes(2);
        vi.advanceTimersByTime(1);
        await settled();
        expect(failures).toHaveBeenCalledTimes(3);
        remove();
        vi.advanceTimersByTime(4000);
        await settled();
        expect(await files()).toEqual(['checkpoint', 'journal.1.log', 'lock.<token>']);
        // Changes alone start the next, with no wait
        await queue.add({ id: 2 });
        await settled();
        expect(await files()).toEqual(['checkpoint', 'journal.2.log', 'lock.<token>']);
        await queue.close();
      });

      // Waited for on a timer, not until a time of day: setting the clock back doesn't stop it
      test('is tried again when its wait is over, whatever the clock says', async () => {
        const { queue, remove } = await failedOnce();
        remove();
        vi.setSystemTime(Date.now() - 24 * 60 * 60 * 1000);
        vi.advanceTimersByTime(1000);
        await settled();
        expect(await files()).toEqual(['checkpoint', 'journal.1.log', 'lock.<token>']);
        await queue.close();
      });

      test('is fatal, with no compactionError, when its rotation fails', async () => {
        const queue = await openQueue(fs, { paused: true }, { compactRecords: 1 });
        const failures = vi.fn();
        const fatal = vi.fn();
        queue.on('compactionError', failures);
        queue.on('fatal', fatal);
        const error = new Error('EIO');
        fs.inject(operation => (operation.name === 'open' && operation.path.endsWith('journal.1.log') ? error : undefined));
        await queue.add({ id: 1 });
        await settled();
        expect([fatal.mock.calls, failures.mock.calls]).toEqual([[[error]], []]);
        await queue.close().catch(() => undefined);
        expect(vi.getTimerCount()).toBe(0);
      });

      // close() writes a checkpoint of its own
      test("isn't tried again when it fails as the queue closes", async () => {
        const queue = await openQueue(fs, { paused: true }, { compactRecords: 1 });
        const failures = vi.fn();
        queue.on('compactionError', failures);
        const error = new Error('ENOSPC');
        let closing: Promise<void> | undefined;
        // close() starts as the compaction's rename fails, and waits for it
        fs.inject(operation => {
          if (operation.name !== 'rename' || closing)
            return undefined;
          closing = queue.close();
          return error;
        });
        await queue.add({ id: 1 });
        await settled();
        await closing;
        expect(failures.mock.calls).toEqual([[error]]);
        expect(vi.getTimerCount()).toBe(0);
        expect(await files()).toEqual(['checkpoint']);
      });

      test("isn't tried again once a compaction succeeded meanwhile, nor after close", async () => {
        const { queue, remove } = await failedOnce();
        remove();
        await queue.compact();
        expect(await files()).toEqual(['checkpoint', 'journal.1.log', 'lock.<token>']);
        vi.advanceTimersByTime(1000);
        await settled();
        expect(await files()).toEqual(['checkpoint', 'journal.1.log', 'lock.<token>']);
        fs.inject(operation => (operation.name === 'rename' ? new Error('ENOSPC') : undefined));
        await queue.add({ id: 2 });
        await settled();
        await queue.close().catch(() => undefined);
        expect(vi.getTimerCount()).toBe(0);
      });
    });

    // Each started a new journal before its checkpoint failed: a disk that stayed full got one a minute
    test('starts no further journal while its checkpoint keeps failing, however the queue changes', async () => {
      const queue = await openQueue(fs, { paused: true });
      await queue.add({ id: 1 });
      const error = new Error('ENOSPC');
      const removeFault = fs.inject(operation => (operation.name === 'open' && operation.path.endsWith('checkpoint.tmp') ? error : undefined));
      for (let attempt = 0; attempt < 5; attempt++)
        await expect(queue.compact()).rejects.toBe(error);
      expect(await files()).toEqual(['checkpoint', 'journal.0.log', 'journal.1.log', 'lock.<token>']);
      // A change since goes in the journal the unwritten checkpoint starts, which still holds it
      await queue.add({ id: 2 });
      for (let attempt = 0; attempt < 5; attempt++)
        await expect(queue.compact()).rejects.toBe(error);
      expect(await files()).toEqual(['checkpoint', 'journal.0.log', 'journal.1.log', 'lock.<token>']);
      removeFault();
      await queue.compact();
      expect(await files()).toEqual(['checkpoint', 'journal.2.log', 'lock.<token>']);
      await queue.close();
      const after = await openQueue(fs, { paused: true });
      expect(after.getQueue()).toEqual([{ id: 2 }, { id: 1 }]);
      await after.close();
    });

    // The disk has room for a checkpoint of the queue as it is now, though not as it was when the
    // first one failed: that one, written again and again, never fit, until close()
    test('writes a fresh checkpoint once the queue shrank below the one that failed', async () => {
      const queue = await openQueue(fs, { paused: true });
      await queue.addMany(Array.from({ length: 100 }, (_, id) => ({ id, text: 'x'.repeat(10_000) })));
      const full = new Error('ENOSPC');
      fs.inject(operation => (operation.name === 'write' && operation.path.endsWith('checkpoint.tmp') && operation.data!.length > 100_000 ? full : undefined));
      await expect(queue.compact()).rejects.toBe(full);
      await queue.clear();
      await queue.compact();
      expect(await files()).toEqual(['checkpoint', 'journal.2.log', 'lock.<token>']);
      await queue.add({ id: 'after' });
      fs.crash();
      const after = await openQueue(fs.restart(), { paused: true });
      expect(after.getQueue()).toEqual([{ id: 'after' }]);
      await after.close();
    });

    // A larger queue than the checkpoint that failed: that one is written, rather than another
    // journal started for each try
    test('writes the checkpoint that failed again while the queue is no smaller', async () => {
      const queue = await openQueue(fs, { paused: true });
      await queue.add({ id: 1 });
      const error = new Error('ENOSPC');
      const removeFault = fs.inject(operation => (operation.name === 'open' && operation.path.endsWith('checkpoint.tmp') ? error : undefined));
      await expect(queue.compact()).rejects.toBe(error);
      for (let id = 2; id < 5; id++) {
        await queue.add({ id });
        await expect(queue.compact()).rejects.toBe(error);
      }
      expect(await files()).toEqual(['checkpoint', 'journal.0.log', 'journal.1.log', 'lock.<token>']);
      removeFault();
      await queue.close();
      // Its encoded copy isn't kept alive by the closed queue
      expect((queue as any).unwritten).toBeUndefined();
    });

    // The checkpoint that failed, then written once the disk has room, with the journal it starts
    // holding the changes since, recovers the queue as it is
    test('recovers from a checkpoint written late, and the changes its journal holds', async () => {
      const queue = await openQueue(fs, { paused: true });
      await queue.add({ id: 1 });
      const error = new Error('ENOSPC');
      const removeFault = fs.inject(operation => (operation.name === 'open' && operation.path.endsWith('checkpoint.tmp') ? error : undefined));
      await expect(queue.compact()).rejects.toBe(error);
      await queue.add({ id: 2 });
      removeFault();
      // The compaction stops once the late checkpoint is on disk: it fails to start the next journal
      fs.inject(operation => (operation.name === 'open' && operation.path.endsWith('journal.2.log') ? new Error('EIO') : undefined));
      await expect(queue.compact()).rejects.toThrow('EIO');
      // The journal failing is fatal, which lets the lock go
      expect(await files()).toEqual(['checkpoint', 'journal.1.log']);
      fs.crash();
      const after = await openQueue(fs.restart(), { paused: true });
      expect(after.getQueue()).toEqual([{ id: 2 }, { id: 1 }]);
      await after.close();
    });

    test('a failed rotation is fatal, as any journal failure is', async () => {
      const queue = await openQueue(fs, { paused: true });
      const fatal = vi.fn();
      queue.on('fatal', fatal);
      const error = new Error('EIO');
      fs.inject(operation => (operation.name === 'open' && operation.path.endsWith('journal.1.log') ? error : undefined));
      await expect(queue.compact()).rejects.toBe(error);
      await queue.close();
      expect(fatal).toHaveBeenCalledWith(error);
    });

    // The journal failing after the rotation: nothing more is written, so the old files stay
    test('writes no checkpoint, and deletes nothing, once the journal failed during it', async () => {
      const queue = await openQueue(fs, { paused: true });
      await queue.add({ id: 1 });
      const error = new Error('EIO');
      fs.inject(operation => (operation.name === 'write' && operation.path.endsWith('journal.1.log') ? error : undefined));
      const compacting = queue.compact().catch(caught => caught);
      const adding = queue.add({ id: 2 }).catch(caught => caught);
      expect(await adding).toBe(error);
      expect(await compacting).toBe(error);
      await queue.close().catch(() => undefined);
      expect((await readCheckpoint(fs, QUEUE_DIR))?.generation).toBe(0);
      expect(await files()).toEqual(['checkpoint', 'journal.0.log', 'journal.1.log']);
    });

    // A failure as late as the sync after the rename: the checkpoint is in place, but the old
    // journals are left, as nothing more is written once the queue failed
    test('deletes no journal when the queue fails just after its checkpoint is written', async () => {
      let armed = false;
      const comparator = (a: Job, b: Job) => {
        if (armed)
          throw new Error('comparator broke');
        return String(a.id).localeCompare(String(b.id));
      };
      const queue = await openQueue(fs, { worker: undefined, comparator });
      await queue.addMany([{ id: 1 }, { id: 2 }]);
      const lease = (await queue.take())!;
      let releasing: Promise<unknown> | undefined;
      let syncs = 0;
      // The compaction syncs the directory twice: for its new journal, then for the renamed checkpoint
      fs.inject(operation => {
        if (operation.name === 'syncDir' && ++syncs === 2) {
          armed = true;
          releasing = lease.release().catch(caught => caught);
        }
        return undefined;
      });
      await expect(queue.compact()).rejects.toThrow('comparator broke');
      expect((await readCheckpoint(fs, QUEUE_DIR))?.generation).toBe(1);
      await releasing;
      await queue.close().catch(() => undefined);
      expect(await files()).toEqual(['checkpoint', 'journal.0.log', 'journal.1.log']);
    });

    test('close waits for a compaction in progress', async () => {
      const queue = await openQueue(fs, { paused: true });
      await queue.add({ id: 1 });
      const compacting = queue.compact();
      await queue.close();
      await compacting;
      const after = await openQueue(fs, { paused: true });
      expect(after.getQueue()).toEqual([{ id: 1 }]);
      await after.close();
    });

    // A crash at any point of a compaction leaves the old generation or the new one recoverable
    test('keeps every item through a crash at any point of a compaction', async () => {
      for (let k = 0; ; k++) {
        const disk = new MemoryFileSystem();
        const queue = await openQueue(disk, { paused: true });
        await queue.addMany([{ id: 1 }, { id: 2 }]);
        disk.crashAfter(k);
        const finished = await queue.compact().then(() => !disk.crashed, () => false);
        for (const outcome of [{}, { metadata: Infinity }]) {
          const after = await openQueue(disk.restart(outcome), { paused: true });
          expect(after.getQueue()).toEqual([{ id: 2 }, { id: 1 }]);
          await after.close();
        }
        // The planted crash may still come, during close
        await queue.close().catch(() => undefined);
        if (finished)
          break;
      }
    });

    // Adds before and after the rotation, while the old journal is still being finished
    test('keeps every add that resolved through a crash at any point of a compaction under load', async () => {
      for (let k = 0; ; k++) {
        const disk = new MemoryFileSystem();
        const queue = await openQueue(disk, { paused: true });
        await queue.add({ id: 1 });
        disk.crashAfter(k);
        const resolved: number[] = [];
        const add = (id: number) => queue.add({ id }).then(() => { resolved.push(id); }, () => undefined);
        const before = add(2);
        const compacting = queue.compact().then(() => true, () => false);
        const after = [add(3), add(4)];
        const finished = (await compacting) && !disk.crashed;
        await Promise.all([before, ...after]);
        for (const outcome of [{}, { metadata: Infinity }]) {
          const reopened = await openQueue(disk.restart(outcome), { paused: true });
          const ids = reopened.getQueue().map(item => item.id);
          expect(ids).toEqual(expect.arrayContaining([1, ...resolved]));
          await reopened.close();
        }
        await queue.close().catch(() => undefined);
        if (finished) {
          expect(resolved.sort()).toEqual([2, 3, 4]);
          break;
        }
      }
    });

    test('compact() after close rejects', async () => {
      const queue = await openQueue(fs, { paused: true });
      await queue.close();
      await expect(queue.compact()).rejects.toThrow('The queue is closed');
    });
  });

  describe('open, refusing', () => {
    const file = (name: string) => join(QUEUE_DIR, name);
    const line = (record: unknown) => encodeRecord(record);
    const checkpoint = (generation: number, snapshot: object = { queue: [] }) => line({ format: 1, generation, snapshot });

    test('a directory this process already has open, with ELOCKED', async () => {
      // This process's pid and held locks, both times
      const options = { directory: QUEUE_DIR, worker: () => undefined, paused: true };
      const queue = await PersistentQueue._open<Job>(options, { fs });
      await expect(PersistentQueue._open<Job>(options, { fs })).rejects.toMatchObject({ code: 'ELOCKED', pid: process.pid });
      await queue.close();
    });

    test.each([
      ['options that are not an object', null, /options must be an object/],
      ['no directory', { directory: '' }, /options.directory/],
      ['no worker', { worker: 'x' }, /options.worker/],
      ["an option ProcessQueue rejects", { maxSize: 0 }, /maxSize/],
      ['trust that is not an object', { trust: 'all' }, /options.trust must be an object/],
      ['trust that is null', { trust: null }, /options.trust must be an object/],
      ['trust.owners that is not an array', { trust: { owners: 1000 } }, /options.trust.owners/],
      ['trust.owners holding a negative id', { trust: { owners: [-1] } }, /options.trust.owners/],
      ['trust.owners holding a fraction', { trust: { owners: [1.5] } }, /options.trust.owners/],
      ['trust.owners holding a string', { trust: { owners: ['1000'] } }, /options.trust.owners/],
      ['trust.groups holding an id too large to be one', { trust: { groups: [2 ** 53] } }, /options.trust.groups/],
      ['trust.everyone that is not a boolean', { trust: { everyone: 'yes' } }, /options.trust.everyone/],
      // A misspelled exception would otherwise be dropped without a word, the open then refused
      ['trust with a name it has no exception for', { trust: { owner: [1000] } }, /options.trust has no "owner"/],
    ])('%s, before touching the disk', async (_, options, message) => {
      const args = options === null ? null : { directory: QUEUE_DIR, worker: () => undefined, ...options };
      await expect(PersistentQueue._open(args as any, { fs })).rejects.toThrow(message);
      expect(fs.operations).toBe(0);
    });

    test('journals without a checkpoint, with ECORRUPT', async () => {
      fs.seed(file('journal.0.log'), line({ op: 'put', item: { id: 1 }, at: 1 }));
      await expect(openQueue(fs)).rejects.toMatchObject({ code: 'ECORRUPT', path: file('checkpoint') });
    });

    test('a gap in the journals, with ECORRUPT', async () => {
      fs.seed(file('checkpoint'), checkpoint(3));
      fs.seed(file('journal.3.log'), '');
      fs.seed(file('journal.5.log'), '');
      await expect(openQueue(fs)).rejects.toMatchObject({ code: 'ECORRUPT', path: file('journal.5.log') });
    });

    test('a torn end in a journal before the newest, with ECORRUPT', async () => {
      fs.seed(file('checkpoint'), checkpoint(0));
      fs.seed(file('journal.0.log'), Buffer.concat([line({ op: 'put', item: { id: 1 }, at: 1 }), Buffer.from('0000')]));
      fs.seed(file('journal.1.log'), '');
      await expect(openQueue(fs)).rejects.toMatchObject({ code: 'ECORRUPT', path: file('journal.0.log') });
    });

    // The comparator runs during recovery; its error should say which queue it was restoring
    test('an error while restoring, naming the directory, with the original as the cause', async () => {
      const queue = await openQueue(fs, { paused: true });
      await queue.addMany([{ id: 1 }, { id: 2 }]);
      fs.crash();
      const broken = new Error('comparator broke');
      const comparator = () => { throw broken; };
      const error = await openQueue(fs.restart(), { paused: true, comparator }).then(() => undefined, (e: Error) => e);
      expect(error?.message).toContain(QUEUE_DIR);
      expect(error?.message).toContain('comparator broke');
      expect(error?.cause).toBe(broken);
    });

    test('a checkpoint in a newer format', async () => {
      fs.seed(file('checkpoint'), line({ format: 3, generation: 0, counts: {} }));
      await expect(openQueue(fs)).rejects.toThrow(/format 3/);
    });

    test('and in every case, leaves the lock free and the files as they were', async () => {
      fs.seed(file('journal.0.log'), line({ op: 'put', item: { id: 1 }, at: 1 }));
      const before = await fs.readdir(QUEUE_DIR);
      await expect(openQueue(fs)).rejects.toMatchObject({ code: 'ECORRUPT' });
      expect(await fs.readdir(QUEUE_DIR)).toEqual(before);
    });

    test.each([
      // The second: an open that failed has no handle to close
      ['writing the checkpoint', (op: any) => op.name === 'rename', 0],
      ['opening the journal', (op: any) => op.name === 'open' && op.path.endsWith('journal.0.log'), 1],
    ])('a failure %s releases the lock and closes what it opened', async (_, matches, failedOpens) => {
      let opens = 0;
      let closes = 0;
      fs.inject(op => {
        // Reading a missing file opens nothing
        if (op.name === 'open' || (op.name === 'openRead' && fs.contents(op.path) !== undefined))
          opens++;
        if (op.name === 'close')
          closes++;
        return undefined;
      });
      const remove = fs.inject(op => (matches(op) ? new Error('ENOSPC') : undefined));
      await expect(openQueue(fs)).rejects.toThrow('ENOSPC');
      remove();
      expect(await lockFiles(fs)).toEqual([]);
      expect(closes).toBe(opens - failedOpens);
    });

    test('a failure listing old files after opening the journal closes the journal and releases the lock', async () => {
      let lists = 0;
      // The fourth: open lists the directory before the lock, the lock lists it, and open lists it again under the lock
      fs.inject(op => (op.name === 'readdir' && ++lists === 4 ? new Error('EIO') : undefined));
      const queue = await openQueue(fs);
      // Deleting old files is best effort: open goes on
      await queue.close();
      expect(await lockFiles(fs)).toEqual([]);
    });
  });

  describe('open, recovering', () => {
    const file = (name: string) => join(QUEUE_DIR, name);
    const line = (record: unknown) => encodeRecord(record);
    const nextTurn = () => new Promise(resolve => setImmediate(resolve));

    // A crash cut the last write short: open leaves it out, and says so once it has opened
    test('emits tornWrite after open, naming the journal, where its torn end began, and the bytes left out', async () => {
      const first = line({ op: 'put', item: { id: 1 }, at: 1 });
      fs.seed(file('checkpoint'), line({ format: 1, generation: 0, snapshot: { queue: [] } }));
      fs.seed(file('journal.0.log'), Buffer.concat([first, Buffer.from('0000 {"op"')]));
      const queue = await openQueue(fs, { paused: true });
      const torn = vi.fn();
      queue.on('tornWrite', torn);
      await nextTurn();
      expect(torn).toHaveBeenCalledTimes(1);
      expect(torn).toHaveBeenCalledWith({ file: file('journal.0.log'), offset: first.length, bytes: 10 });
      expect(queue.getQueue()).toEqual([{ id: 1 }]);
      await queue.close();
    });

    test('emits no tornWrite after an open that left nothing out', async () => {
      fs.seed(file('checkpoint'), line({ format: 1, generation: 0, snapshot: { queue: [] } }));
      fs.seed(file('journal.0.log'), line({ op: 'put', item: { id: 1 }, at: 1 }));
      const queue = await openQueue(fs, { paused: true });
      const torn = vi.fn();
      queue.on('tornWrite', torn);
      await nextTurn();
      expect(torn).not.toHaveBeenCalled();
      await queue.close();
    });

    // The one loss it reports that was acknowledged: 0.1.0 wrote a put that long, last before a crash
    test('emits tornWrite for a line over 65 MiB at the end of the newest journal, which it leaves out', async () => {
      const first = line({ op: 'put', item: { id: 1 }, at: 1 });
      const long = Buffer.from(`00000000 ${'x'.repeat(MAX_LINE_BYTES)}
`);
      fs.seed(file('checkpoint'), line({ format: 1, generation: 0, snapshot: { queue: [] } }));
      fs.seed(file('journal.0.log'), Buffer.concat([first, long]));
      const queue = await openQueue(fs, { paused: true });
      const torn = vi.fn();
      queue.on('tornWrite', torn);
      await nextTurn();
      expect(torn).toHaveBeenCalledWith({ file: file('journal.0.log'), offset: first.length, bytes: long.length });
      await queue.close();
    }, 30000);

    test('replays every journal from the checkpoint on, ignoring older ones, and cuts a torn end', async () => {
      fs.seed(file('checkpoint'), line({ format: 1, generation: 4, snapshot: { queue: [{ id: 1 }] } }));
      fs.seed(file('journal.3.log'), line({ op: 'put', item: { id: 99 }, at: 1 }));
      fs.seed(file('journal.4.log'), line({ op: 'put', item: { id: 2 }, at: 1 }));
      fs.seed(file('journal.5.log'), Buffer.concat([line({ op: 'put', item: { id: 3 }, at: 1 }), Buffer.from('torn')]));
      fs.seed(file('checkpoint.tmp'), 'leftover');
      const queue = await openQueue(fs, { paused: true });
      expect(queue.getQueue()).toEqual([{ id: 3 }, { id: 2 }, { id: 1 }]);
      // A fresh generation above them all; the old files are gone
      expect(await listing(fs)).toEqual(['checkpoint', 'journal.6.log', 'lock.<token>']);
      await queue.close();
    });

    // Nothing in the batch being written was acknowledged, so losing its start and keeping its end
    // is a torn write, not damage
    test('opens after a crash lost the start of the last batch and kept its end', async () => {
      const queue = await openQueue(fs, { paused: true });
      await queue.add({ id: 1 });
      fs.inject(operation => {
        if (operation.name === 'datasync' && operation.path.endsWith('.log'))
          fs.crash();
        return undefined;
      });
      const adds = await Promise.allSettled([queue.add({ id: 2, n: 1 }), queue.add({ id: 3 }), queue.add({ id: 4 })]);
      expect(adds.map(add => add.status)).toEqual(['rejected', 'rejected', 'rejected']);
      const after = await openQueue(fs.restart({ data: lostStart(0.5) }), { paused: true });
      expect(after.getQueue()).toEqual([{ id: 1 }]);
      await after.close();
    });

    // 0.1.0 had no limit on items: one whose put line just fits would make a dead record, which
    // adds the error's message, too long to write, stopping the queue each time the item failed
    test('dead-letters a 0.1.0 item too large for its error message, without the message', async () => {
      const size = MAX_LINE_BYTES - 100;
      const item = { id: 1, pad: 'x'.repeat(size - '{"id":1,"pad":""}'.length) };
      fs.seed(file('checkpoint'), line({ format: 1, generation: 0, snapshot: { queue: [] } }));
      fs.seed(file('journal.0.log'), line({ op: 'put', item, at: 1 }));
      const fatal = vi.fn();
      // Control characters, which JSON writes as 6 bytes each
      const worker = () => { throw new Error('\u0001'.repeat(2000)); };
      const queue = await openQueue(fs, { paused: true, worker });
      queue.on('fatal', fatal);
      queue.resume();
      await queue.onIdle();
      expect(fatal).not.toHaveBeenCalled();
      expect(queue.getDeadLetterQueue().map(dead => dead.id)).toEqual([1]);
      await queue.close();
      const after = await openQueue(fs.restart(), { paused: true });
      expect(after.getDeadLetterQueue().map(dead => dead.id)).toEqual([1]);
      await after.close();
    }, 60000);

    // An id of nearly a whole line: the retry record, which adds the attempt and retry time to the
    // id, was too long to write, stopping the queue each time the item failed
    test('retries a 0.1.0 item whose id is too large for a retry record, recording it as queued again', async () => {
      const id = 'x'.repeat(MAX_LINE_BYTES - 10 - '{"op":"put","item":{"id":""},"at":1}'.length);
      fs.seed(file('checkpoint'), line({ format: 1, generation: 0, snapshot: { queue: [] } }));
      fs.seed(file('journal.0.log'), line({ op: 'put', item: { id }, at: 1 }));
      expect(fs.contents(file('journal.0.log'))!.length).toBe(MAX_LINE_BYTES);
      const fatal = vi.fn();
      const errors = vi.fn();
      const worker = () => { throw new Error('failed'); };
      const queue = await openQueue(fs, { paused: true, worker, maxRetries: 3, retryDelay: 60_000 });
      queue.on('fatal', fatal);
      queue.on('error', errors);
      queue.resume();
      await settle();
      await settle();
      expect(fatal).not.toHaveBeenCalled();
      expect(errors).toHaveBeenCalledTimes(1);
      fs.crash();
      // Stopped, writing nothing to the crashed disk: else its retry timer, and its failing writes of
      // the 65 MiB id, run on into later tests, which then time out
      await queue.close().catch(() => undefined);
      // Queued again at once rather than at its retry time: it runs again sooner, but isn't lost
      const after = await openQueue(fs.restart(), { paused: true });
      expect(after.getQueue().map(item => item.id.toString().length)).toEqual([id.length]);
      await after.close();
    }, 60000);

    test('treats a missing journal after the checkpoint as empty', async () => {
      fs.seed(file('checkpoint'), line({ format: 1, generation: 2, snapshot: { queue: [{ id: 1 }] } }));
      const queue = await openQueue(fs, { paused: true });
      expect(queue.getQueue()).toEqual([{ id: 1 }]);
      await queue.close();
    });

    test('makes a nested directory that does not exist', async () => {
      const nested = join(QUEUE_DIR, 'a', 'b');
      const queue = await PersistentQueue._open<Job>({ directory: nested, worker: () => undefined }, { fs });
      expect(await listing(fs.restart(), nested)).toEqual(['checkpoint', 'journal.0.log', 'lock.<token>']);
      await queue.close();
    });
  });

  describe('listeners that call back in', () => {
    // A "retry forever" listener: ProcessQueue emits 'error' after dead-lettering the item
    test("an item queued again from a final 'error' survives a crash", async () => {
      let first = true;
      const queue = await openQueue(fs, { worker: () => (first ? Promise.reject(new Error('boom')) : new Promise(() => undefined)) });
      const added: Promise<boolean>[] = [];
      queue.on('error', (item, _error, retry) => {
        if (!retry && first) {
          first = false;
          added.push(queue.add(item));
        }
      });
      await queue.add({ id: 1 });
      await vi.waitFor(() => expect(added).toHaveLength(1));
      expect(await added[0]).toBe(true);
      fs.crash();

      const after = await openQueue(fs.restart(), { paused: true });
      expect(after.getQueue()).toEqual([{ id: 1 }]);
      expect(after.getDeadLetterQueue()).toEqual([{ id: 1 }]);
      await after.close();
    });

    test("a compaction from a final 'error' doesn't dead-letter the item twice", async () => {
      const queue = await openQueue(fs, { worker: () => Promise.reject(new Error('boom')) });
      const compacted: Promise<void>[] = [];
      queue.on('error', (_item, _error, retry) => {
        if (!retry)
          compacted.push(queue.compact());
      });
      await queue.add({ id: 1 });
      await vi.waitFor(() => expect(compacted).toHaveLength(1));
      await compacted[0];
      await settle();
      fs.crash();

      const after = await openQueue(fs.restart(), { paused: true });
      expect(after.getDeadLetterQueue()).toEqual([{ id: 1 }]);
      await after.close();
    });
  });

  describe('close', () => {
    test('waits for running workers, writes a checkpoint, removes the journals before it, and releases the lock', async () => {
      const { runs, worker } = controlledWorker();
      const queue = await openQueue(fs, { worker });
      await queue.addMany([{ id: 1 }, { id: 2 }]);
      await settle();
      let closed = false;
      const closing = queue.close().then(() => { closed = true; });
      await settle();
      expect(closed).toBe(false);
      runs[0].resolve();
      await closing;

      // Item 1 ran and finished; item 2 waits in the checkpoint
      expect(await fs.readdir(QUEUE_DIR)).toEqual(['checkpoint']);
      const after = await openQueue(fs, { paused: true });
      expect(after.getQueue()).toEqual([{ id: 2 }]);
      await after.close();
    });

    // A worker that adds a follow-up job, say: refused, it failed, and went to the dead letter queue
    test('lets running workers use the queue until they settle', async () => {
      let open: () => void = () => undefined;
      const gate = new Promise<void>(resolve => { open = resolve; });
      const seen: unknown[] = [];
      const queue: PersistentQueue<Job> = await openQueue(fs, {
        paused: true,
        concurrency: 1,
        worker: async item => {
          await gate;
          seen.push(queue.size(), queue.has(item.id), queue.getInProcess().map(each => each.id));
          await queue.add({ id: `${item.id}-child` });
          await queue.remove('other');
        },
      });
      await queue.addMany([{ id: 'other' }, { id: 'parent' }]);
      queue.resume();
      await settle();
      const closing = queue.close();
      open();
      await closing;
      expect(seen).toEqual([1, false, ['parent']]);
      const after = await openQueue(fs, { paused: true });
      expect([after.getQueue(), after.getDeadLetterQueue()]).toEqual([[{ id: 'parent-child' }], []]);
      await after.close();
    });

    test('while it waits for workers, take finds nothing, and resume, compact and onIdle refuse', async () => {
      const { runs, worker } = controlledWorker();
      const queue = await openQueue(fs, { worker, concurrency: 1 });
      await queue.addMany([{ id: 1 }, { id: 2 }]);
      await settle();
      const closing = queue.close();
      await settle();
      expect(await queue.take()).toBeUndefined();
      expect(await queue.takeMany(2)).toEqual([]);
      expect(() => queue.resume()).toThrow('The queue is closed');
      await expect(queue.compact()).rejects.toThrow('The queue is closed');
      await expect(queue.onIdle()).rejects.toThrow('The queue is closed');
      runs[0].resolve();
      await closing;
      await expect(queue.take()).rejects.toThrow('The queue is closed');
    });

    test("rejects when its checkpoint can't be written, still releasing the lock and losing nothing", async () => {
      const queue = await openQueue(fs, { paused: true });
      await queue.add({ id: 1 });
      const error = new Error('ENOSPC');
      const remove = fs.inject(operation => (operation.name === 'rename' ? error : undefined));
      await expect(queue.close()).rejects.toBe(error);
      remove();
      expect(await lockFiles(fs)).toEqual([]);
      // The journal still holds everything
      const after = await openQueue(fs.restart(), { paused: true });
      expect(after.getQueue()).toEqual([{ id: 1 }]);
      await after.close();
    });

    // Paused with work left, the queue may never be idle: a waiter must not hang
    test('rejects a pending onIdle(), and later ones', async () => {
      const queue = await openQueue(fs, { paused: true });
      await queue.add({ id: 1 });
      const idle = queue.onIdle();
      await queue.close();
      await expect(idle).rejects.toThrow('The queue is closed');
      await expect(queue.onIdle()).rejects.toThrow('The queue is closed');
    });

    // Each call raced a promise that settles only at close, and left a reaction on it: about 300 bytes a call
    test('onIdle() calls that resolve keep no memory until close', async () => {
      setFlagsFromString('--expose-gc');
      const gc = runInNewContext('gc') as () => void;
      const queue = await openQueue(fs, { paused: true });
      const heap = () => {
        gc();
        return process.memoryUsage().heapUsed;
      };
      await queue.onIdle();
      const before = heap();
      for (let call = 0; call < 200_000; call++)
        await queue.onIdle();
      expect(heap() - before).toBeLessThan(20 * 1024 * 1024);
      await queue.close();
    }, 30000);

    test('is shared by every caller, and later calls throw or reject', async () => {
      const queue = await openQueue(fs);
      const closing = queue.close();
      expect(queue.close()).toBe(closing);
      await closing;
      await expect(queue.add({ id: 1 })).rejects.toThrow('The queue is closed');
      expect(() => queue.getQueue()).toThrow('The queue is closed');
    });
  });

  describe('found in the second review', () => {
    test('refuses a directory reached through a link another user planted in a shared directory', async () => {
      const shared = resolve('/shared');
      fs.seed(QUEUE_DIR);
      fs.seed(shared);
      fs.setAttributes(shared, { mode: 0o1777, uid: 0 });
      fs.seedLink(join(shared, 'q'), QUEUE_DIR, 2000);
      await expect(PersistentQueue._open<Job>({ directory: join(shared, 'q') }, { fs })).rejects.toMatchObject({ code: 'EINSECURE' });
      expect(await fs.readdir(QUEUE_DIR)).toEqual([]);
      // Refused before it makes anything through the link
      await expect(PersistentQueue._open<Job>({ directory: join(shared, 'q', 'new') }, { fs })).rejects.toMatchObject({ code: 'EINSECURE' });
      expect(await fs.readdir(QUEUE_DIR)).toEqual([]);
    });

    // It opened, and its checkpoint then wrote the id as null, which no open could read
    test('refuses a journal holding an id that is no finite number, changing nothing', async () => {
      const journal = encodeJson('{"op":"put","item":{"id":1e400},"at":1}');
      fs.seed(join(QUEUE_DIR, 'checkpoint'), encodeRecord({ format: 1, generation: 0, snapshot: { queue: [{ id: 1 }] } }));
      fs.seed(join(QUEUE_DIR, 'journal.0.log'), journal);
      await expect(openQueue(fs, { paused: true })).rejects.toMatchObject({ code: 'ECORRUPT' });
      expect(fs.contents(join(QUEUE_DIR, 'journal.0.log'))).toBe(journal.toString());
    });

    // Another user's link at /shared/q as the directory is made (so nothing is), gone as it is
    // checked, and back as it is resolved: the queue went into another of this user's directories
    test('refuses a directory whose path changed between making and checking it', async () => {
      const shared = resolve('/shared');
      const other = resolve('/home/me/other');
      const q = join(shared, 'q');
      fs.seed(other);
      fs.seed(shared);
      fs.setAttributes(shared, { mode: 0o1777, uid: 0 });
      let lstats = 0;
      fs.inject(operation => {
        if (operation.name === 'mkdir' && operation.path === q)
          fs.seedLink(q, other, 2000);
        if (operation.name === 'syncDir' && operation.path === shared)
          void fs.unlink(q);
        if (operation.name === 'lstat' && operation.path === q && ++lstats === 2) {
          fs.seedLink(q, other, 2000);
          return fsError('ENOENT', 'lstat', q);
        }
        return undefined;
      });
      await expect(PersistentQueue._open<Job>({ directory: q }, { fs })).rejects.toThrow();
      expect(await fs.readdir(other)).toEqual([]);
    });

    // The path as given is this user's own link, but where it leads, another user can change
    test("refuses a directory whose real path goes through another user's directory", async () => {
      const theirs = resolve('/srv/theirs');
      fs.seed(join(theirs, 'q'));
      fs.setAttributes(theirs, { uid: 2000, mode: 0o755 });
      const link = resolve('/home/me/queue');
      fs.seed(dirname(link));
      fs.seedLink(link, join(theirs, 'q'));
      await expect(PersistentQueue._open<Job>({ directory: link }, { fs })).rejects.toMatchObject({ code: 'EINSECURE', path: join(theirs, 'q') });
      expect(await fs.readdir(join(theirs, 'q'))).toEqual([]);
    });

    // `..` is taken away by name before the path is checked or used, so the queue is where the checks
    // looked. The system, which takes `..` after following a link, is never handed a path through
    // `evil`, another user's link they could point at any of this user's directories.
    test('opens a path with .. where it reads by name, never through the entry before the ..', async () => {
      const tmp = resolve('/tmp');
      fs.seed(tmp);
      fs.setAttributes(tmp, { uid: 0, mode: 0o1777 });
      const secret = resolve('/home/me/secret');
      fs.seed(secret);
      fs.seedLink(join(tmp, 'evil'), secret, 2000);
      const given: string[] = [];
      const recording = new Proxy(fs, {
        get(target, key) {
          const value = Reflect.get(target, key, target);
          if (typeof value !== 'function')
            return value;
          return (...args: any[]) => {
            given.push(...args.filter(arg => typeof arg === 'string'));
            return value.apply(target, args);
          };
        },
      });
      const queue = await PersistentQueue._open<Job>({ directory: `${tmp}/evil/../q`, paused: true }, { fs: recording });
      await queue.add({ id: 1 });
      await queue.close();
      expect(given.length).toBeGreaterThan(0);
      expect(given.filter(file => file.split(/[\\/]/).includes('..') || file.includes('evil'))).toEqual([]);
      expect(await fs.readdir(join(tmp, 'q'))).toContain(CHECKPOINT);
      expect(await fs.readdir(secret)).toEqual([]);
      expect(await fs.readdir(dirname(secret))).toEqual(['secret']);
    });

    test("opens a directory whose parent this user can't read, and reopens it", async () => {
      fs.inject(operation => (operation.name === 'syncDir' && operation.path === dirname(QUEUE_DIR) ? fsError('EACCES', 'open', operation.path) : undefined));
      const queue = await openQueue(fs, { paused: true });
      await queue.add({ id: 1 });
      await queue.close();
      const after = await openQueue(fs, { paused: true });
      expect(after.getQueue()).toEqual([{ id: 1 }]);
      await after.close();
    });

    // ProcessQueue builds Error(String(value)), which throws, and left the item in process for good
    test("a worker rejecting with a value that can't be made a string fails its item, and the queue goes on", async () => {
      const ran: unknown[] = [];
      const queue = await openQueue(fs, {
        paused: true,
        concurrency: 1,
        worker: item => {
          ran.push(item.id);
          return item.id === 1 ? Promise.reject(Object.create(null)) : undefined;
        },
      });
      const failed = vi.fn();
      queue.on('failed', failed);
      await queue.addMany([{ id: 2 }, { id: 1 }]);
      queue.resume();
      await queue.onIdle();
      expect(ran).toEqual([1, 2]);
      expect(queue.getDeadLetterQueue()).toEqual([{ id: 1 }]);
      expect(failed.mock.calls[0][1]).toBeInstanceOf(Error);
      await queue.close();
    });

    test.each([
      ["can't be made a string", () => Object.create(null)],
      ['throws when read', () => { throw new Error('no message'); }],
    ])("a dead letter whose error's message %s is recorded all the same", async (_, message) => {
      const error = new Error('x');
      Object.defineProperty(error, 'message', { get: message });
      const queue = await openQueue(fs, { worker: () => Promise.reject(error) });
      await queue.add({ id: 1 });
      await queue.onIdle();
      expect(queue.getDeadLetterQueue()).toEqual([{ id: 1 }]);
      fs.crash();
      const after = await openQueue(fs.restart(), { paused: true });
      expect([after.getQueue(), after.getDeadLetterQueue()]).toEqual([[], [{ id: 1 }]]);
      await after.close();
    });
  });

  describe('found in the third review', () => {
    // ProcessQueue makes an Error of what a comparator or retryDelay throws with Error(String(value)),
    // which throws itself for an object with no prototype
    const unconvertible = () => Object.create(null);

    // ProcessQueue compares the comparator's result with 0 itself, so a result whose conversion to a
    // number throws did so from the retry's timer too, crashing the process
    test.each([
      ['throwing', () => { throw unconvertible(); }],
      ['returning something whose number conversion throws', () => ({ valueOf: () => { throw unconvertible(); } })],
    ])("a comparator %s what can't be made a string as a retry comes back dead-letters the item", async (_, armedResult) => {
      vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout', 'Date'] });
      try {
        let armed = false;
        const comparator = (a: Job, b: Job) => {
          if (armed)
            return armedResult() as unknown as number;
          return (a.p ?? 0) - (b.p ?? 0);
        };
        const { runs, worker } = controlledWorker();
        const queue = await openQueue(fs, { worker, comparator, concurrency: 1, maxRetries: 1, retryDelay: 5 });
        // 1 runs and fails, then 2 runs; the retry of 1 is placed against 3
        await queue.addMany([{ id: 1, p: 0 }, { id: 2, p: 1 }, { id: 3, p: 2 }]);
        await settle();
        runs.shift()!.reject(new Error('once'));
        await settle();
        armed = true;
        vi.advanceTimersByTime(10);
        await settle();
        expect(queue.getDeadLetterQueue()).toEqual([{ id: 1, p: 0 }]);
        runs.forEach(run => run.resolve());
        await queue.close();
      } finally {
        vi.useRealTimers();
      }
    });

    test("a comparator throwing what can't be made a string as an item is retried at once dead-letters it, and the queue goes on", async () => {
      let armed = false;
      const comparator = (a: Job, b: Job) => {
        if (armed)
          throw unconvertible();
        return (a.p ?? 0) - (b.p ?? 0);
      };
      const { runs, worker } = controlledWorker();
      const queue = await openQueue(fs, { worker, comparator, concurrency: 1, maxRetries: 1, retryDelay: 0 });
      await queue.addMany([{ id: 1, p: 0 }, { id: 2, p: 1 }]);
      await settle();
      armed = true;
      runs.shift()!.reject(new Error('once'));
      await settle();
      expect(queue.getDeadLetterQueue()).toEqual([{ id: 1, p: 0 }]);
      expect(runs.map(run => run.item.id)).toEqual([2]);
      runs.forEach(run => run.resolve());
      await queue.close();
    });

    test.each([
      ['throws', () => { throw unconvertible(); }],
      ['returns something whose number conversion throws', () => ({ valueOf: () => { throw unconvertible(); } })],
    ])("a retryDelay that %s what can't be made a string dead-letters the item, and the queue goes on", async (_, retryDelay) => {
      const { runs, worker } = controlledWorker();
      const queue = await openQueue(fs, { worker, concurrency: 1, maxRetries: 1, retryDelay: retryDelay as unknown as () => number, paused: true });
      await queue.addMany([{ id: 2 }, { id: 1 }]);
      queue.resume();
      await settle();
      runs.shift()!.reject(new Error('once'));
      await settle();
      expect(queue.getDeadLetterQueue()).toEqual([{ id: 1 }]);
      expect(runs.map(run => run.item.id)).toEqual([2]);
      runs.forEach(run => run.resolve());
      await queue.close();
    });

    // Timers starved, or an fsync slower than processingTimeout: the item timed out while its take
    // was still being written, and was taken again; its first run is stale, as after a clear()
    test("doesn't start a worker run that timed out before its take was on disk", async () => {
      vi.useFakeTimers({ toFake: ['setInterval', 'clearInterval', 'Date'] });
      try {
        const { runs, worker } = controlledWorker();
        const queue = await openQueue(fs, { worker, concurrency: 1, processingTimeout: 30 });
        await queue.add({ id: 1 });
        await settle();
        expect(runs).toHaveLength(1);
        // Without a turn between them: the item times out and is taken again, twice
        vi.advanceTimersByTime(90);
        await settle();
        await settle();
        // The first run, and the last take's; not the one in between, which timed out unstarted
        expect(runs).toHaveLength(2);
        runs.forEach(run => run.resolve());
        await queue.close();
      } finally {
        vi.useRealTimers();
      }
    });

    // 0.1.0 wrote a dead record's error as the error's message was, a number or nothing at all
    test.each([['a number', 42], ['missing', undefined]])("opens a 0.1.0 journal whose dead record's error is %s", async (_, error) => {
      fs.seed(join(QUEUE_DIR, 'checkpoint'), encodeRecord({ format: 1, generation: 0, snapshot: { queue: [] } }));
      fs.seed(join(QUEUE_DIR, 'journal.0.log'), Buffer.concat([
        encodeRecord({ op: 'put', item: { id: 1 }, at: 1 }),
        encodeRecord({ op: 'take', ids: [1] }),
        encodeRecord({ op: 'dead', item: { id: 1 }, error }),
        encodeRecord({ op: 'put', item: { id: 2 }, at: 2 }),
      ]));
      const queue = await openQueue(fs, { paused: true });
      expect([queue.getQueue(), queue.getDeadLetterQueue()]).toEqual([[{ id: 2 }], [{ id: 1 }]]);
      await queue.close();
    });

    // A plain value thrown is still what the caller sees
    test("a comparator's throw that can be made a string reaches add() as it was", async () => {
      const comparator = () => {
        throw 'not comparable';
      };
      const queue = await openQueue(fs, { paused: true, comparator });
      await queue.add({ id: 1 });
      await expect(queue.add({ id: 2 })).rejects.toBe('not comparable');
      await queue.close();
    });
  });
});
