import { join } from 'node:path';
import PersistentQueue, { FORMAT_VERSION, PersistentQueue as Named } from './persistentQueue';
import { encodeRecord } from './internal/codec';
import { MemoryFileSystem } from './testing/memoryFileSystem';
import { QUEUE_DIR, controlledWorker, openQueue, settle, type Job } from './testHelpers';

describe('FORMAT_VERSION', () => {
  // Each change to the checkpoint or journal format bumps it, and the queue refuses directories in a newer format
  test('is the first on-disk format', () => {
    expect(FORMAT_VERSION).toBe(1);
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
      expect((await fs.readdir(QUEUE_DIR)).sort()).toEqual(['checkpoint', 'journal.0.log', 'lock']);
      // The lock too: a stale one is taken over
      expect((await fs.restart().readdir(QUEUE_DIR)).sort()).toEqual(['checkpoint', 'journal.0.log', 'lock']);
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
      expect(fs.contents(join(QUEUE_DIR, 'lock'))).toBeUndefined();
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
    const files = async (disk = fs) => (await disk.readdir(QUEUE_DIR)).sort();

    test('compact() moves to a new journal, writes its checkpoint, and deletes the old journal', async () => {
      const queue = await openQueue(fs, { paused: true });
      await queue.addMany([{ id: 1 }, { id: 2 }]);
      await queue.compact();
      expect(await files()).toEqual(['checkpoint', 'journal.1.log', 'lock']);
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
      expect(await files()).toEqual(['checkpoint', 'journal.2.log', 'lock']);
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
      expect(await files()).toEqual(['checkpoint', 'journal.1.log', 'lock']);
      await byRecords.close();

      const disk = new MemoryFileSystem();
      const byBytes = await openQueue(disk, { paused: true }, { compactBytes: 100 });
      await byBytes.add({ id: 1, text: 'x'.repeat(40) } as Job);
      await byBytes.add({ id: 2, text: 'x'.repeat(40) } as Job);
      await settle();
      await settle();
      expect(await files(disk)).toEqual(['checkpoint', 'journal.1.log', 'lock']);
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

    test('an automatic one that fails emits compactionError, and waits before trying again', async () => {
      vi.useFakeTimers({ toFake: ['Date'] });
      try {
        const queue = await openQueue(fs, { paused: true }, { compactRecords: 1 });
        const failures = vi.fn();
        queue.on('compactionError', failures);
        const error = new Error('ENOSPC');
        const remove = fs.inject(operation => (operation.name === 'rename' ? error : undefined));
        await queue.add({ id: 1 });
        await settle();
        await settle();
        expect(failures.mock.calls).toEqual([[error]]);
        remove();
        await queue.add({ id: 2 });
        await settle();
        await settle();
        // Still backing off: no new journal yet
        expect(failures).toHaveBeenCalledTimes(1);
        expect(await files()).toEqual(['checkpoint', 'journal.0.log', 'journal.1.log', 'lock']);
        vi.advanceTimersByTime(1001);
        await queue.add({ id: 3 });
        await settle();
        await settle();
        expect(await files()).toEqual(['checkpoint', 'journal.2.log', 'lock']);
        await queue.close();
      } finally {
        vi.useRealTimers();
      }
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
      fs.seed(file('checkpoint'), line({ format: 2, generation: 0, snapshot: {} }));
      await expect(openQueue(fs)).rejects.toThrow(/format 2/);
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
        if (op.name === 'open')
          opens++;
        if (op.name === 'close')
          closes++;
        return undefined;
      });
      const remove = fs.inject(op => (matches(op) ? new Error('ENOSPC') : undefined));
      await expect(openQueue(fs)).rejects.toThrow('ENOSPC');
      remove();
      expect(fs.contents(file('lock'))).toBeUndefined();
      expect(closes).toBe(opens - failedOpens);
    });

    test('a failure listing old files after opening the journal closes the journal and releases the lock', async () => {
      let lists = 0;
      fs.inject(op => (op.name === 'readdir' && ++lists === 2 ? new Error('EIO') : undefined));
      const queue = await openQueue(fs);
      // Deleting old files is best effort: open goes on
      await queue.close();
      expect(fs.contents(file('lock'))).toBeUndefined();
    });
  });

  describe('open, recovering', () => {
    const file = (name: string) => join(QUEUE_DIR, name);
    const line = (record: unknown) => encodeRecord(record);

    test('replays every journal from the checkpoint on, ignoring older ones, and cuts a torn end', async () => {
      fs.seed(file('checkpoint'), line({ format: 1, generation: 4, snapshot: { queue: [{ id: 1 }] } }));
      fs.seed(file('journal.3.log'), line({ op: 'put', item: { id: 99 }, at: 1 }));
      fs.seed(file('journal.4.log'), line({ op: 'put', item: { id: 2 }, at: 1 }));
      fs.seed(file('journal.5.log'), Buffer.concat([line({ op: 'put', item: { id: 3 }, at: 1 }), Buffer.from('torn')]));
      fs.seed(file('checkpoint.tmp'), 'leftover');
      const queue = await openQueue(fs, { paused: true });
      expect(queue.getQueue()).toEqual([{ id: 3 }, { id: 2 }, { id: 1 }]);
      // A fresh generation above them all; the old files are gone
      expect((await fs.readdir(QUEUE_DIR)).sort()).toEqual(['checkpoint', 'journal.6.log', 'lock']);
      await queue.close();
    });

    test('treats a missing journal after the checkpoint as empty', async () => {
      fs.seed(file('checkpoint'), line({ format: 1, generation: 2, snapshot: { queue: [{ id: 1 }] } }));
      const queue = await openQueue(fs, { paused: true });
      expect(queue.getQueue()).toEqual([{ id: 1 }]);
      await queue.close();
    });

    test('makes a nested directory that does not exist', async () => {
      const nested = join(QUEUE_DIR, 'a', 'b');
      const queue = await PersistentQueue._open<Job>({ directory: nested, worker: () => undefined }, { fs });
      expect((await fs.restart().readdir(nested)).sort()).toEqual(['checkpoint', 'journal.0.log', 'lock']);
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

    test("rejects when its checkpoint can't be written, still releasing the lock and losing nothing", async () => {
      const queue = await openQueue(fs, { paused: true });
      await queue.add({ id: 1 });
      const error = new Error('ENOSPC');
      const remove = fs.inject(operation => (operation.name === 'rename' ? error : undefined));
      await expect(queue.close()).rejects.toBe(error);
      remove();
      expect(fs.contents(join(QUEUE_DIR, 'lock'))).toBeUndefined();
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

    test('is shared by every caller, and later calls throw or reject', async () => {
      const queue = await openQueue(fs);
      const closing = queue.close();
      expect(queue.close()).toBe(closing);
      await closing;
      await expect(queue.add({ id: 1 })).rejects.toThrow('The queue is closed');
      expect(() => queue.getQueue()).toThrow('The queue is closed');
    });
  });
});
