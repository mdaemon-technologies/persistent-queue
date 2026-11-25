// The pull API: take() and takeMany() lease items, which callers ack() or release().
import { join } from 'node:path';
import { PersistentQueue } from './persistentQueue';
import { MemoryFileSystem, fsError } from './testing/memoryFileSystem';
import { QUEUE_DIR, controlledWorker, openQueue, settle, type Job } from './testHelpers';

let fs: MemoryFileSystem;

beforeEach(() => {
  fs = new MemoryFileSystem();
});

/** A pull-only queue: no worker */
const openPull = (disk = fs, options: Parameters<typeof openQueue>[1] = {}) => openQueue(disk, { worker: undefined, ...options });

describe('a queue without a worker', () => {
  test('opens, and holds its items until they are taken', async () => {
    const queue = await PersistentQueue._open<Job>({ directory: QUEUE_DIR }, { fs });
    await queue.add({ id: 1 });
    await settle();
    expect(queue.getQueue()).toEqual([{ id: 1 }]);
    await queue.close();
  });

  // Its taker is gone after a restart, so the item must be taken again
  test('puts an item taken before a crash back in the queue, first', async () => {
    const queue = await openPull();
    await queue.addMany([{ id: 1 }, { id: 2 }]);
    expect((await queue.take())?.item).toEqual({ id: 2 });
    fs.crash();

    const after = await openPull(fs.restart());
    expect(after.getQueue()).toEqual([{ id: 2 }, { id: 1 }]);
    expect(after.getInProcess()).toEqual([]);
    await after.close();
  });
});

describe('take and takeMany', () => {
  test('take resolves once the take is on disk, with a copy of the item', async () => {
    const queue = await openPull();
    await queue.add({ id: 1, n: 1 });
    let durable = false;
    fs.inject(operation => {
      if (operation.name === 'datasync')
        durable = true;
      return undefined;
    });
    const lease = await queue.take();
    expect(durable).toBe(true);
    expect(lease?.item).toEqual({ id: 1, n: 1 });
    lease!.item.n = 2;
    expect(queue.getInProcess()).toEqual([{ id: 1, n: 1 }]);
    expect(fs.contents(join(QUEUE_DIR, 'journal.0.log'))).toContain('"op":"take"');
    await queue.close();
  });

  test('take is undefined when nothing is queued, or the queue is paused', async () => {
    const queue = await openPull();
    expect(await queue.take()).toBeUndefined();
    await queue.add({ id: 1 });
    queue.pause();
    expect(await queue.take()).toBeUndefined();
    queue.resume();
    expect((await queue.take())?.item).toEqual({ id: 1 });
    await queue.close();
  });

  test('takeMany takes up to count items from the front, in one record', async () => {
    const queue = await openPull();
    await queue.addMany([{ id: 1 }, { id: 2 }, { id: 3 }]);
    const leases = await queue.takeMany(2);
    expect(leases.map(lease => lease.item)).toEqual([{ id: 3 }, { id: 2 }]);
    expect((await queue.takeMany(5)).map(lease => lease.item)).toEqual([{ id: 1 }]);
    expect(await queue.takeMany(0)).toEqual([]);
    expect(fs.contents(join(QUEUE_DIR, 'journal.0.log'))).toContain('"op":"take","ids":[3,2]');
    await queue.close();
  });

  test.each([-1, 1.5, NaN, '2'])('takeMany rejects a count of %j with a RangeError', async count => {
    const queue = await openPull();
    await expect(queue.takeMany(count as any)).rejects.toBeInstanceOf(RangeError);
    await queue.close();
  });

  test('take and takeMany reject once the queue is closed', async () => {
    const queue = await openPull();
    await queue.close();
    await expect(queue.take()).rejects.toThrow('The queue is closed');
    await expect(queue.takeMany(1)).rejects.toThrow('The queue is closed');
  });

  // As in ProcessQueue, the worker and takers share the in-process items
  test('with a worker too, taken items count toward concurrency', async () => {
    const { runs, worker } = controlledWorker();
    const queue = await openQueue(fs, { worker, concurrency: 1 });
    await queue.add({ id: 1 });
    await settle();
    await queue.addMany([{ id: 2 }, { id: 3 }]);
    expect((await queue.take())?.item).toEqual({ id: 3 });
    runs[0].resolve();
    await settle();
    // The taken item holds the only slot
    expect(runs).toHaveLength(1);
    await queue.close();
  });
});

describe('Lease.ack', () => {
  test('resolves true once the completion is on disk, and the item is gone for good', async () => {
    const queue = await openPull();
    await queue.add({ id: 1 });
    const lease = (await queue.take())!;
    const done = vi.fn();
    queue.on('done', done);
    expect(await lease.ack()).toBe(true);
    expect(done).toHaveBeenCalledWith({ id: 1 }, undefined);
    fs.crash();
    const after = await openPull(fs.restart());
    expect([after.getQueue(), after.getInProcess()]).toEqual([[], []]);
    await after.close();
  });

  test('is false the second time, changing nothing', async () => {
    const queue = await openPull();
    await queue.add({ id: 1 });
    const lease = (await queue.take())!;
    await lease.ack();
    await queue.add({ id: 1, n: 2 });
    expect(await lease.ack()).toBe(false);
    expect(queue.getQueue()).toEqual([{ id: 1, n: 2 }]);
    await queue.close();
  });

  test('is false after clear()', async () => {
    const queue = await openPull();
    await queue.add({ id: 1 });
    const lease = (await queue.take())!;
    await queue.clear();
    expect(await lease.ack()).toBe(false);
    await queue.close();
  });

  // After a timeout the item may be taken again; the old lease must not complete the new take
  test('is false once the lease timed out, even after the item was taken again', async () => {
    vi.useFakeTimers({ toFake: ['setInterval', 'clearInterval', 'Date'] });
    try {
      const queue = await openPull(fs, { processingTimeout: 100 });
      await queue.add({ id: 1 });
      const first = (await queue.take())!;
      vi.advanceTimersByTime(160);
      expect(queue.getQueue()).toEqual([{ id: 1 }]);
      const second = (await queue.take())!;
      expect(await first.ack()).toBe(false);
      expect(queue.getInProcess()).toEqual([{ id: 1 }]);
      expect(await second.ack()).toBe(true);
      await queue.close();
    } finally {
      vi.useRealTimers();
    }
  });

  test("frees the item's slot for the worker", async () => {
    const { runs, worker } = controlledWorker();
    const queue = await openQueue(fs, { worker, concurrency: 1 });
    await queue.add({ id: 1 });
    await settle();
    await queue.addMany([{ id: 2 }, { id: 3 }]);
    const lease = (await queue.take())!;
    runs[0].resolve();
    await settle();
    // The lease holds the only slot
    expect(runs).toHaveLength(1);
    await lease.ack();
    await settle();
    expect(runs.map(run => run.item)).toEqual([{ id: 1 }, { id: 2 }]);
    runs[1].resolve();
    await queue.close();
  });

  test('rejects once the queue is closed', async () => {
    const queue = await openPull();
    await queue.add({ id: 1 });
    const lease = (await queue.take())!;
    await queue.close();
    await expect(lease.ack()).rejects.toThrow('The queue is closed');
  });
});

describe('Lease.release', () => {
  const journal = () => fs.contents(join(QUEUE_DIR, 'journal.0.log'))!;

  test('puts the item back in the queue, durably, as one put record', async () => {
    const queue = await openPull();
    await queue.addMany([{ id: 1 }, { id: 2 }]);
    const lease = (await queue.take())!;
    expect(await lease.release()).toBe(true);
    expect(queue.getQueue()).toEqual([{ id: 2 }, { id: 1 }]);
    // No ack before the put: a torn write could keep the ack and lose the put
    const ops = journal().trim().split('\n').map(line => JSON.parse(line.slice(9)).op);
    expect(ops).toEqual(['put', 'put', 'take', 'put']);
    fs.crash();
    const after = await openPull(fs.restart());
    expect(after.getQueue()).toEqual([{ id: 2 }, { id: 1 }]);
    await after.close();
  });

  test("doesn't count as done: done handlers don't see it, and a once handler waits for a real one", async () => {
    const queue = await openPull();
    await queue.add({ id: 1 });
    const done = vi.fn();
    const once = vi.fn();
    queue.on('done', done);
    queue.once('done', once);
    await (await queue.take())!.release();
    expect([done.mock.calls.length, once.mock.calls.length]).toEqual([0, 0]);
    await (await queue.take())!.ack();
    expect([done.mock.calls.length, once.mock.calls.length]).toEqual([1, 1]);
    await queue.add({ id: 2 });
    await (await queue.take())!.ack();
    expect([done.mock.calls.length, once.mock.calls.length]).toEqual([2, 1]);
    await queue.close();
  });

  test('goes past maxSize if the queue filled meanwhile', async () => {
    const queue = await openPull(fs, { maxSize: 1 });
    await queue.add({ id: 1 });
    const lease = (await queue.take())!;
    await queue.add({ id: 2 });
    expect(await lease.release()).toBe(true);
    expect(queue.size()).toBe(2);
    await queue.close();
  });

  test('is false for a stale lease', async () => {
    const queue = await openPull();
    await queue.add({ id: 1 });
    const acked = (await queue.take())!;
    await acked.ack();
    expect(await acked.release()).toBe(false);
    await queue.add({ id: 1 });
    const released = (await queue.take())!;
    expect(await released.release()).toBe(true);
    expect(await released.release()).toBe(false);
    expect(await released.ack()).toBe(false);
    expect(queue.getQueue()).toEqual([{ id: 1 }]);
    await queue.close();
  });

  // As for a timed-out item: it has left memory, its release isn't recorded, so it comes back
  test('rejects, and is fatal, if the comparator throws; the item is back after a restart', async () => {
    let armed = false;
    const comparator = (a: { id: number | string }, b: { id: number | string }) => {
      if (armed && (a.id === 1 || b.id === 1))
        throw new Error('comparator broke');
      return 0;
    };
    const queue = await openPull(fs, { comparator });
    await queue.addMany([{ id: 1 }, { id: 2 }]);
    const lease = (await queue.take())!;
    expect(lease.item.id).toBe(1);
    const fatal = vi.fn();
    queue.on('fatal', fatal);
    armed = true;
    await expect(lease.release()).rejects.toThrow('comparator broke');
    expect(fatal).toHaveBeenCalled();
    await queue.close();
    const after = await openPull(fs.restart());
    expect(after.getQueue().map(item => item.id).sort()).toEqual([1, 2]);
    await after.close();
  });

  test('rejects once the queue is closed', async () => {
    const queue = await openPull();
    await queue.add({ id: 1 });
    const lease = (await queue.take())!;
    await queue.close();
    await expect(lease.release()).rejects.toThrow('The queue is closed');
  });
});

describe('close, with leases out', () => {
  // A taker may never come back; its item is back in the queue after the next open
  test("doesn't wait for leases, and a leased item is queued after the next open", async () => {
    const queue = await openPull();
    await queue.add({ id: 1 });
    expect(await queue.take()).toBeDefined();
    await queue.close();
    const after = await openPull();
    expect(after.getQueue()).toEqual([{ id: 1 }]);
    await after.close();
  });

  // Takers can hold any number of items; after a restart they are all queued again
  test('a directory holding more than maxSize opens, and refuses new adds until it drains', async () => {
    const queue = await openPull(fs, { maxSize: 2 });
    await queue.addMany([{ id: 1 }, { id: 2 }]);
    await queue.takeMany(2);
    await queue.addMany([{ id: 3 }, { id: 4 }]);
    await queue.close();

    const after = await openPull(fs, { maxSize: 2 });
    expect(after.size()).toBe(4);
    await expect(after.add({ id: 5 })).rejects.toThrow('Queue size limit reached');
    await after.takeMany(3);
    expect(await after.add({ id: 5 })).toBe(true);
    await after.close();
  });
});

describe('found in review', () => {
  // A listener that clears the queue during the take: the item is no longer taken, so no lease
  test('take hands out no lease for an item a listener cleared during the take', async () => {
    const { runs, worker } = controlledWorker();
    const queue = await openQueue(fs, { worker, concurrency: 1 });
    await queue.add({ id: 0 });
    await settle();
    await queue.add({ id: 1 });
    queue.once('processing', () => {
      void queue.clear();
      void queue.add({ id: 1, n: 2 });
    });
    expect(await queue.take()).toBeUndefined();
    await settle();
    // The worker runs the re-added item, and nothing can ack it but the worker
    expect(runs.map(run => run.item)).toEqual([{ id: 0 }, { id: 1, n: 2 }]);
    runs.forEach(run => run.resolve());
    await queue.close();
  });

  test('takeMany hands out no leases for items a listener cleared during the take', async () => {
    const queue = await openPull();
    await queue.addMany([{ id: 1 }, { id: 2 }]);
    queue.once('processing', () => {
      void queue.clear();
    });
    expect(await queue.takeMany(2)).toEqual([]);
    await queue.close();
  });

  // Between ProcessQueue's release and the re-queue, the queue looks idle for a moment
  test('release() emits no drain or empty, and onIdle() waits on', async () => {
    const queue = await openPull();
    await queue.add({ id: 1 });
    const lease = (await queue.take())!;
    const events: string[] = [];
    queue.on('drain', () => {
      events.push('drain');
    });
    queue.on('empty', () => {
      events.push('empty');
    });
    let idle = false;
    void queue.onIdle().then(() => {
      idle = true;
    }, () => undefined);
    await lease.release();
    await settle();
    expect(events).toEqual([]);
    expect(idle).toBe(false);
    // Taking it again really empties the queue, and acking it really leaves it idle
    await (await queue.take())!.ack();
    await settle();
    expect(events).toEqual(['empty', 'drain']);
    expect(idle).toBe(true);
    await queue.close();
  });

  // As in ProcessQueue: every on() handler, then the once() handlers
  test('once handlers run after on handlers, as in ProcessQueue', async () => {
    const queue = await openPull();
    const order: string[] = [];
    queue.once('added', () => {
      order.push('once');
    });
    queue.on('added', () => {
      order.push('on');
    });
    await queue.add({ id: 1 });
    expect(order).toEqual(['on', 'once']);
    await queue.close();
  });

  test("a handler's error doesn't stop the others, and goes to onListenerError", async () => {
    const onListenerError = vi.fn();
    const queue = await openPull(fs, { onListenerError });
    const error = new Error('handler broke');
    const after = vi.fn();
    queue.on('added', () => {
      throw error;
    });
    queue.on('added', after);
    await queue.add({ id: 1 });
    expect(after).toHaveBeenCalled();
    expect(onListenerError).toHaveBeenCalledWith(error, 'added');
    await queue.close();
  });

  test('a handler added during an emit runs from the next one, and one removed during it does not run', async () => {
    const queue = await openPull();
    const late = vi.fn();
    const removed = vi.fn();
    queue.on('added', () => {
      queue.on('added', late);
      queue.off('added', removed);
    });
    queue.on('added', removed);
    await queue.add({ id: 1 });
    expect([late.mock.calls.length, removed.mock.calls.length]).toEqual([0, 0]);
    await queue.add({ id: 2 });
    expect(late).toHaveBeenCalledTimes(1);
    await queue.close();
  });

  // Each add evicts the oldest queued item, so the queue stays above maxSize until items are taken
  test('an over-full directory with drop-oldest keeps its size, evicting one item per add', async () => {
    const queue = await openPull(fs, { maxSize: 1 });
    await queue.addMany([{ id: 1 }]);
    await queue.take();
    await queue.add({ id: 2 });
    await queue.close();
    const after = await openPull(fs, { maxSize: 1, overflowStrategy: 'drop-oldest' });
    expect(after.size()).toBe(2);
    expect(await after.add({ id: 3 })).toBe(true);
    expect(after.size()).toBe(2);
    await after.close();
  });
});

describe('found in the second review', () => {
  // ProcessQueue takes every expired item out, then emits 'expired' for each: the delete record of
  // an item later in the batch came after a put an earlier event's listener made for its id
  // The clear's record wiped which items had expired with their deletes still to come
  test("an 'expired' listener's clear() then add of an id expiring with the item is kept through a crash", async () => {
    vi.useFakeTimers({ toFake: ['Date'] });
    try {
      const queue = await openPull(fs, { ttl: 1000 });
      await queue.addMany([{ id: 'a' }, { id: 'b' }, { id: 'c' }]);
      vi.advanceTimersByTime(5000);
      const adds: Promise<unknown>[] = [];
      queue.once('expired', () => {
        adds.push(queue.clear());
        for (const id of ['a', 'b', 'c'])
          adds.push(queue.add({ id, n: 1 }));
      });
      const lease = await queue.take();
      await Promise.all(adds);
      const live = [lease?.item, ...queue.getQueue()];
      expect(live.map(item => item?.id).sort()).toEqual(['a', 'b', 'c']);
      fs.crash();
      const after = await openPull(fs.restart(), { ttl: 1000 });
      expect(after.getQueue()).toEqual(live);
      await after.close();
    } finally {
      vi.useRealTimers();
    }
  });

  // Emitted for real once the eviction was over, they weren't emitted again for the hidden copies
  test.each([
    ['takes', 'take', ['empty']],
    ['removes', 'remove', ['empty', 'drain']],
  ] as const)("drop-oldest emits empty and drain once when an 'added' listener %s the new item", async (_, action, expected) => {
    const queue = await openPull(fs, { maxSize: 1, overflowStrategy: 'drop-oldest' });
    await queue.add({ id: 1 });
    const events: string[] = [];
    queue.on('empty', () => events.push('empty'));
    queue.on('drain', () => events.push('drain'));
    queue.on('added', item => {
      if (item.id === 2)
        void (action === 'take' ? queue.take() : queue.remove(2));
    });
    expect(await queue.add({ id: 2 })).toBe(true);
    await settle();
    expect(events).toEqual(expected);
    await queue.close();
  });

  // In ProcessQueue the new item is in when 'removed' fires, so the listener's clear() clears it too
  test("drop-oldest adds nothing when a 'removed' listener cleared the queue", async () => {
    const queue = await openPull(fs, { maxSize: 2, overflowStrategy: 'drop-oldest' });
    await queue.addMany([{ id: 1 }, { id: 2 }]);
    let clearing: Promise<void> | undefined;
    queue.once('removed', () => {
      clearing = queue.clear();
    });
    const events: string[] = [];
    queue.on('empty', () => events.push('empty'));
    queue.on('drain', () => events.push('drain'));
    expect(await queue.add({ id: 3 })).toBe(true);
    await clearing;
    expect(queue.getQueue()).toEqual([]);
    // Hidden while the eviction ran, as ProcessQueue's new item would be in; the clear emptied it
    expect(events).toEqual(['empty', 'drain']);
    fs.crash();
    const after = await openPull(fs.restart(), { maxSize: 2, overflowStrategy: 'drop-oldest' });
    expect(after.getQueue()).toEqual([]);
    await after.close();
  });

  // The item being admitted counted as queued after the clear that took it too, so the queue looked
  // fuller than it was: an add was refused, or evicted one the listener had just added
  test.each([
    [1, [{ id: 'c' }]],
    [2, [{ id: 'c1' }, { id: 'c2' }]],
  ])("drop-oldest finds room for adds a 'removed' listener makes after its clear(), with maxSize %i", async (maxSize, added) => {
    const queue = await openPull(fs, { maxSize, overflowStrategy: 'drop-oldest' });
    await queue.addMany(Array.from({ length: maxSize }, (_, index) => ({ id: index })));
    const events: string[] = [];
    let adds: Promise<boolean>[] = [];
    queue.once('removed', item => {
      events.push(`removed ${item.id}`);
      void queue.clear();
      adds = added.map(job => queue.add(job));
    });
    queue.on('empty', () => events.push('empty'));
    queue.on('drain', () => events.push('drain'));
    expect(await queue.add({ id: 'b' })).toBe(true);
    expect(await Promise.all(adds)).toEqual(added.map(() => true));
    // Newest first, as without emplace
    expect(queue.getQueue()).toEqual([...added].reverse());
    // Emitted as the clear empties the queue, as ProcessQueue does
    expect(events).toEqual(['removed 0', 'empty', 'drain']);
    fs.crash();
    const after = await openPull(fs.restart(), { maxSize, overflowStrategy: 'drop-oldest' });
    expect(after.getQueue()).toEqual([...added].reverse());
    await after.close();
  });

  const byId = (a: Job, b: Job) => String(a.id).localeCompare(String(b.id));
  test.each([
    ['', {}],
    [' with emplace', { emplace: true }],
    [' with a comparator', { comparator: byId }],
  ])("an 'expired' listener's add of an id expiring with the item is kept through a crash%s", async (_, order) => {
    vi.useFakeTimers({ toFake: ['Date'] });
    try {
      const queue = await openPull(fs, { ttl: 1000, ...order });
      await queue.addMany([{ id: 'a' }, { id: 'b' }, { id: 'c' }]);
      vi.advanceTimersByTime(5000);
      const adds: Promise<boolean>[] = [];
      queue.once('expired', () => {
        for (const id of ['a', 'b', 'c'])
          adds.push(queue.add({ id, n: 1 }));
      });
      const lease = await queue.take();
      expect(await Promise.all(adds)).toEqual([true, true, true]);
      const live = [lease?.item, ...queue.getQueue()];
      expect(live.map(item => item?.id).sort()).toEqual(['a', 'b', 'c']);
      fs.crash();
      const after = await openPull(fs.restart(), { ttl: 1000, ...order });
      expect(after.getQueue()).toEqual(live);
      await after.close();
    } finally {
      vi.useRealTimers();
    }
  });

  // ProcessQueue emits 'removed' once the new item is in, so the listener's add updates it
  test("drop-oldest evicts once when a 'removed' listener adds the incoming id, and keeps the listener's version", async () => {
    const queue = await openPull(fs, { maxSize: 3, overflowStrategy: 'drop-oldest' });
    await queue.addMany([{ id: 1 }, { id: 2 }, { id: 3 }]);
    const removed: unknown[] = [];
    let adding: Promise<boolean> | undefined;
    queue.on('removed', item => {
      removed.push(item.id);
      adding ??= queue.add({ id: 4, n: 1 });
    });
    expect(await queue.add({ id: 4 })).toBe(true);
    expect(await adding).toBe(true);
    expect(removed).toEqual([1]);
    expect(queue.size()).toBe(3);
    const items = queue.getQueue();
    expect(items).toContainEqual({ id: 4, n: 1 });
    fs.crash();
    const after = await openPull(fs.restart(), { maxSize: 3, overflowStrategy: 'drop-oldest' });
    expect(after.getQueue()).toEqual(items);
    await after.close();
  });

  // ProcessQueue expires items before it takes one: a clear by an 'expired' listener came before the
  // take, and the item then taken was left in process, with no lease to ack or release it
  describe.each(['take', 'takeMany'] as const)("%s, after an 'expired' listener cleared and added", method => {
    test('leases what it took', async () => {
      vi.useFakeTimers({ toFake: ['Date'] });
      try {
        const queue = await openPull(fs, { ttl: 1000 });
        await queue.add({ id: 'old' });
        vi.advanceTimersByTime(5000);
        queue.once('expired', () => {
          void queue.clear();
          void queue.add({ id: 'fresh' });
        });
        const leases = method === 'take' ? [await queue.take()] : await queue.takeMany(1);
        expect(leases.map(lease => lease?.item)).toEqual([{ id: 'fresh' }]);
        expect(await leases[0]!.ack()).toBe(true);
        expect(queue.getInProcess()).toEqual([]);
        await queue.close();
      } finally {
        vi.useRealTimers();
      }
    });
  });

  // With a worker, ProcessQueue's release starts the next item, and its listeners ran before the
  // released item was back: the item was neither taken nor queued, and its put not yet written
  describe("release() runs no listener before its item is back", () => {
    /** A worker queue, concurrency 1, with X leased and Y waiting for X's slot */
    async function leasedWithWaiting() {
      const { runs, worker } = controlledWorker();
      const queue = await openQueue(fs, { worker, concurrency: 1 });
      await queue.add({ id: 'A' });
      await settle();
      await queue.addMany([{ id: 'Y' }, { id: 'X', n: 1 }]);
      const lease = (await queue.take())!;
      expect(lease.item.id).toBe('X');
      runs.shift()!.resolve();
      await settle();
      expect([runs, queue.getQueue()]).toEqual([[], [{ id: 'Y' }]]);
      return { queue, lease, runs };
    }

    test("a listener's compaction keeps the released item, even when the journal then fails", async () => {
      const { queue, lease, runs } = await leasedWithWaiting();
      let compacting: Promise<unknown> | undefined;
      queue.once('processing', () => {
        compacting = queue.compact().catch(error => error);
      });
      fs.inject(op => (op.name === 'write' && op.path.endsWith('journal.1.log') ? fsError('EIO', 'write', op.path) : undefined));
      await lease.release().catch(() => undefined);
      await compacting;
      await settle();
      runs.forEach(run => run.resolve());
      await queue.close().catch(() => undefined);
      const after = await openQueue(fs.restart(), { paused: true });
      expect(after.getQueue().map(item => item.id).sort()).toEqual(['X', 'Y']);
      await after.close();
    });

    test("a listener's clear() clears the released item too", async () => {
      const { queue, lease, runs } = await leasedWithWaiting();
      let cleared: Promise<void> | undefined;
      queue.once('processing', () => {
        cleared = queue.clear();
      });
      expect(await lease.release()).toBe(true);
      await cleared;
      expect([queue.getQueue(), queue.getInProcess()]).toEqual([[], []]);
      runs.forEach(run => run.resolve());
      await queue.close();
    });

    test('emits no paused or resumed of its own', async () => {
      const { queue, lease, runs } = await leasedWithWaiting();
      const events: string[] = [];
      queue.on('paused', () => events.push('paused'));
      queue.on('resumed', () => events.push('resumed'));
      expect(await lease.release()).toBe(true);
      expect(events).toEqual([]);
      runs.forEach(run => run.resolve());
      await queue.close();
    });

    // A taker driven by 'added' takes the released item as it comes back
    test.each(['take', 'takeMany'] as const)("lets an 'added' listener %s the item as it comes back", async method => {
      const queue = await openPull();
      await queue.add({ id: 1 });
      const lease = (await queue.take())!;
      let taking: Promise<unknown> | undefined;
      queue.once('added', () => {
        taking = method === 'take' ? queue.take() : queue.takeMany(1).then(([first]) => first);
      });
      expect(await lease.release()).toBe(true);
      const again = (await taking) as { item: unknown; ack(): Promise<boolean> } | undefined;
      expect(again?.item).toEqual({ id: 1 });
      expect(await again!.ack()).toBe(true);
      expect([queue.getQueue(), queue.getInProcess()]).toEqual([[], []]);
      await queue.close();
    });

    // Its own resume emits 'resumed' before it starts workers, whose listeners may resume too
    test("hides only its own resumed: a 'processing' listener's resume() is seen", async () => {
      const { queue, lease, runs } = await leasedWithWaiting();
      const resumed = vi.fn();
      queue.once('processing', () => {
        queue.on('resumed', resumed);
        queue.resume();
      });
      expect(await lease.release()).toBe(true);
      expect(resumed).toHaveBeenCalledTimes(1);
      runs.forEach(run => run.resolve());
      await queue.close();
    });

    test("keeps a listener's pause(), and emits it", async () => {
      const queue = await openPull();
      await queue.add({ id: 1 });
      const lease = (await queue.take())!;
      const events: string[] = [];
      queue.on('paused', () => events.push('paused'));
      queue.on('resumed', () => events.push('resumed'));
      queue.once('added', () => queue.pause());
      expect(await lease.release()).toBe(true);
      expect(events).toEqual(['paused']);
      expect(await queue.take()).toBeUndefined();
      queue.resume();
      expect((await queue.take())?.item).toEqual({ id: 1 });
      expect(events).toEqual(['paused', 'resumed']);
      await queue.close();
    });

    test("a listener's add of the released id isn't overwritten by the release", async () => {
      const { queue, lease, runs } = await leasedWithWaiting();
      let adding: Promise<boolean> | undefined;
      queue.once('processing', () => {
        adding = queue.add({ id: 'X', n: 2 });
      });
      expect(await lease.release()).toBe(true);
      // The released item is back first, and the worker took it: the add finds it in process
      expect(await adding).toBe(false);
      expect(queue.getInProcess()).toEqual([{ id: 'X', n: 1 }]);
      runs.forEach(run => run.resolve());
      await queue.close();
    });
  });
});
