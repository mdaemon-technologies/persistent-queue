import type { Snapshot } from '@mdaemon/process-queue';
import { CorruptionError } from './codec';
import type { JournalRecord } from './records';
import { recover, type RecoveryOptions } from './recovery';

type Job = { id: number | string; p?: number; v?: string };

const EMPTY = { queue: [], inProcess: [], deadLetterQueue: [], itemState: [] };
const byPriority = (a: Job, b: Job) => (a.p ?? 0) - (b.p ?? 0);

/** Recovers from a checkpoint snapshot (if any) and one journal of records */
function fold(records: JournalRecord[], options: RecoveryOptions<Job> = {}, snapshot?: Snapshot<Job>) {
  return recover<Job>({
    checkpoint: snapshot && { file: 'checkpoint', snapshot },
    journals: [{ file: 'journal.0.log', records }],
    options,
  });
}

const put = (id: number | string, extra: Partial<Job> = {}, at = 1000): JournalRecord => ({ op: 'put', item: { id, ...extra }, at });
const ids = (items: Job[]) => items.map(item => item.id);

describe('recover', () => {
  test('starts empty, with no checkpoint and no records', () => {
    expect(recover({ journals: [] })).toEqual(EMPTY);
  });

  test('returns a checkpoint unchanged when there are no records', () => {
    const snapshot = {
      queue: [{ id: 9 }, { id: 1 }, { id: 2 }],
      inProcess: [{ id: 3 }],
      deadLetterQueue: [{ id: 4 }],
      itemState: [{ id: 9, attempts: 1, retryAt: 5000 }, { id: 1, enqueuedAt: 900 }, { id: 2, attempts: 2 }, { id: 3, attempts: 1 }],
    };
    expect(fold([], { ttl: 100 }, snapshot)).toEqual(snapshot);
  });

  // serialize() never writes one, but it must not leave attempts behind for a later item with that id
  test("ignores a checkpoint's itemState entry for an id it doesn't hold", () => {
    const snapshot = { queue: [], itemState: [{ id: 5, attempts: 2 }] };
    expect(fold([put(5)], {}, snapshot)).toEqual({ ...EMPTY, queue: [{ id: 5 }] });
  });

  test('accepts a checkpoint without the optional lists', () => {
    expect(fold([], {}, { queue: [{ id: 1 }] })).toEqual({ ...EMPTY, queue: [{ id: 1 }] });
  });

  test('replays several journals in order', () => {
    const snapshot = recover<Job>({
      journals: [{ file: 'journal.0.log', records: [put(1)] }, { file: 'journal.1.log', records: [{ op: 'delete', id: 1 }, put(2)] }],
    });
    expect(snapshot.queue).toEqual([{ id: 2 }]);
  });

  describe('put', () => {
    test('puts a new item at the front by default, at the back with emplace, or in comparator order after its equals', () => {
      expect(ids(fold([put(1), put(2), put(3)]).queue)).toEqual([3, 2, 1]);
      expect(ids(fold([put(1), put(2), put(3)], { emplace: true }).queue)).toEqual([1, 2, 3]);
      const sorted = fold([put(1, { p: 2 }), put(2, { p: 1 }), put(3, { p: 2 }), put(4, { p: 0 })], { comparator: byPriority });
      expect(ids(sorted.queue)).toEqual([4, 2, 1, 3]);
    });

    test('moves an update to its insert position, or replaces it in place with emplace', () => {
      expect(fold([put(1), put(2), put(3), put(1, { v: 'new' })]).queue).toEqual([{ id: 1, v: 'new' }, { id: 3 }, { id: 2 }]);
      expect(fold([put(1), put(2), put(3), put(2, { v: 'new' })], { emplace: true }).queue).toEqual([{ id: 1 }, { id: 2, v: 'new' }, { id: 3 }]);
      const resorted = fold([put(1, { p: 1 }), put(2, { p: 2 }), put(1, { p: 3 })], { comparator: byPriority });
      expect(resorted.queue).toEqual([{ id: 2, p: 2 }, { id: 1, p: 3 }]);
    });

    // ProcessQueue replaces in place even with a comparator, leaving the queue unsorted
    test('with emplace and a comparator, an update stays in place', () => {
      const snapshot = fold([put(1, { p: 1 }), put(2, { p: 2 }), put(1, { p: 3 })], { comparator: byPriority, emplace: true });
      expect(snapshot.queue).toEqual([{ id: 1, p: 3 }, { id: 2, p: 2 }]);
    });

    test('records the enqueue time only with a TTL', () => {
      expect(fold([put(1, {}, 1000), put(2, {}, 2000)], { ttl: 50 }).itemState).toEqual([{ id: 2, enqueuedAt: 2000 }, { id: 1, enqueuedAt: 1000 }]);
      expect(fold([put(1, {}, 1000)]).itemState).toEqual([]);
    });

    test("an update resets the enqueue time and keeps the item's attempts", () => {
      const records: JournalRecord[] = [put(1, {}, 1000), { op: 'take', ids: [1] }, { op: 'requeue', id: 1, attempt: 1 }, put(1, { v: 'x' }, 3000)];
      expect(fold(records, { ttl: 50 }).itemState).toEqual([{ id: 1, attempts: 1, enqueuedAt: 3000 }]);
    });

    // The wrapper queues a timed-out item again; ProcessQueue never emits 'added' for an in-flight id
    test('for an in-process id, releases it first, forgetting its attempts', () => {
      const records: JournalRecord[] = [put(1), { op: 'take', ids: [1] }, { op: 'requeue', id: 1, attempt: 1 }, { op: 'take', ids: [1] }, put(1, { v: 'again' })];
      expect(fold(records)).toEqual({ ...EMPTY, queue: [{ id: 1, v: 'again' }] });
    });

    // Its retry timer fired with no record; it is put back as ProcessQueue's insertRetry did, then updated
    test('for an id awaiting a retry, puts it back as a retry first, keeping its attempts', () => {
      const records: JournalRecord[] = [put(1), put(2), { op: 'take', ids: [2] }, { op: 'retry', id: 2, attempt: 1, retryAt: 9000 }, put(3), put(2, { v: 'u' })];
      const emplaced = fold(records, { emplace: true });
      expect(emplaced.queue).toEqual([{ id: 2, v: 'u' }, { id: 1 }, { id: 3 }]);
      expect(emplaced.itemState).toEqual([{ id: 2, attempts: 1 }]);
    });
  });

  describe('take', () => {
    test('moves items to in-process in order, dropping their enqueue time and keeping attempts', () => {
      const records: JournalRecord[] = [put(1, {}, 1), put(2, {}, 2), { op: 'take', ids: [1] }, { op: 'requeue', id: 1, attempt: 1 }, { op: 'take', ids: [2, 1] }];
      expect(fold(records, { ttl: 50 })).toEqual({ ...EMPTY, inProcess: [{ id: 2 }, { id: 1 }], itemState: [{ id: 1, attempts: 1 }] });
    });

    test('takes an item awaiting a retry, whose timer fired', () => {
      const records: JournalRecord[] = [put(1), { op: 'take', ids: [1] }, { op: 'retry', id: 1, attempt: 1, retryAt: 9000 }, { op: 'take', ids: [1] }];
      expect(fold(records)).toEqual({ ...EMPTY, inProcess: [{ id: 1 }], itemState: [{ id: 1, attempts: 1 }] });
    });

    test('ignores an id it does not have', () => {
      expect(fold([put(1), { op: 'take', ids: [7] }])).toEqual({ ...EMPTY, queue: [{ id: 1 }] });
    });
  });

  describe('ack, ackAll and release', () => {
    const running: JournalRecord[] = [put(1), put(2), { op: 'take', ids: [1, 2] }];

    test('ack removes an in-process item', () => {
      expect(fold([...running, { op: 'ack', id: 1 }])).toEqual({ ...EMPTY, inProcess: [{ id: 2 }] });
    });

    test('ackAll removes every in-process item and its attempts', () => {
      const records: JournalRecord[] = [put(1), { op: 'take', ids: [1] }, { op: 'requeue', id: 1, attempt: 1 }, { op: 'take', ids: [1] }, { op: 'ackAll' }];
      expect(fold(records)).toEqual(EMPTY);
    });

    test('release removes an in-process item and its attempts', () => {
      const records: JournalRecord[] = [put(1), { op: 'take', ids: [1] }, { op: 'requeue', id: 1, attempt: 1 }, { op: 'take', ids: [1] }, { op: 'release', id: 1 }];
      expect(fold(records)).toEqual(EMPTY);
    });

    test('ack and release leave a queued item with the same id alone', () => {
      expect(fold([put(1), { op: 'ack', id: 1 }, { op: 'release', id: 1 }]).queue).toEqual([{ id: 1 }]);
    });
  });

  describe('delete', () => {
    test('removes a queued item, or one awaiting a retry, with its attempts', () => {
      const records: JournalRecord[] = [put(1), put(2), { op: 'take', ids: [2] }, { op: 'retry', id: 2, attempt: 1, retryAt: 9 }, { op: 'delete', id: 1 }, { op: 'delete', id: 2 }];
      expect(fold(records, { ttl: 10 })).toEqual(EMPTY);
    });

    test('leaves an in-process item, and its attempts, alone', () => {
      const records: JournalRecord[] = [put(1), { op: 'take', ids: [1] }, { op: 'requeue', id: 1, attempt: 1 }, { op: 'take', ids: [1] }, { op: 'delete', id: 1 }];
      expect(fold(records)).toEqual({ ...EMPTY, inProcess: [{ id: 1 }], itemState: [{ id: 1, attempts: 1 }] });
    });
  });

  describe('retry and requeue', () => {
    test('retry moves an in-process item to awaiting a retry, after any already waiting, listed first', () => {
      const records: JournalRecord[] = [put(1), put(2), put(3), { op: 'take', ids: [3, 2] },
        { op: 'retry', id: 2, attempt: 1, retryAt: 700 }, { op: 'retry', id: 3, attempt: 2, retryAt: 600 }];
      expect(fold(records)).toEqual({
        ...EMPTY,
        queue: [{ id: 2 }, { id: 3 }, { id: 1 }],
        itemState: [{ id: 2, attempts: 1, retryAt: 700 }, { id: 3, attempts: 2, retryAt: 600 }],
      });
    });

    test('requeue puts an in-process item back at the front, even with emplace, with no enqueue time', () => {
      const records: JournalRecord[] = [put(1), put(2), { op: 'take', ids: [1] }, { op: 'requeue', id: 1, attempt: 1 }];
      expect(fold(records, { emplace: true, ttl: 50 })).toEqual({
        ...EMPTY,
        queue: [{ id: 1 }, { id: 2 }],
        itemState: [{ id: 1, attempts: 1 }, { id: 2, enqueuedAt: 1000 }],
      });
    });

    test('requeue uses comparator order when there is one', () => {
      const records: JournalRecord[] = [put(1, { p: 1 }), put(2, { p: 2 }), put(3, { p: 3 }), { op: 'take', ids: [2] }, { op: 'requeue', id: 2, attempt: 1 }];
      expect(ids(fold(records, { comparator: byPriority }).queue)).toEqual([1, 2, 3]);
    });

    test('retry and requeue ignore an id that is not in process', () => {
      const records: JournalRecord[] = [put(1), { op: 'retry', id: 1, attempt: 1, retryAt: 5 }, { op: 'requeue', id: 1, attempt: 1 }, { op: 'retry', id: 9, attempt: 1, retryAt: 5 }];
      expect(fold(records)).toEqual({ ...EMPTY, queue: [{ id: 1 }] });
    });
  });

  describe('dead', () => {
    const dead = (id: number): JournalRecord => ({ op: 'dead', item: { id }, error: 'boom' });

    test('moves an item from wherever it is to the dead letters, forgetting its attempts', () => {
      const records: JournalRecord[] = [put(1), put(2), put(3), { op: 'take', ids: [1, 2] },
        { op: 'retry', id: 2, attempt: 1, retryAt: 5 }, dead(1), dead(2), dead(3), dead(4)];
      expect(fold(records)).toEqual({ ...EMPTY, deadLetterQueue: [{ id: 1 }, { id: 2 }, { id: 3 }, { id: 4 }] });
    });

    test('keeps the newest maxDeadLetterSize items', () => {
      expect(ids(fold([dead(1), dead(2), dead(3)], { maxDeadLetterSize: 2 }).deadLetterQueue)).toEqual([2, 3]);
      expect(fold([dead(1)], { maxDeadLetterSize: 0 }).deadLetterQueue).toEqual([]);
    });

    test('trims a checkpoint whose dead letters exceed it', () => {
      expect(ids(fold([], { maxDeadLetterSize: 1 }, { queue: [], deadLetterQueue: [{ id: 1 }, { id: 2 }] }).deadLetterQueue)).toEqual([2]);
    });

    // Trimmed in batches as they come, and to the limit at the end
    test('keeps the newest maxDeadLetterSize of thousands of dead letters', () => {
      const records = Array.from({ length: 5000 }, (_, id) => dead(id));
      expect(ids(fold(records, { maxDeadLetterSize: 3 }).deadLetterQueue)).toEqual([4997, 4998, 4999]);
    });

    // Spread into one call, as many arguments as dead letters overflowed the stack
    test('loads a checkpoint holding 200,000 dead letters', () => {
      const deadLetterQueue = Array.from({ length: 200_000 }, (_, id) => ({ id }));
      const recovered = fold([], { maxDeadLetterSize: 200_000 }, { queue: [], deadLetterQueue });
      expect(recovered.deadLetterQueue).toHaveLength(200_000);
      expect(recovered.deadLetterQueue[199_999]).toEqual({ id: 199_999 });
    });
  });

  describe('clear and clearDead', () => {
    test('clear empties everything but the dead letters', () => {
      const records: JournalRecord[] = [put(1), put(2), put(3), { op: 'take', ids: [1, 2] },
        { op: 'retry', id: 2, attempt: 1, retryAt: 5 }, { op: 'dead', item: { id: 9 }, error: '' }, { op: 'clear' }];
      expect(fold(records, { ttl: 5 })).toEqual({ ...EMPTY, deadLetterQueue: [{ id: 9 }] });
    });

    test('clearDead empties the dead letters only', () => {
      expect(fold([put(1), { op: 'dead', item: { id: 9 }, error: '' }, { op: 'clearDead' }])).toEqual({ ...EMPTY, queue: [{ id: 1 }] });
    });
  });

  // Each put of a new id searched the whole queue for it: 100,000 puts took over 30 seconds
  describe('speed', () => {
    test.each([false, true])('replays 100,000 puts, then takes them as the worker would (emplace %s), within 2 seconds', emplace => {
      const count = 100_000;
      const records: JournalRecord[] = [];
      for (let id = 0; id < count; id++)
        records.push(put(id));
      // The worker takes from the front: the newest put by default, the oldest with emplace
      for (let n = 0; n < count; n++)
        records.push({ op: 'take', ids: [emplace ? n : count - 1 - n] });
      const started = performance.now();
      const recovered = fold(records, { emplace });
      expect(performance.now() - started).toBeLessThan(2000);
      expect(recovered.inProcess).toHaveLength(count);
      expect(recovered.queue).toEqual([]);
    });
  });

  describe('damage', () => {
    test('throws CorruptionError naming the journal and record for a malformed record', () => {
      let error: CorruptionError | undefined;
      try {
        recover({ journals: [{ file: 'a.log', records: [] }, { file: 'b.log', records: [put(1), { op: 'nope' }] }] });
      } catch (e) {
        error = e as CorruptionError;
      }
      expect(error).toBeInstanceOf(CorruptionError);
      expect(error?.path).toBe('b.log');
      expect(error?.record).toBe(1);
      expect(error?.message).toContain('unknown op "nope"');
    });

    test.each([
      ['no queue', {}],
      ['a queue that is not an array', { queue: 5 }],
      ['an item without an id', { queue: [{ name: 'x' }] }],
      ['inProcess that is not an array', { queue: [], inProcess: {} }],
      ['a bad dead letter', { queue: [], deadLetterQueue: [null] }],
      ['itemState that is not an array', { queue: [], itemState: 'x' }],
      // Absent lists are empty, but null isn't absent
      ['inProcess that is null', { queue: [], inProcess: null }],
      ['a deadLetterQueue that is null', { queue: [], deadLetterQueue: null }],
      ['itemState that is null', { queue: [], itemState: null }],
      ['an itemState entry without an id', { queue: [], itemState: [{ attempts: 1 }] }],
      ['an itemState entry with a bad attempts', { queue: [{ id: 1 }], itemState: [{ id: 1, attempts: -1 }] }],
      ['an itemState entry with a bad retryAt', { queue: [{ id: 1 }], itemState: [{ id: 1, retryAt: 'soon' }] }],
      ['an itemState entry with a bad enqueuedAt', { queue: [{ id: 1 }], itemState: [{ id: 1, enqueuedAt: null }] }],
      // The fold keys items by id, so a duplicate would vanish before deserialize could see it
      ['an id both queued and in process', { queue: [{ id: 1 }], inProcess: [{ id: 1 }] }],
      ['an id in process twice', { queue: [], inProcess: [{ id: 1 }, { id: 1 }] }],
    ])('throws CorruptionError naming the checkpoint for a snapshot with %s', (_, snapshot) => {
      let error: unknown;
      try {
        recover({ checkpoint: { file: 'dir/checkpoint', snapshot }, journals: [] });
      } catch (e) {
        error = e;
      }
      expect(error).toBeInstanceOf(CorruptionError);
      expect((error as CorruptionError).path).toBe('dir/checkpoint');
    });

    test("lets a comparator's error through", () => {
      const comparator = () => { throw new Error('comparator broke'); };
      expect(() => fold([put(1), put(2)], { comparator })).toThrow('comparator broke');
    });
  });
});
