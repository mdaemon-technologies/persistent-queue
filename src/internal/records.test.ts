import ProcessQueue from '@mdaemon/process-queue';
import fc from 'fast-check';
import { asList, isCount, isObject, isTime, nestsWithin, parseRecord, putJson, recordEvents, type JournalRecord } from './records';

describe('nestsWithin', () => {
  test.each([
    [1, 1, true],
    [{ a: 1 }, 1, true],
    [{ a: [1] }, 1, false],
    [{ a: [1] }, 2, true],
    [[[[{}]]], 3, false],
    [[[[{}]]], 4, true],
  ])('measures %j against %i levels', (value, max, expected) => {
    expect(nestsWithin(value, max)).toBe(expected);
  });

  test('measures a value nested too deeply for the stack', () => {
    let deep: unknown = 1;
    for (let level = 0; level < 100_000; level++)
      deep = [deep];
    expect(nestsWithin(deep, 100_000)).toBe(true);
    expect(nestsWithin(deep, 99_999)).toBe(false);
  });

  // It kept an entry for each value still to see, numbers and strings too: about 50 bytes each, so
  // a 57 MiB array of numbers took gigabytes, or ended the process, at add() and at open
  test('keeps nothing for the plain values still to see, only for the objects', () => {
    const size = 2_000_000;
    const values: unknown[] = new Array(size - 1).fill(1);
    let grown = Infinity;
    let baseline = 0;
    // Seen first, while all the rest is still to see
    values.push(new Proxy({}, {
      ownKeys: target => {
        grown = process.memoryUsage().heapUsed - baseline;
        return Reflect.ownKeys(target);
      },
    }));
    baseline = process.memoryUsage().heapUsed;
    expect(nestsWithin(values, 2)).toBe(true);
    expect(grown).toBeLessThan(size * 8);
  });
});

describe('isObject', () => {
  test('is true for an object, and false for null, an array or a value that is no object', () => {
    expect(isObject({})).toBe(true);
    expect(isObject({ id: 1 })).toBe(true);
    for (const value of [null, undefined, [], [1], 'x', 1, true])
      expect(isObject(value)).toBe(false);
  });
});

describe('isCount', () => {
  test('is true for a safe integer of 0 or more, and false for anything else', () => {
    for (const value of [0, 1, Number.MAX_SAFE_INTEGER])
      expect(isCount(value)).toBe(true);
    for (const value of [-1, 1.5, Number.MAX_SAFE_INTEGER + 1, NaN, Infinity, '1', null, undefined, 1n])
      expect(isCount(value)).toBe(false);
  });
});

describe('isTime', () => {
  test('is true for a finite number, and false for anything else', () => {
    for (const value of [0, -1, 1.5, Date.now()])
      expect(isTime(value)).toBe(true);
    for (const value of [NaN, Infinity, -Infinity, '1', null, undefined, 1n])
      expect(isTime(value)).toBe(false);
  });
});

describe('asList', () => {
  test("is a 'processing' event's items as a list: the list it was given, or the one item in one", () => {
    const items = [{ id: 1 }, { id: 2 }];
    expect(asList(items)).toBe(items);
    expect(asList({ id: 1 })).toEqual([{ id: 1 }]);
  });
});

describe('putJson', () => {
  // Keys JSON orders or treats specially: array indexes come first, whatever order they were added in
  const key = fc.oneof(fc.string({ unit: 'binary' }), fc.constantFrom('__proto__', '0', '1', '10', '4294967294', '4294967295', '-1', '01', 'toJSON'));
  const value = fc.oneof(
    fc.jsonValue({ stringUnit: 'binary' }),
    fc.double(),
    fc.date(),
    fc.constant(undefined),
  );
  const item = fc.tuple(fc.oneof(fc.string({ minLength: 1, unit: 'binary' }), fc.integer()), fc.dictionary(key, value))
    .map(([id, fields]) => ({ ...fields, id }));

  // add() has the item's JSON already: the put record built around it must be the one
  // JSON.stringify would write for the record holding the stored item (that JSON, parsed)
  test("is the put record's JSON, around the JSON the stored item was parsed from", () => {
    fc.assert(fc.property(item, fc.integer({ min: 0, max: 2 ** 50 }), (original, at) => {
      const json = JSON.stringify(original);
      const stored = JSON.parse(json);
      expect(putJson(json, at)).toBe(JSON.stringify({ op: 'put', item: stored, at }));
    }), { numRuns: 1000 });
  });
});

describe('parseRecord', () => {
  test.each([
    { op: 'put', item: { id: 1, data: 'x' }, at: 1000 },
    { op: 'put', item: { id: 'a' }, at: 0 },
    { op: 'take', ids: [1, 'b'] },
    { op: 'ack', id: 1 },
    { op: 'ackAll' },
    { op: 'delete', id: 'a' },
    { op: 'retry', id: 1, attempt: 2, retryAt: 5000 },
    { op: 'requeue', id: 1, attempt: 1 },
    { op: 'dead', item: { id: 1 }, error: 'boom' },
    // 0.1.0 wrote the error's message as it was; nothing reads it back
    { op: 'dead', item: { id: 1 }, error: 42 },
    { op: 'dead', item: { id: 1 } },
    { op: 'release', id: 0 },
    { op: 'clear' },
    { op: 'clearDead' },
  ])('accepts %j', record => {
    expect(parseRecord(record)).toEqual(record);
  });

  // A later version of format 1 may add fields
  test('ignores extra fields', () => {
    expect(parseRecord({ op: 'ack', id: 1, extra: true })).toMatchObject({ op: 'ack', id: 1 });
  });

  test.each([
    ['not an object', 5, /not an object/],
    ['null', null, /not an object/],
    ['an array', [], /not an object/],
    ['no op', { id: 1 }, /unknown op/],
    ['an unknown op', { op: 'frobnicate' }, /unknown op "frobnicate"/],
    ['an op inherited from Object.prototype', { op: 'toString' }, /unknown op/],
    ['a put without an item', { op: 'put', at: 1 }, /item/],
    ['a put whose item is an array', { op: 'put', item: [1], at: 1 }, /item/],
    ['a put whose item has no id', { op: 'put', item: { name: 'x' }, at: 1 }, /item/],
    ['a put whose item has an empty id', { op: 'put', item: { id: '' }, at: 1 }, /item/],
    ['a put whose item has a boolean id', { op: 'put', item: { id: true }, at: 1 }, /item/],
    // JSON.parse reads 1e400 as Infinity, which JSON.stringify writes back as null
    ['a put whose item has an infinite id', JSON.parse('{"op":"put","item":{"id":1e400},"at":1}'), /item/],
    ['a delete with an infinite id', JSON.parse('{"op":"delete","id":-1e400}'), /id/],
    ['a take with an infinite id', JSON.parse('{"op":"take","ids":[1e400]}'), /ids/],
    ['a put without at', { op: 'put', item: { id: 1 } }, /at/],
    ['a put with a string at', { op: 'put', item: { id: 1 }, at: '1' }, /at/],
    ['a take without ids', { op: 'take' }, /ids/],
    ['a take with a bad id', { op: 'take', ids: [1, null] }, /ids/],
    ['an ack without an id', { op: 'ack' }, /id/],
    ['a delete with an object id', { op: 'delete', id: {} }, /id/],
    ['a release with an empty id', { op: 'release', id: '' }, /id/],
    ['a retry with attempt 0', { op: 'retry', id: 1, attempt: 0, retryAt: 1 }, /attempt/],
    ['a retry with a fractional attempt', { op: 'retry', id: 1, attempt: 1.5, retryAt: 1 }, /attempt/],
    ['a retry without retryAt', { op: 'retry', id: 1, attempt: 1 }, /retryAt/],
    ['a requeue without attempt', { op: 'requeue', id: 1 }, /attempt/],
    ['a dead without an item', { op: 'dead', id: 1, error: 'x' }, /item/],
  ])('rejects %s', (_, record, message) => {
    expect(() => parseRecord(record)).toThrow(TypeError);
    expect(() => parseRecord(record)).toThrow(message);
  });
});

describe('recordEvents', () => {
  type Job = { id: number; n?: number; p?: number };
  const NOW = 50000;

  // A queue with its records, each copied as the journal's encoding would
  function recorded(options: ConstructorParameters<typeof ProcessQueue<Job>>[0] = {}) {
    const queue = new ProcessQueue<Job>(options);
    const records: JournalRecord[] = [];
    recordEvents(queue, record => { records.push(JSON.parse(JSON.stringify(record))); }, () => NOW);
    return { queue, records };
  }

  const settle = () => new Promise(resolve => setImmediate(resolve));

  test('records a put, with the time, for each item queued or updated', () => {
    const { queue, records } = recorded();
    queue.queueItem({ id: 1, n: 1 });
    queue.queueItem({ id: 1, n: 2 });
    expect(records).toEqual([
      { op: 'put', item: { id: 1, n: 1 }, at: NOW },
      { op: 'put', item: { id: 1, n: 2 }, at: NOW },
    ]);
  });

  test('records a take for one item or a batch', () => {
    const { queue, records } = recorded();
    queue.queueMany([{ id: 1 }, { id: 2 }, { id: 3 }]);
    records.length = 0;
    queue.getNextItem();
    queue.processBatch(2);
    expect(records).toEqual([{ op: 'take', ids: [3] }, { op: 'take', ids: [2, 1] }]);
  });

  // One record for a huge batch could pass the longest line a journal may hold, and be read back
  // as damage: the batch is recorded as takes of about 1 MiB of ids each
  test('splits the take of a large batch into records of about 1 MiB of ids each', () => {
    const { queue, records } = recorded({ maxSize: Infinity });
    const ids = Array.from({ length: 300 }, (_, n) => `${n}`.padStart(10_000, 'x'));
    queue.queueMany(ids.map(id => ({ id }) as unknown as Job));
    records.length = 0;
    queue.processBatch(300);
    expect(records.length).toBe(3);
    expect(records.flatMap(record => (record as { ids: string[] }).ids)).toEqual([...ids].reverse());
    for (const record of records)
      expect(JSON.stringify(record).length).toBeLessThan(1024 * 1024 + 10_100);
  });

  test('records an ack, or ackAll when everything is released', () => {
    const { queue, records } = recorded();
    queue.queueMany([{ id: 1 }, { id: 2 }]);
    queue.processBatch(2);
    records.length = 0;
    queue.doneProcessing(1);
    queue.doneProcessing();
    expect(records).toEqual([{ op: 'ack', id: 1 }, { op: 'ackAll' }]);
  });

  test('records a delete for a removed, evicted or expired item', () => {
    vi.useFakeTimers({ toFake: ['Date', 'setTimeout', 'clearTimeout'] });
    try {
      const { queue, records } = recorded({ maxSize: 2, overflowStrategy: 'drop-oldest', ttl: 100 });
      queue.queueMany([{ id: 1 }, { id: 2 }]);
      queue.removeFromQueue(1);
      queue.queueMany([{ id: 3 }, { id: 4 }]);
      vi.advanceTimersByTime(200);
      queue.getNextItem();
      expect(records.filter(record => record.op === 'delete')).toEqual([
        { op: 'delete', id: 1 },
        { op: 'delete', id: 2 },
        { op: 'delete', id: 4 },
        { op: 'delete', id: 3 },
      ]);
    } finally {
      vi.useRealTimers();
    }
  });

  test('records a requeue, a retry with its due time, or only the dead item when it fails for good', async () => {
    const { queue, records } = recorded({ maxRetries: 1, retryDelay: 0, worker: () => Promise.reject(new Error('boom')) });
    queue.pause();
    queue.queueItem({ id: 1 });
    records.length = 0;
    queue.resume();
    await settle();
    // Attempt 1 fails and is requeued at once; attempt 2 fails for good
    expect(records).toEqual([
      { op: 'take', ids: [1] },
      { op: 'requeue', id: 1, attempt: 1 },
      { op: 'take', ids: [1] },
      { op: 'dead', item: { id: 1 }, error: 'boom' },
    ]);

    const delayed = recorded({ maxRetries: 1, retryDelay: 250, worker: () => Promise.reject(new Error('x')) });
    delayed.queue.queueItem({ id: 7 });
    await settle();
    expect(delayed.records.slice(1)).toEqual([{ op: 'take', ids: [7] }, { op: 'retry', id: 7, attempt: 1, retryAt: NOW + 250 }]);
    delayed.queue.clear();
  });

  test('records a dead item with a non-Error failure as its string', async () => {
    const { queue, records } = recorded({ worker: () => Promise.reject('plain') });
    queue.queueItem({ id: 1 });
    await settle();
    expect(records.at(-1)).toEqual({ op: 'dead', item: { id: 1 }, error: 'plain' });
  });

  test('records an error message that is not a string as its string', async () => {
    const odd = Object.assign(new Error(), { message: 42 });
    const { queue, records } = recorded({ worker: () => Promise.reject(odd) });
    queue.queueItem({ id: 1 });
    await settle();
    expect(records.at(-1)).toEqual({ op: 'dead', item: { id: 1 }, error: '42' });
  });

  // Recovery doesn't use it, and a worker's error message has no size limit
  test("records only the first 1,024 characters of a dead item's error message", async () => {
    const { queue, records } = recorded({ worker: () => Promise.reject(new Error('e'.repeat(100_000))) });
    queue.queueItem({ id: 1 });
    await settle();
    expect(records.at(-1)).toEqual({ op: 'dead', item: { id: 1 }, error: 'e'.repeat(1024) });
  });

  // ProcessQueue dead-letters the item, then emits 'error' (no retry), then 'failed'. A listener
  // that queues the item again on 'error' must be recorded after the dead record, not before it.
  test("records a final failure at its 'error', before a listener can queue the item again", async () => {
    const { queue, records } = recorded({ worker: () => Promise.reject(new Error('boom')) });
    let again = true;
    queue.on('error', (item, _error, retry) => {
      if (!retry && again) {
        again = false;
        queue.queueItem({ id: item.id, n: 2 });
      }
    });
    queue.queueItem({ id: 1 });
    await settle();
    await settle();
    const ops = records.map(record => record.op + ('id' in record ? record.id : 'item' in record ? (record.item as Job).id : ''));
    expect(ops).toEqual(['put1', 'take', 'dead1', 'put1', 'take', 'dead1']);
    expect(records.filter(record => record.op === 'dead')).toHaveLength(2);
  });

  // Without a worker error (the retry re-entering threw), only 'failed' is emitted
  test("records a failure that has no 'error' event at its 'failed'", () => {
    const { queue, records } = recorded()
    ;(queue as any)._events.emit('failed', { id: 5 }, new Error('comparator broke'));
    expect(records).toEqual([{ op: 'dead', item: { id: 5 }, error: 'comparator broke' }]);
  });

  // The wrapper's re-queue records the put that stands for the release
  test('records nothing for a timeout', () => {
    vi.useFakeTimers({ toFake: ['Date'] });
    try {
      const { queue, records } = recorded({ processingTimeout: 10 });
      queue.queueItem({ id: 1 });
      queue.getNextItem();
      records.length = 0;
      vi.advanceTimersByTime(50);
      queue.checkProcessingTimeouts();
      expect(queue.getInProcess()).toEqual([]);
      expect(records).toEqual([]);
    } finally {
      vi.useRealTimers();
    }
  });

  // As ProcessQueue does, so fake timers installed later apply to both
  test('looks up Date.now at each call by default', () => {
    const queue = new ProcessQueue<Job>();
    const records: JournalRecord[] = [];
    recordEvents(queue, record => { records.push(record); });
    vi.useFakeTimers({ toFake: ['Date'], now: 1234 });
    try {
      queue.queueItem({ id: 1 });
    } finally {
      vi.useRealTimers();
    }
    expect(records[0]).toMatchObject({ at: 1234 });
  });

  test('uses Date.now by default', () => {
    const queue = new ProcessQueue<Job>();
    const records: JournalRecord[] = [];
    recordEvents(queue, record => { records.push(record); });
    const before = Date.now();
    queue.queueItem({ id: 1 });
    expect((records[0] as { at: number }).at).toBeGreaterThanOrEqual(before);
  });
});
