import path from 'node:path';
import { MAX_ITEM_BYTES, MAX_ITEM_DEPTH } from './format';
import { resolveOptions, toStored } from './options';

describe('resolveOptions', () => {
  test("fills in the defaults, and resolves the directory", () => {
    const resolved = resolveOptions({ directory: 'queue' });
    expect(resolved).toMatchObject({
      directory: path.resolve('queue'),
      paused: false,
      maxSize: 1000,
      overflowStrategy: 'reject',
      emplace: false,
      trust: { owners: [], groups: [], everyone: false },
    });
    expect(resolved.queueOptions).toEqual({});
  });

  test('copies trust, so changing the object given later changes nothing', () => {
    const owners = [5];
    const resolved = resolveOptions({ directory: 'queue', trust: { owners } });
    owners.push(6);
    expect(resolved.trust.owners).toEqual([5]);
  });

  test("checks ProcessQueue's own options too", () => {
    expect(() => resolveOptions({ directory: 'queue', maxSize: 0 })).toThrow(RangeError);
  });

  test("makes an Error of what a comparator or retryDelay throws that String can't convert", () => {
    const resolved = resolveOptions<{ id: number }>({
      directory: 'queue',
      comparator: () => { throw Object.create(null); },
      retryDelay: () => { throw Object.create(null); },
    });
    expect(() => resolved.queueOptions.comparator!({ id: 1 }, { id: 2 })).toThrow(Error);
    expect(() => (resolved.queueOptions.retryDelay as (attempt: number) => number)(1)).toThrow(Error);
  });
});

describe('toStored', () => {
  test('is the item as JSON reads it back, with its JSON', () => {
    const date = new Date(0);
    expect(toStored({ id: 1, date })).toEqual({ item: { id: 1, date: date.toJSON() }, json: JSON.stringify({ id: 1, date }) });
  });

  test.each([
    ['without a valid id', { name: 'x' }, /valid id/],
    ['that JSON can\'t encode', { id: 1, big: 1n }, /can't be stored as JSON/],
    ['over MAX_ITEM_BYTES', { id: 1, pad: 'x'.repeat(MAX_ITEM_BYTES) }, /MiB/],
  ])('refuses an item %s with a TypeError', (_, item, message) => {
    expect(() => toStored(item as never)).toThrow(TypeError);
    expect(() => toStored(item as never)).toThrow(message);
  });

  test('refuses an item nested more than MAX_ITEM_DEPTH levels deep', () => {
    // MAX_ITEM_DEPTH - 1 levels, so the item holding it is MAX_ITEM_DEPTH deep
    let nested: object = {};
    for (let depth = 1; depth < MAX_ITEM_DEPTH - 1; depth++)
      nested = { nested };
    expect(toStored({ id: 1, nested }).item.id).toBe(1);
    expect(() => toStored({ id: 1, nested: { nested } })).toThrow(/levels deep/);
  });
});
