import fc from 'fast-check';
import { CorruptionError, LF, describeValue, encodeJson, encodeRecord, safeString } from './codec';
import { MAX_LINE_BYTES } from './format';
import { crc32 } from './crc32';

const text = (bytes: Uint8Array) => Buffer.from(bytes).toString('utf8');

/** The record line format, spelled out the slow way */
const expectedLine = (json: string) => {
  const body = Buffer.from(json, 'utf8');
  return Buffer.concat([Buffer.from(`${crc32(body).toString(16).padStart(8, '0')} `), body, Buffer.from('\n')]);
};

describe('LF', () => {
  test('is the newline byte that ends every record line', () => {
    expect(LF).toBe(0x0a);
    expect(encodeRecord({}).at(-1)).toBe(LF);
  });
});

describe('encodeJson', () => {
  // The queue hands over JSON it already has, rather than encode a value twice: the line must be
  // the one the format describes, non-ASCII text and lone surrogates included
  test('writes the CRC-32 of the JSON in 8 lowercase hex digits, a space, the JSON and a newline', () => {
    fc.assert(fc.property(fc.jsonValue({ stringUnit: 'binary' }), value => {
      const json = JSON.stringify(value);
      expect(encodeJson(json)).toEqual(expectedLine(json));
      expect(encodeRecord(value)).toEqual(expectedLine(json));
    }), { numRuns: 500 });
  });

  test('throws a TypeError for a line over MAX_LINE_BYTES', () => {
    // A string's JSON has its two quotes: 'x'.repeat(n) is n + 2 bytes, and the line 10 more
    const longest = JSON.stringify('x'.repeat(MAX_LINE_BYTES - 12));
    expect(() => encodeJson(`${longest}0`)).toThrow(TypeError);
    expect(encodeJson(longest).length).toBe(MAX_LINE_BYTES);
  }, 30000);
});

describe('encodeRecord', () => {
  // A longer line is damage to every reader: writing one would make a file no reader accepts
  test('throws a TypeError, writing nothing, for a line over MAX_LINE_BYTES', () => {
    expect(() => encodeRecord('x'.repeat(MAX_LINE_BYTES))).toThrow(/longer than \d+ bytes/);
    expect(encodeRecord('x'.repeat(MAX_LINE_BYTES - 12)).length).toBe(MAX_LINE_BYTES);
  // Encodes 65 MiB twice: about a second, and more on a busy machine
  }, 30000);

  test('writes one line: the CRC-32 of the JSON in 8 lowercase hex digits, a space, the JSON', () => {
    const json = '{"op":"put","item":{"id":1}}';
    const expected = `${crc32(Buffer.from(json)).toString(16).padStart(8, '0')} ${json}\n`;

    expect(text(encodeRecord({ op: 'put', item: { id: 1 } }))).toBe(expected);
  });

  test('pads a small CRC with leading zeros', () => {
    const small = [...Array(1000).keys()].find(n => crc32(Buffer.from(String(n))) < 0x10000000)!;
    expect(text(encodeRecord(small))).toMatch(/^0[0-9a-f]{7} \d+\n$/);
  });

  // A newline inside a string is escaped, so a record is always exactly one line
  test('escapes newlines and keeps non-ASCII text', () => {
    const line = text(encodeRecord({ note: 'a\nb\r é😀' }));
    expect(line.indexOf('\n')).toBe(line.length - 1);
    expect(line).toContain('é😀');
  });

  test.each([
    ['undefined', undefined],
    ['a function', () => 1],
    ['a symbol', Symbol('x')],
  ])('throws a TypeError for %s, which JSON cannot encode', (_, value) => {
    expect(() => encodeRecord(value)).toThrow(TypeError);
  });

  test.each([
    ['a BigInt', { n: 1n }],
    ['a cycle', (() => { const o: any = {}; o.self = o; return o; })()],
  ])('throws for %s, keeping JSON.stringify\'s error as the cause', (_, value) => {
    const error = (() => { try { encodeRecord(value); } catch (e) { return e; } })() as Error;
    expect(error).toBeInstanceOf(TypeError);
    expect(error.cause).toBeInstanceOf(TypeError);
  });
});

describe('CorruptionError', () => {
  test('names a byte offset', () => {
    const error = new CorruptionError('dir/journal.0.log', 'checksum mismatch', { offset: 12 });
    expect(error.message).toBe('dir/journal.0.log is corrupt at byte 12: checksum mismatch');
    expect([error.offset, error.record]).toEqual([12, undefined]);
  });

  // A record with a good checksum but a shape recovery doesn't know
  test('names a record, counting from 1', () => {
    const error = new CorruptionError('dir/journal.0.log', 'unknown op "x"', { record: 2 });
    expect(error.message).toBe('dir/journal.0.log is corrupt at record 3: unknown op "x"');
    expect([error.offset, error.record]).toEqual([undefined, 2]);
  });

  test('can name neither', () => {
    expect(new CorruptionError('checkpoint', 'bad').message).toBe('checkpoint is corrupt: bad');
  });
});

describe('describeValue', () => {
  test('is the JSON of a small value', () => {
    expect(describeValue({ a: [1, 'b'] })).toBe('{"a":[1,"b"]}');
    expect(describeValue(undefined)).toBe('undefined');
  });

  // Error messages quote values from damaged files: a deep one must not overflow the stack, nor a
  // long one fill the message
  test('cuts a long value short', () => {
    expect(describeValue('x'.repeat(1000))).toBe(`"${'x'.repeat(99)}...`);
  });

  // Node 22 and 24 overflow the stack stringifying it, and Node 26 doesn't: either way, it is short
  test('describes a value nested 100,000 levels deep briefly, without overflowing the stack', () => {
    let deep: unknown = 0;
    for (let level = 0; level < 100_000; level++)
      deep = [deep];
    expect(describeValue(deep)).toMatch(/^(an array|\[{100}\.\.\.)$/);
  });

  test('names the type of a value JSON cannot write', () => {
    expect(describeValue([1n])).toBe('an array');
    expect(describeValue({ n: 1n })).toBe('an object');
    expect(describeValue(1n)).toBe('a bigint');
    expect(describeValue(() => undefined)).toBe('a function');
  });
});

describe('safeString', () => {
  test('is String() for what String can convert', () => {
    expect([safeString('a'), safeString(1), safeString(undefined), safeString(Symbol('s')), safeString({})]).toEqual(['a', '1', 'undefined', 'Symbol(s)', '[object Object]']);
  });

  test("describes what String can't convert", () => {
    const throwing = { toString: () => { throw new Error('no'); }, [Symbol.toPrimitive]: undefined };
    const { proxy, revoke } = Proxy.revocable({}, {});
    revoke();
    expect([safeString(Object.create(null)), safeString(throwing), safeString(proxy)]).toEqual(['[object Object]', '[object Object]', '[object]']);
  });
});
