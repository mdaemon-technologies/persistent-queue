import fc from 'fast-check';
import { CorruptionError, decodeRecords, encodeRecord } from './codec';
import { crc32 } from './crc32';

const text = (bytes: Uint8Array) => Buffer.from(bytes).toString('utf8');
const concat = (records: unknown[]) => Buffer.concat(records.map(encodeRecord));

// JSON values that survive a round trip unchanged (JSON writes -0 as 0)
const jsonValue = fc.jsonValue().map(value => JSON.parse(JSON.stringify(value)));

describe('encodeRecord', () => {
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

describe('decodeRecords', () => {
  test('reads back what encodeRecord wrote', () => {
    fc.assert(fc.property(fc.array(jsonValue, { maxLength: 20 }), records => {
      const bytes = concat(records);
      expect(decodeRecords(bytes, 'journal')).toEqual({ records, validLength: bytes.length });
    }));
  });

  test('reads an empty file as no records', () => {
    expect(decodeRecords(new Uint8Array(0), 'journal')).toEqual({ records: [], validLength: 0 });
  });

  // A crash during an append leaves a prefix of what was written: every complete line before it
  // is good, and the rest is the torn write, which validLength cuts off
  test('reads any prefix of a journal as the whole records in it', () => {
    fc.assert(fc.property(fc.array(jsonValue, { minLength: 1, maxLength: 10 }), fc.nat(), (records, cut) => {
      const lines = records.map(encodeRecord);
      const bytes = Buffer.concat(lines);
      const length = cut % (bytes.length + 1);
      let whole = 0;
      let end = 0;
      while (whole < lines.length && end + lines[whole].length <= length)
        end += lines[whole++].length;

      expect(decodeRecords(bytes.subarray(0, length), 'journal')).toEqual({ records: records.slice(0, whole), validLength: end });
    }));
  });

  // Some file systems extend the file before the data lands, leaving zeros after a crash
  test('treats a zero-filled tail as torn', () => {
    const bytes = Buffer.concat([concat([1, 2]), Buffer.alloc(100)]);
    expect(decodeRecords(bytes, 'journal')).toEqual({ records: [1, 2], validLength: concat([1, 2]).length });
  });

  test.each([
    ['a bad CRC', (line: string) => `00000000${line.slice(8)}`],
    ['a good CRC of bad JSON', () => `${crc32(Buffer.from('{"b":')).toString(16).padStart(8, '0')} {"b":\n`],
    ['no space after the CRC', (line: string) => line.replace(' ', '_')],
    ['an upper-case CRC', (line: string) => line.slice(0, 8).toUpperCase() + line.slice(8)],
    ['a short line', () => 'abc\n'],
    ['an empty line', () => '\n'],
  ])('treats a complete last line with %s as torn', (_, damage) => {
    const good = concat([{ a: 1 }]);
    const last = damage(text(encodeRecord({ b: 'x' })));
    expect(decodeRecords(Buffer.concat([good, Buffer.from(last)]), 'journal')).toEqual({ records: [{ a: 1 }], validLength: good.length });
  });

  test('throws CorruptionError, with the path and offset, for a bad line with anything after it', () => {
    const first = encodeRecord({ a: 1 });
    const damaged = Buffer.from(`00000000${text(encodeRecord({ b: 2 })).slice(8)}`);
    const bytes = Buffer.concat([first, damaged, encodeRecord({ c: 3 })]);

    const error = (() => { try { decodeRecords(bytes, 'dir/journal.3.log'); } catch (e) { return e; } })() as CorruptionError;
    expect(error).toBeInstanceOf(CorruptionError);
    expect(error.code).toBe('ECORRUPT');
    expect(error.path).toBe('dir/journal.3.log');
    expect(error.offset).toBe(first.length);
    expect(error.message).toContain('dir/journal.3.log');
    expect(error.message).toContain(String(first.length));
  });

  test('throws for a bad line followed only by a torn one', () => {
    const bytes = Buffer.concat([Buffer.from('garbage\n'), encodeRecord(1).subarray(0, 5)]);
    expect(() => decodeRecords(bytes, 'journal')).toThrow(CorruptionError);
  });

  // The safety property: damage never yields a record that wasn't written. Decoding either
  // throws or returns a prefix of the records.
  test('never returns a wrong record when a byte is damaged', () => {
    fc.assert(fc.property(fc.array(jsonValue, { minLength: 1, maxLength: 8 }), fc.nat(), fc.integer({ min: 1, max: 255 }), (records, at, flip) => {
      const bytes = Buffer.from(concat(records));
      bytes[at % bytes.length] ^= flip;
      let decoded: unknown[];
      try {
        decoded = decodeRecords(bytes, 'journal').records;
      } catch (error) {
        expect(error).toBeInstanceOf(CorruptionError);
        return;
      }
      expect(records.slice(0, decoded.length)).toEqual(decoded);
    }));
  });
});
