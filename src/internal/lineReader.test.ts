import fc from 'fast-check';
import { join, resolve } from 'node:path';
import { MemoryFileSystem } from '../testing/memoryFileSystem';
import { CorruptionError, encodeRecord } from './codec';
import { crc32 } from './crc32';
import { LineReader, decodeRecords, readSmallFile } from './lineReader';

const dir = resolve('/queue');
const file = join(dir, 'f');
const text = (bytes: Uint8Array) => Buffer.from(bytes).toString();
const concat = (records: unknown[]) => Buffer.concat(records.map(encodeRecord));
// JSON values that survive a round trip unchanged (JSON writes -0 as 0)
const jsonValue = fc.jsonValue().map(value => JSON.parse(JSON.stringify(value)));

/** A file holding `bytes`, read `chunk` bytes at a time: small chunks cut lines across reads */
async function reader(bytes: Uint8Array | string, chunk = 7) {
  const fs = new MemoryFileSystem();
  fs.seed(file, bytes);
  return LineReader.open(fs, file, { chunk });
}

async function lines(bytes: Uint8Array | string, limit = Infinity, chunk = 7) {
  const lineReader = await reader(bytes, chunk);
  const found: unknown[] = [];
  for (let line = await lineReader.next(limit); line; line = await lineReader.next(limit))
    found.push(line.kind === 'line' ? { ...line, bytes: text(line.bytes) } : line);
  await lineReader.close();
  return found;
}

/** decodeRecords over a file holding `bytes` */
async function decode(bytes: Uint8Array, path = 'journal', limit?: number, chunk = 7) {
  const lineReader = await reader(bytes, chunk);
  try {
    return await decodeRecords(lineReader, path, limit);
  } finally {
    await lineReader.close();
  }
}

describe('LineReader', () => {
  test('reads lines across chunk boundaries, with their offsets', async () => {
    expect(await lines('one\ntwo three\n\nfour\n')).toEqual([
      { kind: 'line', bytes: 'one', offset: 0, end: 4 },
      { kind: 'line', bytes: 'two three', offset: 4, end: 14 },
      { kind: 'line', bytes: '', offset: 14, end: 15 },
      { kind: 'line', bytes: 'four', offset: 15, end: 20 },
    ]);
  });

  test('reads every line of any text, at any chunk size', () => {
    return fc.assert(fc.asyncProperty(fc.array(fc.string({ unit: fc.constantFrom('a', 'b', '\n') }), { maxLength: 6 }), fc.integer({ min: 1, max: 9 }), async (parts, chunk) => {
      const content = parts.join('');
      const found = await lines(content, Infinity, chunk);
      const expected = content.split('\n');
      const last = expected.pop()!;
      expect(found.slice(0, expected.length).map(line => (line as { bytes: string }).bytes)).toEqual(expected);
      expect(found.length).toBe(expected.length + (last === '' ? 0 : 1));
    }));
  });

  test('returns a last line with no newline as partial, and nothing at the end', async () => {
    expect(await lines('one\ntw')).toEqual([{ kind: 'line', bytes: 'one', offset: 0, end: 4 }, { kind: 'partial', offset: 4 }]);
    expect(await lines('')).toEqual([]);
  });

  // A planted file must not fill the memory with one line
  test('skips the bytes of a line longer than the limit, without keeping them', async () => {
    expect(await lines('short\n' + 'x'.repeat(50) + '\nok\n' + 'y'.repeat(20), 10)).toEqual([
      { kind: 'line', bytes: 'short', offset: 0, end: 6 },
      { kind: 'long', offset: 6, end: 57 },
      { kind: 'line', bytes: 'ok', offset: 57, end: 60 },
      { kind: 'partial', offset: 60 },
    ]);
    expect(await lines('x'.repeat(10) + '\n', 10)).toEqual([{ kind: 'line', bytes: 'x'.repeat(10), offset: 0, end: 11 }]);
  });

  test('atEnd tells whether anything follows', async () => {
    const lineReader = await reader('a\nb\n');
    expect(await lineReader.atEnd()).toBe(false);
    await lineReader.next(Infinity);
    expect(await lineReader.atEnd()).toBe(false);
    await lineReader.next(Infinity);
    expect(await lineReader.atEnd()).toBe(true);
    expect(lineReader.offset).toBe(4);
    await lineReader.close();
  });

  test('reads 1 MiB at a time by default', async () => {
    const fs = new MemoryFileSystem();
    fs.seed(file, 'x'.repeat(3 * 1024 * 1024));
    const reads: number[] = [];
    fs.inject(operation => {
      if (operation.name === 'read')
        reads.push(1);
      return undefined;
    });
    const lineReader = await LineReader.open(fs, file);
    expect(await lineReader.next(Infinity)).toEqual({ kind: 'partial', offset: 0 });
    await lineReader.close();
    // Three full chunks, then the read that finds the end
    expect(reads.length).toBe(4);
  });

  // A FIFO, link or directory planted in place of a queue file
  test('refuses anything but a regular file as damage, naming it', async () => {
    const fs = new MemoryFileSystem();
    fs.seedFifo(file);
    const error = await LineReader.open(fs, file).catch((caught: unknown) => caught);
    expect(error).toBeInstanceOf(CorruptionError);
    expect(error).toMatchObject({ code: 'ECORRUPT', path: file });
    expect(String(error)).toMatch(/not a regular file/);
  });

  test('passes on other errors, such as ENOENT', async () => {
    await expect(LineReader.open(new MemoryFileSystem(), file)).rejects.toMatchObject({ code: 'ENOENT' });
  });
});

describe('readSmallFile', () => {
  test('reads a file up to the limit, and undefined for a longer one, reading no more than the limit and a byte', async () => {
    const fs = new MemoryFileSystem();
    fs.seed(file, 'abc');
    expect(text((await readSmallFile(fs, file, 3))!)).toBe('abc');
    expect(await readSmallFile(fs, file, 2)).toBeUndefined();
    fs.seed(file, '');
    expect(text((await readSmallFile(fs, file, 2))!)).toBe('');
  });

  test('refuses anything but a regular file as damage', async () => {
    const fs = new MemoryFileSystem();
    fs.seed(file);
    await expect(readSmallFile(fs, file, 10)).rejects.toMatchObject({ code: 'ECORRUPT' });
  });

  test('closes the file when a read fails', async () => {
    const fs = new MemoryFileSystem();
    fs.seed(file, 'abc');
    const eio = Object.assign(new Error('EIO'), { code: 'EIO' });
    const log: string[] = [];
    fs.inject(operation => {
      log.push(operation.name);
      return operation.name === 'read' ? eio : undefined;
    });
    await expect(readSmallFile(fs, file, 10)).rejects.toBe(eio);
    expect(log).toEqual(['openRead', 'read', 'close']);
  });
});

describe('decodeRecords', () => {
  test('reads back what encodeRecord wrote', () => {
    return fc.assert(fc.asyncProperty(fc.array(jsonValue, { maxLength: 20 }), async records => {
      const bytes = concat(records);
      expect(await decode(bytes)).toEqual({ records, validLength: bytes.length, size: bytes.length });
    }));
  });

  test('reads an empty file as no records', async () => {
    expect(await decode(new Uint8Array(0))).toEqual({ records: [], validLength: 0, size: 0 });
  });

  // A crash during an append leaves a prefix of what was written: every complete line before it
  // is good, and the rest is the torn write, which validLength cuts off
  test('reads any prefix of a journal as the whole records in it', () => {
    return fc.assert(fc.asyncProperty(fc.array(jsonValue, { minLength: 1, maxLength: 10 }), fc.nat(), async (records, cut) => {
      const encoded = records.map(encodeRecord);
      const bytes = Buffer.concat(encoded);
      const length = cut % (bytes.length + 1);
      let whole = 0;
      let end = 0;
      while (whole < encoded.length && end + encoded[whole].length <= length)
        end += encoded[whole++].length;

      expect(await decode(bytes.subarray(0, length))).toEqual({ records: records.slice(0, whole), validLength: end, size: length });
    }));
  });

  // Some file systems extend the file before the data lands, leaving zeros after a crash
  test('treats a zero-filled tail as torn', async () => {
    const bytes = Buffer.concat([concat([1, 2]), Buffer.alloc(100)]);
    expect(await decode(bytes)).toEqual({ records: [1, 2], validLength: concat([1, 2]).length, size: bytes.length });
  });

  test.each([
    ['a bad CRC', (line: string) => `00000000${line.slice(8)}`],
    ['a good CRC of bad JSON', () => `${crc32(Buffer.from('{"b":')).toString(16).padStart(8, '0')} {"b":\n`],
    ['no space after the CRC', (line: string) => line.replace(' ', '_')],
    ['an upper-case CRC', (line: string) => line.slice(0, 8).toUpperCase() + line.slice(8)],
    ['a short line', () => 'abc\n'],
    ['an empty line', () => '\n'],
    ['more bytes than the limit', (line: string) => line.replace('"x"', `"${'x'.repeat(100)}"`)],
  ])('treats a complete last line with %s as torn', async (_, damage) => {
    const good = concat([{ a: 1 }]);
    const last = Buffer.from(damage(text(encodeRecord({ b: 'x' }))));
    expect(await decode(Buffer.concat([good, last]), 'journal', 50)).toEqual({ records: [{ a: 1 }], validLength: good.length, size: good.length + last.length });
  });

  test('throws CorruptionError, with the path and offset, for a bad line with anything after it', async () => {
    const first = encodeRecord({ a: 1 });
    const damaged = Buffer.from(`00000000${text(encodeRecord({ b: 2 })).slice(8)}`);
    const bytes = Buffer.concat([first, damaged, encodeRecord({ c: 3 })]);

    const error = await decode(bytes, 'dir/journal.3.log').catch((caught: unknown) => caught) as CorruptionError;
    expect(error).toBeInstanceOf(CorruptionError);
    expect(error.code).toBe('ECORRUPT');
    expect(error.path).toBe('dir/journal.3.log');
    expect(error.offset).toBe(first.length);
    expect(error.message).toContain('dir/journal.3.log');
    expect(error.message).toContain(String(first.length));
  });

  test('throws for a line over the limit with anything after it, naming the limit', async () => {
    const bytes = Buffer.concat([encodeRecord('x'.repeat(100)), encodeRecord(1)]);
    await expect(decode(bytes, 'journal', 50)).rejects.toThrow(/longer than 50 bytes/);
  });

  test('throws for a bad line followed only by a torn one', async () => {
    const bytes = Buffer.concat([Buffer.from('garbage\n'), encodeRecord(1).subarray(0, 5)]);
    await expect(decode(bytes)).rejects.toThrow(CorruptionError);
  });

  // The writer syncs at most `tornTail` bytes at a time, so a crash can't damage anything earlier
  test.each([
    ['a bad line, good lines and a torn one', Buffer.concat([Buffer.from('garbage\n'), concat([2, 3]), encodeRecord(4).subarray(0, 5)])],
    ['zeros, then the end of a line, then good lines', Buffer.concat([Buffer.alloc(30), Buffer.from('xyz\n'), concat([2, 3])])],
    ['a line over the limit, then good lines', Buffer.concat([encodeRecord('x'.repeat(100)), concat([2, 3])])],
  ])('leaves out %s, all within the torn tail of the end', async (_, tail) => {
    const good = concat([1]);
    const bytes = Buffer.concat([good, tail]);
    for (const chunk of [3, 7, 1024]) {
      const lineReader = await reader(bytes, chunk);
      expect(await decodeRecords(lineReader, 'journal', 50, tail.length)).toEqual({ records: [1], validLength: good.length, size: bytes.length });
      await lineReader.close();
    }
  });

  test('throws, naming where the damage is, when it starts further than the torn tail from the end', async () => {
    const good = concat([1]);
    const tail = Buffer.concat([Buffer.from('garbage\n'), concat([2, 3])]);
    const lineReader = await reader(Buffer.concat([good, tail]));
    await expect(decodeRecords(lineReader, 'journal', Infinity, tail.length - 1)).rejects.toMatchObject({ code: 'ECORRUPT', offset: good.length });
    await lineReader.close();
  });

  // The safety property: damage never yields a record that wasn't written. Decoding either
  // throws or returns a prefix of the records.
  test('never returns a wrong record when a byte is damaged', () => {
    return fc.assert(fc.asyncProperty(fc.array(jsonValue, { minLength: 1, maxLength: 8 }), fc.nat(), fc.integer({ min: 1, max: 255 }), async (records, at, flip) => {
      const bytes = Buffer.from(concat(records));
      bytes[at % bytes.length] ^= flip;
      let decoded: unknown[];
      try {
        decoded = (await decode(bytes)).records;
      } catch (error) {
        expect(error).toBeInstanceOf(CorruptionError);
        return;
      }
      expect(records.slice(0, decoded.length)).toEqual(decoded);
    }));
  });
});
