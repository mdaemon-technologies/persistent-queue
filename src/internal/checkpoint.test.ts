import { join, resolve } from 'node:path';
import { MemoryFileSystem, tornWrite, zeroFilled } from '../testing/memoryFileSystem';
import { encodeCheckpoint, readCheckpoint, writeCheckpoint } from './checkpoint';
import { CorruptionError, encodeRecord } from './codec';
import { crc32 } from './crc32';
import { FORMAT_VERSION, MAX_LINE_BYTES } from './format';

const dir = resolve('/queue');
const file = join(dir, 'checkpoint');
const temp = join(dir, 'checkpoint.tmp');
const snapshot = (n: number) => ({ queue: [{ id: n }], inProcess: [], deadLetterQueue: [], itemState: [] });
const noSleep = () => Promise.resolve();

function setup(platform?: string) {
  const fs = new MemoryFileSystem({ platform });
  fs.seed(dir);
  const log: string[] = [];
  fs.inject(operation => { log.push(`${operation.name} ${operation.path.slice(dir.length + 1)}`.trim()); return undefined; });
  return { fs, log };
}

const errorOf = (promise: Promise<unknown>) => promise.then(() => undefined, (error: unknown) => error);

const lines = (...records: unknown[]) => Buffer.concat(records.map(encodeRecord));
const header = (generation: number, counts: Partial<Record<'queue' | 'inProcess' | 'deadLetterQueue' | 'itemState', number>> = {}) =>
  ({ format: 2, generation, counts: { queue: 0, inProcess: 0, deadLetterQueue: 0, itemState: 0, ...counts } });

describe('writeCheckpoint', () => {
  // One record per entry, so no line, nor the file, has to fit in one string
  test('writes a header with the format, generation and counts, then a record per entry, list by list', async () => {
    const { fs } = setup();
    const full = { queue: [{ id: 1 }, { id: 2 }], inProcess: [{ id: 3 }], deadLetterQueue: [{ id: 4 }], itemState: [{ id: 1, attempts: 2 }] };
    await writeCheckpoint(fs, dir, { generation: 3, snapshot: full });
    expect(FORMAT_VERSION).toBe(2);
    expect(fs.contents(file)).toBe(lines(
      { format: 2, generation: 3, counts: { queue: 2, inProcess: 1, deadLetterQueue: 1, itemState: 1 } },
      { id: 1 }, { id: 2 }, { id: 3 }, { id: 4 }, { id: 1, attempts: 2 },
    ).toString());
  });

  test('writes the lists a snapshot leaves out as empty', async () => {
    const { fs } = setup();
    await writeCheckpoint(fs, dir, { generation: 0, snapshot: { queue: [{ id: 1 }] } });
    expect(fs.contents(file)).toBe(lines(header(0, { queue: 1 }), { id: 1 }).toString());
  });

  test('writes about 1 MiB at a time', async () => {
    const { fs } = setup();
    const writes: number[] = [];
    fs.inject(operation => {
      if (operation.name === 'write')
        writes.push(operation.data!.length);
      return undefined;
    });
    const queue = Array.from({ length: 30 }, (_, id) => ({ id, text: 'x'.repeat(100_000) }));
    await writeCheckpoint(fs, dir, { generation: 0, snapshot: { queue } });
    expect(writes.length).toBe(3);
    expect(Math.max(...writes)).toBeLessThan(1024 * 1024 + 100_100);
    expect((await readCheckpoint(fs, dir))?.snapshot).toEqual({ queue, inProcess: [], deadLetterQueue: [], itemState: [] });
  });

  // Encoded when the snapshot is taken, so later changes to the queue can't reach the file
  test('takes a checkpoint encoded earlier, which keeps the snapshot as it was then', async () => {
    const { fs } = setup();
    const changing = snapshot(1);
    const encoded = encodeCheckpoint({ generation: 4, snapshot: changing });
    changing.queue.push({ id: 2 });
    await writeCheckpoint(fs, dir, encoded);
    expect(await readCheckpoint(fs, dir)).toEqual({ generation: 4, snapshot: snapshot(1) });
  });

  // Written aside and synced, so the rename never exposes a partial file; then the rename is synced
  test('writes a temp file, syncs it, renames it over the checkpoint, and syncs the directory', async () => {
    const { fs, log } = setup();
    await writeCheckpoint(fs, dir, { generation: 0, snapshot: snapshot(1) });
    expect(log).toEqual(['unlink checkpoint.tmp', 'open checkpoint.tmp', 'write checkpoint.tmp', 'datasync checkpoint.tmp', 'close checkpoint.tmp', 'rename checkpoint.tmp', 'syncDir']);
    expect(await fs.restart().readdir(dir)).toEqual(['checkpoint']);
  });

  test('replaces a leftover temp file', async () => {
    const { fs } = setup();
    fs.seed(temp, 'x'.repeat(10000));
    await writeCheckpoint(fs, dir, { generation: 1, snapshot: snapshot(1) });
    expect(await readCheckpoint(fs, dir)).toEqual({ generation: 1, snapshot: snapshot(1) });
  });

  // Another user who can write the directory could plant a link to one of this user's files: it
  // must be removed, not written through
  test('replaces a link planted as the temp file, leaving what it points to alone', async () => {
    const { fs } = setup();
    const victim = resolve('/home/me/.bashrc');
    fs.seed(victim, 'precious');
    fs.seedLink(temp, victim);
    await writeCheckpoint(fs, dir, { generation: 1, snapshot: snapshot(1) });
    expect(fs.contents(victim)).toBe('precious');
    expect(await readCheckpoint(fs, dir)).toEqual({ generation: 1, snapshot: snapshot(1) });
  });

  test('fails, writing nothing, when the temp file is a directory', async () => {
    const { fs } = setup();
    await fs.mkdir(temp);
    await expect(writeCheckpoint(fs, dir, { generation: 1, snapshot: snapshot(1) })).rejects.toMatchObject({ code: 'EISDIR' });
    expect(await readCheckpoint(fs, dir)).toBeUndefined();
  });

  // A crash at any point leaves the old checkpoint or the new one, whatever the disk kept: also
  // between the writes of a checkpoint of several chunks
  test.each([['linux', 1], ['win32', 1], ['linux', 3], ['win32', 3]])('on %s, with %d chunks, leaves a readable checkpoint, old or new, after a crash at any point', async (platform, chunks) => {
    const big = (n: number) => ({ queue: Array.from({ length: chunks * 2 }, (_, id) => ({ id, n, text: 'x'.repeat(chunks > 1 ? 600_000 : 1) })) });
    for (let k = 0; ; k++) {
      const fs = new MemoryFileSystem({ platform });
      fs.seed(dir);
      await writeCheckpoint(fs, dir, { generation: 1, snapshot: big(1) });
      let writes = 0;
      fs.inject(operation => {
        if (operation.name === 'write')
          writes++;
        return undefined;
      });
      fs.crashAfter(k);
      const written = await writeCheckpoint(fs, dir, { generation: 2, snapshot: big(2) }).then(() => true, () => false);
      if (written)
        expect(writes).toBe(chunks);

      for (const outcome of [{}, { metadata: 1 }, { metadata: Infinity }, { metadata: Infinity, data: tornWrite(1) },
        { metadata: Infinity, data: tornWrite(0.5) }, { metadata: Infinity, data: zeroFilled }]) {
        const found = await readCheckpoint(fs.restart(outcome), dir);
        expect([1, 2]).toContain(found?.generation);
        if (written)
          expect(found?.generation).toBe(2);
      }
      if (written)
        break;
    }
  }, 30_000);

  test.each(['unlink', 'open', 'write', 'datasync', 'close', 'rename', 'syncDir'])('rejects when %s fails, leaving the old checkpoint and no temp file', async name => {
    const { fs } = setup();
    await writeCheckpoint(fs, dir, { generation: 1, snapshot: snapshot(1) });
    const error = Object.assign(new Error('EIO'), { code: 'EIO' });
    const remove = fs.inject(operation => (operation.name === name ? error : undefined));
    await expect(writeCheckpoint(fs, dir, { generation: 2, snapshot: snapshot(2) })).rejects.toBe(error);
    remove();

    const expected = name === 'syncDir' ? 2 : 1;
    expect((await readCheckpoint(fs, dir))?.generation).toBe(expected);
    expect(await fs.readdir(dir)).toEqual(['checkpoint']);
  });

  test('closes the temp file when a write fails', async () => {
    const { fs, log } = setup();
    fs.inject(operation => (operation.name === 'write' ? new Error('EIO') : undefined));
    await writeCheckpoint(fs, dir, { generation: 1, snapshot: snapshot(1) }).catch(() => undefined);
    expect(log).toContain('close checkpoint.tmp');
  });

  describe('on Windows', () => {
    // No directory to sync: flushing the renamed file flushes NTFS's metadata log, rename included
    test('flushes the renamed checkpoint instead of syncing the directory', async () => {
      const { fs, log } = setup('win32');
      await writeCheckpoint(fs, dir, { generation: 0, snapshot: snapshot(1) });
      expect(log).toEqual(['unlink checkpoint.tmp', 'open checkpoint.tmp', 'write checkpoint.tmp', 'datasync checkpoint.tmp', 'close checkpoint.tmp',
        'rename checkpoint.tmp', 'open checkpoint', 'datasync checkpoint', 'close checkpoint']);
      expect((await readCheckpoint(fs.restart(), dir))?.generation).toBe(0);
    });

    test('rejects, closing the file, when that flush fails', async () => {
      const { fs, log } = setup('win32');
      const error = new Error('EIO');
      fs.inject(operation => (operation.name === 'datasync' && operation.path === file ? error : undefined));
      await expect(writeCheckpoint(fs, dir, { generation: 0, snapshot: snapshot(1) })).rejects.toBe(error);
      expect(log.at(-1)).toBe('close checkpoint');
    });

    // Virus scanners and indexers briefly hold files open on Windows, which makes a rename fail
    test.each(['EPERM', 'EACCES', 'EBUSY'])('retries a rename that fails with %s, backing off', async code => {
      const { fs } = setup('win32');
      let failures = 3;
      fs.inject(operation => (operation.name === 'rename' && failures-- > 0 ? Object.assign(new Error(code), { code }) : undefined));
      const sleeps: number[] = [];
      await writeCheckpoint(fs, dir, { generation: 1, snapshot: snapshot(1) }, { sleep: async ms => { sleeps.push(ms); } });

      expect(sleeps).toEqual([10, 20, 40]);
      expect((await readCheckpoint(fs, dir))?.generation).toBe(1);
    });

    test('gives up after about two seconds', async () => {
      const { fs } = setup('win32');
      const error = Object.assign(new Error('EPERM'), { code: 'EPERM' });
      fs.inject(operation => (operation.name === 'rename' ? error : undefined));
      const sleeps: number[] = [];
      await expect(writeCheckpoint(fs, dir, { generation: 1, snapshot: snapshot(1) }, { sleep: async ms => { sleeps.push(ms); } })).rejects.toBe(error);

      const total = sleeps.reduce((a, b) => a + b, 0);
      expect(total).toBeGreaterThan(1500);
      expect(total).toBeLessThan(2500);
      expect(await fs.readdir(dir)).toEqual([]);
    });

    test('does not retry other errors', async () => {
      const { fs } = setup('win32');
      const error = Object.assign(new Error('ENOSPC'), { code: 'ENOSPC' });
      fs.inject(operation => (operation.name === 'rename' ? error : undefined));
      const sleep = vi.fn(noSleep);
      await expect(writeCheckpoint(fs, dir, { generation: 1, snapshot: snapshot(1) }, { sleep })).rejects.toBe(error);
      expect(sleep).not.toHaveBeenCalled();
    });

    test('waits for real by default', async () => {
      const { fs } = setup('win32');
      let failures = 1;
      fs.inject(operation => (operation.name === 'rename' && failures-- > 0 ? Object.assign(new Error('EPERM'), { code: 'EPERM' }) : undefined));
      const started = Date.now();
      await writeCheckpoint(fs, dir, { generation: 1, snapshot: snapshot(1) });
      expect(Date.now() - started).toBeGreaterThanOrEqual(8);
    });
  });

  // Elsewhere those errors mean a permission problem that waiting won't fix
  test('does not retry a failed rename on other platforms', async () => {
    const { fs } = setup();
    const error = Object.assign(new Error('EPERM'), { code: 'EPERM' });
    fs.inject(operation => (operation.name === 'rename' ? error : undefined));
    const sleep = vi.fn(noSleep);
    await expect(writeCheckpoint(fs, dir, { generation: 1, snapshot: snapshot(1) }, { sleep })).rejects.toBe(error);
    expect(sleep).not.toHaveBeenCalled();
  });
});

describe('readCheckpoint', () => {
  test('is undefined when there is no checkpoint', async () => {
    const { fs } = setup();
    expect(await readCheckpoint(fs, dir)).toBeUndefined();
  });

  test('ignores a leftover temp file', async () => {
    const { fs } = setup();
    fs.seed(temp, encodeRecord({ format: 1, generation: 9, snapshot: snapshot(9) }));
    expect(await readCheckpoint(fs, dir)).toBeUndefined();
  });

  test('rethrows other read errors', async () => {
    const { fs } = setup();
    const error = Object.assign(new Error('EIO'), { code: 'EIO' });
    fs.inject(() => error);
    await expect(readCheckpoint(fs, dir)).rejects.toBe(error);
  });

  test('reads back what writeCheckpoint wrote', async () => {
    const { fs } = setup();
    const full = { queue: [{ id: 1 }, { id: 'b' }], inProcess: [{ id: 3 }], deadLetterQueue: [{ id: 4 }, { id: 5 }], itemState: [{ id: 3, attempts: 1 }] };
    await writeCheckpoint(fs, dir, { generation: 7, snapshot: full });
    expect(await readCheckpoint(fs, dir)).toEqual({ generation: 7, snapshot: full });
  });

  // 0.1.0 wrote format 1: the whole checkpoint as one record line
  test('reads a format 1 checkpoint', async () => {
    const { fs } = setup();
    fs.seed(file, encodeRecord({ format: 1, generation: 2, snapshot: snapshot(1) }));
    expect(await readCheckpoint(fs, dir)).toEqual({ generation: 2, snapshot: snapshot(1) });
  });

  // Its one line holds the whole queue, so it can be longer than any record line
  test('reads a format 1 checkpoint longer than a record line', async () => {
    const { fs } = setup();
    const big = (id: number) => ({ id, pad: 'x'.repeat(40 * 1024 * 1024) });
    const queue = { queue: [big(1), big(2)], inProcess: [], deadLetterQueue: [], itemState: [] };
    // As 0.1.0 wrote it, with no limit on the line
    const json = Buffer.from(JSON.stringify({ format: 1, generation: 2, snapshot: queue }));
    fs.seed(file, Buffer.concat([Buffer.from(`${crc32(json).toString(16).padStart(8, '0')} `), json, Buffer.from('\n')]));
    expect(fs.contents(file)!.length).toBeGreaterThan(MAX_LINE_BYTES);
    const read = await readCheckpoint(fs, dir);
    expect(read?.generation).toBe(2);
    expect((read?.snapshot as typeof queue).queue.map(item => item.id)).toEqual([1, 2]);
  }, 60000);

  // A damaged checkpoint, such as one zero-filled: only format 1's header may be longer than a record
  // line. Anything else was kept, up to the most a string can hold, before it was refused.
  test.each([['zeros', 0], ['other bytes', 0x61]])('refuses a header line of %s longer than a record line, without keeping it', async (_, fill) => {
    const { fs } = setup();
    fs.seed(file, Buffer.concat([Buffer.alloc(MAX_LINE_BYTES + 1, fill), Buffer.from([0x0a])]));
    await expect(readCheckpoint(fs, dir)).rejects.toThrow(`a record line longer than ${MAX_LINE_BYTES} bytes`);
  }, 60000);

  // A FIFO would hang the read, and a link could point anywhere
  test('throws CorruptionError for a checkpoint that is not a regular file', async () => {
    const { fs } = setup();
    fs.seedFifo(file);
    const error = await errorOf(readCheckpoint(fs, dir));
    expect(error).toBeInstanceOf(CorruptionError);
    expect((error as CorruptionError).path).toBe(file);
  });

  const good = lines(header(2, { queue: 1 }), { id: 1 });
  const v1 = encodeRecord({ format: 1, generation: 2, snapshot: snapshot(1) });

  // The checkpoint is renamed into place only once it is complete and synced, so any damage is corruption
  test.each([
    ['an empty file', Buffer.alloc(0)],
    ['a torn last line', good.subarray(0, good.length - 5)],
    ['a missing newline', good.subarray(0, good.length - 1)],
    ['a bad checksum', Buffer.concat([good.subarray(0, good.length - lines({ id: 1 }).length), Buffer.from('00000000'), lines({ id: 1 }).subarray(8)])],
    ['fewer entries than the header counts', lines(header(2, { queue: 2 }), { id: 1 })],
    ['more entries than the header counts', lines(header(2, { queue: 1 }), { id: 1 }, { id: 2 })],
    ['a header that is not an object', lines([1, 2])],
    ['a null header', lines(null)],
    ['format 0', lines({ ...header(2), format: 0 })],
    ['a format that is not a number', lines({ ...header(2), format: '2' })],
    ['a negative generation', lines(header(-1))],
    ['a fractional generation', lines(header(1.5))],
    ['a generation that is not a number', lines({ ...header(2), generation: '2' })],
    ['no counts', lines({ format: 2, generation: 2 })],
    ['counts that are an array', lines({ format: 2, generation: 2, counts: [] })],
    ['a missing count', lines({ format: 2, generation: 2, counts: { queue: 0, inProcess: 0, deadLetterQueue: 0 } })],
    ['a negative count', lines(header(2, { itemState: -1 }))],
    ['a fractional count', lines(header(2, { queue: 0.5 }))],
    ['a count that is not a number', lines(header(2, { inProcess: '0' as unknown as number }))],
    ['a format 1 checkpoint with a second record', Buffer.concat([v1, v1])],
    ['a format 1 checkpoint with a torn line', v1.subarray(0, v1.length - 5)],
    ['a format 1 checkpoint without a snapshot', encodeRecord({ format: 1, generation: 2 })],
    ['a format 1 snapshot that is an array', encodeRecord({ format: 1, generation: 2, snapshot: [] })],
  ])('throws CorruptionError for %s', async (_, content) => {
    const { fs } = setup();
    fs.seed(file, content);
    const error = await errorOf(readCheckpoint(fs, dir));
    expect(error).toBeInstanceOf(CorruptionError);
    expect((error as CorruptionError).path).toBe(file);
  });

  // The error names the bad value: one nested too deeply for JSON.stringify must not overflow the stack
  test('throws CorruptionError for a header value nested too deeply to describe', async () => {
    // Too deep for JSON.stringify, so written as text; JSON.parse reads it
    const deep = '['.repeat(100_000) + '0' + ']'.repeat(100_000);
    const line = (json: string) => Buffer.from(`${crc32(Buffer.from(json)).toString(16).padStart(8, '0')} ${json}\n`);
    const { fs } = setup();
    fs.seed(file, line(`{"format":2,"generation":0,"counts":${deep}}`));
    expect(await errorOf(readCheckpoint(fs, dir))).toBeInstanceOf(CorruptionError);
    fs.seed(file, line(`{"format":${deep},"generation":0}`));
    expect(await errorOf(readCheckpoint(fs, dir))).toBeInstanceOf(CorruptionError);
  });

  // An entry is never that long: it is damage, and its bytes are never held in memory
  test('throws CorruptionError for an entry longer than any record', async () => {
    const { fs } = setup();
    fs.seed(file, Buffer.concat([lines(header(2, { queue: 1 })), Buffer.alloc(MAX_LINE_BYTES + 1, 0x61), Buffer.from('\n')]));
    await expect(readCheckpoint(fs, dir)).rejects.toThrow(`longer than ${MAX_LINE_BYTES} bytes`);
  });

  test('refuses a checkpoint in a newer format, naming both versions', async () => {
    const { fs } = setup();
    fs.seed(file, lines({ ...header(0), format: 3 }));
    const error = await errorOf(readCheckpoint(fs, dir)) as Error;
    expect(error).not.toBeInstanceOf(CorruptionError);
    expect(error.message).toMatch(/format 3/);
    expect(error.message).toMatch(/format 2/);
    expect(error.message).toContain(file);
  });
});
