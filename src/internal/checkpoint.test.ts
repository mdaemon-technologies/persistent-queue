import { join, resolve } from 'node:path';
import { MemoryFileSystem, tornWrite, zeroFilled } from '../testing/memoryFileSystem';
import { readCheckpoint, writeCheckpoint } from './checkpoint';
import { CorruptionError, encodeRecord } from './codec';
import { FORMAT_VERSION } from './format';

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

describe('writeCheckpoint', () => {
  test('writes one record line holding the format, generation and snapshot', async () => {
    const { fs } = setup();
    await writeCheckpoint(fs, dir, { generation: 3, snapshot: snapshot(1) });
    expect(fs.contents(file)).toBe(encodeRecord({ format: FORMAT_VERSION, generation: 3, snapshot: snapshot(1) }).toString());
  });

  // Written aside and synced, so the rename never exposes a partial file; then the rename is synced
  test('writes a temp file, syncs it, renames it over the checkpoint, and syncs the directory', async () => {
    const { fs, log } = setup();
    await writeCheckpoint(fs, dir, { generation: 0, snapshot: snapshot(1) });
    expect(log).toEqual(['open checkpoint.tmp', 'write checkpoint.tmp', 'datasync checkpoint.tmp', 'close checkpoint.tmp', 'rename checkpoint.tmp', 'syncDir']);
    expect(await fs.restart().readdir(dir)).toEqual(['checkpoint']);
  });

  test('replaces a leftover temp file', async () => {
    const { fs } = setup();
    fs.seed(temp, 'x'.repeat(10000));
    await writeCheckpoint(fs, dir, { generation: 1, snapshot: snapshot(1) });
    expect(await readCheckpoint(fs, dir)).toEqual({ generation: 1, snapshot: snapshot(1) });
  });

  // A crash at any point leaves the old checkpoint or the new one, whatever the disk kept
  test.each(['linux', 'win32'])('on %s, leaves a readable checkpoint, old or new, after a crash at any point', async platform => {
    for (let k = 0; ; k++) {
      const fs = new MemoryFileSystem({ platform });
      fs.seed(dir);
      await writeCheckpoint(fs, dir, { generation: 1, snapshot: snapshot(1) });
      fs.crashAfter(k);
      const written = await writeCheckpoint(fs, dir, { generation: 2, snapshot: snapshot(2) }).then(() => true, () => false);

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
  });

  test.each(['open', 'write', 'datasync', 'close', 'rename', 'syncDir'])('rejects when %s fails, leaving the old checkpoint and no temp file', async name => {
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
      expect(log).toEqual(['open checkpoint.tmp', 'write checkpoint.tmp', 'datasync checkpoint.tmp', 'close checkpoint.tmp',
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

  const good = encodeRecord({ format: 1, generation: 2, snapshot: snapshot(1) });

  // The checkpoint is renamed into place only once it is complete and synced, so any damage is corruption
  test.each([
    ['an empty file', Buffer.alloc(0)],
    ['a torn line', good.subarray(0, good.length - 5)],
    ['a missing newline', good.subarray(0, good.length - 1)],
    ['a bad checksum', Buffer.concat([Buffer.from('00000000'), good.subarray(8)])],
    ['two records', Buffer.concat([good, good])],
    ['a record that is not an object', encodeRecord([1, 2])],
    ['a null record', encodeRecord(null)],
    ['format 0', encodeRecord({ format: 0, generation: 2, snapshot: {} })],
    ['a format that is not a number', encodeRecord({ format: '1', generation: 2, snapshot: {} })],
    ['a negative generation', encodeRecord({ format: 1, generation: -1, snapshot: {} })],
    ['a fractional generation', encodeRecord({ format: 1, generation: 1.5, snapshot: {} })],
    ['a generation that is not a number', encodeRecord({ format: 1, generation: '2', snapshot: {} })],
    ['no snapshot', encodeRecord({ format: 1, generation: 2 })],
    ['a snapshot that is an array', encodeRecord({ format: 1, generation: 2, snapshot: [] })],
  ])('throws CorruptionError for %s', async (_, content) => {
    const { fs } = setup();
    fs.seed(file, content);
    const error = await errorOf(readCheckpoint(fs, dir));
    expect(error).toBeInstanceOf(CorruptionError);
    expect((error as CorruptionError).path).toBe(file);
  });

  test('refuses a checkpoint in a newer format, naming both versions', async () => {
    const { fs } = setup();
    fs.seed(file, encodeRecord({ format: 2, generation: 0, snapshot: {} }));
    const error = await errorOf(readCheckpoint(fs, dir)) as Error;
    expect(error).not.toBeInstanceOf(CorruptionError);
    expect(error.message).toMatch(/format 2/);
    expect(error.message).toMatch(/format 1/);
    expect(error.message).toContain(file);
  });
});
