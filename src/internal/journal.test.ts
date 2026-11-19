import { mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { MemoryFileSystem, tornWrite, zeroFilled, type CrashOutcome, type Operation } from '../testing/memoryFileSystem';
import { CorruptionError, encodeRecord } from './codec';
import { nodeFileSystem } from './fileSystem';
import { JournalWriter, readJournal } from './journal';

const dir = resolve('/queue');
const journal = join(dir, 'journal.0.log');
const lines = (...records: unknown[]) => Buffer.concat(records.map(encodeRecord));

/** What a crash may leave: nothing unsynced, unsynced metadata, all of the unsynced data, part of it, or zeros */
const crashOutcomes: CrashOutcome[] = [
  {},
  { metadata: Infinity },
  { metadata: Infinity, data: tornWrite(1) },
  { metadata: Infinity, data: tornWrite(0.5) },
  { metadata: Infinity, data: zeroFilled },
];

function setup(platform?: string) {
  const fs = new MemoryFileSystem({ platform });
  fs.seed(dir);
  const log: string[] = [];
  fs.inject((operation: Operation) => {
    log.push(operation.name === 'write' ? `write ${Buffer.from(operation.data!).toString().trim().split('\n').length}` : operation.name);
    return undefined;
  });
  return { fs, log };
}

const records = async (fs: MemoryFileSystem, path = journal) => (await readJournal(fs, path)).records;

describe('readJournal', () => {
  test('reads the records and the valid length', async () => {
    const fs = new MemoryFileSystem();
    fs.seed(journal, lines({ a: 1 }, { b: 2 }));
    expect(await readJournal(fs, journal)).toEqual({ records: [{ a: 1 }, { b: 2 }], validLength: lines({ a: 1 }, { b: 2 }).length, size: lines({ a: 1 }, { b: 2 }).length });
  });

  test('leaves out a torn last line', async () => {
    const fs = new MemoryFileSystem();
    fs.seed(journal, Buffer.concat([lines(1), lines(2).subarray(0, 4)]));
    expect(await readJournal(fs, journal)).toEqual({ records: [1], validLength: lines(1).length, size: lines(1).length + 4 });
  });

  test('throws CorruptionError, naming the file, for damage in the middle', async () => {
    const fs = new MemoryFileSystem();
    fs.seed(journal, Buffer.concat([Buffer.from('bad\n'), lines(1)]));
    await expect(readJournal(fs, journal)).rejects.toThrow(CorruptionError);
    await expect(readJournal(fs, journal)).rejects.toThrow(journal);
  });
});

describe('JournalWriter', () => {
  describe('open', () => {
    test('creates the file and syncs the directory, so its name survives a crash', async () => {
      const { fs, log } = setup();
      const writer = await JournalWriter.open(fs, journal);
      expect(log).toEqual(['open', 'size', 'syncDir']);
      expect(fs.restart().contents(journal)).toBe('');
      await writer.close();
    });

    // An 'a' handle can't truncate on Windows, so the cut goes through 'r+', and is synced before
    // anything is appended after it
    test.each(['linux', 'win32'])('on %s, cuts a torn tail off first when given truncateTo', async platform => {
      const { fs, log } = setup(platform);
      const torn = Buffer.concat([lines(1), Buffer.from('12345678 {"to')]);
      fs.seed(journal, torn);
      const { validLength } = await readJournal(fs, journal);
      log.length = 0;
      const writer = await JournalWriter.open(fs, journal, { truncateTo: validLength });
      expect(log).toEqual(['open', 'size', 'open', 'truncate', 'datasync', 'close', 'syncDir']);
      await writer.append(2);

      expect(fs.contents(journal)).toBe(lines(1, 2).toString());
      await writer.close();
    });

    test('does not reopen the file when nothing needs cutting', async () => {
      const { fs, log } = setup();
      fs.seed(journal, lines(1));
      log.length = 0;
      const writer = await JournalWriter.open(fs, journal, { truncateTo: lines(1).length });
      expect(log).toEqual(['open', 'size', 'syncDir']);
      await writer.close();
    });

    test('appends after the records already there', async () => {
      const { fs } = setup();
      fs.seed(journal, lines(1));
      const writer = await JournalWriter.open(fs, journal);
      await writer.append(2);
      expect(await records(fs)).toEqual([1, 2]);
      await writer.close();
    });
  });

  describe('append', () => {
    test('resolves once the record is written and datasynced', async () => {
      const { fs, log } = setup();
      const writer = await JournalWriter.open(fs, journal);
      log.length = 0;
      await writer.append({ op: 'put', item: { id: 1 } });

      expect(log).toEqual(['write 1', 'datasync']);
      expect(await records(fs.restart())).toEqual([{ op: 'put', item: { id: 1 } }]);
      await writer.close();
    });

    test('writes the records appended in one tick with one write and one datasync', async () => {
      const { fs, log } = setup();
      const writer = await JournalWriter.open(fs, journal);
      log.length = 0;
      await Promise.all([writer.append(1), writer.append(2), writer.append(3)]);

      expect(log).toEqual(['write 3', 'datasync']);
      expect(await records(fs)).toEqual([1, 2, 3]);
      await writer.close();
    });

    test('batches the records appended during a flush into the next one', async () => {
      const { fs, log } = setup();
      const writer = await JournalWriter.open(fs, journal);
      log.length = 0;
      const first = writer.append(1);
      await Promise.resolve();
      await Promise.resolve();
      const rest = [writer.append(2), writer.append(3)];
      await Promise.all([first, ...rest]);

      expect(log).toEqual(['write 1', 'datasync', 'write 2', 'datasync']);
      expect(await records(fs)).toEqual([1, 2, 3]);
      await writer.close();
    });

    test('resolves each record only after its own datasync', async () => {
      const { fs } = setup();
      const writer = await JournalWriter.open(fs, journal);
      let syncs = 0;
      fs.inject(operation => {
        if (operation.name === 'datasync')
          syncs++;
        return undefined;
      });
      const first = writer.append(1).then(() => syncs);
      await Promise.resolve();
      await Promise.resolve();
      const second = writer.append(2).then(() => syncs);
      expect(await first).toBe(1);
      expect(await second).toBe(2);
      await writer.close();
    });

    test('throws a TypeError at once for a value JSON cannot encode, and writes nothing', async () => {
      const { fs } = setup();
      const writer = await JournalWriter.open(fs, journal);
      expect(() => writer.append({ n: 1n })).toThrow(TypeError);
      await writer.append(1);
      expect(await records(fs)).toEqual([1]);
      await writer.close();
    });
  });
});

// The same steps on the real file system: on Windows, an 'a' handle must keep appending at the
// new end after another handle truncates the file
describe('JournalWriter on node:fs', () => {
  let tmp: string;

  beforeEach(() => {
    tmp = mkdtempSync(join(tmpdir(), 'pq-journal-'));
  });

  afterEach(() => {
    rmSync(tmp, { recursive: true, force: true });
  });

  test('repairs a torn tail, appends, and reads back', async () => {
    const file = join(tmp, 'journal.0.log');
    writeFileSync(file, Buffer.concat([lines(1, 2), Buffer.from('0000')]));
    const { validLength } = await readJournal(nodeFileSystem, file);
    const writer = await JournalWriter.open(nodeFileSystem, file, { truncateTo: validLength });
    await Promise.all([writer.append(3), writer.append(4)]);
    await writer.append(5);
    await writer.close();

    expect(readFileSync(file)).toEqual(lines(1, 2, 3, 4, 5));
  });
});

describe('JournalWriter failures', () => {
  const eio = () => Object.assign(new Error('EIO: i/o error'), { code: 'EIO' });

  test.each(['write', 'datasync'])('a failed %s rejects the batch and every later append with that error', async name => {
    const { fs, log } = setup();
    const writer = await JournalWriter.open(fs, journal);
    const error = eio();
    const remove = fs.inject(operation => (operation.name === name ? error : undefined));
    const batch = [writer.append(1), writer.append(2)];
    await expect(Promise.all(batch)).rejects.toBe(error);
    await expect(batch[1]).rejects.toBe(error);
    remove();
    log.length = 0;

    await expect(writer.append(3)).rejects.toBe(error);
    expect(writer.failure).toBe(error);
    // Never retried: after a failed fsync the kernel may have dropped the unwritten pages
    await new Promise(resolve => setTimeout(resolve, 5));
    expect(log).toEqual([]);
  });

  test('rejects the records waiting for the next batch too', async () => {
    const { fs } = setup();
    const writer = await JournalWriter.open(fs, journal);
    const error = eio();
    fs.inject(operation => (operation.name === 'datasync' ? error : undefined));
    const first = writer.append(1);
    await Promise.resolve();
    await Promise.resolve();
    const waiting = writer.append(2);
    await expect(first).rejects.toBe(error);
    await expect(waiting).rejects.toBe(error);
  });

  test('closes the file after a failure', async () => {
    const { fs, log } = setup();
    const writer = await JournalWriter.open(fs, journal);
    fs.inject(operation => (operation.name === 'write' ? eio() : undefined));
    log.length = 0;
    await writer.append(1).catch(() => undefined);
    await new Promise(resolve => setTimeout(resolve, 5));
    expect(log).toEqual(['write 1', 'close']);
  });

  // A disk that fills up mid-write leaves part of a line: a torn tail for the next open to cut
  test('a partial write leaves a torn tail that the next open repairs', async () => {
    const { fs } = setup();
    const writer = await JournalWriter.open(fs, journal);
    await writer.append(1);
    const enospc = Object.assign(new Error('ENOSPC'), { code: 'ENOSPC' });
    const remove = fs.inject(operation => (operation.name === 'write' ? { error: enospc, written: 5 } : undefined));
    await expect(writer.append(2)).rejects.toBe(enospc);
    remove();

    const { records: found, validLength } = await readJournal(fs, journal);
    expect(found).toEqual([1]);
    const reopened = await JournalWriter.open(fs, journal, { truncateTo: validLength });
    await reopened.append(3);
    expect(await records(fs)).toEqual([1, 3]);
    await reopened.close();
  });

  // Records come from event listeners that may not await them; a failure must not crash the process
  test('an append nobody awaits does not cause an unhandled rejection', async () => {
    const { fs } = setup();
    const writer = await JournalWriter.open(fs, journal);
    fs.inject(operation => (operation.name === 'write' ? eio() : undefined));
    const unhandled = vi.fn();
    process.on('unhandledRejection', unhandled);
    try {
      writer.append(1);
      await new Promise(resolve => setTimeout(resolve, 10));
      writer.append(2);
      await new Promise(resolve => setTimeout(resolve, 10));
    } finally {
      process.off('unhandledRejection', unhandled);
    }
    expect(unhandled).not.toHaveBeenCalled();
  });

  test.each(['size', 'syncDir', 'truncate'])('open closes what it opened and rethrows when %s fails', async name => {
    const { fs, log } = setup();
    fs.seed(journal, 'torn');
    const error = eio();
    fs.inject(operation => (operation.name === name ? error : undefined));
    log.length = 0;
    await expect(JournalWriter.open(fs, journal, { truncateTo: 0 })).rejects.toBe(error);
    expect(log.filter(entry => entry === 'open').length).toBe(log.filter(entry => entry === 'close').length);
  });
});

describe('JournalWriter.close', () => {
  test('writes what is pending, then closes the file', async () => {
    const { fs, log } = setup();
    const writer = await JournalWriter.open(fs, journal);
    log.length = 0;
    const pending = writer.append(1);
    await writer.close();
    await pending;
    expect(log).toEqual(['write 1', 'datasync', 'close']);
  });

  test('rejects later appends and rotations, and a second close shares the first', async () => {
    const { fs, log } = setup();
    const writer = await JournalWriter.open(fs, journal);
    log.length = 0;
    const closing = writer.close();
    expect(writer.close()).toBe(closing);
    await closing;
    await expect(writer.append(1)).rejects.toThrow(/closed/);
    await expect(writer.rotate(join(dir, 'journal.1.log'))).rejects.toThrow(/closed/);
    expect(log).toEqual(['close']);
  });

  test('rejects with the failure that stopped the writer', async () => {
    const { fs } = setup();
    const writer = await JournalWriter.open(fs, journal);
    const error = new Error('EIO');
    fs.inject(operation => (operation.name === 'datasync' ? error : undefined));
    await writer.append(1).catch(() => undefined);
    await expect(writer.close()).rejects.toBe(error);
  });

  test('rejects, and stops the writer, when closing the file fails', async () => {
    const { fs } = setup();
    const writer = await JournalWriter.open(fs, journal);
    const error = new Error('EIO');
    fs.inject(operation => (operation.name === 'close' ? error : undefined));
    await expect(writer.close()).rejects.toBe(error);
    expect(writer.failure).toBe(error);
  });
});

describe('JournalWriter.rotate', () => {
  const next = join(dir, 'journal.1.log');

  test('sends later appends to the new file', async () => {
    const { fs } = setup();
    const writer = await JournalWriter.open(fs, journal);
    const appended = [writer.append(1), writer.append(2)];
    const rotated = writer.rotate(next);
    appended.push(writer.append(3));
    await Promise.all([...appended, rotated]);

    expect(await records(fs, journal)).toEqual([1, 2]);
    expect(await records(fs, next)).toEqual([3]);
    await writer.close();
  });

  // So a record in journal G+1 on disk means journal G is complete
  test('finishes and closes the old file before it creates the new one, and syncs the directory before writing to it', async () => {
    const { fs, log } = setup();
    const writer = await JournalWriter.open(fs, journal);
    log.length = 0;
    writer.append(1);
    const rotated = writer.rotate(next);
    writer.append(2);
    writer.append(3);
    await rotated;
    await writer.close();
    expect(log).toEqual(['write 1', 'datasync', 'close', 'open', 'syncDir', 'write 2', 'datasync', 'close']);
  });

  test('resolves once the new file exists durably', async () => {
    const { fs } = setup();
    const writer = await JournalWriter.open(fs, journal);
    await writer.rotate(next);
    expect(fs.restart().contents(next)).toBe('');
    await writer.close();
  });

  // Windows can't sync a directory; the file's creation is durable with the next datasync of any
  // file, before any record in it is acknowledged
  test('on Windows, the new file is durable by the time its first record is acknowledged', async () => {
    const { fs } = setup('win32');
    const writer = await JournalWriter.open(fs, journal);
    await writer.rotate(next);
    expect(fs.restart().contents(next)).toBeUndefined();
    await writer.append(1);
    expect(await records(fs.restart(), next)).toEqual([1]);
    await writer.close();
  });

  // A journal left by a crashed compaction holds records from before; appending to it would replay them
  test('fails, stopping the writer, if the new file already exists', async () => {
    const { fs } = setup();
    fs.seed(next, lines('stale'));
    const writer = await JournalWriter.open(fs, journal);
    const rotated = writer.rotate(next);
    const after = writer.append(1);
    await expect(rotated).rejects.toMatchObject({ code: 'EEXIST' });
    await expect(after).rejects.toMatchObject({ code: 'EEXIST' });
    expect(await records(fs, next)).toEqual(['stale']);
  });

  test('two rotations in a row each create their file', async () => {
    const { fs } = setup();
    const writer = await JournalWriter.open(fs, journal);
    const last = join(dir, 'journal.2.log');
    await Promise.all([writer.rotate(next), writer.rotate(last), writer.append('x')]);
    expect(fs.contents(next)).toBe('');
    expect(await records(fs, last)).toEqual(['x']);
    await writer.close();
  });

  // Crash at every operation of: two appends, a rotation, two more appends. Whatever survives,
  // every acknowledged record is there, and the new journal has records only if the old is complete.
  test.each(['linux', 'win32'])('on %s, keeps acknowledged records and the old-before-new order through a crash at any point', async platform => {
    for (let k = 0; ; k++) {
      const fs = new MemoryFileSystem({ platform });
      fs.seed(dir);
      const acked: number[] = [];
      const track = (promise: Promise<void>, value: number) => promise.then(() => { acked.push(value); }, () => undefined);
      fs.crashAfter(k);
      let finished = false;
      try {
        const writer = await JournalWriter.open(fs, journal);
        const work = [track(writer.append(1), 1), track(writer.append(2), 2)];
        const rotated = writer.rotate(next);
        work.push(track(writer.append(3), 3), track(writer.append(4), 4), rotated.catch(() => undefined));
        await Promise.all(work);
        await writer.close();
        finished = !fs.crashed;
      } catch {
        // The crash
      }

      for (const outcome of crashOutcomes) {
        const after = fs.restart(outcome);
        const names = await after.readdir(dir);
        const old = names.includes('journal.0.log') ? await records(after, journal) : [];
        const recent = names.includes('journal.1.log') ? await records(after, next) : [];
        expect([...old, ...recent]).toEqual(expect.arrayContaining(acked));
        if (recent.length > 0)
          expect(old).toEqual([1, 2]);
      }
      if (finished) {
        expect(acked.sort()).toEqual([1, 2, 3, 4]);
        break;
      }
    }
  });
});

describe('JournalWriter counters', () => {
  test('bytes counts the file, from its size at open; records counts appends; both restart on rotate', async () => {
    const { fs } = setup();
    fs.seed(journal, Buffer.concat([lines('a'), Buffer.from('torn')]));
    const writer = await JournalWriter.open(fs, journal, { truncateTo: lines('a').length });
    expect(writer.bytes).toBe(lines('a').length);
    expect(writer.records).toBe(0);
    writer.append('b');
    expect(writer.bytes).toBe(lines('a', 'b').length);
    expect(writer.records).toBe(1);

    writer.rotate(join(dir, 'journal.1.log'));
    expect([writer.bytes, writer.records]).toEqual([0, 0]);
    await writer.append('c');
    expect([writer.bytes, writer.records]).toEqual([lines('c').length, 1]);
    await writer.close();
  });
});

describe('JournalWriter.sync', () => {
  test('resolves at once when nothing was appended', async () => {
    const { fs, log } = setup();
    const writer = await JournalWriter.open(fs, journal);
    log.length = 0;
    await writer.sync();
    expect(log).toEqual([]);
    await writer.close();
  });

  test('resolves once every record appended so far is on disk', async () => {
    const { fs } = setup();
    const writer = await JournalWriter.open(fs, journal);
    let durable = false;
    writer.append(1);
    writer.append(2).then(() => { durable = true; });
    await writer.sync();
    expect(durable).toBe(true);
    expect(await records(fs.restart())).toEqual([1, 2]);
    await writer.close();
  });

  test('covers records appended before a rotation, in the old file', async () => {
    const { fs } = setup();
    const writer = await JournalWriter.open(fs, journal);
    writer.append(1);
    writer.rotate(join(dir, 'journal.1.log'));
    await writer.sync();
    expect(await records(fs, journal)).toEqual([1]);
    await writer.close();
  });

  test('rejects with the failure that stopped the writer, and is pre-handled', async () => {
    const { fs } = setup();
    const writer = await JournalWriter.open(fs, journal);
    const error = new Error('EIO');
    fs.inject(operation => (operation.name === 'datasync' ? error : undefined));
    writer.append(1);
    const unhandled = vi.fn();
    process.on('unhandledRejection', unhandled);
    try {
      writer.sync();
      await new Promise(resolve => setTimeout(resolve, 10));
    } finally {
      process.off('unhandledRejection', unhandled);
    }
    expect(unhandled).not.toHaveBeenCalled();
    await expect(writer.sync()).rejects.toBe(error);
  });
});
