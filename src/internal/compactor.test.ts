import { join, resolve } from 'node:path';
import { MemoryFileSystem, fsError } from '../testing/memoryFileSystem';
import { readCheckpoint } from './checkpoint';
import { Compactor, DEFAULT_THRESHOLDS, type CompactorHost } from './compactor';
import { JournalWriter } from './journal';
import { journalPath, listJournals } from './layout';

const dir = resolve('/queue');

/** A compactor over a new journal, generation 0, with a host whose queue holds one item */
async function setup({ bytes = Infinity, records = Infinity } = {}) {
  const fs = new MemoryFileSystem();
  await fs.mkdir(dir);
  const journal = await JournalWriter.open(fs, journalPath(dir, 0));
  let open = true;
  let failure: { error: unknown } | undefined;
  const host = {
    snapshot: vi.fn(() => ({ queue: [{ id: 1 }] })),
    failure: () => failure,
    fail: vi.fn((error: unknown) => { failure = { error }; }),
    isOpen: () => open,
    onError: vi.fn(),
  } satisfies CompactorHost;
  const compactor = new Compactor(fs, dir, journal, 0, { bytes, records }, host);
  return { fs, journal, host, compactor, close: () => { open = false; } };
}

describe('Compactor', () => {
  test('compacts automatically by default once the journal reaches 16 MiB or 100,000 records', () => {
    expect(DEFAULT_THRESHOLDS).toEqual({ bytes: 16 * 1024 * 1024, records: 100_000 });
  });

  test("compact() makes the host's snapshot the next generation's checkpoint, rotates the journal and deletes the old one", async () => {
    const { fs, journal, compactor } = await setup();
    await journal.append({ op: 'clear' });
    await compactor.compact();
    expect(await readCheckpoint(fs, dir)).toEqual({ generation: 1, snapshot: { queue: [{ id: 1 }], inProcess: [], deadLetterQueue: [], itemState: [] } });
    expect(await listJournals(fs, dir)).toEqual([1]);
    await journal.close();
  });

  test('calls of compact() during a compaction share it', async () => {
    const { journal, host, compactor } = await setup();
    await Promise.all([compactor.compact(), compactor.compact()]);
    expect(host.snapshot).toHaveBeenCalledOnce();
    await journal.close();
  });

  test('schedule() compacts once the journal reaches a threshold, but not once the queue is no longer open', async () => {
    const { fs, journal, compactor, close } = await setup({ records: 2 });
    await journal.append({ op: 'clear' });
    compactor.schedule();
    await new Promise(resolve => setImmediate(resolve));
    expect(await listJournals(fs, dir)).toEqual([0]);
    await journal.append({ op: 'clear' });
    close();
    compactor.schedule();
    await new Promise(resolve => setImmediate(resolve));
    expect(await listJournals(fs, dir)).toEqual([0]);
    await journal.close();
  });

  test('an automatic compaction that fails is reported, and tried again after a second', async () => {
    vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout'] });
    try {
      const { fs, journal, host, compactor } = await setup({ records: 1 });
      const fault = fs.inject(operation => (operation.name === 'rename' ? fsError('ENOSPC', 'rename', operation.path) : undefined));
      await journal.append({ op: 'clear' });
      compactor.schedule();
      await vi.waitFor(() => expect(host.onError).toHaveBeenCalledOnce());
      fault();
      await vi.advanceTimersByTimeAsync(1000);
      await vi.waitFor(async () => expect(await readCheckpoint(fs, dir)).toMatchObject({ generation: 1 }));
      expect(host.fail).not.toHaveBeenCalled();
      await journal.close();
    } finally {
      vi.useRealTimers();
    }
  });

  test('a failed rotation is the journal failing: the host is failed', async () => {
    const { fs, journal, host, compactor } = await setup();
    fs.seed(join(dir, 'journal.1.log'), '');
    await expect(compactor.compact()).rejects.toThrow(/EEXIST/);
    expect(host.fail).toHaveBeenCalledOnce();
    await journal.close().catch(() => undefined);
  });

  test("writeFinal() makes the host's snapshot the next generation's checkpoint, and deletes the journals before it", async () => {
    const { fs, journal, compactor } = await setup();
    await journal.close();
    await compactor.writeFinal();
    expect(await readCheckpoint(fs, dir)).toMatchObject({ generation: 1 });
    expect(await listJournals(fs, dir)).toEqual([]);
  });
});
