// PersistentQueue on the real file system, in temp directories.
import { chmodSync, mkdtempSync, readdirSync, rmSync, statSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { nodeFileSystem, type FileHandle, type FileSystem } from './internal/fileSystem';
import PersistentQueue from './persistentQueue';
import { controlledWorker, type Job } from './testHelpers';

let directory: string;

beforeEach(() => {
  directory = mkdtempSync(join(tmpdir(), 'pq-queue-'));
});

afterEach(() => {
  rmSync(directory, { recursive: true, force: true });
});

/**
 * node:fs, until killed: then every operation fails, as if the process had died, except closing
 * handles, so the temp directory can still be removed on Windows.
 */
function killable(): FileSystem & { kill(): void } {
  let dead = false;
  const check = () => {
    if (dead)
      throw Object.assign(new Error('the process is dead'), { code: 'EDEAD' });
  };
  const handle = (inner: FileHandle): FileHandle => ({
    write: async data => { check(); return inner.write(data); },
    datasync: async () => { check(); return inner.datasync(); },
    close: () => inner.close(),
  });
  return {
    platform: nodeFileSystem.platform,
    uid: nodeFileSystem.uid,
    kill: () => { dead = true; },
    open: async (file, flags) => { check(); return handle(await nodeFileSystem.open(file, flags)); },
    openRead: async file => { check(); return nodeFileSystem.openRead(file); },
    stat: async file => { check(); return nodeFileSystem.stat(file); },
    lstat: async file => { check(); return nodeFileSystem.lstat(file); },
    realpath: async file => { check(); return nodeFileSystem.realpath(file); },
    readdir: async dir => { check(); return nodeFileSystem.readdir(dir); },
    mkdir: async dir => { check(); return nodeFileSystem.mkdir(dir); },
    rename: async (from, to) => { check(); return nodeFileSystem.rename(from, to); },
    unlink: async file => { check(); return nodeFileSystem.unlink(file); },
    syncDir: async dir => { check(); return nodeFileSystem.syncDir(dir); },
  };
}

describe('PersistentQueue on node:fs', () => {
  test('adds, processes, closes and reopens', async () => {
    const processed: Job[] = [];
    const queue = await PersistentQueue.open<Job>({ directory, worker: item => { processed.push(item); }, paused: true });
    await queue.addMany([{ id: 1 }, { id: 2 }]);
    await queue.close();
    expect(readdirSync(directory)).toEqual(['checkpoint']);

    const reopened = await PersistentQueue.open<Job>({ directory, worker: item => { processed.push(item); } });
    await reopened.onIdle();
    await reopened.close();
    expect(processed.map(item => item.id).sort()).toEqual([1, 2]);
  });

  // Whatever the umask: other local users mustn't read the items or the dead letters' errors
  test.skipIf(process.platform === 'win32')('makes its directory and files usable by their owner only', async () => {
    const previous = process.umask(0);
    try {
      const nested = join(directory, 'a', 'queue');
      const queue = await PersistentQueue.open<Job>({ directory: nested, paused: true });
      await queue.add({ id: 1 });
      for (const name of readdirSync(nested))
        expect([name, statSync(join(nested, name)).mode & 0o777]).toEqual([name, 0o600]);
      await queue.compact();
      await queue.close();
      expect(statSync(join(nested, 'checkpoint')).mode & 0o777).toBe(0o600);
      expect(statSync(nested).mode & 0o777).toBe(0o700);
      expect(statSync(join(directory, 'a')).mode & 0o777).toBe(0o700);
    } finally {
      process.umask(previous);
    }
  });

  test.skipIf(process.platform === 'win32')('refuses a directory others can write, with EINSECURE', async () => {
    chmodSync(directory, 0o777);
    await expect(PersistentQueue.open<Job>({ directory })).rejects.toMatchObject({ code: 'EINSECURE' });
    expect(readdirSync(directory)).toEqual([]);
  });

  test('refuses a second open while one is open, with ELOCKED', async () => {
    const queue = await PersistentQueue.open<Job>({ directory, worker: () => undefined });
    await expect(PersistentQueue.open<Job>({ directory, worker: () => undefined })).rejects.toMatchObject({ code: 'ELOCKED', pid: process.pid });
    await queue.close();
  });

  // A process that died mid-run: the next takes its stale lock over, and runs the interrupted item again
  test('recovers from a process that died, taking its lock over', async () => {
    const fs = killable();
    const { runs, worker } = controlledWorker();
    const dying = await PersistentQueue._open<Job>({ directory, worker }, { fs, lock: { pid: 999_999_001, held: new Set() } });
    await dying.addMany([{ id: 1, n: 1 }, { id: 2 }]);
    // Real fsyncs: the run starts once its take is on disk
    await vi.waitFor(() => expect(runs.map(run => run.item.id)).toEqual([1]));
    fs.kill();

    const second = controlledWorker();
    const recovered = await PersistentQueue._open<Job>({ directory, worker: second.worker }, { lock: { isAlive: () => false } });
    await vi.waitFor(() => expect(second.runs.map(run => run.item)).toEqual([{ id: 1, n: 1 }]));
    second.runs[0].resolve();
    await vi.waitFor(() => expect(second.runs).toHaveLength(2));
    second.runs[1].resolve();
    await recovered.onIdle();
    await recovered.close();

    // The dead process's queue fails on its own, and lets go of its handles. Its close rejects if
    // the failure comes during the close, rather than before it.
    runs[0].resolve();
    await dying.close().catch(() => undefined);
  });
});
