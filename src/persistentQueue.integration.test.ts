// PersistentQueue on the real file system, in temp directories.
import { mkdtempSync, readdirSync, rmSync } from 'node:fs';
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
    truncate: async length => { check(); return inner.truncate(length); },
    size: async () => { check(); return inner.size(); },
    close: () => inner.close(),
  });
  return {
    platform: nodeFileSystem.platform,
    kill: () => { dead = true; },
    open: async (file, flags) => { check(); return handle(await nodeFileSystem.open(file, flags)); },
    readFile: async file => { check(); return nodeFileSystem.readFile(file); },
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
