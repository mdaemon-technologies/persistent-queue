// Shared test helpers; not part of the package, and not counted for coverage.
import { resolve } from 'node:path';
import type { FileSystem } from './internal/fileSystem';
import { LOCK, isLockName } from './internal/layout';
import { PersistentQueue, type Internals, type PersistentQueueOptions } from './persistentQueue';
import type { MemoryFileSystem } from './testing/memoryFileSystem';

export type Job = { id: number | string; n?: number; p?: number };

export const QUEUE_DIR = resolve('/data/queue');

/** One worker run, which the test settles */
export interface Run {
  item: Job;
  resolve(): void;
  reject(error: Error): void;
}

/** A worker whose runs wait for the test to settle them */
export function controlledWorker() {
  const runs: Run[] = [];
  const worker = (item: Job) => new Promise<void>((resolve, reject) => { runs.push({ item, resolve, reject }); });
  return { runs, worker };
}

let nextPid = 1000;

/**
 * Opens a queue as a new process would: each call has its own pid, and every other pid counts as
 * dead, so a queue left open by an earlier "process" (one whose disk crashed) is taken over.
 */
export function openQueue(fs: FileSystem | MemoryFileSystem, options: Partial<PersistentQueueOptions<Job>> = {}, internals: Internals = {}) {
  return PersistentQueue._open<Job>(
    { directory: QUEUE_DIR, worker: () => undefined, ...options },
    // A process of its own: its pid, and its own held and abandoned locks, as a separate process would have
    { fs, ...internals, lock: { pid: nextPid++, isAlive: () => false, held: new Set(), abandoned: new Set(), ...internals.lock } },
  );
}

/** A directory's names, sorted, each open's lock (`lock.<token>`) named `lock.<token>` */
export async function listing(fs: FileSystem | MemoryFileSystem, dir = QUEUE_DIR): Promise<string[]> {
  return (await fs.readdir(dir)).map(name => (isLockName(name) ? 'lock.<token>' : name)).sort();
}

/** The locks in a directory: 0.1.0's, and each open's */
export async function lockFiles(fs: FileSystem | MemoryFileSystem, dir = QUEUE_DIR): Promise<string[]> {
  return (await fs.readdir(dir)).filter(name => name === LOCK || isLockName(name));
}

/** Lets promise callbacks and pending file operations run */
export const settle = () => new Promise(resolve => setImmediate(resolve));
