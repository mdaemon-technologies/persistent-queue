// The files in a queue directory, and making the directory itself durably.
import path from 'node:path';
import type { FileSystem } from './fileSystem.js';

/** The newest checkpoint: one record line holding { format, generation, snapshot } */
export const CHECKPOINT = 'checkpoint';
/** Where a checkpoint is written before it is renamed over CHECKPOINT; a leftover one is ignored */
export const CHECKPOINT_TEMP = 'checkpoint.tmp';
/** Holds the pid of the process that has the directory open */
export const LOCK = 'lock';

/** The journal of changes made after checkpoint `generation` */
export const journalName = (generation: number): string => `journal.${generation}.log`;

const JOURNAL = /^journal\.(0|[1-9]\d*)\.log$/;

/** The generations of the journals in a directory, oldest first. Other files are ignored. */
export async function listJournals(fs: FileSystem, dir: string): Promise<number[]> {
  return (await fs.readdir(dir))
    .map(name => JOURNAL.exec(name)?.[1])
    .filter((digits): digits is string => digits !== undefined)
    .map(Number)
    .filter(Number.isSafeInteger)
    .sort((a, b) => a - b);
}

/**
 * Creates a directory and any missing parents. A new directory's entry is in its parent, so the
 * parent of each one created is synced; otherwise a crash could lose the directory, and every
 * file in it, after their own data was synced. The parent of an existing directory is synced
 * too: the process that made it may have died before syncing. On Windows, where syncDir does
 * nothing, the next datasync of any file makes the directory durable.
 */
export async function ensureDirectory(fs: FileSystem, dir: string): Promise<void> {
  const first = await fs.mkdir(dir);
  const resolved = path.resolve(dir);
  if (first === undefined) {
    await fs.syncDir(path.dirname(resolved));
    return;
  }
  const stop = path.dirname(path.resolve(first));
  for (let d = resolved; d !== stop && path.dirname(d) !== d; d = path.dirname(d)) {
    await fs.syncDir(path.dirname(d));
  }
}
