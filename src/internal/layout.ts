// The files in a queue directory, and making the directory itself durably.
import path from 'node:path';
import { errorCode, type FileSystem, type LinkStat } from './fileSystem.js';

/** The newest checkpoint: one record line holding { format, generation, snapshot } */
export const CHECKPOINT = 'checkpoint';
/** Where a checkpoint is written before it is renamed over CHECKPOINT; a leftover one is ignored */
export const CHECKPOINT_TEMP = 'checkpoint.tmp';
/** The lock 0.1.0 wrote, holding the pid of the process that had the directory open */
export const LOCK = 'lock';

/** The lock of one open, named by its random token: each open has its own (see lock.ts) */
export const lockName = (token: string): string => `lock.${token}`;

const LOCK_NAME = /^lock\.[0-9a-f]{32}$/;

/** Whether a name is an open's lock, as lockName names it */
export const isLockName = (name: string): boolean => LOCK_NAME.test(name);

/** The journal of changes made after checkpoint `generation` */
export const journalName = (generation: number): string => `journal.${generation}.log`;

const JOURNAL = /^journal\.(0|[1-9]\d*)\.log$/;

/** The generations of the journals among a directory's names, oldest first. Other names are ignored. */
export function journalGenerations(names: string[]): number[] {
  return names
    .map(name => JOURNAL.exec(name)?.[1])
    .filter((digits): digits is string => digits !== undefined)
    .map(Number)
    .filter(Number.isSafeInteger)
    .sort((a, b) => a - b);
}

/**
 * The highest generation on disk: the checkpoint's, or the newest journal's (-1 for neither).
 * Not Math.max(...generations), which overflows the stack for a long list.
 * @param generations - Sorted, oldest first, as journalGenerations returns them
 */
export function newestGeneration(checkpoint: number | undefined, generations: number[]): number {
  return Math.max(checkpoint ?? -1, generations.at(-1) ?? -1);
}

/** The generations of the journals in a directory, oldest first. Other files are ignored. */
export async function listJournals(fs: FileSystem, dir: string): Promise<number[]> {
  return journalGenerations(await fs.readdir(dir));
}

/**
 * Names a new queue's directory may hold, besides locks: a crash in the first open can leave the
 * first two, file browsers the next three, and mkfs puts lost+found at a volume's root
 */
const NEW_QUEUE_NAMES = new Set([LOCK, CHECKPOINT_TEMP, '.DS_Store', 'Thumbs.db', 'desktop.ini', 'lost+found']);

/**
 * Refuses, with code ENOTQUEUE, a directory that holds no queue (no checkpoint and no journals)
 * but other files: the queue would take the ones named like its own for its own.
 */
export function checkNotForeign(dir: string, names: string[], hasCheckpoint: boolean): void {
  if (hasCheckpoint || journalGenerations(names).length > 0)
    return;
  const foreign = names.filter(name => !NEW_QUEUE_NAMES.has(name) && !isLockName(name));
  if (foreign.length > 0) {
    throw directoryError('ENOTQUEUE', dir,
      `PersistentQueue: ${dir} holds no queue, but other files (${foreign.slice(0, 3).join(', ')}${foreign.length > 3 ? ', ...' : ''}); open a queue in an empty or new directory`);
  }
}

/** An error with a `code`, and the `path` it is about, as node:fs's errors have */
export function directoryError(code: string, dir: string, message: string): Error {
  return Object.assign(new Error(message), { code, path: dir });
}

const S_ISVTX = 0o1000;

/**
 * Refuses, with code EINSECURE, a path another user could change between its check and its use, to
 * point the queue at another of this user's directories. Each entry along it is refused:
 * - in a directory every user can write without the sticky bit, where any user can replace any entry;
 * - in a sticky one every user can write (/tmp), if another user owns it, so could replace it;
 * - a link another user owns, in a directory other users can write or that another user owns.
 * Root's entries are fine (macOS's /tmp is root's link to /private/tmp), and so are directories
 * the user's own group can write (umask 002 makes home directories 0775). Linux follows no other
 * user's link in a sticky directory, but macOS does. Windows is skipped, as by checkDirectory.
 * @param mustExist - False before the directory is made: the walk stops at the first missing entry,
 * as what follows can't be anyone's yet. True after: a missing entry was removed meanwhile.
 */
export async function checkLinks(fs: FileSystem, dir: string, { mustExist = false } = {}): Promise<void> {
  const me = fs.uid;
  if (me === undefined)
    return;
  const mine = (uid: number) => uid === me || uid === 0;
  const entries: string[] = [];
  for (let entry = path.resolve(dir); path.dirname(entry) !== entry; entry = path.dirname(entry))
    entries.unshift(entry);
  for (const entry of entries) {
    let stat: LinkStat;
    try {
      stat = await fs.lstat(entry);
    } catch (error) {
      if (!mustExist && errorCode(error) === 'ENOENT')
        return;
      throw error;
    }
    const parent = await fs.stat(path.dirname(entry));
    const everyone = (parent.mode & 0o002) !== 0;
    const refuse = (why: string) => directoryError('EINSECURE', entry, `PersistentQueue: ${entry} ${why}, so it could be replaced, or pointed elsewhere; use a directory of your own`);
    if (everyone && (parent.mode & S_ISVTX) === 0)
      throw refuse('is in a directory every user can write, with no sticky bit');
    if (mine(stat.uid))
      continue;
    if (everyone)
      throw refuse(`is user ${stat.uid}'s, in a directory every user can write`);
    if (stat.isSymbolicLink && ((parent.mode & 0o020) !== 0 || !mine(parent.uid)))
      throw refuse(`is a link user ${stat.uid} owns, in a directory ${mine(parent.uid) ? 'other users can write' : `user ${parent.uid} owns`}`);
  }
}

/**
 * Refuses, with code EINSECURE, a directory another user owns, or one others can write: they
 * could plant links and special files in it, or replace the queue's files. Windows is skipped:
 * its files have ACLs, which a new directory inherits, rather than an owner and mode bits.
 */
export async function checkDirectory(fs: FileSystem, dir: string): Promise<void> {
  if (fs.uid === undefined)
    return;
  const { uid, mode } = await fs.stat(dir);
  if (uid !== fs.uid)
    throw directoryError('EINSECURE', dir, `PersistentQueue: ${dir} is owned by user ${uid}, not by this process's user ${fs.uid}, who must own the queue directory`);
  if ((mode & 0o022) !== 0) {
    throw directoryError('EINSECURE', dir,
      `PersistentQueue: other users can write to ${dir} (its mode is ${(mode & 0o7777).toString(8)}); run chmod go-w ${dir}, or use a directory only its owner can write`);
  }
}

/**
 * Creates a directory and any missing parents. A new directory's entry is in its parent, so the
 * parent of each one created is synced; otherwise a crash could lose the directory, and every
 * file in it, after their own data was synced. The parent of an existing directory is synced
 * too: the process that made it may have died before syncing. On Windows, where syncDir does
 * nothing, the next datasync of any file makes the directory durable.
 *
 * Syncing a directory opens it, which needs read permission. A parent this user can enter or write
 * but not read (mode 0711 or 0733, say) can't be synced, and is left as it is: the directory is
 * still usable, and a new one's entry reaches the disk as the file system writes it back.
 */
export async function ensureDirectory(fs: FileSystem, dir: string): Promise<void> {
  const first = await fs.mkdir(dir);
  const resolved = path.resolve(dir);
  if (first === undefined) {
    await syncParent(fs, resolved);
    return;
  }
  const stop = path.dirname(path.resolve(first));
  for (let d = resolved; d !== stop && path.dirname(d) !== d; d = path.dirname(d)) {
    await syncParent(fs, d);
  }
}

async function syncParent(fs: FileSystem, dir: string): Promise<void> {
  try {
    await fs.syncDir(path.dirname(dir));
  } catch (error) {
    const code = errorCode(error);
    if (code !== 'EACCES' && code !== 'EPERM')
      throw error;
  }
}
