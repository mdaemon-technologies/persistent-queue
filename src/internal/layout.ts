// The files in a queue directory, and making the directory itself durably.
import path from 'node:path';
// The public type, imported for its shape only: the published types mustn't load this module's
import type { DirectoryTrust } from '../persistentQueue.js';
import { errorCode, type FileSystem, type LinkStat } from './fileSystem.js';

/** The newest checkpoint: in format 2, a header record line, then one record line per entry */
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

/** Where the journal of changes made after checkpoint `generation` is, in the queue's directory */
export const journalPath = (dir: string, generation: number): string => path.join(dir, journalName(generation));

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
export async function listJournals(fs: Pick<FileSystem, 'readdir'>, dir: string): Promise<number[]> {
  return journalGenerations(await fs.readdir(dir));
}

/**
 * Names a new queue's directory may hold, besides locks: a crash in the first open can leave the
 * first two, file browsers the next three, mkfs puts lost+found at a volume's root, and the last
 * three keep an empty directory in a git repository. The queue never writes or deletes any of them.
 */
const NEW_QUEUE_NAMES = new Set([LOCK, CHECKPOINT_TEMP, '.DS_Store', 'Thumbs.db', 'desktop.ini', 'lost+found', '.gitkeep', '.keep', '.gitignore']);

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

/** How every EINSECURE message ends: the way out for a setup that needs it */
const TRUST_HINT = 'or the trust option for a container or volume that needs it';

/** The write permission, the group's and every user's, that `trust` doesn't accept in a directory of group `gid` */
function untrustedWrite(gid: number, { groups = [], everyone = false }: DirectoryTrust): number {
  return everyone ? 0 : groups.includes(gid) ? 0o002 : 0o022;
}

/**
 * Refuses, with code EINSECURE, a path another user could change between its check and its use, to
 * point the queue at another of this user's directories. Each entry along it is refused:
 * - in a directory another user owns, who can rename any entry in it and put a link in its place;
 * - in a directory every user can write without the sticky bit, where any user can replace any entry;
 * - in a sticky one every user can write (/tmp), if another user owns it, so could replace it;
 * - a link another user owns, in a directory other users can write.
 * Root's entries and directories are fine (macOS's /tmp is root's link to /private/tmp), and so are
 * directories the user's own group can write (umask 002 makes home directories 0775). Linux follows
 * no other user's link in a sticky directory, but macOS does. Windows is skipped, as by
 * checkDirectory. The path is walked as written, so the path a link leads to is checked apart.
 * `trust` makes the user's exceptions: its owners count as root, write permission its groups have
 * counts as none, and with `everyone`, so does every user's.
 * @param mustExist - False before the directory is made: the walk stops at the first missing entry,
 * as what follows can't be anyone's yet. True after: a missing entry was removed meanwhile.
 */
export async function checkLinks(fs: Pick<FileSystem, 'uid' | 'lstat' | 'stat'>, dir: string, { mustExist = false, trust = {} }: { mustExist?: boolean; trust?: DirectoryTrust } = {}): Promise<void> {
  const me = fs.uid;
  if (me === undefined)
    return;
  const { owners = [] } = trust;
  const mine = (uid: number) => uid === me || uid === 0 || owners.includes(uid);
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
    // Write permission the user trusts counts as none
    const writable = parent.mode & untrustedWrite(parent.gid, trust);
    const everyone = (writable & 0o002) !== 0;
    const group = (writable & 0o020) !== 0;
    const refuse = (why: string) => directoryError('EINSECURE', entry, `PersistentQueue: ${entry} ${why}, so it could be replaced, or pointed elsewhere; use a directory of your own, ${TRUST_HINT}`);
    if (!mine(parent.uid))
      throw refuse(`is in a directory user ${parent.uid} owns`);
    if (everyone && (parent.mode & S_ISVTX) === 0)
      throw refuse('is in a directory every user can write, with no sticky bit');
    if (mine(stat.uid))
      continue;
    if (everyone)
      throw refuse(`is user ${stat.uid}'s, in a directory every user can write`);
    if (stat.isSymbolicLink && group)
      throw refuse(`is a link user ${stat.uid} owns, in a directory other users can write`);
  }
}

/**
 * Refuses, with code EINSECURE, a directory another user (not root, nor one of the trusted
 * owners) owns, or one others can write, unless trusted to: they could plant links and special
 * files in it, or replace the queue's files. Windows is skipped:
 * its files have ACLs, which a new directory inherits, rather than an owner and mode bits.
 */
export async function checkDirectory(fs: Pick<FileSystem, 'uid' | 'stat'>, dir: string, trust: DirectoryTrust = {}): Promise<void> {
  if (fs.uid === undefined)
    return;
  const { owners = [] } = trust;
  const { uid, gid, mode } = await fs.stat(dir);
  const untrusted = untrustedWrite(gid, trust);
  // Root's too, as on the path, when this user writes it through permission trusted for others, as
  // in a Kubernetes volume; otherwise this user can't write it at all
  const rootsTrusted = uid === 0 && (mode & 0o022 & ~untrusted) !== 0;
  if (uid !== fs.uid && !rootsTrusted && !owners.includes(uid)) {
    throw directoryError('EINSECURE', dir,
      `PersistentQueue: ${dir} is owned by user ${uid}, not by this process's user ${fs.uid}, who must own the queue directory, unless the trust option allows it`);
  }
  if ((mode & untrusted) !== 0) {
    throw directoryError('EINSECURE', dir,
      `PersistentQueue: other users can write to ${dir} (its mode is ${(mode & 0o7777).toString(8)}); run chmod go-w ${dir}, use a directory only its owner can write, ${TRUST_HINT}`);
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
export async function ensureDirectory(fs: Pick<FileSystem, 'mkdir' | 'syncDir'>, dir: string): Promise<void> {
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

async function syncParent(fs: Pick<FileSystem, 'syncDir'>, dir: string): Promise<void> {
  try {
    await fs.syncDir(path.dirname(dir));
  } catch (error) {
    const code = errorCode(error);
    if (code !== 'EACCES' && code !== 'EPERM')
      throw error;
  }
}
