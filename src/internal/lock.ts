// The lock: one open of a queue directory at a time, in any process or thread. Each open writes a
// lock file of its own, `lock.<token>` for a random token, holding its pid, the token and when its
// process started, as `<pid> <token> <start>\n`. It then reads every other lock in the directory
// (and `lock`, as 0.1.0 named its own):
// - None is live: the directory is its. It adds the mark, a `held\n` line, to its lock, and
//   removes the stale ones.
// - A live one has the directory (it has the mark, or it is 0.1.0's): the open fails.
// - Otherwise the live ones are opens still checking, as it is. If its token is the smallest, it
//   keeps its lock; if not, it removes it. Either way it waits a random time, and checks again.
//   Without a lock, it first reads the others, and writes a new lock only if none is live, so the
//   open checking again doesn't find those that backed off from it.
//
// Two opens can't both have the directory. Say A listed the directory last before having it, and
// did so before B did. B's lock wasn't there then, so B wrote it later, then listed the directory,
// and found A's lock live: A never removes it while it has the directory. A lock is removed only by
// its open, or once stale, and its name is never used again, so removing a stale one can't remove
// another open's. (One `lock` file can't do this: an open taking over a stale one removes it by
// name, and by then the name may be another open's new lock.) Neither the mark nor the tokens'
// order is needed for this: they decide only which open waits, and how long.
//
// A live open's lock looks stale only while it is empty: its open stalled for five seconds between
// creating and writing it. Such a lock is read again at every check, so the reading an open removes
// it on was made at its last check, while its own lock was there; and that lock stays there until
// after the removal. So if the stalled open's listing found no live lock, the removal came first,
// and its look for its own lock after the listing finds it gone. (A lock found stale from what it
// says, a dead process or one from before a restart, is never live again, and isn't read again.)
import { randomBytes, randomInt } from 'node:crypto';
import path from 'node:path';
import { closeQuietly, errorCode, ignoreMissing, type FileHandle, type FileReader, type FileSystem } from './fileSystem.js';
import { LOCK, isLockName, lockName } from './layout.js';
import { readSmallFile } from './lineReader.js';
import { wait } from './promises.js';

/** Thrown when another process, or this one, already has the queue directory open */
export class LockedError extends Error {
  readonly code = 'ELOCKED';
  /** The process that has the directory open, or is opening it; none when the lock was lost */
  declare readonly pid?: number;

  /** Another process has the directory open, or is still opening it too */
  constructor(directory: string, pid: number, state?: 'open' | 'opening');
  /** Something kept removing this open's lock */
  constructor(directory: string, pid: undefined, state: 'lost');
  constructor(readonly directory: string, pid: number | undefined, state: 'open' | 'opening' | 'lost' = 'open') {
    super(state === 'open' ? `${directory} is already open in process ${pid}`
      : state === 'opening' ? `${directory} is being opened in process ${pid} too`
        : `${directory} couldn't be locked, as its lock file kept being removed`);
    this.name = 'LockedError';
    if (pid !== undefined)
      this.pid = pid;
  }
}

export interface Lock {
  /** Removes the lock file */
  release(): Promise<void>;
}

export interface LockOptions {
  /** This process's pid (process.pid by default) */
  pid?: number;
  /** Whether a pid belongs to a running process (isProcessAlive by default) */
  isAlive?: (pid: number) => boolean;
  /** Waits before reading unreadable lock content again, and before trying again after backing off; setTimeout by default */
  sleep?: (ms: number) => Promise<void>;
  /** The tokens of the locks this process holds: the process-wide set by default. Tests that simulate several processes give each its own. */
  held?: Set<string>;
  /** When this process started (processStart() by default) */
  start?: number;
  /** The tokens of the locks this realm released without removing: the realm-wide set by default. Tests that simulate several processes give each its own. */
  abandoned?: Set<string>;
}

/**
 * Tries before giving up while other opens contend. An open backs off for a random time below
 * BACKOFF ms the first time, and below twice as long each time after.
 */
const ATTEMPTS = 6;
const BACKOFF = 10;
/** Unreadable content is read again this often, for about 5 seconds, before the lock counts as stale */
const UNREADABLE_DELAY = 50;
const UNREADABLE_RETRIES = 100;

/**
 * The start is missing in a lock 0.1.0 wrote, and below zero if a time namespace offsets the clock.
 * The mark follows once the lock's open has the directory.
 */
const CONTENT = /^([1-9]\d*) ([0-9a-f]{32})(?: (-?(?:0|[1-9]\d*)))?\n(held\n)?$/;
const MARK = 'held\n';
/** Starts this close, in microseconds, are the same process's: threads measure it a microsecond or two apart */
const SAME_START = 1000;
/** processStart() reads the clock again until the uptime moved by at most this much, in microseconds, around it */
const START_WINDOW = 20;
const START_ATTEMPTS = 1000;
/** Real content is about 45 bytes; a longer lock is unreadable, and only this much of it is read */
const MAX_CONTENT = 1024;

/**
 * The tokens of the locks this process holds. A lock file is matched by its content, not its
 * path, so another spelling of the same directory (a symlink, an 8.3 name, a \\?\ prefix) is
 * still recognised as ours. Kept on globalThis, so the ES module and CommonJS bundles, if both
 * are loaded, share it.
 */
const HELD_KEY = Symbol.for('@mdaemon/persistent-queue/held-locks');
const processHeld: Set<string> = ((globalThis as typeof globalThis & { [HELD_KEY]?: Set<string> })[HELD_KEY] ??= new Set());
/** The tokens of locks this realm released without removing the file, which may still hold them */
const ABANDONED_KEY = Symbol.for('@mdaemon/persistent-queue/abandoned-locks');
const processAbandoned: Set<string> = ((globalThis as typeof globalThis & { [ABANDONED_KEY]?: Set<string> })[ABANDONED_KEY] ??= new Set());

/**
 * When this process started, in microseconds on the monotonic clock: the same in every thread and
 * realm of the process, which share its pid but not their globals (so not the held tokens), and
 * unchanged by changes to the system clock. Another process with the same pid, as after a
 * container restart, started at another time.
 */
export function processStart(): number {
  // The clock is read between two readings of the uptime, so a thread paused between the reads
  // (as under load) can't skew it: the reading taken in the shortest window is used
  let best: { start: number; window: number } | undefined;
  for (let attempt = 0; attempt < START_ATTEMPTS && !(best && best.window <= START_WINDOW); attempt++) {
    const before = process.uptime() * 1e6;
    const now = Number(process.hrtime.bigint() / 1000n);
    const after = process.uptime() * 1e6;
    if (!best || after - before < best.window)
      best = { start: Math.round(now - (before + after) / 2), window: after - before };
  }
  return best!.start;
}

/**
 * Whether a process is running. process.kill(pid, 0) checks without signalling: ESRCH means no
 * such process, and EPERM means one owned by another user. Node refuses a pid that isn't a 32-bit
 * integer itself (an ERR_ code), and no process can have one. Any other error counts as alive, so
 * an unexpected answer refuses the directory rather than sharing it.
 */
export function isProcessAlive(pid: number): boolean {
  try {
    process.kill(pid, 0);
    return true;
  } catch (error) {
    const code = errorCode(error);
    return code !== 'ESRCH' && !code?.startsWith('ERR_');
  }
}

/** This open, as isHeld compares a lock with it, and what it keeps of the realm's locks */
interface Own {
  pid: number;
  start: number;
  held: Set<string>;
  abandoned: Set<string>;
  isAlive: (pid: number) => boolean;
  sleep: (ms: number) => Promise<void>;
}

/** A live lock another open wrote */
interface Live {
  name: string;
  pid: number;
  token: string;
  /** Its open has the directory, rather than still checking */
  holds: boolean;
}

/** This open's lock file, while it has one */
interface Claim {
  token: string;
  file: string;
  /** Open until the lock is synced, or removed */
  handle?: FileHandle;
}

/**
 * Locks a queue directory for this open. Throws LockedError if another open, in this process (any
 * thread of it) or another live one, has it. A lock left by a dead process, or holding this
 * process's pid but another start (a restarted container often reuses its pid), is stale.
 */
export async function acquireLock(fs: Pick<FileSystem, 'open' | 'openRead' | 'readdir' | 'unlink'>, directory: string, options: LockOptions = {}): Promise<Lock> {
  const { pid = process.pid, isAlive = isProcessAlive, sleep = wait, held = processHeld, start = processStart(), abandoned = processAbandoned } = options;
  const own: Own = { pid, start, held, abandoned, isAlive, sleep };
  /** The open still checking that this one last backed off from, unless its lock was lost since */
  let owner: number | undefined;
  let claim: Claim | undefined;
  /** The stale locks seen so far, with their tokens if readable */
  const stale = new Map<string, string | undefined>();
  try {
    for (let attempt = 0, lost = 0; attempt < ATTEMPTS; attempt++) {
      if (attempt > 0)
        await sleep(randomInt(BACKOFF * 2 ** (attempt - 1)));
      if (!claim && attempt > 0) {
        // Back from backing off, it looks first, and writes a lock again only if no live one is
        // there: an open checking again then finds none of those that backed off from it
        const live = await others(fs, directory, undefined, own, sleep, stale);
        owner = failIfHeld(directory, live) ?? owner;
        if (live.length > 0)
          continue;
      }
      claim ??= await create(fs, directory, own);
      const live = await others(fs, directory, claim.file, own, sleep, stale);
      if (live.length === 0) {
        // Synced only now: an open that backs off spends no fsync, so opens at once overlap less
        await claim.handle!.write(Buffer.from(MARK));
        await claim.handle!.datasync();
        await claim.handle!.close();
        claim.handle = undefined;
        // Our lock may have been removed as stale: its content looked unreadable for five seconds
        // because this open stalled after creating it. Without it, the next open would have the
        // directory too, so this one writes a lock again, under a new name, and checks again. Read
        // back, not looked for in a listing: Node 20 on Windows lists a file being deleted until
        // every handle to it is closed, and refuses to open it meanwhile (EPERM, read again). The
        // try isn't counted, so on the last one too it looks again, and an error names the open that
        // removed it, now likely to have the directory. Only so many go uncounted: only something
        // that deletes lock files could keep removing it.
        const ours = await readContent(fs, claim.file, sleep, 0);
        if (ours === 'gone' || ours?.token !== claim.token) {
          held.delete(claim.token);
          claim = undefined;
          owner = undefined;
          if (lost++ < ATTEMPTS)
            attempt--;
          continue;
        }
        // Only tidying up: each open finds a stale lock stale again, so one it can't remove is left
        for (const [name, token] of stale) {
          const removed = await fs.unlink(path.join(directory, name)).then(() => true, (error: unknown) => errorCode(error) === 'ENOENT');
          if (removed && token !== undefined)
            abandoned.delete(token);
        }
        const mine = claim;
        claim = undefined;
        return lock(fs, mine, own);
      }
      owner = failIfHeld(directory, live)!;
      // Opens still checking, as this one is. The one with the smallest token keeps its lock and
      // checks again; the others remove theirs, and come back under new names. One it can't remove
      // is stale to this realm from now on, and removed later if it can be; the open goes on.
      const mine = claim.token;
      if (live.some(({ token }) => token < mine)) {
        await claim.handle!.close();
        const dropped = claim;
        claim = undefined;
        await remove(fs, dropped, own).catch(() => undefined);
      }
    }
    throw owner === undefined ? new LockedError(directory, undefined, 'lost') : new LockedError(directory, owner, 'opening');
  } catch (error) {
    if (claim)
      await discard(fs, claim, own);
    throw error;
  }
}

/**
 * Throws LockedError if one of the live locks has the directory
 * @returns The pid of the first, if any: opens still checking
 */
function failIfHeld(directory: string, live: Live[]): number | undefined {
  const holder = live.find(({ holds }) => holds);
  if (holder)
    throw new LockedError(directory, holder.pid);
  return live[0]?.pid;
}

/**
 * Reads the other locks in the directory, returning the live ones, and adding the stale ones to
 * `stale`. A lock removed as it is read is neither. A `lock.<token>` found stale from its content
 * stays stale, as its name is never used again, so it isn't read again. One found stale because it
 * stayed unreadable is read again at every check, though no longer waited on: its open may only
 * have stalled, and written it since. So is `lock`, as 0.1.0 reused its name. The locks are read at
 * once, so unreadable ones, each read again for about five seconds, take that in all.
 * @param file - This open's lock, if it has one, which is left out
 */
async function others(fs: Pick<FileSystem, 'openRead' | 'readdir'>, directory: string, file: string | undefined, own: Own, sleep: (ms: number) => Promise<void>, stale: Map<string, string | undefined>): Promise<Live[]> {
  const names: string[] = [];
  for (const name of await fs.readdir(directory)) {
    // Stale from its content: its token is known
    if (path.join(directory, name) === file || !(name === LOCK || (isLockName(name) && stale.get(name) === undefined)))
      continue;
    // One this realm couldn't remove is stale, whatever its content, if any
    const token = name.slice(LOCK.length + 1);
    if (own.abandoned.has(token))
      stale.set(name, token);
    else
      names.push(name);
  }
  // Every read settles before an error is thrown, so none goes on after the open has failed. A lock
  // read again is waited on only until it is first found stale.
  const results = await Promise.allSettled(names.map(name => readContent(fs, path.join(directory, name), sleep, stale.has(name) ? 0 : UNREADABLE_RETRIES)));
  const live: Live[] = [];
  for (const [index, result] of results.entries()) {
    if (result.status === 'rejected')
      throw result.reason;
    const name = names[index];
    const content = result.value;
    stale.delete(name);
    if (content === 'gone')
      continue;
    // Content that stayed unreadable is stale: its owner died between creating it and writing to it
    if (content && isHeld(content, own))
      live.push({ name, pid: content.pid, token: content.token, holds: content.held || name === LOCK });
    else
      stale.set(name, content?.token);
  }
  return live;
}

/**
 * Whether readable lock content belongs to a live owner: a token this thread holds, whatever the
 * pid; our pid and start, so another thread of this process; or another live process's pid. Our
 * pid with another start, or none (0.1.0 wrote none), is from before a restart. (A lock this realm
 * couldn't remove is known stale by its name, before it is read.)
 */
function isHeld(content: Content, own: Own): boolean {
  if (own.held.has(content.token))
    return true;
  if (content.pid === own.pid)
    return content.start !== undefined && Math.abs(content.start - own.start) <= SAME_START;
  return own.isAlive(content.pid);
}

/**
 * Creates a lock file for this open, under a new token, with 'wx', and writes its content, leaving
 * it open, to be synced once the directory is ours. Removes it again if the write fails.
 */
async function create(fs: Pick<FileSystem, 'open' | 'unlink'>, directory: string, own: Own): Promise<Claim> {
  const { pid, start, held } = own;
  const token = randomBytes(16).toString('hex');
  const file = path.join(directory, lockName(token));
  // Held before the file is written, so a reader that sees our content knows it is ours
  held.add(token);
  try {
    const handle = await fs.open(file, 'wx');
    try {
      await handle.write(Buffer.from(`${pid} ${token} ${start}\n`));
      return { token, file, handle };
    } catch (error) {
      await discard(fs, { token, file, handle }, own);
      throw error;
    }
  } catch (error) {
    held.delete(token);
    throw error;
  }
}

interface Content {
  pid: number;
  token: string;
  /** When the owner process started; undefined in a lock 0.1.0 wrote */
  start?: number;
  /** Has the mark: its open has the directory */
  held: boolean;
}

/** The largest pid any platform has: Windows' are 32-bit */
const MAX_PID = 2 ** 32 - 1;

/** A lock file's content, or undefined if it isn't complete, well-formed content */
function parseContent(bytes: Uint8Array | undefined): Content | undefined {
  const match = bytes && CONTENT.exec(Buffer.from(bytes).toString('utf8'));
  const pid = match ? Number(match[1]) : NaN;
  const start = match?.[3] === undefined ? undefined : Number(match[3]);
  if (!match || !(pid <= MAX_PID) || (start !== undefined && !Number.isSafeInteger(start)))
    return undefined;
  return { pid, token: match[2], start, held: match[4] !== undefined };
}

/**
 * Whether Windows refused a file for a moment: one being deleted while another process has it
 * open, or one a program such as a virus scanner has open without sharing it
 */
function isBusy(error: unknown): boolean {
  const code = errorCode(error);
  return code === 'EPERM' || code === 'EBUSY';
}

/**
 * The lock's content; undefined if it stays unreadable, because its owner died between creating
 * the file and writing to it, or the write never reached the disk; 'gone' if it was removed.
 * EPERM and EBUSY are read again too: Windows can't open a file being deleted while another
 * process has it open, and lists it until that process closes it, nor one that a program such as a
 * virus scanner has open without sharing it.
 * @param unreadableRetries - How often unreadable content is read again, 50 ms apart; EPERM and
 * EBUSY are read again for about five seconds whatever it is
 */
async function readContent(fs: FileReader, file: string, sleep: (ms: number) => Promise<void>, unreadableRetries: number): Promise<Content | undefined | 'gone'> {
  // Counted apart: a lock not waited on for its content is still read again while Windows refuses it
  for (let unreadable = 0, busy = 0; ;) {
    let bytes: Uint8Array | undefined;
    try {
      bytes = await readSmallFile(fs, file, MAX_CONTENT);
    } catch (error) {
      if (errorCode(error) === 'ENOENT')
        return 'gone';
      if (!isBusy(error) || busy++ >= UNREADABLE_RETRIES)
        throw error;
      await sleep(UNREADABLE_DELAY);
      continue;
    }
    const content = parseContent(bytes);
    if (content || unreadable++ >= unreadableRetries)
      return content;
    // Its owner may be between creating the file and writing to it, or a slow write
    await sleep(UNREADABLE_DELAY);
  }
}

/**
 * Removes this open's lock, if another open hasn't removed it as stale. EPERM and EBUSY are tried
 * again for about five seconds, as Windows refuses to delete a file another program, such as a virus
 * scanner, has open without sharing it. One it can't remove is stale to this realm from now on,
 * though it has this process's pid and start; otherwise every open here would take it for one still
 * checking, or having the directory, until the process exits.
 */
async function remove(fs: Pick<FileSystem, 'unlink'>, claim: Claim, own: Own): Promise<void> {
  try {
    for (let retry = 0; ; retry++) {
      try {
        await fs.unlink(claim.file).catch(ignoreMissing);
        return;
      } catch (error) {
        if (!isBusy(error) || retry >= UNREADABLE_RETRIES)
          throw error;
      }
      await own.sleep(UNREADABLE_DELAY);
    }
  } catch (error) {
    own.abandoned.add(claim.token);
    throw error;
  } finally {
    own.held.delete(claim.token);
  }
}

/** Closes and removes a lock after a failure, which is the error to report: theirs are ignored */
async function discard(fs: Pick<FileSystem, 'unlink'>, claim: Claim, own: Own): Promise<void> {
  if (claim.handle)
    await closeQuietly(claim.handle);
  await remove(fs, claim, own).catch(() => undefined);
}

function lock(fs: Pick<FileSystem, 'unlink'>, claim: Claim, own: Own): Lock {
  let releasing: Promise<void> | undefined;
  return {
    release: () => (releasing ??= remove(fs, claim, own)),
  };
}
