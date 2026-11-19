// The lock file: one process per queue directory. It holds the owner's pid and a random token
// for this acquisition, as `<pid> <token>\n`. A lock whose owner has died is taken over.
//
// Known limit: without OS file locks, two processes taking over the same stale lock at the same
// moment can both succeed. Don't start two processes on one directory.
import { randomBytes } from 'node:crypto';
import path from 'node:path';
import { closeQuietly, errorCode, type FileSystem } from './fileSystem.js';
import { LOCK } from './layout.js';

/** Thrown when another process, or this one, already has the queue directory open */
export class LockedError extends Error {
  readonly code = 'ELOCKED';

  constructor(readonly directory: string, readonly pid: number) {
    super(`${directory} is already open in process ${pid}`);
    this.name = 'LockedError';
  }
}

export interface Lock {
  /** Removes the lock file, if it is still ours */
  release(): Promise<void>;
}

export interface LockOptions {
  /** This process's pid (process.pid by default) */
  pid?: number;
  /** Whether a pid belongs to a running process (isProcessAlive by default) */
  isAlive?: (pid: number) => boolean;
  /** Waits before reading unreadable lock content again; setTimeout by default */
  sleep?: (ms: number) => Promise<void>;
  /** The tokens of the locks this process holds: the process-wide set by default. Tests that simulate several processes give each its own. */
  held?: Set<string>;
}

/** Attempts to create the lock, taking over a stale one in between */
const CREATE_ATTEMPTS = 3;
/** Unreadable content is read again this often, for about 5 seconds, before the lock counts as stale */
const UNREADABLE_DELAY = 50;
const UNREADABLE_RETRIES = 100;

const CONTENT = /^([1-9]\d*) ([0-9a-f]{32})\n$/;

/**
 * The tokens of the locks this process holds. A lock file is matched by its content, not its
 * path, so another spelling of the same directory (a symlink, an 8.3 name, a \\?\ prefix) is
 * still recognised as ours. Kept on globalThis, so the ES module and CommonJS bundles, if both
 * are loaded, share it.
 */
const HELD_KEY = Symbol.for('@mdaemon/persistent-queue/held-locks');
const processHeld: Set<string> = ((globalThis as typeof globalThis & { [HELD_KEY]?: Set<string> })[HELD_KEY] ??= new Set());

const wait = (ms: number) => new Promise<void>(resolve => setTimeout(resolve, ms));

/**
 * Whether a process is running. process.kill(pid, 0) checks without signalling: ESRCH means no
 * such process, and EPERM means one owned by another user. Any other error counts as alive, so an
 * unexpected answer refuses the directory rather than sharing it.
 */
export function isProcessAlive(pid: number): boolean {
  try {
    process.kill(pid, 0);
    return true;
  } catch (error) {
    return errorCode(error) !== 'ESRCH';
  }
}

/**
 * Locks a queue directory for this process. Throws LockedError if this process or another live
 * one holds it. A lock left by a dead process, or holding this process's pid but a token it
 * doesn't hold (a restarted container often reuses its pid), is taken over.
 */
export async function acquireLock(fs: FileSystem, directory: string, options: LockOptions = {}): Promise<Lock> {
  const { pid = process.pid, isAlive = isProcessAlive, sleep = wait, held = processHeld } = options;
  const token = randomBytes(16).toString('hex');
  const file = path.join(directory, LOCK);
  // Held before the file is written, so a reader that sees our content knows it is ours
  held.add(token);
  try {
    let owner: number | undefined;
    for (let attempt = 1; attempt <= CREATE_ATTEMPTS; attempt++) {
      try {
        await create(fs, file, `${pid} ${token}\n`);
        return lock(fs, file, pid, token, held);
      } catch (error) {
        if (errorCode(error) !== 'EEXIST')
          throw error;
      }
      const content = await readContent(fs, file, sleep);
      if (content === 'gone')
        continue;
      owner = content?.pid;
      // Ours (a token this process holds, whatever the pid), or another live process's; our own pid with any other token is from before a restart
      if (content && (held.has(content.token) || (content.pid !== pid && isAlive(content.pid)))) {
        throw new LockedError(directory, content.pid);
      }
      // Stale: its owner is dead, it is our pid from before a restart, or it stayed unreadable
      await fs.unlink(file).catch(ignoreMissing);
    }
    throw new LockedError(directory, owner ?? pid);
  } catch (error) {
    held.delete(token);
    throw error;
  }
}

function ignoreMissing(error: unknown): void {
  if (errorCode(error) !== 'ENOENT')
    throw error;
}

/** Creates the lock file with 'wx', so only one process can, and syncs its content; removes it again if that fails */
async function create(fs: FileSystem, file: string, content: string): Promise<void> {
  const handle = await fs.open(file, 'wx');
  try {
    await handle.write(Buffer.from(content));
    await handle.datasync();
    await handle.close();
  } catch (error) {
    await closeQuietly(handle);
    await fs.unlink(file).catch(() => undefined);
    throw error;
  }
}

interface Content {
  pid: number;
  token: string;
}

/** A lock file's pid and token, or undefined if it isn't complete, well-formed content */
function parseContent(bytes: Uint8Array): Content | undefined {
  const match = CONTENT.exec(Buffer.from(bytes).toString('utf8'));
  const pid = match ? Number(match[1]) : NaN;
  return match && Number.isSafeInteger(pid) ? { pid, token: match[2] } : undefined;
}

/**
 * The lock's content; undefined if it stays unreadable, because its owner died between creating
 * the file and writing to it, or the write never reached the disk; 'gone' if it was removed.
 */
async function readContent(fs: FileSystem, file: string, sleep: (ms: number) => Promise<void>): Promise<Content | undefined | 'gone'> {
  for (let retry = 0; ; retry++) {
    let bytes: Uint8Array;
    try {
      bytes = await fs.readFile(file);
    } catch (error) {
      if (errorCode(error) === 'ENOENT')
        return 'gone';
      throw error;
    }
    const content = parseContent(bytes);
    if (content || retry >= UNREADABLE_RETRIES)
      return content;
    // Its owner may be between creating the file and writing to it, or a slow write
    await sleep(UNREADABLE_DELAY);
  }
}

function lock(fs: FileSystem, file: string, pid: number, token: string, held: Set<string>): Lock {
  let releasing: Promise<void> | undefined;
  const release = async () => {
    try {
      const bytes = await fs.readFile(file).catch((error: unknown) => {
        ignoreMissing(error);
        return undefined;
      });
      const content = bytes && parseContent(bytes);
      if (content?.pid === pid && content.token === token)
        await fs.unlink(file).catch(ignoreMissing);
    } finally {
      held.delete(token);
    }
  };
  return {
    release: () => (releasing ??= release()),
  };
}
