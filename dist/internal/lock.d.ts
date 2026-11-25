import { type FileSystem } from './fileSystem.js';
/** Thrown when another process, or this one, already has the queue directory open */
export declare class LockedError extends Error {
    readonly directory: string;
    readonly code = "ELOCKED";
    /** The process that has the directory open, or is opening it; none when the lock was lost */
    readonly pid?: number;
    /** Another process has the directory open, or is still opening it too */
    constructor(directory: string, pid: number, state?: 'open' | 'opening');
    /** Something kept removing this open's lock */
    constructor(directory: string, pid: undefined, state: 'lost');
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
 * When this process started, in microseconds on the monotonic clock: the same in every thread and
 * realm of the process, which share its pid but not their globals (so not the held tokens), and
 * unchanged by changes to the system clock. Another process with the same pid, as after a
 * container restart, started at another time.
 */
export declare function processStart(): number;
/**
 * Whether a process is running. process.kill(pid, 0) checks without signalling: ESRCH means no
 * such process, and EPERM means one owned by another user. Node refuses a pid that isn't a 32-bit
 * integer itself (an ERR_ code), and no process can have one. Any other error counts as alive, so
 * an unexpected answer refuses the directory rather than sharing it.
 */
export declare function isProcessAlive(pid: number): boolean;
/**
 * Locks a queue directory for this open. Throws LockedError if another open, in this process (any
 * thread of it) or another live one, has it. A lock left by a dead process, or holding this
 * process's pid but another start (a restarted container often reuses its pid), is stale.
 */
export declare function acquireLock(fs: Pick<FileSystem, 'open' | 'openRead' | 'readdir' | 'unlink'>, directory: string, options?: LockOptions): Promise<Lock>;
