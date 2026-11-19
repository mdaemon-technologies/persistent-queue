import { type FileSystem } from './fileSystem.js';
/** Thrown when another process, or this one, already has the queue directory open */
export declare class LockedError extends Error {
    readonly directory: string;
    readonly pid: number;
    readonly code = "ELOCKED";
    constructor(directory: string, pid: number);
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
/**
 * Whether a process is running. process.kill(pid, 0) checks without signalling: ESRCH means no
 * such process, and EPERM means one owned by another user. Any other error counts as alive, so an
 * unexpected answer refuses the directory rather than sharing it.
 */
export declare function isProcessAlive(pid: number): boolean;
/**
 * Locks a queue directory for this process. Throws LockedError if this process or another live
 * one holds it. A lock left by a dead process, or holding this process's pid but a token it
 * doesn't hold (a restarted container often reuses its pid), is taken over.
 */
export declare function acquireLock(fs: FileSystem, directory: string, options?: LockOptions): Promise<Lock>;
