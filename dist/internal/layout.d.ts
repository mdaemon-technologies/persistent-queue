import { type FileSystem } from './fileSystem.js';
/** The newest checkpoint: one record line holding { format, generation, snapshot } */
export declare const CHECKPOINT = "checkpoint";
/** Where a checkpoint is written before it is renamed over CHECKPOINT; a leftover one is ignored */
export declare const CHECKPOINT_TEMP = "checkpoint.tmp";
/** The lock 0.1.0 wrote, holding the pid of the process that had the directory open */
export declare const LOCK = "lock";
/** The lock of one open, named by its random token: each open has its own (see lock.ts) */
export declare const lockName: (token: string) => string;
/** Whether a name is an open's lock, as lockName names it */
export declare const isLockName: (name: string) => boolean;
/** The journal of changes made after checkpoint `generation` */
export declare const journalName: (generation: number) => string;
/** The generations of the journals among a directory's names, oldest first. Other names are ignored. */
export declare function journalGenerations(names: string[]): number[];
/**
 * The highest generation on disk: the checkpoint's, or the newest journal's (-1 for neither).
 * Not Math.max(...generations), which overflows the stack for a long list.
 * @param generations - Sorted, oldest first, as journalGenerations returns them
 */
export declare function newestGeneration(checkpoint: number | undefined, generations: number[]): number;
/** The generations of the journals in a directory, oldest first. Other files are ignored. */
export declare function listJournals(fs: FileSystem, dir: string): Promise<number[]>;
/**
 * Refuses, with code ENOTQUEUE, a directory that holds no queue (no checkpoint and no journals)
 * but other files: the queue would take the ones named like its own for its own.
 */
export declare function checkNotForeign(dir: string, names: string[], hasCheckpoint: boolean): void;
/** An error with a `code`, and the `path` it is about, as node:fs's errors have */
export declare function directoryError(code: string, dir: string, message: string): Error;
/**
 * Refuses, with code EINSECURE, a path through a link another user owns, in a directory other users
 * can write: they could point it at another of this user's directories. Linux follows no such link
 * in a sticky directory (/tmp), but macOS does. Links this user or root owns are fine: macOS's /tmp
 * is root's link to /private/tmp. Windows is skipped, as by checkDirectory. Only the part of the
 * path that exists is checked: what follows can't be a link yet.
 */
export declare function checkLinks(fs: FileSystem, dir: string): Promise<void>;
/**
 * Refuses, with code EINSECURE, a directory another user owns, or one others can write: they
 * could plant links and special files in it, or replace the queue's files. Windows is skipped:
 * its files have ACLs, which a new directory inherits, rather than an owner and mode bits.
 */
export declare function checkDirectory(fs: FileSystem, dir: string): Promise<void>;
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
export declare function ensureDirectory(fs: FileSystem, dir: string): Promise<void>;
