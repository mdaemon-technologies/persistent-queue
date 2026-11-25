import type { DirectoryTrust } from '../persistentQueue.js';
import { type FileSystem } from './fileSystem.js';
/** The newest checkpoint: in format 2, a header record line, then one record line per entry */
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
/** Where the journal of changes made after checkpoint `generation` is, in the queue's directory */
export declare const journalPath: (dir: string, generation: number) => string;
/** The generations of the journals among a directory's names, oldest first. Other names are ignored. */
export declare function journalGenerations(names: string[]): number[];
/**
 * The highest generation on disk: the checkpoint's, or the newest journal's (-1 for neither).
 * Not Math.max(...generations), which overflows the stack for a long list.
 * @param generations - Sorted, oldest first, as journalGenerations returns them
 */
export declare function newestGeneration(checkpoint: number | undefined, generations: number[]): number;
/** The generations of the journals in a directory, oldest first. Other files are ignored. */
export declare function listJournals(fs: Pick<FileSystem, 'readdir'>, dir: string): Promise<number[]>;
/**
 * Refuses, with code ENOTQUEUE, a directory that holds no queue (no checkpoint and no journals)
 * but other files: the queue would take the ones named like its own for its own.
 */
export declare function checkNotForeign(dir: string, names: string[], hasCheckpoint: boolean): void;
/** An error with a `code`, and the `path` it is about, as node:fs's errors have */
export declare function directoryError(code: string, dir: string, message: string): Error;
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
export declare function checkLinks(fs: Pick<FileSystem, 'uid' | 'lstat' | 'stat'>, dir: string, { mustExist, trust }?: {
    mustExist?: boolean;
    trust?: DirectoryTrust;
}): Promise<void>;
/**
 * Refuses, with code EINSECURE, a directory another user (not root, nor one of the trusted
 * owners) owns, or one others can write, unless trusted to: they could plant links and special
 * files in it, or replace the queue's files. Windows is skipped:
 * its files have ACLs, which a new directory inherits, rather than an owner and mode bits.
 */
export declare function checkDirectory(fs: Pick<FileSystem, 'uid' | 'stat'>, dir: string, trust?: DirectoryTrust): Promise<void>;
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
export declare function ensureDirectory(fs: Pick<FileSystem, 'mkdir' | 'syncDir'>, dir: string): Promise<void>;
