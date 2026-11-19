import type { FileSystem } from './fileSystem.js';
/** The newest checkpoint: one record line holding { format, generation, snapshot } */
export declare const CHECKPOINT = "checkpoint";
/** Where a checkpoint is written before it is renamed over CHECKPOINT; a leftover one is ignored */
export declare const CHECKPOINT_TEMP = "checkpoint.tmp";
/** Holds the pid of the process that has the directory open */
export declare const LOCK = "lock";
/** The journal of changes made after checkpoint `generation` */
export declare const journalName: (generation: number) => string;
/** The generations of the journals in a directory, oldest first. Other files are ignored. */
export declare function listJournals(fs: FileSystem, dir: string): Promise<number[]>;
/**
 * Creates a directory and any missing parents. A new directory's entry is in its parent, so the
 * parent of each one created is synced; otherwise a crash could lose the directory, and every
 * file in it, after their own data was synced. The parent of an existing directory is synced
 * too: the process that made it may have died before syncing. On Windows, where syncDir does
 * nothing, the next datasync of any file makes the directory durable.
 */
export declare function ensureDirectory(fs: FileSystem, dir: string): Promise<void>;
