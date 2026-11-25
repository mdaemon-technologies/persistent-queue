import type { Item, Snapshot } from '@mdaemon/process-queue';
import { type FileReader, type FileSystem } from './fileSystem.js';
/** A checkpoint to write */
export interface Checkpoint {
    /** Journals with this generation or a later one hold the changes made after the snapshot */
    generation: number;
    /** ProcessQueue.serialize()'s output; the lists it leaves out are written as empty */
    snapshot: Snapshot<Item>;
}
/** A checkpoint as read: recovery checks the snapshot */
export interface StoredCheckpoint {
    generation: number;
    snapshot: unknown;
}
/** A checkpoint encoded by encodeCheckpoint, ready to write */
export interface EncodedCheckpoint {
    readonly chunks: readonly Uint8Array[];
}
export interface WriteOptions {
    /** Waits between rename retries on Windows; setTimeout by default */
    sleep?: (ms: number) => Promise<void>;
    /** Asked just before the rename: an error it returns is thrown instead, and the checkpoint stays as it was */
    abort?: () => {
        error: unknown;
    } | undefined;
}
/**
 * Encodes a checkpoint in the current format, synchronously, so it holds the snapshot as it is
 * now, whatever happens to the queue before it is written.
 */
export declare function encodeCheckpoint({ generation, snapshot }: Checkpoint): EncodedCheckpoint;
/**
 * Replaces the checkpoint. It is written to a temp file and synced, renamed over the checkpoint,
 * and then the directory is synced, so a crash at any point leaves the old checkpoint or the new
 * one, both complete. Rejects, leaving the old checkpoint, if any step fails; a failed directory
 * sync may leave the new one in place, but not yet durable. Callers run one at a time: two at
 * once would share the temp file.
 *
 * A leftover temp file is removed first, and the new one created exclusively, so a link planted
 * in its place is never written through.
 */
export declare function writeCheckpoint(fs: Pick<FileSystem, 'platform' | 'open' | 'rename' | 'syncDir' | 'unlink'>, dir: string, checkpoint: Checkpoint | EncodedCheckpoint, { sleep, abort }?: WriteOptions): Promise<void>;
/**
 * Reads the checkpoint, in format 2 or 1, a chunk at a time; undefined if there is none. Throws
 * CorruptionError for a damaged one (it is only ever renamed into place complete and synced), or
 * one that isn't a regular file, and an Error for one written in a newer format.
 */
export declare function readCheckpoint(fs: FileReader, dir: string): Promise<StoredCheckpoint | undefined>;
