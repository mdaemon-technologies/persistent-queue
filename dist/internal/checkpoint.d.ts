import { type FileSystem } from './fileSystem.js';
export interface Checkpoint {
    /** Journals with this generation or a later one hold the changes made after the snapshot */
    generation: number;
    /** ProcessQueue.serialize()'s output, checked by ProcessQueue.deserialize() when it is loaded */
    snapshot: object;
}
export interface WriteOptions {
    /** Waits between rename retries on Windows; setTimeout by default */
    sleep?: (ms: number) => Promise<void>;
}
/**
 * Replaces the checkpoint. It is written to a temp file and synced, renamed over the checkpoint,
 * and then the directory is synced, so a crash at any point leaves the old checkpoint or the new
 * one, both complete. Rejects, leaving the old checkpoint, if any step fails; a failed directory
 * sync may leave the new one in place, but not yet durable. Callers run one at a time: two at
 * once would share the temp file.
 */
export declare function writeCheckpoint(fs: FileSystem, dir: string, checkpoint: Checkpoint, { sleep }?: WriteOptions): Promise<void>;
/**
 * Reads the checkpoint, or undefined if there is none. Throws CorruptionError for a damaged one
 * (it is only ever renamed into place complete and synced), and an Error for one written in a
 * newer format.
 */
export declare function readCheckpoint(fs: FileSystem, dir: string): Promise<Checkpoint | undefined>;
