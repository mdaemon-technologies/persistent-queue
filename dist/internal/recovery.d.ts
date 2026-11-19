import type { Item, Snapshot } from '@mdaemon/process-queue';
/** The ProcessQueue options that decide where items go, with ProcessQueue's defaults */
export interface RecoveryOptions<T extends Item> {
    /** Append new items and replace updated ones in place (default false) */
    emplace?: boolean;
    comparator?: (a: T, b: T) => number;
    /** Enqueue times are kept only with a TTL (default 0, none) */
    ttl?: number;
    /** Default 1000 */
    maxDeadLetterSize?: number;
}
export interface RecoveryInput<T extends Item> {
    /** The checkpoint's snapshot, and its file for errors; none for a new directory */
    checkpoint?: {
        file: string;
        snapshot: unknown;
    };
    /** The records of each journal from the checkpoint's generation on, in order */
    journals: {
        file: string;
        records: unknown[];
    }[];
    options?: RecoveryOptions<T>;
}
/**
 * Rebuilds the queue's state from the checkpoint and the journals.
 * @returns The snapshot to pass to ProcessQueue.deserialize, which checks it against the options
 * @throws {CorruptionError} For a malformed snapshot or record
 * @throws Whatever the comparator throws
 */
export declare function recover<T extends Item>({ checkpoint, journals, options }: RecoveryInput<T>): Required<Snapshot<T>>;
