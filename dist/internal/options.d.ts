import type { Item, ProcessQueueOptions } from '@mdaemon/process-queue';
import type { DirectoryTrust, PersistentQueueOptions } from '../persistentQueue.js';
/** The options, checked, with their defaults */
export type Resolved<T extends Item> = {
    directory: string;
    worker?: (item: T) => Promise<void> | void;
    paused: boolean;
    maxSize: number;
    overflowStrategy: NonNullable<ProcessQueueOptions<T>['overflowStrategy']>;
    emplace: boolean;
    trust: DirectoryTrust;
    /** Passed to ProcessQueue as given */
    queueOptions: Omit<PersistentQueueOptions<T>, 'directory' | 'worker' | 'paused' | 'trust'>;
};
/** Checks the options before anything touches the disk; ProcessQueue checks its own */
export declare function resolveOptions<T extends Item>(options: PersistentQueueOptions<T>): Resolved<T>;
/** An item as it is stored, and the JSON it was parsed from */
export interface Stored<T extends Item> {
    item: T;
    json: string;
}
/**
 * An item as it is stored: its JSON form, so the queue in memory and on disk always agree.
 * @throws {TypeError} If JSON can't encode it, its JSON form has no valid id, is over
 * MAX_ITEM_BYTES, or nests more than MAX_ITEM_DEPTH levels deep
 */
export declare function toStored<T extends Item>(item: T): Stored<T>;
