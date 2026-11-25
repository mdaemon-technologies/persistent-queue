import type { Item, Snapshot } from '@mdaemon/process-queue';
import type { TornWrite } from '../persistentQueue.js';
import type { FileSystem } from './fileSystem.js';
import { type RecoveryOptions } from './recovery.js';
/**
 * Runs a step of restoring the queue, naming the directory in any error but a CorruptionError
 * (which names its file): the comparator's, or ProcessQueue's own checks of the restored snapshot
 */
export declare function restoring<V>(directory: string, step: () => V): V;
/** What a queue directory holds */
export interface Loaded<T extends Item> {
    /** The queue's state, to pass to ProcessQueue.deserialize */
    snapshot: Required<Snapshot<T>>;
    /** The highest generation on disk (-1 for none) */
    generation: number;
    /** The torn end of the newest journal, left out */
    torn?: TornWrite;
}
/**
 * Recovers the queue a directory holds, and the highest generation in it
 * @throws {CorruptionError} For damage, a missing checkpoint or journal included
 */
export declare function loadQueue<T extends Item>(fs: Pick<FileSystem, 'openRead' | 'readdir'>, directory: string, options: RecoveryOptions<T>): Promise<Loaded<T>>;
