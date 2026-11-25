// Loading a queue directory: the checkpoint and the journals after it, replayed into the state of
// the queue they describe.
import type { Item, Snapshot } from '@mdaemon/process-queue';
import path from 'node:path';
// The public type, imported for its shape only: the published types mustn't load this module's
import type { TornWrite } from '../persistentQueue.js';
import { readCheckpoint } from './checkpoint.js';
import { CorruptionError } from './codec.js';
import type { FileSystem } from './fileSystem.js';
import { readJournal } from './journal.js';
import { CHECKPOINT, checkNotForeign, journalGenerations, journalPath, newestGeneration } from './layout.js';
import { recover, type RecoveryOptions } from './recovery.js';

/**
 * Runs a step of restoring the queue, naming the directory in any error but a CorruptionError
 * (which names its file): the comparator's, or ProcessQueue's own checks of the restored snapshot
 */
export function restoring<V>(directory: string, step: () => V): V {
  try {
    return step();
  } catch (error) {
    if (error instanceof CorruptionError)
      throw error;
    throw new Error(`PersistentQueue: can't restore the queue in ${directory}: ${(error as Error)?.message ?? String(error)}`, { cause: error });
  }
}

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
export async function loadQueue<T extends Item>(fs: Pick<FileSystem, 'openRead' | 'readdir'>, directory: string, options: RecoveryOptions<T>): Promise<Loaded<T>> {
  const checkpoint = await readCheckpoint(fs, directory);
  const names = await fs.readdir(directory);
  const generations = journalGenerations(names);
  const checkpointFile = path.join(directory, CHECKPOINT);
  if (!checkpoint && generations.length > 0)
    throw new CorruptionError(checkpointFile, 'the checkpoint is missing, but journals exist');
  // Again under the lock, in case a file came since the check before it
  checkNotForeign(directory, names, checkpoint !== undefined);
  const base = checkpoint?.generation ?? 0;
  const replayed = generations.filter(generation => generation >= base);
  const journals: { file: string; records: unknown[] }[] = [];
  let torn: TornWrite | undefined;
  for (const [index, generation] of replayed.entries()) {
    const file = journalPath(directory, generation);
    // Journal `base` may be missing when nothing follows it: a crash before it was created
    if (generation !== base + index)
      throw new CorruptionError(file, `journal ${base + index} is missing`);
    const { records, validLength, size } = await readJournal(fs, file);
    // Only the newest journal can have a torn write: rotation finishes the old one first
    if (validLength < size && index < replayed.length - 1)
      throw new CorruptionError(file, 'a journal before the newest has a damaged end', { offset: validLength });
    if (validLength < size)
      torn = { file, offset: validLength, bytes: size - validLength };
    journals.push({ file, records });
  }
  const snapshot = restoring(directory, () => recover<T>({
    checkpoint: checkpoint && { file: checkpointFile, snapshot: checkpoint.snapshot },
    journals,
    options,
  }));
  // No limit check: taken items are unbounded, and come back to the queue after a restart. The
  // inner queue has no limit, so nothing is dropped; new adds wait until the queue drains.
  // An item in process when the queue stopped was interrupted: its worker run, or its taker, is
  // gone. It goes back to the front of the queue, as deserialize does with a worker, also for a
  // queue without one.
  const restored = { ...snapshot, queue: [...snapshot.inProcess, ...snapshot.queue], inProcess: [] };
  return { snapshot: restored, generation: newestGeneration(checkpoint?.generation, generations), torn };
}
