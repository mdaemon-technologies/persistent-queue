// The checkpoint: a snapshot of the queue, from which the journals with the same or a later
// generation are replayed. One record line, so it has a checksum like the journal.
import path from 'node:path';
import { CorruptionError, decodeRecords, encodeRecord } from './codec.js';
import { closeQuietly, errorCode, type FileSystem } from './fileSystem.js';
import { FORMAT_VERSION } from './format.js';
import { CHECKPOINT, CHECKPOINT_TEMP } from './layout.js';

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

/** Rename errors that mean another program has the file open for a moment, on Windows */
const TRANSIENT_RENAME_ERRORS = new Set(['EPERM', 'EACCES', 'EBUSY']);
/** Retry delays, about 1.6 seconds in all */
const RENAME_DELAYS = [10, 20, 40, 80, 160, 320, 500, 500];

const wait = (ms: number) => new Promise<void>(resolve => setTimeout(resolve, ms));

/**
 * Replaces the checkpoint. It is written to a temp file and synced, renamed over the checkpoint,
 * and then the directory is synced, so a crash at any point leaves the old checkpoint or the new
 * one, both complete. Rejects, leaving the old checkpoint, if any step fails; a failed directory
 * sync may leave the new one in place, but not yet durable. Callers run one at a time: two at
 * once would share the temp file.
 */
export async function writeCheckpoint(fs: FileSystem, dir: string, checkpoint: Checkpoint, { sleep = wait }: WriteOptions = {}): Promise<void> {
  const temp = path.join(dir, CHECKPOINT_TEMP);
  const target = path.join(dir, CHECKPOINT);
  const line = encodeRecord({ format: FORMAT_VERSION, generation: checkpoint.generation, snapshot: checkpoint.snapshot });
  try {
    const handle = await fs.open(temp, 'w');
    try {
      await handle.write(line);
      await handle.datasync();
    } catch (error) {
      await closeQuietly(handle);
      throw error;
    }
    await handle.close();
    await renameWithRetry(fs, temp, target, sleep);
  } catch (error) {
    await fs.unlink(temp).catch(() => undefined);
    throw error;
  }
  await syncRename(fs, dir, target);
}

/**
 * Makes a rename durable. Elsewhere that is a sync of the directory. Windows can't open a
 * directory, but NTFS logs metadata changes in order and flushing any file flushes that log, so
 * the renamed file itself is flushed.
 */
async function syncRename(fs: FileSystem, dir: string, target: string): Promise<void> {
  if (fs.platform !== 'win32')
    return fs.syncDir(dir);
  const handle = await fs.open(target, 'r+');
  try {
    await handle.datasync();
  } finally {
    await closeQuietly(handle);
  }
}

async function renameWithRetry(fs: FileSystem, from: string, to: string, sleep: (ms: number) => Promise<void>): Promise<void> {
  for (let attempt = 0; ; attempt++) {
    try {
      await fs.rename(from, to);
      return;
    } catch (error) {
      const transient = fs.platform === 'win32' && TRANSIENT_RENAME_ERRORS.has(errorCode(error) ?? '');
      if (!transient || attempt >= RENAME_DELAYS.length)
        throw error;
      await sleep(RENAME_DELAYS[attempt]);
    }
  }
}

/**
 * Reads the checkpoint, or undefined if there is none. Throws CorruptionError for a damaged one
 * (it is only ever renamed into place complete and synced), and an Error for one written in a
 * newer format.
 */
export async function readCheckpoint(fs: FileSystem, dir: string): Promise<Checkpoint | undefined> {
  const file = path.join(dir, CHECKPOINT);
  let bytes: Uint8Array;
  try {
    bytes = await fs.readFile(file);
  } catch (error) {
    if (errorCode(error) === 'ENOENT')
      return undefined;
    throw error;
  }
  const { records, validLength } = decodeRecords(bytes, file);
  if (records.length !== 1 || validLength !== bytes.length) {
    throw new CorruptionError(file, 'a checkpoint is one complete record', { offset: validLength });
  }
  return parseCheckpoint(records[0], file);
}

const isObject = (value: unknown): value is Record<string, unknown> =>
  typeof value === 'object' && value !== null && !Array.isArray(value);

function parseCheckpoint(record: unknown, file: string): Checkpoint {
  const invalid = (reason: string) => new CorruptionError(file, reason);
  if (!isObject(record))
    throw invalid('the record is not an object');
  const { format, generation, snapshot } = record;
  if (typeof format === 'number' && Number.isSafeInteger(format) && format > FORMAT_VERSION) {
    throw new Error(`${file} was written in format ${format}, by a newer version of @mdaemon/persistent-queue; this version reads format ${FORMAT_VERSION}`);
  }
  if (format !== FORMAT_VERSION)
    throw invalid(`unknown format ${JSON.stringify(format)}`);
  if (typeof generation !== 'number' || !Number.isSafeInteger(generation) || generation < 0) {
    throw invalid(`invalid generation ${JSON.stringify(generation)}`);
  }
  if (!isObject(snapshot))
    throw invalid('the snapshot is not an object');
  return { generation, snapshot };
}
