// The checkpoint: a snapshot of the queue, from which the journals with the same or a later
// generation are replayed. In format 2, a header record, then one record per entry of the
// snapshot's lists, so neither a line nor the file has to fit in one string. Format 1 (0.1.0) was
// the whole checkpoint as one record; it is still read.
import type { Item, Snapshot } from '@mdaemon/process-queue';
import path from 'node:path';
import { constants } from 'node:buffer';
import { CorruptionError, decodeLine, describeValue, encodeRecord, fitsInLine } from './codec.js';
import { closeQuietly, errorCode, ignoreMissing, type FileReader, type FileSystem } from './fileSystem.js';
import { FORMAT_VERSION, MAX_LINE_BYTES, MAX_STORED_DEPTH } from './format.js';
import { CHECKPOINT, CHECKPOINT_TEMP } from './layout.js';
import { LineReader } from './lineReader.js';
import { wait } from './promises.js';
import { isCount, isObject, nestsWithin, putJson } from './records.js';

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
  abort?: () => { error: unknown } | undefined;
}

/** The snapshot's lists, in the order format 2 writes them */
const LISTS = ['queue', 'inProcess', 'deadLetterQueue', 'itemState'] as const;

/** Bytes written at a time, about */
const CHUNK = 1024 * 1024;

/** Rename errors that mean another program has the file open for a moment, on Windows */
const TRANSIENT_RENAME_ERRORS = new Set(['EPERM', 'EACCES', 'EBUSY']);
/** Retry delays, about 1.6 seconds in all */
const RENAME_DELAYS = [10, 20, 40, 80, 160, 320, 500, 500];

/**
 * Encodes a checkpoint in the current format, synchronously, so it holds the snapshot as it is
 * now, whatever happens to the queue before it is written.
 */
export function encodeCheckpoint({ generation, snapshot }: Checkpoint): EncodedCheckpoint {
  const lists = LISTS.map(name => (snapshot[name] ?? []) as unknown[]);
  const counts = Object.fromEntries(LISTS.map((name, index) => [name, lists[index].length]));
  const chunks: Uint8Array[] = [];
  let pending: Uint8Array[] = [];
  let size = 0;
  const add = (record: unknown) => {
    const line = encodeRecord(record);
    pending.push(line);
    size += line.length;
    if (size >= CHUNK) {
      chunks.push(Buffer.concat(pending));
      pending = [];
      size = 0;
    }
  };
  add({ format: FORMAT_VERSION, generation, counts });
  for (const list of lists) {
    for (const entry of list)
      add(entry);
  }
  if (pending.length > 0)
    chunks.push(Buffer.concat(pending));
  return { chunks };
}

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
export async function writeCheckpoint(fs: Pick<FileSystem, 'platform' | 'open' | 'rename' | 'syncDir' | 'unlink'>, dir: string, checkpoint: Checkpoint | EncodedCheckpoint, { sleep = wait, abort }: WriteOptions = {}): Promise<void> {
  const temp = path.join(dir, CHECKPOINT_TEMP);
  const target = path.join(dir, CHECKPOINT);
  const { chunks } = 'chunks' in checkpoint ? checkpoint : encodeCheckpoint(checkpoint);
  try {
    await fs.unlink(temp).catch(ignoreMissing);
    const handle = await fs.open(temp, 'wx');
    try {
      for (const chunk of chunks)
        await handle.write(chunk);
      await handle.datasync();
    } catch (error) {
      await closeQuietly(handle);
      throw error;
    }
    await handle.close();
    const aborted = abort?.();
    if (aborted)
      throw aborted.error;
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
async function syncRename(fs: Pick<FileSystem, 'platform' | 'open' | 'syncDir'>, dir: string, target: string): Promise<void> {
  if (fs.platform !== 'win32')
    return fs.syncDir(dir);
  const handle = await fs.open(target, 'r+');
  try {
    await handle.datasync();
  } finally {
    await closeQuietly(handle);
  }
}

async function renameWithRetry(fs: Pick<FileSystem, 'platform' | 'rename'>, from: string, to: string, sleep: (ms: number) => Promise<void>): Promise<void> {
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
 * Reads the checkpoint, in format 2 or 1, a chunk at a time; undefined if there is none. Throws
 * CorruptionError for a damaged one (it is only ever renamed into place complete and synced), or
 * one that isn't a regular file, and an Error for one written in a newer format.
 */
export async function readCheckpoint(fs: FileReader, dir: string): Promise<StoredCheckpoint | undefined> {
  const file = path.join(dir, CHECKPOINT);
  let reader: LineReader;
  try {
    reader = await LineReader.open(fs, file);
  } catch (error) {
    if (errorCode(error) === 'ENOENT')
      return undefined;
    throw error;
  }
  try {
    return await readFrom(reader, file, (await startsAsFormat1(fs, file)) ? FORMAT_1_HEADER_BYTES : MAX_LINE_BYTES);
  } finally {
    await closeQuietly(reader);
  }
}

/**
 * The most a format 1 header can be: it holds the whole snapshot, as long as the queue's JSON, up to
 * the most a string can decode from, a UTF-16 unit taking at most 3 bytes
 */
const FORMAT_1_HEADER_BYTES = 3 * constants.MAX_STRING_LENGTH + 10;
/** How 0.1.0 began its checkpoint's one line: the CRC, then JSON.stringify of { format: 1, ... } */
const FORMAT_1_START = /^[0-9a-f]{8} \{"format":1,/;

/**
 * Whether the checkpoint begins as 0.1.0 wrote it. Only then is its header read up to
 * FORMAT_1_HEADER_BYTES: any other header is short, and damage with no newline (a zero-filled file,
 * say) would otherwise be kept up to that size, about 1.5 GiB, before it was refused.
 */
async function startsAsFormat1(fs: FileReader, file: string): Promise<boolean> {
  const handle = await fs.openRead(file);
  try {
    const start = Buffer.alloc(21);
    const length = await handle.read(start, 0);
    return FORMAT_1_START.test(start.subarray(0, length).toString('latin1'));
  } finally {
    await closeQuietly(handle);
  }
}

async function readFrom(reader: LineReader, file: string, headerBytes: number): Promise<StoredCheckpoint> {
  const corrupt = (reason: string, offset?: number) => new CorruptionError(file, reason, offset === undefined ? {} : { offset });
  const next = async (limit: number): Promise<unknown> => {
    const line = await reader.next(limit);
    if (!line || line.kind === 'partial')
      throw corrupt('it ends early', line?.offset ?? reader.offset);
    if (line.kind === 'long')
      throw corrupt(`a record line longer than ${limit} bytes`, line.offset);
    const decoded = decodeLine(line.bytes);
    if (!decoded.ok)
      throw corrupt(decoded.reason, line.offset);
    return decoded.value;
  };

  const header = await next(headerBytes);
  if (!isObject(header))
    throw corrupt('the record is not an object');
  const { format, generation } = header;
  if (typeof format === 'number' && Number.isSafeInteger(format) && format > FORMAT_VERSION) {
    throw new Error(`${file} was written in format ${format}, by a newer version of @mdaemon/persistent-queue; this version reads format ${FORMAT_VERSION} and earlier`);
  }
  if (format !== 1 && format !== FORMAT_VERSION)
    throw corrupt(`unknown format ${describeValue(format)}`);
  if (!isCount(generation))
    throw corrupt(`invalid generation ${describeValue(generation)}`);

  let snapshot: unknown;
  if (format === 1) {
    snapshot = header.snapshot;
    if (!isObject(snapshot))
      throw corrupt('the snapshot is not an object');
    // 0.1.0 had no limit on items. Each is refused now, before anything changes, if a put record
    // carrying it, with the latest time one can have, wouldn't fit in a line, as a 0.1.0 journal's
    // would be: format 2 writes it as a shorter line, and a put record carrying it later must be
    // read back. (A dead record too long is written without its error, shorter than the put.) One
    // nested too deeply to measure is left for recovery, which refuses it.
    for (const name of LISTS) {
      const list = snapshot[name];
      const tooLarge = (entry: unknown) => nestsWithin(entry, MAX_STORED_DEPTH) && !fitsInLine(putJson(JSON.stringify(entry), Number.MAX_SAFE_INTEGER));
      if (Array.isArray(list) && list.some(tooLarge))
        throw corrupt(`its ${name} holds an entry too long for a record line, over ${MAX_LINE_BYTES} bytes`);
    }
  } else {
    const { counts } = header;
    if (!isObject(counts) || !LISTS.every(name => isCount(counts[name])))
      throw corrupt(`invalid counts ${describeValue(counts)}`);
    const lists: Record<string, unknown[]> = {};
    for (const name of LISTS) {
      const entries: unknown[] = [];
      for (let index = 0; index < (counts[name] as number); index++)
        entries.push(await next(MAX_LINE_BYTES));
      lists[name] = entries;
    }
    snapshot = lists;
  }
  if (!(await reader.atEnd()))
    throw corrupt('more records follow the snapshot', reader.offset);
  return { generation, snapshot };
}
