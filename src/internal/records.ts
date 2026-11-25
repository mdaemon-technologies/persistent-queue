// The journal's records: one per change to the queue, made from ProcessQueue's events.
// Their shapes are part of the on-disk format (FORMAT_VERSION).
import type ProcessQueue from '@mdaemon/process-queue';
import type { Item, ItemID } from '@mdaemon/process-queue';
import { describeValue, safeString } from './codec.js';
import { MAX_STORED_DEPTH } from './format.js';

/** One change to the queue, as the journal records it */
export type JournalRecord =
  /** An item was queued or updated, at `at` (ms since the epoch, for the TTL). For an in-process id, it was released first. */
  | { op: 'put'; item: Item; at: number }
  /** Items started processing */
  | { op: 'take'; ids: ItemID[] }
  /** An item finished */
  | { op: 'ack'; id: ItemID }
  /** Every in-process item was released */
  | { op: 'ackAll' }
  /** A queued item, or one awaiting a retry, was removed, evicted or expired */
  | { op: 'delete'; id: ItemID }
  /** A failed item awaits a retry at `retryAt`, after `attempt` failed attempts */
  | { op: 'retry'; id: ItemID; attempt: number; retryAt: number }
  /** A failed item was queued again at once, after `attempt` failed attempts */
  | { op: 'requeue'; id: ItemID; attempt: number }
  /** An item failed for good and went to the dead letter queue; `error` is the start of its error's message (any value, or none, in 0.1.0's) */
  | { op: 'dead'; item: Item; error: string }
  /** An in-process item was released without being queued again */
  | { op: 'release'; id: ItemID }
  /** The queue, in-process items and retries were cleared */
  | { op: 'clear' }
  /** The dead letter queue was cleared */
  | { op: 'clearDead' };

type Fields = Record<string, unknown>;

/** About how many bytes of ids one take record holds */
const TAKE_BYTES = 1024 * 1024;
/** How much of a dead item's error message is recorded: recovery doesn't use it, and it has no size limit */
const ERROR_CHARS = 1024;

/**
 * The JSON of a put record, built around the item's JSON rather than encoding the item again: the
 * same text as JSON.stringify of `{ op: 'put', item, at }`, the record recordEvents writes.
 * @param itemJson - What JSON.stringify wrote for the item, or for a value the item was parsed from
 */
export function putJson(itemJson: string, at: number): string {
  return `{"op":"put","item":${itemJson},"at":${JSON.stringify(at)}}`;
}

/**
 * The start of an error's message, as a dead record keeps it. Never throws, though the message may
 * be anything, or a getter that throws: write() must not throw.
 */
function messageOf(error: Error): string {
  let message: unknown;
  try {
    message = error.message;
  } catch {
    return '';
  }
  return safeString(message).slice(0, ERROR_CHARS);
}

/**
 * A non-empty string, or a finite number. ProcessQueue also takes Infinity, but JSON can't write it
 * (JSON.stringify writes null), so an id read as Infinity (JSON.parse reads 1e400 so) would be
 * written back as no id at all.
 */
export const isItemID = (id: unknown): id is ItemID =>
  (typeof id === 'string' && id.length > 0) || (typeof id === 'number' && Number.isFinite(id));

/** An object or an array: what JSON nests */
const isNested = (value: unknown): value is object => typeof value === 'object' && value !== null;

/** An object, not an array: a JSON object */
export const isObject = (value: unknown): value is Fields => isNested(value) && !Array.isArray(value);

/** A safe integer of 0 or more: a count, a generation, an id of a user or group */
export const isCount = (value: unknown): value is number => Number.isSafeInteger(value) && (value as number) >= 0;

/** A finite number: a time, in ms since the epoch */
export const isTime = (value: unknown): value is number => Number.isFinite(value);

/** A plain object with a valid id */
export const isItem = (value: unknown): value is Item => isObject(value) && isItemID(value.id);

/**
 * Whether a value JSON.parse returned nests at most `max` levels deep, an object or array being one
 * level. Iterative, so a value nested too deeply for the stack is measured too. Only the objects
 * and arrays still to see are kept, and an array's values aren't copied: a wide item of plain values
 * needs no more memory than it has.
 */
export function nestsWithin(value: unknown, max: number): boolean {
  if (!isNested(value))
    return true;
  const pending: [object, number][] = [[value, 1]];
  for (let next = pending.pop(); next; next = pending.pop()) {
    const [current, depth] = next;
    if (depth > max)
      return false;
    // JSON.parse makes no sparse arrays, so each index is a value
    if (Array.isArray(current)) {
      for (let index = 0; index < current.length; index++) {
        const child: unknown = current[index];
        if (isNested(child))
          pending.push([child, depth + 1]);
      }
    } else {
      for (const key of Object.keys(current)) {
        const child: unknown = (current as Record<string, unknown>)[key];
        if (isNested(child))
          pending.push([child, depth + 1]);
      }
    }
  }
  return true;
}

/** An item as read from disk: a plain object with a valid id, nested at most MAX_STORED_DEPTH levels */
export const isStoredItem = (value: unknown): value is Item => isItem(value) && nestsWithin(value, MAX_STORED_DEPTH);

const invalid = (op: string, field: string) => new TypeError(`a "${op}" record needs a valid ${field}`);

const check = (ok: boolean, op: string, field: string): void => {
  if (!ok)
    throw invalid(op, field);
};

const checkId = (record: Fields, op: string) => check(isItemID(record.id), op, 'id');
const checkItem = (record: Fields, op: string) => check(isStoredItem(record.item), op, 'item');
const checkTime = (record: Fields, op: string, field: string) =>
  check(isTime(record[field]), op, field);
const checkAttempt = (record: Fields, op: string) =>
  check(isCount(record.attempt) && record.attempt >= 1, op, 'attempt');

/** The checks for each op's fields */
const CHECKS: Record<JournalRecord['op'], (record: Fields, op: string) => void> = {
  put: (record, op) => { checkItem(record, op); checkTime(record, op, 'at'); },
  take: (record, op) => check(Array.isArray(record.ids) && record.ids.every(isItemID), op, 'ids'),
  ack: checkId,
  ackAll: () => undefined,
  delete: checkId,
  retry: (record, op) => { checkId(record, op); checkAttempt(record, op); checkTime(record, op, 'retryAt'); },
  requeue: (record, op) => { checkId(record, op); checkAttempt(record, op); },
  // Its error isn't checked: nothing reads it back, and 0.1.0 wrote the error's message as it was
  dead: checkItem,
  release: checkId,
  clear: () => undefined,
  clearDead: () => undefined,
};

/**
 * Checks a decoded record's shape. Extra fields are ignored.
 * @throws {TypeError} For an unknown op or a malformed field
 */
export function parseRecord(value: unknown): JournalRecord {
  if (!isObject(value))
    throw new TypeError('the record is not an object');
  const { op } = value;
  if (typeof op !== 'string' || !Object.hasOwn(CHECKS, op))
    throw new TypeError(`unknown op ${describeValue(op)}`);
  CHECKS[op as JournalRecord['op']](value, op);
  return value as JournalRecord;
}

/** A 'processing' event's items as a list: ProcessQueue passes one item for a take, a list for a batch */
export const asList = <T>(taken: T | T[]): T[] => (Array.isArray(taken) ? taken : [taken]);

/**
 * Turns a queue's events into records, written as each event fires. Register it before any other
 * listener, so a listener's re-entrant change is recorded after the event that led to it.
 *
 * Some changes have no event, and the wrapper writes their records itself: `clear` and `clearDead`
 * before it calls ProcessQueue, and `release` for a timed-out item it couldn't queue again. A
 * timeout writes nothing here: the wrapper's re-queue is recorded as a put, which stands for the
 * release too, so a torn write can't keep a release and lose the put.
 * @param write - Must not throw: ProcessQueue would report the error to onListenerError and go on.
 * Its second argument is true for the delete record of an expired item.
 * @param now - The clock, which must agree with the one ProcessQueue uses for enqueue and retry times
 */
export function recordEvents<T extends Item>(queue: ProcessQueue<T>, write: (record: JournalRecord, expired?: boolean) => void, now: () => number = () => Date.now()): void {
  queue.on('added', item => write({ op: 'put', item, at: now() }));
  queue.on('processing', taken => {
    // Several records for a large batch, so none is longer than a journal line may be
    let ids: ItemID[] = [];
    let bytes = 0;
    for (const { id } of asList(taken)) {
      const size = Buffer.byteLength(JSON.stringify(id)) + 1;
      if (ids.length > 0 && bytes + size > TAKE_BYTES) {
        write({ op: 'take', ids });
        ids = [];
        bytes = 0;
      }
      ids.push(id);
      bytes += size;
    }
    write({ op: 'take', ids });
  });
  queue.on('done', item => write(item ? { op: 'ack', id: item.id } : { op: 'ackAll' }));
  queue.on('removed', item => write({ op: 'delete', id: item.id }));
  // Marked: ProcessQueue takes every expired item out before it emits 'expired' for the first, so a
  // listener may queue an id again before its item's own 'expired' (see PersistentQueue.addStored)
  queue.on('expired', item => write({ op: 'delete', id: item.id }, true));
  // ProcessQueue dead-letters an item, then emits 'error' with no retry, then 'failed'. The dead
  // record is written at that 'error', before any later listener can queue the item again; the
  // 'failed' that follows is then skipped. A failure with no worker error emits only 'failed'.
  // Counted per id, because a listener can make the same item fail again inside the first 'error'.
  const recordedAtError = new Map<ItemID, number>();
  queue.on('error', (item, error, retry) => {
    if (!retry) {
      recordedAtError.set(item.id, (recordedAtError.get(item.id) ?? 0) + 1);
      write({ op: 'dead', item, error: messageOf(error) });
      return;
    }
    write(retry.delay > 0
      ? { op: 'retry', id: item.id, attempt: retry.attempt, retryAt: now() + retry.delay }
      : { op: 'requeue', id: item.id, attempt: retry.attempt });
  });
  queue.on('failed', (item, error) => {
    const pending = recordedAtError.get(item.id) ?? 0;
    if (pending > 0) {
      if (pending === 1)
        recordedAtError.delete(item.id);
      else
        recordedAtError.set(item.id, pending - 1);
      return;
    }
    write({ op: 'dead', item, error: messageOf(error) });
  });
}
