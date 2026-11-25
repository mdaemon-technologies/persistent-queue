import type ProcessQueue from '@mdaemon/process-queue';
import type { Item, ItemID } from '@mdaemon/process-queue';
/** One change to the queue, as the journal records it */
export type JournalRecord = 
/** An item was queued or updated, at `at` (ms since the epoch, for the TTL). For an in-process id, it was released first. */
{
    op: 'put';
    item: Item;
    at: number;
}
/** Items started processing */
 | {
    op: 'take';
    ids: ItemID[];
}
/** An item finished */
 | {
    op: 'ack';
    id: ItemID;
}
/** Every in-process item was released */
 | {
    op: 'ackAll';
}
/** A queued item, or one awaiting a retry, was removed, evicted or expired */
 | {
    op: 'delete';
    id: ItemID;
}
/** A failed item awaits a retry at `retryAt`, after `attempt` failed attempts */
 | {
    op: 'retry';
    id: ItemID;
    attempt: number;
    retryAt: number;
}
/** A failed item was queued again at once, after `attempt` failed attempts */
 | {
    op: 'requeue';
    id: ItemID;
    attempt: number;
}
/** An item failed for good and went to the dead letter queue; `error` is the start of its error's message (any value, or none, in 0.1.0's) */
 | {
    op: 'dead';
    item: Item;
    error: string;
}
/** An in-process item was released without being queued again */
 | {
    op: 'release';
    id: ItemID;
}
/** The queue, in-process items and retries were cleared */
 | {
    op: 'clear';
}
/** The dead letter queue was cleared */
 | {
    op: 'clearDead';
};
type Fields = Record<string, unknown>;
/**
 * The JSON of a put record, built around the item's JSON rather than encoding the item again: the
 * same text as JSON.stringify of `{ op: 'put', item, at }`, the record recordEvents writes.
 * @param itemJson - What JSON.stringify wrote for the item, or for a value the item was parsed from
 */
export declare function putJson(itemJson: string, at: number): string;
/**
 * A non-empty string, or a finite number. ProcessQueue also takes Infinity, but JSON can't write it
 * (JSON.stringify writes null), so an id read as Infinity (JSON.parse reads 1e400 so) would be
 * written back as no id at all.
 */
export declare const isItemID: (id: unknown) => id is ItemID;
/** An object, not an array: a JSON object */
export declare const isObject: (value: unknown) => value is Fields;
/** A safe integer of 0 or more: a count, a generation, an id of a user or group */
export declare const isCount: (value: unknown) => value is number;
/** A finite number: a time, in ms since the epoch */
export declare const isTime: (value: unknown) => value is number;
/** A plain object with a valid id */
export declare const isItem: (value: unknown) => value is Item;
/**
 * Whether a value JSON.parse returned nests at most `max` levels deep, an object or array being one
 * level. Iterative, so a value nested too deeply for the stack is measured too. Only the objects
 * and arrays still to see are kept, and an array's values aren't copied: a wide item of plain values
 * needs no more memory than it has.
 */
export declare function nestsWithin(value: unknown, max: number): boolean;
/** An item as read from disk: a plain object with a valid id, nested at most MAX_STORED_DEPTH levels */
export declare const isStoredItem: (value: unknown) => value is Item;
/**
 * Checks a decoded record's shape. Extra fields are ignored.
 * @throws {TypeError} For an unknown op or a malformed field
 */
export declare function parseRecord(value: unknown): JournalRecord;
/** A 'processing' event's items as a list: ProcessQueue passes one item for a take, a list for a batch */
export declare const asList: <T>(taken: T | T[]) => T[];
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
export declare function recordEvents<T extends Item>(queue: ProcessQueue<T>, write: (record: JournalRecord, expired?: boolean) => void, now?: () => number): void;
export {};
