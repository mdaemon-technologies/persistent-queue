// Recovery: replays the journals over the checkpoint's snapshot, following ProcessQueue's own
// rules (process-queue's processQueue.ts and internal/orderedQueue.ts), to rebuild the snapshot
// to pass to ProcessQueue.deserialize.
import type { Item, ItemID, ItemState, Snapshot } from '@mdaemon/process-queue';
import { CorruptionError } from './codec.js';
import { isItem, isItemID, parseRecord, type JournalRecord } from './records.js';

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
  checkpoint?: { file: string; snapshot: unknown };
  /** The records of each journal from the checkpoint's generation on, in order */
  journals: { file: string; records: unknown[] }[];
  options?: RecoveryOptions<T>;
}

/**
 * Rebuilds the queue's state from the checkpoint and the journals.
 * @returns The snapshot to pass to ProcessQueue.deserialize, which checks it against the options
 * @throws {CorruptionError} For a malformed snapshot or record
 * @throws Whatever the comparator throws
 */
export function recover<T extends Item>({ checkpoint, journals, options = {} }: RecoveryInput<T>): Required<Snapshot<T>> {
  const state = new QueueState<T>(options);
  if (checkpoint)
    state.load(checkSnapshot<T>(checkpoint.snapshot, checkpoint.file));
  for (const { file, records } of journals) {
    records.forEach((value, record) => {
      let parsed: JournalRecord;
      try {
        parsed = parseRecord(value);
      } catch (error) {
        throw new CorruptionError(file, (error as Error).message, { record });
      }
      state.apply(parsed);
    });
  }
  return state.snapshot();
}

const isObject = (value: unknown): value is Record<string, unknown> =>
  typeof value === 'object' && value !== null && !Array.isArray(value);

const isTime = (value: unknown) => value === undefined || (typeof value === 'number' && Number.isFinite(value));

/**
 * Checks the shape the fold relies on, and that no id is queued or in process twice.
 * ProcessQueue.deserialize checks the rest, such as the size limits, on the recovered snapshot.
 */
function checkSnapshot<T extends Item>(value: unknown, file: string): Snapshot<T> {
  const fail = (reason: string): never => { throw new CorruptionError(file, `the snapshot's ${reason}`); };
  if (!isObject(value) || !Array.isArray(value.queue))
    fail('queue is not an array');
  const snapshot = value as Record<string, unknown>;
  for (const name of ['queue', 'inProcess', 'deadLetterQueue'] as const) {
    const list = snapshot[name] ?? [];
    if (!Array.isArray(list))
      fail(`${name} is not an array`);
    if (!(list as unknown[]).every(isItem))
      fail(`${name} holds an item without a valid id`);
  }
  // The fold keys items by id, so a duplicate would vanish before deserialize could reject it
  const ids = new Set<unknown>();
  for (const item of [...(snapshot.queue as Item[]), ...((snapshot.inProcess ?? []) as Item[])]) {
    if (ids.has(item.id))
      fail(`id ${JSON.stringify(item.id)} appears twice`);
    ids.add(item.id);
  }
  const itemState = snapshot.itemState ?? [];
  if (!Array.isArray(itemState))
    fail('itemState is not an array');
  for (const entry of itemState as unknown[]) {
    const ok = isObject(entry) && isItemID(entry.id) &&
      (entry.attempts === undefined || (Number.isSafeInteger(entry.attempts) && (entry.attempts as number) >= 0)) &&
      isTime(entry.retryAt) && isTime(entry.enqueuedAt);
    if (!ok)
      fail(`itemState holds an invalid entry: ${JSON.stringify(entry)}`);
  }
  return snapshot as unknown as Snapshot<T>;
}

/** The queue's state as the records describe it, changed by the rules ProcessQueue follows */
class QueueState<T extends Item> {
  /** Queued items ready to process, in order */
  private queue: T[] = [];
  /** Enqueue times of ready items, kept only with a TTL; retried items have none */
  private readonly enqueuedAt = new Map<ItemID, number>();
  /** Items awaiting a retry, in the order their retries were scheduled */
  private readonly awaiting = new Map<ItemID, { item: T; retryAt: number }>();
  /** In-process items, in the order they started */
  private readonly inProcess = new Map<ItemID, T>();
  /** Failed attempts of queued, awaiting and in-process items */
  private readonly attempts = new Map<ItemID, number>();
  private dead: T[] = [];
  private readonly emplace: boolean;
  private readonly comparator?: (a: T, b: T) => number;
  private readonly ttl: number;
  private readonly maxDeadLetterSize: number;

  constructor(options: RecoveryOptions<T>) {
    this.emplace = options.emplace ?? false;
    this.comparator = options.comparator;
    this.ttl = options.ttl ?? 0;
    this.maxDeadLetterSize = options.maxDeadLetterSize ?? 1000;
  }

  load({ queue, inProcess = [], deadLetterQueue = [], itemState = [] }: Snapshot<T>): void {
    const states = new Map(itemState.map(state => [state.id, state]));
    for (const item of queue) {
      const state = states.get(item.id);
      if (state?.retryAt !== undefined) {
        this.awaiting.set(item.id, { item, retryAt: state.retryAt });
      } else {
        this.queue.push(item);
        if (state?.enqueuedAt !== undefined)
          this.enqueuedAt.set(item.id, state.enqueuedAt);
      }
    }
    inProcess.forEach(item => this.inProcess.set(item.id, item));
    // Only for the items it holds: attempts left for a missing id would pass to a later item with that id
    for (const item of [...queue, ...inProcess]) {
      const attempts = states.get(item.id)?.attempts;
      if (attempts)
        this.attempts.set(item.id, attempts);
    }
    this.addDead(deadLetterQueue);
  }

  apply(record: JournalRecord): void {
    switch (record.op) {
      case 'put': return this.put(record.item as T, record.at);
      case 'take': return record.ids.forEach(id => this.take(id));
      case 'ack':
      case 'release': return this.release(record.id);
      case 'ackAll': return [...this.inProcess.keys()].forEach(id => this.release(id));
      case 'delete': return this.delete(record.id);
      case 'retry': return this.retry(record.id, record.attempt, record.retryAt);
      case 'requeue': return this.requeue(record.id, record.attempt);
      case 'dead': return this.fail(record.item as T);
      case 'clear': return this.clear();
      case 'clearDead': this.dead = [];
    }
  }

  snapshot(): Required<Snapshot<T>> {
    const awaiting = [...this.awaiting.values()].map(({ item }) => item);
    const queue = [...awaiting, ...this.queue];
    const inProcess = [...this.inProcess.values()];
    const itemState: ItemState[] = [];
    for (const { id } of [...queue, ...inProcess]) {
      const attempts = this.attempts.get(id) ?? 0;
      const retryAt = this.awaiting.get(id)?.retryAt;
      const enqueuedAt = this.ttl > 0 ? this.enqueuedAt.get(id) : undefined;
      if (attempts === 0 && retryAt === undefined && enqueuedAt === undefined)
        continue;
      const state: ItemState = { id };
      if (attempts > 0)
        state.attempts = attempts;
      if (retryAt !== undefined)
        state.retryAt = retryAt;
      if (enqueuedAt !== undefined)
        state.enqueuedAt = enqueuedAt;
      itemState.push(state);
    }
    return { queue, inProcess, deadLetterQueue: [...this.dead], itemState };
  }

  /** ProcessQueue's queueItem, which emitted 'added' */
  private put(item: T, at: number): void {
    const { id } = item;
    // ProcessQueue never emits 'added' for an in-flight id: the wrapper re-queued a timed-out item
    if (this.inProcess.has(id))
      this.release(id);
    // Its retry timer fired, unrecorded: it is back in the queue, where insertRetry put it
    this.resumeRetry(id);
    const existing = this.indexOf(id);
    if (this.emplace && existing >= 0) {
      this.queue[existing] = item;
    } else {
      const insertAt = this.insertIndex(item, existing);
      if (existing >= 0)
        this.queue.splice(existing, 1);
      this.queue.splice(insertAt, 0, item);
    }
    this.enqueuedAt.set(id, at);
  }

  private take(id: ItemID): void {
    this.resumeRetry(id);
    const index = this.indexOf(id);
    if (index < 0)
      return;
    const [item] = this.queue.splice(index, 1);
    this.enqueuedAt.delete(id);
    this.inProcess.set(id, item);
  }

  /** An in-process item finished or was released: it and its attempts are forgotten */
  private release(id: ItemID): void {
    if (!this.inProcess.delete(id))
      return;
    this.attempts.delete(id);
  }

  /** A queued item, or one awaiting a retry, was removed, evicted or expired */
  private delete(id: ItemID): void {
    if (!this.removeQueued(id) && !this.awaiting.delete(id))
      return;
    this.attempts.delete(id);
  }

  private retry(id: ItemID, attempt: number, retryAt: number): void {
    const item = this.inProcess.get(id);
    if (!item)
      return;
    this.inProcess.delete(id);
    this.attempts.set(id, attempt);
    this.awaiting.set(id, { item, retryAt });
  }

  private requeue(id: ItemID, attempt: number): void {
    const item = this.inProcess.get(id);
    if (!item)
      return;
    this.inProcess.delete(id);
    this.attempts.set(id, attempt);
    this.insertRetry(item);
  }

  /** An item failed for good, from wherever it was */
  private fail(item: T): void {
    const { id } = item;
    this.inProcess.delete(id);
    this.awaiting.delete(id);
    this.removeQueued(id);
    this.attempts.delete(id);
    this.addDead([item]);
  }

  private clear(): void {
    this.queue = [];
    this.enqueuedAt.clear();
    this.awaiting.clear();
    this.inProcess.clear();
    this.attempts.clear();
  }

  /** Appends dead letters, dropping the oldest beyond maxDeadLetterSize */
  private addDead(items: T[]): void {
    this.dead.push(...items);
    const excess = this.dead.length - this.maxDeadLetterSize;
    if (excess > 0)
      this.dead.splice(0, excess);
  }

  /** Puts an item awaiting a retry back in the queue, as its timer firing did */
  private resumeRetry(id: ItemID): void {
    const awaiting = this.awaiting.get(id);
    if (!awaiting)
      return;
    this.awaiting.delete(id);
    this.insertRetry(awaiting.item);
  }

  /** OrderedQueue.insertRetry: comparator order, or the front. Retried items have no enqueue time. */
  private insertRetry(item: T): void {
    this.queue.splice(this.comparator ? this.insertIndex(item, -1) : 0, 0, item);
  }

  private removeQueued(id: ItemID): boolean {
    const index = this.indexOf(id);
    if (index < 0)
      return false;
    this.queue.splice(index, 1);
    this.enqueuedAt.delete(id);
    return true;
  }

  private indexOf(id: ItemID): number {
    return this.queue.findIndex(item => item.id === id);
  }

  /**
   * OrderedQueue._findInsertIndex: before the first item the comparator puts after this one, or
   * the back with emplace, or the front. `skip` is the index of the item's old copy, which is
   * removed before inserting.
   */
  private insertIndex(item: T, skip: number): number {
    const remaining = this.queue.length - (skip >= 0 ? 1 : 0);
    if (!this.comparator)
      return this.emplace ? remaining : 0;
    let position = 0;
    for (let i = 0; i < this.queue.length; i++) {
      if (i === skip)
        continue;
      if (this.comparator(item, this.queue[i]) < 0)
        return position;
      position++;
    }
    return position;
  }
}
