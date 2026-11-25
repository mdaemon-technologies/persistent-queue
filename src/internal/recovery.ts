// Recovery: replays the journals over the checkpoint's snapshot, following ProcessQueue's own
// rules (process-queue's processQueue.ts and internal/orderedQueue.ts), to rebuild the snapshot
// to pass to ProcessQueue.deserialize.
import type { Item, ItemID, ItemState, Snapshot } from '@mdaemon/process-queue';
import { CorruptionError, describeValue } from './codec.js';
import { isCount, isItemID, isObject, isStoredItem, isTime, parseRecord, type JournalRecord } from './records.js';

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

const isOptionalTime = (value: unknown) => value === undefined || isTime(value);

/**
 * Checks the shape the fold relies on, and that no id is queued or in process twice.
 * ProcessQueue.deserialize checks the rest, such as the size limits, on the recovered snapshot.
 */
function checkSnapshot<T extends Item>(value: unknown, file: string): Snapshot<T> {
  const fail = (reason: string): never => { throw new CorruptionError(file, `the snapshot's ${reason}`); };
  if (!isObject(value) || !Array.isArray(value.queue))
    fail('queue is not an array');
  const snapshot = value as Record<string, unknown>;
  // An absent list is empty, as in ProcessQueue.deserialize, but null isn't absent
  const listOf = (name: string) => (snapshot[name] === undefined ? [] : snapshot[name]);
  for (const name of ['queue', 'inProcess', 'deadLetterQueue'] as const) {
    const list = listOf(name);
    if (!Array.isArray(list))
      fail(`${name} is not an array`);
    if (!(list as unknown[]).every(isStoredItem))
      fail(`${name} holds an item without a valid id, or nested too deeply`);
  }
  // The fold keys items by id, so a duplicate would vanish before deserialize could reject it
  const ids = new Set<unknown>();
  for (const item of [...(snapshot.queue as Item[]), ...(listOf('inProcess') as Item[])]) {
    if (ids.has(item.id))
      fail(`id ${describeValue(item.id)} appears twice`);
    ids.add(item.id);
  }
  const itemState = listOf('itemState');
  if (!Array.isArray(itemState))
    fail('itemState is not an array');
  for (const entry of itemState as unknown[]) {
    const ok = isObject(entry) && isItemID(entry.id) &&
      (entry.attempts === undefined || isCount(entry.attempts)) &&
      isOptionalTime(entry.retryAt) && isOptionalTime(entry.enqueuedAt);
    if (!ok)
      fail(`itemState holds an invalid entry: ${describeValue(entry)}`);
  }
  return snapshot as unknown as Snapshot<T>;
}

/** The queue's state as the records describe it, changed by the rules ProcessQueue follows */
class QueueState<T extends Item> {
  /** Queued items ready to process, in order */
  private readonly queue = new OrderedItems<T>();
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
        this.queue.insert(item, null);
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
    const queue = [...awaiting, ...this.queue.values()];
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
    this.trimDead();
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
    const existing = this.queue.get(id);
    if (this.emplace && existing) {
      existing.item = item;
    } else {
      const before = this.insertionPoint(item, existing);
      this.queue.remove(id);
      this.queue.insert(item, before);
    }
    this.enqueuedAt.set(id, at);
  }

  private take(id: ItemID): void {
    this.resumeRetry(id);
    const item = this.queue.remove(id);
    if (!item)
      return;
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
    const item = this.leaveFailed(id, attempt);
    if (item)
      this.awaiting.set(id, { item, retryAt });
  }

  private requeue(id: ItemID, attempt: number): void {
    const item = this.leaveFailed(id, attempt);
    if (item)
      this.insertRetry(item);
  }

  /**
   * An in-process item failed `attempt` times, and leaves process to be tried again
   * @returns The item; undefined if it wasn't in process
   */
  private leaveFailed(id: ItemID, attempt: number): T | undefined {
    const item = this.inProcess.get(id);
    if (!item)
      return undefined;
    this.inProcess.delete(id);
    this.attempts.set(id, attempt);
    return item;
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
    this.queue.clear();
    this.enqueuedAt.clear();
    this.awaiting.clear();
    this.inProcess.clear();
    this.attempts.clear();
  }

  /** Appends dead letters, dropping the oldest beyond maxDeadLetterSize */
  private addDead(items: T[]): void {
    // A loop, not push(...items): a call with as many arguments as items overflows the stack
    for (const item of items)
      this.dead.push(item);
    // Trimmed in batches: removing from the front of a long array, one at a time, is slow
    if (this.dead.length > 2 * this.maxDeadLetterSize + 1024)
      this.trimDead();
  }

  /** Drops the oldest dead letters beyond maxDeadLetterSize */
  private trimDead(): void {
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
    this.queue.insert(item, this.comparator ? this.insertionPoint(item) : this.queue.first());
  }

  private removeQueued(id: ItemID): boolean {
    if (!this.queue.remove(id))
      return false;
    this.enqueuedAt.delete(id);
    return true;
  }

  /**
   * OrderedQueue._findInsertIndex: before the first item the comparator puts after this one, or
   * the back; without a comparator, the back with emplace, or the front. `skip` is the item's old
   * copy, which is removed before inserting.
   * @returns The entry to insert before, or null for the back
   */
  private insertionPoint(item: T, skip?: Entry<T>): Entry<T> | null {
    const { comparator } = this;
    if (!comparator)
      return this.emplace ? null : this.queue.first(skip);
    return this.queue.find(other => comparator(item, other) < 0, skip);
  }
}

interface Entry<T> {
  item: T;
  prev: Entry<T> | null;
  next: Entry<T> | null;
}

/**
 * Queued items in order: a linked list indexed by id, so taking or removing an item anywhere, or
 * adding one at either end, takes the same time however long the queue is
 */
class OrderedItems<T extends Item> {
  private head: Entry<T> | null = null;
  private tail: Entry<T> | null = null;
  private readonly entries = new Map<ItemID, Entry<T>>();

  get(id: ItemID): Entry<T> | undefined {
    return this.entries.get(id);
  }

  /** The first entry other than `skip`, or null if there is none */
  first(skip?: Entry<T>): Entry<T> | null {
    return this.head === skip ? (this.head?.next ?? null) : this.head;
  }

  /** The first entry other than `skip` whose item passes `test`, or null if there is none */
  find(test: (item: T) => boolean, skip?: Entry<T>): Entry<T> | null {
    for (let entry = this.head; entry; entry = entry.next) {
      if (entry !== skip && test(entry.item))
        return entry;
    }
    return null;
  }

  /** Inserts an item whose id isn't queued before `before`, or at the back for null */
  insert(item: T, before: Entry<T> | null): void {
    const prev = before ? before.prev : this.tail;
    const entry: Entry<T> = { item, prev, next: before };
    if (prev)
      prev.next = entry;
    else
      this.head = entry;
    if (before)
      before.prev = entry;
    else
      this.tail = entry;
    this.entries.set(item.id, entry);
  }

  /** Removes the item with the id, and returns it; undefined if none is queued */
  remove(id: ItemID): T | undefined {
    const entry = this.entries.get(id);
    if (!entry)
      return undefined;
    this.entries.delete(id);
    if (entry.prev)
      entry.prev.next = entry.next;
    else
      this.head = entry.next;
    if (entry.next)
      entry.next.prev = entry.prev;
    else
      this.tail = entry.prev;
    return entry.item;
  }

  clear(): void {
    this.head = null;
    this.tail = null;
    this.entries.clear();
  }

  /** The items, in order */
  values(): T[] {
    const items: T[] = [];
    for (let entry = this.head; entry; entry = entry.next)
      items.push(entry.item);
    return items;
  }
}
