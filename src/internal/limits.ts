// maxSize and overflowStrategy, enforced outside ProcessQueue. The inner queue has no limit, so the
// wrapper can queue a timed-out item again even when the queue filled while it ran (ProcessQueue
// has no way to queue one item past its limit). For everything else, QueueLimits admits, refuses
// and evicts as ProcessQueue's queueItem does (processQueue.ts, and OrderedQueue's arrivals).
import type ProcessQueue from '@mdaemon/process-queue';
import type { Item, ItemID, OverflowStrategy, Snapshot } from '@mdaemon/process-queue';
import type { JournalRecord } from './records.js';

export interface LimitOptions<T extends Item = Item> {
  maxSize: number;
  overflowStrategy: OverflowStrategy;
  emplace: boolean;
  comparator?: (a: T, b: T) => number;
}

export class QueueLimits<T extends Item> {
  /** Ids awaiting a retry; one that is queued or in process has since fired, and is dropped when seen */
  private readonly awaiting = new Set<ItemID>();
  /**
   * Queued ids in the order they arrived, the earliest first, for drop-oldest. The records that
   * take an id out of the queue (take, delete, dead, clear) remove it, but not at once for every
   * one: ProcessQueue takes all expired items out, then emits 'expired' for each, so a listener
   * can see ids here that are gone. The queued ids not here are retries that re-entered with no
   * record.
   */
  private readonly arrivals = new Set<ItemID>();
  /**
   * Ids oldest() found gone from the queue with their records still to come: expired items, as
   * ProcessQueue takes every expired item out, then emits 'expired' for each
   */
  private readonly gone = new Set<ItemID>();
  /** A retry was seen back in the queue or in process, with no record: it may have no arrival */
  private refired = false;
  /**
   * The ids of the items admit() is evicting for, which aren't queued yet. They count as queued, so
   * an add by a 'removed' listener finds the queue full, as it would in ProcessQueue, which emits
   * 'removed' once the new item is in; and one of the same id finds room, as an update would.
   */
  private readonly incoming: ItemID[] = [];

  constructor(private readonly queue: ProcessQueue<T>, private readonly options: LimitOptions<T>) {}

  /**
   * Whether admit() is evicting for an item not yet queued. ProcessQueue evicts once the new item
   * is in, so the queue is neither empty nor idle meanwhile, whatever it emits.
   */
  get evicting(): boolean {
    return this.incoming.length > 0;
  }

  /**
   * Sets the state a recovered snapshot implies, as ProcessQueue.deserialize's restore does with a
   * worker: interrupted items join the ready ones, and arrive in snapshot order with emplace or a
   * comparator, newest-first otherwise.
   */
  restore({ queue, inProcess = [], itemState = [] }: Snapshot<T>): void {
    const retrying = new Set(itemState.filter(state => state.retryAt !== undefined).map(state => state.id));
    const ready = [...inProcess, ...queue.filter(item => !retrying.has(item.id))];
    retrying.forEach(id => this.awaiting.add(id));
    const byArrival = this.options.emplace || this.options.comparator ? ready : [...ready].reverse();
    byArrival.forEach(item => this.arrive(item.id));
  }

  /** Follows the queue's changes, from the records recordEvents writes */
  observe(record: JournalRecord): void {
    switch (record.op) {
      case 'put': {
        const { id } = record.item;
        this.awaiting.delete(id);
        // An in-place update keeps its arrival; anything else arrives now
        if (!(this.options.emplace && this.arrivals.has(id)))
          this.arrive(id);
        break;
      }
      case 'requeue':
        this.arrive(record.id);
        break;
      case 'retry':
        this.awaiting.add(record.id);
        break;
      case 'take':
        record.ids.forEach(id => this.leave(id));
        break;
      case 'delete':
        // An expired item's, though a listener queued its id again in the meantime: the item queued
        // now has arrived since
        if (!(this.queue.has(record.id) || this.queue.isProcessing(record.id)))
          this.leave(record.id);
        break;
      case 'dead':
        this.leave(record.item.id);
        break;
      case 'clear': {
        // Written before the queue is cleared: the ids no longer queued then are expired items whose
        // delete records are still to come, which a listener may queue again meanwhile
        const pending = [...this.arrivals, ...this.gone].filter(id => !this.queue.has(id) && !this.queue.isProcessing(id));
        this.awaiting.clear();
        this.arrivals.clear();
        this.gone.clear();
        pending.forEach(id => this.gone.add(id));
        break;
      }
    }
  }

  /**
   * Decides whether an item may go to queueItem. For a new item when the queue is full: throws
   * for 'reject', returns false for 'drop-newest', and for 'drop-oldest' removes the oldest queued
   * item first (or returns false if only retries fill the queue). An id in process or awaiting a
   * retry, and an update, are left to queueItem, which never overflows on them.
   * @throws Whatever the comparator throws, before anything is evicted
   */
  admit(item: T): boolean {
    // `awaiting` may still hold retries that have since re-entered, never too few: under the limit
    // by this count, there is room, and neither the lookups below nor count()'s pass over every
    // retry is needed
    if (this.queue.length() + this.awaiting.size + this.incoming.length < this.options.maxSize)
      return true;
    const { id } = item;
    if (this.incoming.includes(id) || this.queue.isProcessing(id) || this.isAwaiting(id) || this.queue.has(id))
      return true;
    if (this.count() < this.options.maxSize)
      return true;
    switch (this.options.overflowStrategy) {
      case 'reject':
        throw new Error('Queue size limit reached');
      case 'drop-newest':
        return false;
      case 'drop-oldest': {
        const oldest = this.oldest();
        if (oldest === undefined)
          return false;
        this.place(item, oldest);
        this.incoming.push(id);
        try {
          this.queue.removeFromQueue(oldest);
        } finally {
          this.incoming.pop();
        }
        return true;
      }
    }
  }

  /**
   * Runs the comparator over the queue as ProcessQueue's queueItem will to place the item, passing
   * over the item to be evicted. ProcessQueue places an item before it evicts, so a comparator that
   * throws leaves the queue as it was; here, too, it throws before anything is evicted.
   */
  private place(item: T, evicting: ItemID): void {
    const { comparator } = this.options;
    if (!comparator)
      return;
    for (const other of this.queue) {
      if (other.id !== evicting && comparator(item, other as T) < 0)
        return;
    }
  }

  /** Queued items plus those awaiting a retry, which hold their places, and those being admitted */
  private count(): number {
    this.awaiting.forEach(id => this.isAwaiting(id));
    return this.queue.length() + this.awaiting.size + this.incoming.length;
  }

  private isAwaiting(id: ItemID): boolean {
    if (!this.awaiting.has(id))
      return false;
    // Its timer fired: it is queued (or taken) again
    if (this.queue.has(id) || this.queue.isProcessing(id)) {
      this.awaiting.delete(id);
      this.refired = true;
      return false;
    }
    return true;
  }

  /**
   * The earliest-arrived queued item. A retry that re-entered the queue with no record has no
   * known arrival, so it arrives now, as the newest. Finding those takes a scan of the queue, done
   * only after count() saw such a retry (every one awaiting is checked before an eviction), not
   * for every eviction.
   */
  private oldest(): ItemID | undefined {
    // Both checks, as a scan that finds nothing to do changes nothing: the size alone can't tell,
    // since a gone id still here makes up for a retry missing
    if (this.refired || this.arrivals.size < this.queue.length()) {
      this.refired = false;
      for (const { id } of this.queue.getQueue()) {
        if (!this.arrivals.has(id))
          this.arrive(id);
      }
    }
    for (const id of this.arrivals) {
      if (this.queue.has(id))
        return id;
      // Gone, and its record not yet seen (an expired item): no longer queued, so never oldest
      this.arrivals.delete(id);
      this.gone.add(id);
    }
    return undefined;
  }

  /**
   * Whether the id left the queue, but the record of that is still to come: an item that expired
   * with the one a listener is handling 'expired' for
   */
  removalPending(id: ItemID): boolean {
    return (this.arrivals.has(id) || this.gone.has(id)) && !this.queue.has(id) && !this.queue.isProcessing(id);
  }

  /** The id arrives now: the newest */
  private arrive(id: ItemID): void {
    this.gone.delete(id);
    this.arrivals.delete(id);
    this.arrivals.add(id);
  }

  private leave(id: ItemID): void {
    this.awaiting.delete(id);
    this.arrivals.delete(id);
    this.gone.delete(id);
  }
}
