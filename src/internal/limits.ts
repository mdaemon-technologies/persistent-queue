// maxSize and overflowStrategy, enforced outside ProcessQueue. The inner queue has no limit, so the
// wrapper can queue a timed-out item again even when the queue filled while it ran (ProcessQueue
// has no way to queue one item past its limit). For everything else, QueueLimits admits, refuses
// and evicts as ProcessQueue's queueItem does (processQueue.ts, and OrderedQueue's arrivals).
import type ProcessQueue from '@mdaemon/process-queue';
import type { Item, ItemID, OverflowStrategy, Snapshot } from '@mdaemon/process-queue';
import type { JournalRecord } from './records.js';

export interface LimitOptions {
  maxSize: number;
  overflowStrategy: OverflowStrategy;
  emplace: boolean;
  comparator?: unknown;
}

export class QueueLimits<T extends Item> {
  /** Ids awaiting a retry; one that is queued or in process has since fired, and is dropped when seen */
  private readonly awaiting = new Set<ItemID>();
  /** When each queued item arrived, for drop-oldest */
  private readonly arrivals = new Map<ItemID, number>();
  private nextArrival = 0;

  constructor(private readonly queue: ProcessQueue<T>, private readonly options: LimitOptions) {}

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
        this.leave(record.id);
        break;
      case 'dead':
        this.leave(record.item.id);
        break;
      case 'clear':
        this.awaiting.clear();
        this.arrivals.clear();
        break;
    }
  }

  /**
   * Decides whether an item may go to queueItem. For a new item when the queue is full: throws
   * for 'reject', returns false for 'drop-newest', and for 'drop-oldest' removes the oldest queued
   * item first (or returns false if only retries fill the queue). An id in process or awaiting a
   * retry, and an update, are left to queueItem, which never overflows on them.
   */
  admit(item: T): boolean {
    const { id } = item;
    if (this.queue.isProcessing(id) || this.isAwaiting(id) || this.queue.has(id))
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
        this.queue.removeFromQueue(oldest);
        return true;
      }
    }
  }

  /** Queued items plus those awaiting a retry, which hold their places */
  private count(): number {
    this.awaiting.forEach(id => this.isAwaiting(id));
    return this.queue.length() + this.awaiting.size;
  }

  private isAwaiting(id: ItemID): boolean {
    if (!this.awaiting.has(id))
      return false;
    // Its timer fired: it is queued (or taken) again
    if (this.queue.has(id) || this.queue.isProcessing(id)) {
      this.awaiting.delete(id);
      return false;
    }
    return true;
  }

  /**
   * The earliest-arrived queued item. A retry that re-entered the queue with no record has no
   * known arrival, so it arrives now, as the newest.
   */
  private oldest(): ItemID | undefined {
    let oldest: ItemID | undefined;
    let earliest = Infinity;
    for (const { id } of this.queue.getQueue()) {
      if (!this.arrivals.has(id))
        this.arrive(id);
      const arrival = this.arrivals.get(id)!;
      if (arrival < earliest) {
        earliest = arrival;
        oldest = id;
      }
    }
    return oldest;
  }

  private arrive(id: ItemID): void {
    this.arrivals.set(id, this.nextArrival++);
  }

  private leave(id: ItemID): void {
    this.awaiting.delete(id);
    this.arrivals.delete(id);
  }
}
