import type ProcessQueue from '@mdaemon/process-queue';
import type { Item, ItemID, OverflowStrategy, Snapshot } from '@mdaemon/process-queue';
import type { JournalRecord } from './records.js';
export interface LimitOptions<T extends Item = Item> {
    maxSize: number;
    overflowStrategy: OverflowStrategy;
    emplace: boolean;
    comparator?: (a: T, b: T) => number;
    /** Reports an item being admitted that an add during its eviction evicted, as 'removed' does */
    onEvictIncoming?: (item: T) => void;
}
export declare class QueueLimits<T extends Item> {
    private readonly queue;
    private readonly options;
    /** Ids awaiting a retry; one that is queued or in process has since fired, and is dropped when seen */
    private readonly awaiting;
    /**
     * Queued ids in the order they arrived, the earliest first, for drop-oldest. The records that
     * take an id out of the queue (take, delete, dead, clear) remove it, but not at once for every
     * one: ProcessQueue takes all expired items out, then emits 'expired' for each, so a listener
     * can see ids here that are gone. The queued ids not here are retries that re-entered with no
     * record.
     */
    private readonly arrivals;
    /**
     * Ids oldest() found gone from the queue with their records still to come: expired items, as
     * ProcessQueue takes every expired item out, then emits 'expired' for each
     */
    private readonly gone;
    /** A retry was seen back in the queue or in process, with no record: it may have no arrival */
    private refired;
    /**
     * The items admit() is evicting for, which aren't queued yet, the earliest first. They count as
     * queued, so an add by a 'removed' listener finds the queue full, as it would in ProcessQueue,
     * which emits 'removed' once the new item is in; one of the same id finds room, as an update
     * would; and with nothing else queued, one evicts the earliest, as ProcessQueue's would.
     */
    private readonly incoming;
    /** The items being admitted that were evicted so, not to be queued */
    private readonly evictedIncoming;
    /**
     * Counts the records that move items in the queue's order, as ProcessQueue counts its changes:
     * place() tells from it that the comparator made one. Updating an item in place, a retry or a
     * dead letter leaving process, an ack or clearing the dead letters doesn't count.
     */
    private changes;
    constructor(queue: ProcessQueue<T>, options: LimitOptions<T>);
    /**
     * Whether admit() is evicting for an item not yet queued. ProcessQueue evicts once the new item
     * is in, so the queue is neither empty nor idle meanwhile, whatever it emits.
     */
    get evicting(): boolean;
    /**
     * Whether an item admit() let in was evicted meanwhile, by an add while it evicted for it: then
     * it isn't to be queued. Asked once, for the item admit() was given.
     */
    wasEvicted(item: T): boolean;
    /** The items being admitted, and not evicted */
    private admitting;
    /**
     * Sets the state a recovered snapshot implies, as ProcessQueue.deserialize's restore does with a
     * worker: interrupted items join the ready ones, and arrive in snapshot order with emplace or a
     * comparator, newest-first otherwise.
     */
    restore({ queue, inProcess, itemState }: Snapshot<T>): void;
    /** Follows the queue's changes, from the records recordEvents writes */
    observe(record: JournalRecord): void;
    /**
     * Decides whether an item may go to queueItem. For a new item when the queue is full: throws
     * for 'reject', returns false for 'drop-newest', and for 'drop-oldest' removes the oldest queued
     * item first: with nothing else queued, the earliest item being admitted, which wasEvicted() then
     * reports (or returns false if only retries fill the queue). An id in process or awaiting a
     * retry, and an update, are left to queueItem, which never overflows on them.
     * @throws Whatever the comparator throws, before anything is evicted
     */
    admit(item: T): boolean;
    /**
     * Runs the comparator over the queue as ProcessQueue's queueItem will to place the item, passing
     * over the item to be evicted. ProcessQueue places an item before it evicts, so a comparator that
     * throws, or changes the queue, leaves the rest of it as it was; here, too, it throws before
     * anything is evicted.
     */
    private place;
    /** Queued items plus those awaiting a retry, which hold their places, and those being admitted */
    private count;
    private isAwaiting;
    /**
     * The earliest-arrived queued item. A retry that re-entered the queue with no record has no
     * known arrival, so it arrives now, as the newest. Finding those takes a scan of the queue, done
     * only after count() saw such a retry (every one awaiting is checked before an eviction), not
     * for every eviction.
     */
    private oldest;
    /**
     * Whether the id left the queue, but the record of that is still to come: an item that expired
     * with the one a listener is handling 'expired' for
     */
    removalPending(id: ItemID): boolean;
    /** Whether the id is queued or in process */
    present(id: ItemID): boolean;
    /** The id arrives now: the newest */
    private arrive;
    private leave;
}
