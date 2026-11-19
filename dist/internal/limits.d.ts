import type ProcessQueue from '@mdaemon/process-queue';
import type { Item, OverflowStrategy, Snapshot } from '@mdaemon/process-queue';
import type { JournalRecord } from './records.js';
export interface LimitOptions {
    maxSize: number;
    overflowStrategy: OverflowStrategy;
    emplace: boolean;
    comparator?: unknown;
}
export declare class QueueLimits<T extends Item> {
    private readonly queue;
    private readonly options;
    /** Ids awaiting a retry; one that is queued or in process has since fired, and is dropped when seen */
    private readonly awaiting;
    /** When each queued item arrived, for drop-oldest */
    private readonly arrivals;
    private nextArrival;
    constructor(queue: ProcessQueue<T>, options: LimitOptions);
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
     * item first (or returns false if only retries fill the queue). An id in process or awaiting a
     * retry, and an update, are left to queueItem, which never overflows on them.
     */
    admit(item: T): boolean;
    /** Queued items plus those awaiting a retry, which hold their places */
    private count;
    private isAwaiting;
    /**
     * The earliest-arrived queued item. A retry that re-entered the queue with no record has no
     * known arrival, so it arrives now, as the newest.
     */
    private oldest;
    private arrive;
    private leave;
}
