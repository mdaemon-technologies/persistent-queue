// The options PersistentQueue.open takes, checked before anything touches the disk, and the form an
// item is stored in.
import ProcessQueue from '@mdaemon/process-queue';
import type { Item, ProcessQueueOptions } from '@mdaemon/process-queue';
import path from 'node:path';
// The public types, imported for their shape only: the published types mustn't load this module's
import type { DirectoryTrust, PersistentQueueOptions } from '../persistentQueue.js';
import { safeString } from './codec.js';
import { MAX_ITEM_BYTES, MAX_ITEM_DEPTH } from './format.js';
import { isCount, isItem, nestsWithin } from './records.js';

/** The options, checked, with their defaults */
export type Resolved<T extends Item> = {
  directory: string;
  worker?: (item: T) => Promise<void> | void;
  paused: boolean;
  maxSize: number;
  overflowStrategy: NonNullable<ProcessQueueOptions<T>['overflowStrategy']>;
  emplace: boolean;
  trust: DirectoryTrust;
  /** Passed to ProcessQueue as given */
  queueOptions: Omit<PersistentQueueOptions<T>, 'directory' | 'worker' | 'paused' | 'trust'>;
};

/** Checks the options before anything touches the disk; ProcessQueue checks its own */
export function resolveOptions<T extends Item>(options: PersistentQueueOptions<T>): Resolved<T> {
  if (typeof options !== 'object' || options === null)
    throw new TypeError('PersistentQueue: options must be an object');
  const { directory, worker, paused = false, trust = {}, ...queueOptions } = options;
  if (typeof directory !== 'string' || directory === '')
    throw new TypeError('PersistentQueue: options.directory must be a non-empty string');
  if (worker !== undefined && typeof worker !== 'function')
    throw new TypeError('PersistentQueue: options.worker must be a function when given');
  if (typeof trust !== 'object' || trust === null || Array.isArray(trust))
    throw new TypeError('PersistentQueue: options.trust must be an object when given');
  const unknown = Object.keys(trust).find(name => !['owners', 'groups', 'everyone'].includes(name));
  if (unknown !== undefined)
    throw new TypeError(`PersistentQueue: options.trust has no "${unknown}"; its exceptions are owners, groups and everyone`);
  const ids = (name: 'owners' | 'groups', kind: string): number[] => {
    const given: unknown = trust[name] ?? [];
    if (!Array.isArray(given) || !given.every(isCount))
      throw new TypeError(`PersistentQueue: options.trust.${name} must be an array of ${kind} ids, integers of 0 or more, when given`);
    return [...given];
  };
  const owners = ids('owners', 'user');
  const groups = ids('groups', 'group');
  const everyone: unknown = trust.everyone ?? false;
  if (typeof everyone !== 'boolean')
    throw new TypeError('PersistentQueue: options.trust.everyone must be a boolean when given');
  // ProcessQueue validates its options as it is constructed
  new ProcessQueue<T>({ ...queueOptions, worker });
  const { comparator, retryDelay } = queueOptions;
  if (comparator)
    // Converted here too: ProcessQueue compares the result with 0 outside any guard
    queueOptions.comparator = (a, b) => convertible(() => Number(comparator(a, b)));
  if (typeof retryDelay === 'function')
    queueOptions.retryDelay = attempt => convertible(() => Number(retryDelay(attempt)));
  return {
    directory: path.resolve(directory),
    worker,
    paused,
    // Copied: changing the object given later changes nothing
    trust: { owners, groups, everyone },
    maxSize: queueOptions.maxSize ?? 1000,
    overflowStrategy: queueOptions.overflowStrategy ?? 'reject',
    emplace: queueOptions.emplace ?? false,
    queueOptions,
  };
}

/**
 * Runs a user function ProcessQueue calls, rethrowing what it throws, unless String can't convert it
 * (an object with no prototype, say): that becomes an Error. ProcessQueue makes an Error of a
 * comparator's or retryDelay's throw with Error(String(value)), which would throw in turn, and leave
 * an item in process for good, lose it from memory, or, in a retry timer, crash the process.
 */
function convertible<V>(run: () => V): V {
  try {
    return run();
  } catch (error) {
    try {
      String(error);
    } catch {
      throw new Error(safeString(error));
    }
    throw error;
  }
}

/** An item as it is stored, and the JSON it was parsed from */
export interface Stored<T extends Item> {
  item: T;
  json: string;
}

/**
 * An item as it is stored: its JSON form, so the queue in memory and on disk always agree.
 * @throws {TypeError} If JSON can't encode it, its JSON form has no valid id, is over
 * MAX_ITEM_BYTES, or nests more than MAX_ITEM_DEPTH levels deep
 */
export function toStored<T extends Item>(item: T): Stored<T> {
  let json: string;
  try {
    json = JSON.stringify(item) ?? 'null';
  } catch (error) {
    throw new TypeError(`PersistentQueue: the item can't be stored as JSON: ${(error as Error).message}`, { cause: error });
  }
  if (Buffer.byteLength(json) > MAX_ITEM_BYTES)
    throw new TypeError(`PersistentQueue: the item's JSON is over ${MAX_ITEM_BYTES / 1024 / 1024} MiB`);
  // JSON.parse is iterative: it reads back whatever JSON.stringify wrote
  const stored: unknown = JSON.parse(json);
  if (!isItem(stored))
    throw new TypeError('PersistentQueue: an item must be an object whose JSON form has a valid id (a non-empty string or a finite number)');
  // Deeper items overflow the stack when copied: the queue could never be compacted, closed or opened again
  if (!nestsWithin(stored, MAX_ITEM_DEPTH))
    throw new TypeError(`PersistentQueue: the item is nested more than ${MAX_ITEM_DEPTH} levels deep`);
  return { item: stored as T, json };
}
