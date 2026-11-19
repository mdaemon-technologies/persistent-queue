# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.1.0] - 2026-11-19

The first release: a durable, single-process job queue for Node, built on `@mdaemon/process-queue`. Items are processed by a worker, taken with `take()`, or both.

### Added
- `PersistentQueue`, the default export and a named one.
  - `PersistentQueue.open(options)` takes ProcessQueue's options plus `directory`, an optional `worker` and `paused`, recovers what the directory holds, and starts processing.
  - `add`, `addMany`, `remove`, `clear` and `clearDeadLetterQueue` resolve once their change is on disk.
  - Also: `has`, `size`, `getQueue`, `getInProcess`, `getDeadLetterQueue`, `pause`, `resume`, `onIdle`, `compact`, `close`, and `on`/`once`/`off` with ProcessQueue's events plus `fatal` and `compactionError`.
  - Types: `PersistentQueueOptions`, `PersistentQueueEvents`, `PersistentQueueListener`, `Lease`, `Item` and `ItemID`.
- A pull API:
  - `take()` and `takeMany(count)` hand out items as leases, once the take is on disk.
  - A lease's `ack()` marks its item done, and `release()` puts it back in the queue, past `maxSize` if needed.
  - A lease goes stale after `processingTimeout`, a `clear()`, or an earlier ack or release; it then resolves `false` and changes nothing.
  - Taken items count toward `concurrency`. A queue without a worker is pull-only. An item taken when the queue stopped is back in the queue when it reopens.
- At-least-once delivery. A worker runs only once its start is on disk, and gets a copy of the item. An interrupted item runs again after a crash, and one whose completion reached the disk never does.
- A visibility timeout: an item whose worker overruns `processingTimeout` is queued again, past `maxSize` if the queue filled meanwhile. A comparator that throws as it goes back in is fatal, so the item is never lost.
- Items are stored as their JSON form; `add` rejects with a `TypeError` an item JSON can't encode, or whose JSON form has no valid id.
- Fail-stop: if writing to disk fails, no new worker starts, every pending and later call rejects with the error, `fatal` is emitted, and the queue closes.
- Compaction, on its own as the journal grows and on demand with `compact()`. A failed checkpoint write isn't fatal: it emits `compactionError` and is retried with backoff.
- `open` refuses, changing nothing: a directory open in another live process or in this one (`code: 'ELOCKED'`), damaged files (`code: 'ECORRUPT'`), and files in a newer format. A directory holding more than `maxSize` items opens with them all; new adds are refused (or, with `drop-oldest`, evict the oldest item) until it drains.
- `FORMAT_VERSION`, the version of the on-disk format (1): a checksummed write-ahead journal and checkpoints, described in the README.
- ES module and CommonJS bundles with the same named exports, and type declarations. Node 20 or later. `@mdaemon/process-queue` (3.1 or later) is a runtime dependency, not bundled.

[0.1.0]: https://github.com/mdaemon-technologies/persistent-queue/tree/main
