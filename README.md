# @mdaemon/persistent-queue

[![npm](https://img.shields.io/npm/v/@mdaemon/persistent-queue?color=blue)](https://www.npmjs.com/package/@mdaemon/persistent-queue)
[![license](https://img.shields.io/npm/l/@mdaemon/persistent-queue?color=green)](LICENSE)
[![node](https://img.shields.io/node/v/@mdaemon/persistent-queue)](https://nodejs.org)
[![install size](https://img.shields.io/npm/unpacked-size/@mdaemon/persistent-queue)](https://packagephobia.com/result?p=@mdaemon/persistent-queue)
[![CI](https://github.com/mdaemon-technologies/persistent-queue/actions/workflows/node.js.yml/badge.svg)](https://github.com/mdaemon-technologies/persistent-queue/actions/workflows/node.js.yml)

A durable, single-process job queue for Node. It keeps its jobs in memory in a [@mdaemon/process-queue](https://github.com/mdaemon-technologies/process-queue) `ProcessQueue`, appends every change to a write-ahead log on disk, and rebuilds the queue from that log after a crash.

## Install

```bash
npm install @mdaemon/persistent-queue
```

Items are processed by a worker, taken with `take()`, or both. Node only: it uses `node:fs`. It supports Node 20 and later. `@mdaemon/process-queue` 3.1 or later is a runtime dependency, installed with it.

## Usage

```ts
import PersistentQueue from '@mdaemon/persistent-queue';

interface Email { id: string; to: string; body: string }

const queue = await PersistentQueue.open<Email>({
  directory: './data/emails',
  worker: async email => { await send(email); },
  concurrency: 4,
  maxRetries: 5,
  retryDelay: attempt => 1000 * 2 ** attempt,
  processingTimeout: 60_000,
});

await queue.add({ id: 'welcome-42', to: 'a@example.com', body: 'Hi' });  // resolves once it's on disk
await queue.close();  // waits for running workers, saves a checkpoint, releases the directory
```

With CommonJS, `require('@mdaemon/persistent-queue')` gives the class as `.default` and as `.PersistentQueue`.

## Guarantees

- **Durable changes.** `add`, `addMany`, `remove`, `clear` and `clearDeadLetterQueue` resolve once their change is on disk (fsync). Writes are grouped, so many changes share one fsync.
- **At-least-once delivery.** An item whose worker was interrupted by a crash runs again after the queue reopens. An item whose completion reached the disk never runs again. Workers should be idempotent.
- **The worker runs only once its start is on disk**, and gets a copy of the item.
- **ProcessQueue's features survive restarts:** id deduplication, priority order, concurrency, retries with backoff, the dead letter queue and TTLs, including retry counts, retry times and TTL clocks.
- **Visibility timeout.** An item whose worker runs longer than `processingTimeout` is queued again, as in SQS. The first run may still be going, which is another reason workers must be idempotent. A timed-out item is queued again even when the queue has filled to `maxSize` meanwhile, so it is never lost.
- **Fail-stop.** If writing to disk fails, the queue stops rather than go on with state it can't save. No new worker starts, every pending and later call rejects with the error, `fatal` is emitted, and the queue closes.

## API

### `PersistentQueue.open<T>(options)`

Opens the queue in `options.directory`, making the directory if needed, and recovers what it holds. It resolves to the queue, which starts processing unless `paused` is set. The options are ProcessQueue's, plus:

| Option | |
|---|---|
| `directory` | Required. The queue's directory. One process at a time may open it. |
| `worker(item)` | Processes an item, synchronously or by returning a promise. A failure (a throw or a rejection) is retried as `maxRetries` and `retryDelay` say, then the item goes to the dead letter queue. Without a worker, items are only taken with `take()` and `takeMany()`. |
| `paused` | Open paused: neither the worker nor `take()` gets items until `resume()`. |
| `concurrency`, `maxRetries`, `retryDelay`, `maxDeadLetterSize`, `ttl`, `processingTimeout`, `maxSize`, `overflowStrategy`, `comparator`, `emplace`, `onListenerError` | As in ProcessQueue. |

`open` rejects:
- with `code: 'ELOCKED'` (and the owner's `pid`) if another live process, or this one, has the directory open;
- with `code: 'ECORRUPT'` (and the file's `path`) if a file is damaged anywhere but at the very end, where a crash can leave a torn write;
- with ProcessQueue's own errors for invalid options;
- with an `Error` naming the directory, and the comparator's error as its `cause`, if the comparator throws while the queue is restored.

When `open` fails, it leaves what the directory holds unchanged. A directory holding more than `maxSize` items, as after lowering it, opens with them all. New adds are then refused (with `reject` or `drop-newest`) until the queue is below `maxSize`; with `drop-oldest`, each one evicts the oldest queued item instead, so the queue keeps its size until items are taken.

### Methods

| Method | |
|---|---|
| `add(item)` | Adds an item, or updates the queued item with its id. Resolves to `true`, or `false` if the id is in process or awaiting a retry, or the queue is full with `drop-newest`. Rejects if the queue is full with `reject`. |
| `addMany(items)` | Adds items in order, checking them all first. Resolves to one result per item. |
| `remove(id)` | Removes a queued item, or one awaiting a retry. Resolves to whether one was removed. |
| `clear()` | Empties the queue, the items in process and the retries; the dead letter queue stays. |
| `clearDeadLetterQueue()` | Empties the dead letter queue. |
| `has(id)`, `size()` | Whether an id is queued, and how many items are. Items in process or awaiting a retry don't count. |
| `getQueue()`, `getInProcess()`, `getDeadLetterQueue()` | Copies of the queued items (not those awaiting a retry, as in ProcessQueue), the items in process, and the dead letters. |
| `take()` | Takes the next item, as the worker would, and resolves to a lease once that is on disk; `undefined` if nothing is queued or the queue is paused. |
| `takeMany(count)` | Takes up to `count` items from the front of the queue, as one change. |
| `pause()`, `resume()` | Stop and start handing out new work, to the worker and to `take()`. Running workers and held leases go on. |
| `onIdle()` | Resolves when nothing is queued, in process or awaiting a retry. Rejects if the queue closes or fails first, since a stopped queue may never be idle, so handle the rejection. |
| `compact()` | Saves a checkpoint now and starts a new journal. This also happens on its own as the journal grows. |
| `close()` | Stops taking new work, waits for running workers, saves a checkpoint and releases the directory. |
| `on`, `once`, `off` | ProcessQueue's events (`added`, `processing`, `done`, `removed`, `expired`, `timeout`, `error`, `failed`, `empty`, `drain`, `paused`, `resumed`), plus `fatal(error)` and `compactionError(error)`. As in ProcessQueue, `on` and `once` registrations are separate, and `off` removes both. |

After `close()`, methods throw (or reject) with `Error('The queue is closed')`. After a disk failure, they throw or reject with that failure.

### Leases

`take()` and `takeMany()` give leases. A lease is `{ item, ack(), release() }`:
- `item` is a copy of the item.
- `ack()` marks the item done.
- `release()` puts it back in the queue. It counts no failure (ProcessQueue forgets the item's attempts), and goes in past `maxSize` if the queue filled meanwhile.

Both resolve to `true` once the change is on disk. They resolve to `false`, changing nothing, for a stale lease. A lease goes stale when it was already acked or released, when the queue was cleared, or after `processingTimeout`: the item is then queued again, as a worker's run would be, and may be taken by someone else.

Taken items count toward `concurrency`, as in ProcessQueue: while takers hold `concurrency` items, the worker starts none. `close()` doesn't wait for leases. An item still taken at a crash or a close is back in the queue when the queue next opens.

## Items

- **Items are stored as their JSON form.** `add` keeps `JSON.parse(JSON.stringify(item))`, so what the queue holds is what it can recover. A `Date` becomes a string, and properties that are `undefined` disappear. This happens at once, not only after a restart. `add` rejects with a `TypeError` an item JSON can't encode (a `BigInt`, a cycle), and one whose JSON form has no valid id (an `Infinity` id becomes `null`).
- **Don't change the items that event listeners receive.** They are the queue's own objects; the worker gets a copy.
- **What's on disk:** every item that passes through the queue, and, for each item that fails for good, the message of the error that failed it. Set the directory's permissions to match.

## Recipes

### Shutting down

```ts
process.once('SIGTERM', () => {
  // close() waits for running workers before it saves the checkpoint
  queue.close().then(() => process.exit(0), error => {
    console.error('Closing the queue failed; its journal still holds everything', error);
    process.exit(1);
  });
});
```

### When the disk fails

```ts
queue.on('fatal', error => {
  console.error('The disk failed, so the queue stopped', error);
  // The queue closes itself. Exit once it has, and let a supervisor restart the process: the
  // next open recovers everything that reached the disk.
  void queue.close().finally(() => process.exit(1));
});
```

### Idempotent workers

An item can run more than once: after a crash, or when its first run overran `processingTimeout`. Make the work safe to repeat, for example by recording what's done:

```ts
const worker = async (email: Email) => {
  // At-least-once: a crash after send() but before the queue records the completion sends it again
  if (await alreadySent(email.id))
    return;
  await send(email);
  await markSent(email.id);
};
```

### Retrying with backoff

```ts
const options = {
  maxRetries: 10,
  // 2 s, 4 s, 8 s ... capped at 5 minutes; retry counts and times survive a restart
  retryDelay: (attempt: number) => Math.min(300_000, 1000 * 2 ** attempt),
};
```

### Retrying the dead letters

`clearDeadLetterQueue()` empties the whole dead letter queue, including any item that failed after `getDeadLetterQueue()` returned.

```ts
const dead = queue.getDeadLetterQueue();
// Queue them first: a crash before the clear leaves them queued and dead, never lost
const requeued = await queue.addMany(dead);
// false means that id is already in process or awaiting a retry
if (requeued.every(Boolean))
  await queue.clearDeadLetterQueue();
```

### Backpressure

```ts
// With overflowStrategy: 'drop-newest', a full queue refuses new items rather than throw.
// add() is also false for an id already in process or awaiting a retry.
if (!(await queue.add(email)))
  tooBusy(email);
```

### Priorities

```ts
interface Job { id: string; priority: number }

const jobs = await PersistentQueue.open<Job>({
  directory: './data/jobs',
  worker: async job => { await run(job); },
  // Lower first; equal priorities keep their arrival order
  comparator: (a, b) => a.priority - b.priority,
});
```

### Adding many items quickly

Each awaited `add` waits for its own fsync. Changes made together share one:

```ts
// One fsync for the whole batch, rather than one per awaited add
await queue.addMany(batch);
// Concurrent adds share one too
await Promise.all(batch.map(email => queue.add(email)));
```

### Finishing the work, then closing

```ts
await queue.onIdle();  // rejects if the queue closes or fails first
await queue.close();
```

### Taking items yourself

A queue opened without a worker hands out items only through `take()`. Hold each lease no longer than `processingTimeout`, or the item goes back to the queue for someone else:

```ts
const emails = await PersistentQueue.open<Email>({ directory: './data/emails', processingTimeout: 60_000 });
for (;;) {
  const lease = await emails.take();
  if (!lease) {
    await sleep(1000);
    continue;
  }
  try {
    await send(lease.item);
    await lease.ack();
  } catch {
    // Back in the queue to be taken again; release() counts no failure, so there is no backoff
    await lease.release();
  }
}
```

## Behavior to know about

- **A rejected change may still be there.** If `add` rejects because the disk failed, the item may still have reached the disk, and may reappear when the queue reopens. As with any database, a failed write has an unknown outcome.
- **`close()` waits for running workers.** A worker that never settles keeps it waiting, and a worker that awaits `close()` deadlocks. `close()` rejects if it can't write its checkpoint; the directory still holds everything, and the lock is released.
- **A comparator that throws while a timed-out item is queued again** is fatal: ProcessQueue offers no way to dead-letter the item, and losing it would break at-least-once. Nothing records its release, so it runs again after a restart.
- **A crash ends without `close()`.** The next `open` takes over the dead process's lock, replays the journal, and runs interrupted items again.
- **A retry whose timer fired just before a crash,** before its worker started, re-enters the queue on recovery rather than at its old place.
- **With `drop-oldest`,** a retry that re-entered the queue on its own counts as the newest item when choosing what to drop. Dropping the only queued item can emit `empty` just before the new item's `added`.
- **Disks.** The queue relies on fsync.
  - On macOS, fsync doesn't flush the drive's own cache.
  - On Windows, a directory can't be fsynced, so directory changes rely on NTFS's journal.
  - Network file systems aren't supported, because the lock assumes one machine.

## Limits and performance

- **Every item lives in memory,** as in ProcessQueue. The disk holds a copy, not an overflow.
- **Each change appends one line to the journal.** The changes made in one tick, or while an fsync runs, share one `write` and one `fdatasync`. Throughput is bounded by the disk's fsync rate, divided among the changes that share each fsync.
- **Compaction rewrites the whole queue** as a new checkpoint and starts a new journal, deleting the old one:
  - when the journal passes 16 MiB or 100,000 records;
  - on `compact()`;
  - on every `open`.

  `close()` writes a final checkpoint too, and leaves only that. Taking the snapshot is synchronous, and takes time in proportion to the queue's size; writing it isn't synchronous. A failed automatic compaction is tried again after 1 second, then after waits that double, up to 1 minute.
- **Opening** reads the checkpoint and the journals since it, so it takes time in proportion to both.
- **A comparator inserts in O(n),** as in ProcessQueue.
- **One process per directory, on a local disk.**
  - A lock file left by a process that died is taken over.
  - Content that stays unreadable (a crash between creating the lock and writing it) is waited on for about 5 seconds first.
  - Two processes taking over the same dead process's lock at the same instant could both succeed.

## File format

`FORMAT_VERSION` (1) is the format's version, and a queue refuses a directory written in a newer one. The directory holds:

| File | Content |
|---|---|
| `checkpoint` | One record line: `{"format":1,"generation":<n>,"snapshot":<ProcessQueue snapshot>}` |
| `journal.<n>.log` | The changes since checkpoint `<n>`, one record line each |
| `lock` | `<pid> <random token>` of the process that has the directory open |
| `checkpoint.tmp` | A checkpoint being written; a leftover one is ignored and deleted |

**Record lines.** A record line is `<CRC-32 of the JSON, 8 lowercase hex digits> <JSON>\n`. The CRC is the IEEE one zlib uses, over the JSON's UTF-8 bytes.

**Journal records.** Each record is a JSON object with an `op`:

| `op` | Fields | Meaning |
|---|---|---|
| `put` | `item`, `at` | Queued or updated at time `at` (ms since the epoch). For an id in process, its release too: a timed-out item queued again. |
| `take` | `ids` | Started processing |
| `ack` | `id` | Finished |
| `ackAll` | | Every in-process item released (not written by this version) |
| `delete` | `id` | Removed, evicted or expired |
| `retry` | `id`, `attempt`, `retryAt` | Failed `attempt` times; waits until `retryAt` |
| `requeue` | `id`, `attempt` | Failed `attempt` times; queued again at once |
| `dead` | `item`, `error` | Failed for good, with the error's message |
| `release` | `id` | Released without being queued again (not written by this version) |
| `clear`, `clearDead` | | `clear()` and `clearDeadLetterQueue()` |

**Recovery.**
1. `open` loads checkpoint `<n>` and replays journals `<n>`, `<n+1>`, … in order, following ProcessQueue's own rules for where each item goes.
2. A gap in the journal numbers, or journals with no checkpoint, is corruption. Journal `<n>` itself may be missing when nothing follows it.
3. Only the newest journal's last line can be a torn write, cut short or zero-filled by a crash. It's left out. A damaged line anywhere else is corruption, and `open` refuses with `ECORRUPT` rather than guess.
4. The recovered queue then becomes checkpoint `<m>`, one above the highest number on disk, with a new journal `<m>`, and the older files are deleted.

Times in the files (`at`, `retryAt`, and the snapshot's `enqueuedAt` and `retryAt`) come from the machine's clock, so changing the clock moves TTLs and retries, as in ProcessQueue.

## Development

Building and testing needs Node 22.12 or later, because Vite and Vitest do.

```bash
npm ci
npm run lint         # ESLint with typescript-eslint's recommended rules: the source, tests, fixtures and smoke tests
npm run build        # Vite bundles dist/persistentQueue.{mjs,cjs}; TypeScript 7's tsc writes the .d.ts files
npm test             # tsc type-checks the source and tests, then Vitest runs src/**/*.test.ts with coverage thresholds
npm run test:smoke   # node:test smoke checks of the built bundles (smoke/)
```

TypeScript 7 is installed as `@typescript/native` and provides `tsc`. The `typescript` package is an alias of `@typescript/typescript6`, because typescript-eslint needs the TypeScript 6 API to parse the source.

Some tests read the built `dist/`, so run `npm run build` before `npm test` after changing the source. Among them, the fixtures in `test-types/` type-check the published declarations the way consumers use them: through the package's `exports` map, as ES module and CommonJS code under `nodenext` resolution, and under `bundler` resolution.

The crash tests run in two ways:
- `src/crash.test.ts` crashes generated workloads, on an in-memory file system, after any file operation, then checks the guarantees after recovery.
- `smoke/kill.cjs` kills a real process running the built bundle while it adds, then checks that every add it reported survived. It runs in Vitest and in the smoke suite.

`npm test` fails when coverage of `src/` drops below 95% of lines, functions and statements, or 90% of branches. The HTML report is written to `coverage/`.

CI runs the full suite on Node 22, 24 and 26 on Linux, and on Node 24 on Windows. The smoke suite in `smoke/` uses only `node:test` and the runtime dependencies, so CI also runs it on Node 20, where the toolchain cannot run, against the bundles built on Node 24.

## Changelog

See [CHANGELOG.md](CHANGELOG.md).

## License

Published under the [LGPL-2.1](LICENSE) license.

Published by **MDaemon Technologies, Ltd.**  
Simple Secure Email  
[https://www.mdaemon.com](https://www.mdaemon.com)
