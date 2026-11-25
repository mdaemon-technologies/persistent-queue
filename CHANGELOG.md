# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [1.0.0] - 2026-11-19

The first release published from GitHub. It fixes what a security review of 0.1.0 found: inputs and directories that could stop a queue for good, or let another local user read or change it. Some of the fixes change behavior, listed under Changed.

### Added
- A `trust` option to `open`, for containers and volumes whose owners and modes the new directory checks (`EINSECURE`) refuse. `owners` lists user ids whose directories count as root's: a volume another user owns, mounted into a container that runs as root, or 65534, as a user namespace (Flatpak, rootless Podman, LXC) shows the owners it doesn't map. `groups` lists group ids whose write permission is accepted, for a Kubernetes `fsGroup`, whose default policy makes a volume's directories 2770 on each mount. `everyone` accepts directories every user can write, such as a Kubernetes `emptyDir`. A queue directory root owns is accepted when this user writes it through permission `trust` accepts. A bad value, or a name it has no exception for, is a `TypeError`. Types: `DirectoryTrust`.
- A `tornWrite` event, emitted once just after `open` resolves, with the journal, the offset where its torn end began and the bytes left out, when the newest journal ended in a torn write that `open` left out. The journal is deleted by then, its records in the new checkpoint. Type: `TornWrite`.

### Changed
- The on-disk format is now 2 (`FORMAT_VERSION` is `2`). The checkpoint holds a header record, then one record per queued item, item in process, dead letter and itemState entry, instead of the whole queue on one line. The journals don't change.
  - 1.0.0 opens directories written by 0.1.0 (format 1), and its `open` rewrites their checkpoint in format 2. After that, 0.1.0 refuses them: with `ECORRUPT`, or, for an empty queue, as written in a newer format.
  - In 0.1.0 directories, items nested up to 512 levels deep are read. A deeper item, a journal line over 65 MiB, or a checkpoint item too long for one as a put record, is damage (`ECORRUPT`), and nothing is changed; 0.1.0 accepted them. A journal line over 65 MiB at the very end of the newest journal is taken for a torn write.
- `add` and `addMany` reject with a `TypeError` an item nested more than 64 levels deep, or whose JSON is over 64 MiB.
- `open` refuses, on Linux and macOS, a directory another user owns, or one that other users can write, with `code: 'EINSECURE'`, unless `trust` says otherwise. Run `chmod go-w` on it, or use another directory. Windows isn't checked. This includes 0.1.0 directories made under umask 002 (mode 0775), and file systems without real modes, such as WSL's `/mnt/c`. A directory given as a link is resolved once, and that directory is checked and used. A path another user could change between the check and its use is refused too, so it can't be pointed at another of the user's directories: one through a directory another user owns, through a directory every user can write without the sticky bit, through another user's entry in a sticky one such as `/tmp`, or through a link another user owns in a directory other users can write (macOS, unlike Linux, follows such a link in `/tmp`). The path is checked before the directory is made, again after, and then where it leads; and a directory being synced is opened so that a FIFO in its place can't hang `open`. ACLs aren't checked.
- `open` refuses a directory that holds other files but no queue, with `code: 'ENOTQUEUE'`. A new queue goes in a new or empty directory; `.DS_Store`, `Thumbs.db`, `desktop.ini`, `lost+found`, `.gitkeep`, `.keep` and `.gitignore` don't count, and locks (`lock.<token>`, or 0.1.0's `lock`) and a `checkpoint.tmp` with nothing else are taken for what a crashed first open left. A refused directory is left as it was, lock files included.
- `open` refuses a checkpoint, journal or lock that isn't a regular file (a link or a FIFO, say), with `code: 'ECORRUPT'`.
- The queue creates its files readable and writable by their owner only (0600), and the directories it makes usable by their owner only (0700), whatever the umask.
- A dead letter's journal record keeps the first 1,024 characters of its error message, and a `take` of a large batch is recorded as several records, so no record line passes the format's 65 MiB limit.
- Writing records takes less time, and the bytes written are the same:
  - the CRC-32 of each record line is Node's native `zlib.crc32` where Node has it (20.15 and later), about 8 times faster than the JavaScript one, which Node 20.0 to 20.14 still use;
  - `add` and `addMany` encode each item as JSON once, not twice, unless there is a comparator (which may change an item as it places it), and build each line in one buffer;
  - the records written together share one promise, rather than one each.
- `add` and `addMany` no longer scan the queue for the item's id while the queue holds fewer than `maxSize` items, counting those awaiting a retry.
- With `drop-oldest`, a full queue finds its oldest item without going through the whole queue, because arrivals are kept in order. Adding 20,000 items to a full queue of 20,000 took 23 seconds, and now takes about 0.3. Which item is evicted doesn't change.
- Each open writes a lock file of its own, `lock.<token>`, rather than one `lock` file. It holds `<pid> <token> <start>`, then `held` once that open has the directory. `<start>` is when the process started, on the monotonic clock.
  - An open has the directory only if none of the other locks is live. A lock with this process's pid and start belongs to another of its threads. One with this pid but another start, or with none (as 0.1.0 wrote), is from before a restart, and is stale. Stale locks are removed by the open that gets the directory, if they can be; one that can't be is left, and found stale again by the next open.
  - Opens at the same instant back off for a random time, and one that still finds others contending after 6 tries (up to 310 ms of waits) fails with `ELOCKED`, saying the directory `is being opened` in that process. One that finds an open that has the directory fails at once.
  - Lock content that stays unreadable is waited on for about 5 seconds, as before, but only once per open, and the lock files are read together. A lock that can't be opened for now on Windows (`EPERM` while it is being deleted, `EBUSY` while another program has it open) is read again too, for about 5 seconds.
  - Removing a lock file that another program, such as a virus scanner, has open (`EPERM` or `EBUSY` on Windows) is tried again for about 5 seconds. An open that fails, or backs off, and still can't remove its own lock file counts it as stale from then on, as `close()` already did, so the process can open the directory again; one that backs off goes on trying, rather than failing with `EPERM`.
  - An open whose lock was taken for stale while it was empty (the open stalled for 5 seconds between creating and writing it), and removed, writes it again before it has the directory, so no other open can have the directory too. It reads its lock back to tell, as Node 20 on Windows still lists a deleted file that another program has open. And a lock found stale because it stayed unreadable is read again at every check, so an open that backed off never removes it once its open has written it. A try that lost its lock this way isn't counted, so on the last one too the open looks again, and its error names the open that has the directory, not the last one it backed off from, or itself. If its lock keeps being removed, as only something deleting lock files could do, it gives up after 12 tries with `ELOCKED`, saying its lock file kept being removed, and with no `pid`.
  - 1.0.0 treats a live 0.1.0 `lock` as held, but 0.1.0 doesn't look for 1.0.0's locks, so don't run both on one directory.
- The journal writes and syncs at most 1 MiB of records at a time (a longer record goes alone), so a crash can damage only that much of its end. Changes made together share an fsync as before, up to 1 MiB of them.
- While `close()` waits for running workers, the queue's methods still work, so a worker can add a follow-up job; `resume()`, `compact()` and `onIdle()` refuse, and `take()` finds nothing. They all threw, so the worker failed, and with the default `maxRetries: 0` its item went to the dead letter queue.
- After a disk failure, `fatal` is the only event emitted. ProcessQueue's events after it described changes that weren't saved: a worker the failure stopped was reported as `error` and `failed`, though it runs again after a restart.
- `npm run pub` is gone: from 1.0.0, releases are published by the GitHub workflow.
- `@mdaemon/process-queue` 3.2 or later is required (was 3.1). Its queue no longer slows down as it grows: adding n items and draining them was quadratic, and with a `ttl` draining 20,000 items took about 9 seconds rather than 17 ms. It also fixes a failed item being held nowhere while a `retryDelay` function ran. With 3.1, a `retryDelay` function that added its failing item again had the add accepted, and a compaction while that copy ran wrote the id twice, so the directory could never be opened again (`ECORRUPT`); with 3.2 the add returns `false`.

### Security
- An item nested about 1,330 to 1,700 levels deep was accepted, then made every compaction, `close()` and `open()` fail. The queue could never be reopened, and its journal grew without limit. Such items are now refused, and checkpoints no longer copy the queue.
- In a directory another user could write, `open` followed what was planted there:
  - a link in place of `checkpoint.tmp` made it overwrite the link's target with queue data;
  - a FIFO in place of a queue file hung `open`, and a link to `/dev/zero` filled the memory.

  Such directories are now refused. Every file the queue writes is created new (`O_EXCL`), so a planted link is never written through: a leftover `checkpoint.tmp` is removed first, and anything else in the way makes `open` fail. Only regular files are read, without following links, a chunk at a time, and no record line longer than a reader accepts is ever written.
- New files took their mode from the umask, which usually let every local user read the items and the dead letters' error messages.
- A lock file holding a pid that process.kill refuses (2^31 or more) counted as held by a live process, so the directory stayed locked for good. Such a lock is now taken over at once; content that isn't a pid of up to 2^32 − 1 is unreadable, and is taken over after about 5 seconds, as before.
- Releases are built and published by a workflow that installs an exact npm version, rather than `npm@latest`, keeps no Git credentials after checkout, and doesn't use the npm cache.

### Fixed
- A queue whose JSON passed about 512 MiB, V8's longest string, could never be checkpointed or reopened. Files are now written and read 1 MiB at a time.
- Reopening a directory with 150,000 or more dead letters, or as many old journal files, overflowed the stack, and so did a disk failure with as many changes waiting to be written, which left their calls waiting for good.
- Replaying the journal took time in proportion to the square of its length: 100,000 adds took over 30 seconds. It now takes well under a second.
- A worker thread (`worker_threads`) could open a directory another thread of the same process had open: it took the thread's pid for one left from before a restart, and took the lock over. Both then wrote the same files. It is now refused with `ELOCKED`.
- Two processes or threads taking over the same dead process's lock at the same instant could both succeed, and both then wrote the same files: the second removed the lock the first had just written, by its name. Each open now has a lock file of its own, and no open removes another's while it is live.
- Each `onIdle()` call kept about 300 bytes until `close()`: 500,000 calls held 150 MiB.
- A crash that lost an earlier part of the last write to the journal and kept a later part, as a disk or file system that doesn't order writes can, made `open` refuse the directory with `ECORRUPT`, though nothing in that write was acknowledged. Damage within the last 1 MiB of the newest journal is now a torn write, and left out with what follows it; damage there from a failing disk, to acknowledged records, is left out too.
- A worker whose take was still being written when `clear()` ran started anyway, on an item the clear had removed. It no longer starts.
- With `drop-oldest`:
  - an add whose comparator threw had already evicted the oldest item, durably. The comparator now runs first, and a throw evicts nothing, as in ProcessQueue;
  - a `removed` listener's add, while an item was evicted, found room, so the queue passed `maxSize`. The item being added now counts as queued, and the listener's add evicts for itself (the new item, if nothing else is queued), or, for the id being added, updates it, and its `clear()` clears it, then emits `empty` and `drain`, and adds after it find room, as in ProcessQueue. No `added` is emitted for a new item the listener cleared, replaced or evicted. A comparator that changes the queue's order is refused before anything is evicted, as ProcessQueue refuses it;
  - with a comparator, a reopened queue evicted its last item rather than its first: the limits didn't know of the comparator;
  - evicting the only queued item emitted `empty` and `drain` before the new item went in. ProcessQueue emits neither, and now neither does the queue.
- An item 0.1.0 accepted, of nearly the 65 MiB line limit, made the queue stop (`fatal`) whenever it failed for good, since its dead record with the error's message was too long to write. Such a record is now written without the message. Likewise, the retry record of an item whose id is nearly that long is written as queued again at once, which after a crash runs it without waiting for its retry time.
- With a worker, `Lease.release()` started the next item, and its `processing` and `expired` listeners ran, before the released item was back in the queue:
  - a listener's `compact()` saved the queue without the item, and deleted the journal holding its take, so a crash, or a disk failure writing the item's return, lost it;
  - a listener's `clear()` left the released item, which came back and ran;
  - a listener's `add` of the released id was overwritten by the release, though it resolved `true`.

  Those listeners now run once the item is back. A release emits no `paused` or `resumed` of its own.
- A compaction that was running when the journal failed went on to write its checkpoint and delete the old journals. Nothing more is written once the queue has failed.
- ProcessQueue takes every expired item out of the queue, then emits `expired` for each. An `expired` listener's `add` of an id expiring later in the same batch, whether or not it cleared the queue first, was recorded before that id's removal, so after a crash the item was gone, though the `add` had resolved `true`. The removal is now recorded first. With `drop-oldest`, the same order made the queue forget when the item arrived, and choose the wrong one to evict.
- A worker that rejected with a value `String()` can't convert (an object with no prototype, say) left its item in process for good, and with `concurrency: 1` the queue stopped. A comparator or `retryDelay` function throwing such a value, or returning one whose conversion to a number throws it, did the same, or lost the item from memory until a restart, or, when a retry's timer fired, crashed the process. And an error whose `message` couldn't be read or converted left its item a dead letter in memory but not on disk, so it ran again after a crash. Both now fail the item as any other error does.
- `take()` and `takeMany()` left the item they took in process with no lease, so nothing could ack or release it, when an `expired` listener had cleared the queue and added it during the take.
- A failed automatic compaction was tried again only once the journal had grown past its threshold again, so a queue that went quiet kept every journal; and its wait was measured on the wall clock, so setting the clock back stopped automatic compaction for as long. It is now tried again on a timer, after 1 second, then after waits that double, up to 1 minute, as the README said.
- `open` failed with `EACCES` for a directory whose parent the user can enter but not read (a root-owned parent with mode 0711, say), as it synced the parent even when the directory already existed. A parent that can't be read is now left unsynced.
- A journal holding an id that is no finite number (`1e400`, which JSON reads as `Infinity`) was accepted, and the next checkpoint wrote the id as `null`, so the directory could never be opened again. It is now damage (`ECORRUPT`), and nothing is changed.
- A 0.1.0 checkpoint with `null` in place of its in-process items, dead letters or item state failed with a `TypeError`, rather than as damage (`ECORRUPT`).
- A dead record whose error wasn't a string, as 0.1.0 wrote for an error whose `message` was a number or missing, made the directory unopenable (`ECORRUPT`), by 0.1.0 too. The error isn't read back, and is no longer checked.
- A worker run whose item timed out while its take was still being written (timers starved, or an fsync slower than `processingTimeout`) started anyway, alongside the item's next run, and its result was ignored. It no longer starts.
- Each failed compaction started a new journal before its checkpoint failed, so a disk that stayed full gained a journal file a minute. Each attempt now writes the checkpoint for the journal already started, however the queue changed meanwhile, until it is on disk; or, once the queue is smaller than that checkpoint, a fresh one, with a journal of its own, which a disk short of room may fit.
- A damaged checkpoint with no newline, a zero-filled one say, was kept in memory up to about 1.5 GiB before it was refused. Only a header that begins as 0.1.0's one-line checkpoint is read that far; any other is refused past a record line's 65 MiB.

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

[1.0.0]: https://github.com/mdaemon-technologies/persistent-queue/tree/main
[0.1.0]: https://www.npmjs.com/package/@mdaemon/persistent-queue/v/0.1.0
