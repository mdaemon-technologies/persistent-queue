"use strict";
Object.defineProperties(exports, {
	__esModule: { value: true },
	[Symbol.toStringTag]: { value: "Module" }
});
// \0rolldown/runtime.js
var __create = Object.create;
var __defProp = Object.defineProperty;
var __getOwnPropDesc = Object.getOwnPropertyDescriptor;
var __getOwnPropNames = Object.getOwnPropertyNames;
var __getProtoOf = Object.getPrototypeOf;
var __hasOwnProp = Object.prototype.hasOwnProperty;
var __copyProps = (to, from, except, desc) => {
	if (from && typeof from === "object" || typeof from === "function") for (var keys = __getOwnPropNames(from), i = 0, n = keys.length, key; i < n; i++) {
		key = keys[i];
		if (!__hasOwnProp.call(to, key) && key !== except) __defProp(to, key, {
			get: ((k) => from[k]).bind(null, key),
			enumerable: !(desc = __getOwnPropDesc(from, key)) || desc.enumerable
		});
	}
	return to;
};
var __toESM = (mod, isNodeMode, target) => (target = mod != null ? __create(__getProtoOf(mod)) : {}, __copyProps(isNodeMode || !mod || !mod.__esModule || !__hasOwnProp.call(mod, "default") ? __defProp(target, "default", {
	value: mod,
	enumerable: true
}) : target, mod));
let _mdaemon_process_queue = require("@mdaemon/process-queue");
_mdaemon_process_queue = __toESM(_mdaemon_process_queue, 1);
let node_path = require("node:path");
node_path = __toESM(node_path, 1);
let node_fs_promises = require("node:fs/promises");
node_fs_promises = __toESM(node_fs_promises, 1);
let node_crypto = require("node:crypto");
// src/internal/crc32.ts
var TABLE = /* @__PURE__ */ new Uint32Array(256);
for (let n = 0; n < 256; n++) {
	let c = n;
	for (let k = 0; k < 8; k++) c = c & 1 ? 3988292384 ^ c >>> 1 : c >>> 1;
	TABLE[n] = c;
}
/** The CRC-32 of some bytes, as an unsigned 32-bit integer. */
function crc32(data) {
	let crc = 4294967295;
	for (let i = 0; i < data.length; i++) crc = TABLE[(crc ^ data[i]) & 255] ^ crc >>> 8;
	return (crc ^ 4294967295) >>> 0;
}
// src/internal/codec.ts
var NEWLINE = Buffer.from("\n");
var LF = 10;
var SPACE = 32;
var CRC_DIGITS = 8;
/**
* Encodes a value as one record line. Throws a TypeError for a value JSON cannot encode:
* undefined, a function or symbol, a BigInt, or a cycle.
*/
function encodeRecord(value) {
	let json;
	try {
		json = JSON.stringify(value);
	} catch (error) {
		throw new TypeError(`Cannot encode the record as JSON: ${error.message}`, { cause: error });
	}
	if (typeof json !== "string") throw new TypeError(`Cannot encode ${typeof value} as JSON`);
	const body = Buffer.from(json, "utf8");
	return Buffer.concat([
		Buffer.from(`${crc32(body).toString(16).padStart(8, "0")} `),
		body,
		NEWLINE
	]);
}
/**
* Damage that isn't a torn write: a bad record with more data after it, or a record or
* checkpoint whose content recovery can't use. Recovery must not guess, so it stops.
*/
var CorruptionError = class extends Error {
	path;
	code = "ECORRUPT";
	offset;
	record;
	constructor(path, reason, { offset, record } = {}) {
		const at = offset !== void 0 ? ` at byte ${offset}` : record !== void 0 ? ` at record ${record + 1}` : "";
		super(`${path} is corrupt${at}: ${reason}`);
		this.path = path;
		this.name = "CorruptionError";
		this.offset = offset;
		this.record = record;
	}
};
/**
* Decodes record lines. A torn write at the end (a last line with no newline, or a damaged last
* line) is left out, and validLength stops before it. A damaged line with anything after it
* throws CorruptionError. `path` names the file in errors.
*/
function decodeRecords(bytes, path) {
	const records = [];
	let offset = 0;
	while (offset < bytes.length) {
		const end = bytes.indexOf(LF, offset);
		if (end === -1) break;
		const record = parseLine(bytes.subarray(offset, end));
		if (!record.ok) {
			if (end + 1 === bytes.length) break;
			throw new CorruptionError(path, record.reason, { offset });
		}
		records.push(record.value);
		offset = end + 1;
	}
	return {
		records,
		validLength: offset
	};
}
function parseLine(line) {
	if (line.length <= 9 || line[CRC_DIGITS] !== SPACE) return {
		ok: false,
		reason: "not a record line"
	};
	const digits = Buffer.from(line.subarray(0, CRC_DIGITS)).toString("latin1");
	if (!/^[0-9a-f]{8}$/.test(digits)) return {
		ok: false,
		reason: "not a record line"
	};
	const body = line.subarray(9);
	if (crc32(body) !== parseInt(digits, 16)) return {
		ok: false,
		reason: "checksum mismatch"
	};
	try {
		return {
			ok: true,
			value: JSON.parse(Buffer.from(body).toString("utf8"))
		};
	} catch {
		return {
			ok: false,
			reason: "invalid JSON"
		};
	}
}
// src/internal/fileSystem.ts
/** The `code` of a Node file system error, or undefined. */
function errorCode(error) {
	const code = error?.code;
	return typeof code === "string" ? code : void 0;
}
/** Closes a handle after a failure, when its own errors no longer matter. */
async function closeQuietly(handle) {
	try {
		await handle.close();
	} catch {}
}
/** The FileSystem backed by node:fs, for a platform (process.platform by default). */
function createNodeFileSystem(platform = process.platform) {
	return {
		platform,
		async open(file, flags) {
			return wrapHandle(await node_fs_promises.default.open(file, flags));
		},
		async readFile(file) {
			return node_fs_promises.default.readFile(file);
		},
		readdir: (dir) => node_fs_promises.default.readdir(dir),
		async mkdir(dir) {
			const first = await node_fs_promises.default.mkdir(dir, { recursive: true });
			return first === void 0 ? void 0 : node_path.default.resolve(plainPath(first));
		},
		rename: (from, to) => node_fs_promises.default.rename(from, to),
		unlink: (file) => node_fs_promises.default.unlink(file),
		async syncDir(dir) {
			if (platform === "win32") return;
			const handle = await node_fs_promises.default.open(dir, "r");
			try {
				await handle.sync();
			} finally {
				await handle.close();
			}
		}
	};
}
/**
* A Windows long path (\\?\C:\dir, or \\?\UNC\server\share\dir), which fs.mkdir returns there, as
* the plain path callers build; other paths are unchanged.
*/
function plainPath(file) {
	return file.replace(/^\\\\\?\\UNC\\/, "\\\\").replace(/^\\\\\?\\/, "");
}
/** Adapts a node:fs FileHandle to FileHandle. */
function wrapHandle(handle) {
	return {
		async write(data) {
			for (let offset = 0; offset < data.length;) {
				const { bytesWritten } = await handle.write(data, offset, data.length - offset);
				if (bytesWritten <= 0) throw Object.assign(/* @__PURE__ */ new Error(`EIO: wrote 0 of ${data.length - offset} bytes`), { code: "EIO" });
				offset += bytesWritten;
			}
		},
		datasync: () => handle.datasync(),
		truncate: (length) => handle.truncate(length),
		size: async () => (await handle.stat()).size,
		close: () => handle.close()
	};
}
/** The FileSystem backed by node:fs. */
var nodeFileSystem = createNodeFileSystem();
// src/internal/format.ts
/**
* The version of the on-disk format: the checkpoint and journal files a queue directory holds.
* A queue only opens a directory written in a format it knows.
*/
var FORMAT_VERSION = 1;
// src/internal/layout.ts
/** The newest checkpoint: one record line holding { format, generation, snapshot } */
var CHECKPOINT = "checkpoint";
/** Where a checkpoint is written before it is renamed over CHECKPOINT; a leftover one is ignored */
var CHECKPOINT_TEMP = "checkpoint.tmp";
/** Holds the pid of the process that has the directory open */
var LOCK = "lock";
/** The journal of changes made after checkpoint `generation` */
var journalName = (generation) => `journal.${generation}.log`;
var JOURNAL = /^journal\.(0|[1-9]\d*)\.log$/;
/** The generations of the journals in a directory, oldest first. Other files are ignored. */
async function listJournals(fs, dir) {
	return (await fs.readdir(dir)).map((name) => JOURNAL.exec(name)?.[1]).filter((digits) => digits !== void 0).map(Number).filter(Number.isSafeInteger).sort((a, b) => a - b);
}
/**
* Creates a directory and any missing parents. A new directory's entry is in its parent, so the
* parent of each one created is synced; otherwise a crash could lose the directory, and every
* file in it, after their own data was synced. The parent of an existing directory is synced
* too: the process that made it may have died before syncing. On Windows, where syncDir does
* nothing, the next datasync of any file makes the directory durable.
*/
async function ensureDirectory(fs, dir) {
	const first = await fs.mkdir(dir);
	const resolved = node_path.default.resolve(dir);
	if (first === void 0) {
		await fs.syncDir(node_path.default.dirname(resolved));
		return;
	}
	const stop = node_path.default.dirname(node_path.default.resolve(first));
	for (let d = resolved; d !== stop && node_path.default.dirname(d) !== d; d = node_path.default.dirname(d)) await fs.syncDir(node_path.default.dirname(d));
}
// src/internal/checkpoint.ts
/** Rename errors that mean another program has the file open for a moment, on Windows */
var TRANSIENT_RENAME_ERRORS = /* @__PURE__ */ new Set([
	"EPERM",
	"EACCES",
	"EBUSY"
]);
/** Retry delays, about 1.6 seconds in all */
var RENAME_DELAYS = [
	10,
	20,
	40,
	80,
	160,
	320,
	500,
	500
];
var wait$1 = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
/**
* Replaces the checkpoint. It is written to a temp file and synced, renamed over the checkpoint,
* and then the directory is synced, so a crash at any point leaves the old checkpoint or the new
* one, both complete. Rejects, leaving the old checkpoint, if any step fails; a failed directory
* sync may leave the new one in place, but not yet durable. Callers run one at a time: two at
* once would share the temp file.
*/
async function writeCheckpoint(fs, dir, checkpoint, { sleep = wait$1 } = {}) {
	const temp = node_path.default.join(dir, CHECKPOINT_TEMP);
	const target = node_path.default.join(dir, CHECKPOINT);
	const line = encodeRecord({
		format: 1,
		generation: checkpoint.generation,
		snapshot: checkpoint.snapshot
	});
	try {
		const handle = await fs.open(temp, "w");
		try {
			await handle.write(line);
			await handle.datasync();
		} catch (error) {
			await closeQuietly(handle);
			throw error;
		}
		await handle.close();
		await renameWithRetry(fs, temp, target, sleep);
	} catch (error) {
		await fs.unlink(temp).catch(() => void 0);
		throw error;
	}
	await syncRename(fs, dir, target);
}
/**
* Makes a rename durable. Elsewhere that is a sync of the directory. Windows can't open a
* directory, but NTFS logs metadata changes in order and flushing any file flushes that log, so
* the renamed file itself is flushed.
*/
async function syncRename(fs, dir, target) {
	if (fs.platform !== "win32") return fs.syncDir(dir);
	const handle = await fs.open(target, "r+");
	try {
		await handle.datasync();
	} finally {
		await closeQuietly(handle);
	}
}
async function renameWithRetry(fs, from, to, sleep) {
	for (let attempt = 0;; attempt++) try {
		await fs.rename(from, to);
		return;
	} catch (error) {
		if (!(fs.platform === "win32" && TRANSIENT_RENAME_ERRORS.has(errorCode(error) ?? "")) || attempt >= RENAME_DELAYS.length) throw error;
		await sleep(RENAME_DELAYS[attempt]);
	}
}
/**
* Reads the checkpoint, or undefined if there is none. Throws CorruptionError for a damaged one
* (it is only ever renamed into place complete and synced), and an Error for one written in a
* newer format.
*/
async function readCheckpoint(fs, dir) {
	const file = node_path.default.join(dir, CHECKPOINT);
	let bytes;
	try {
		bytes = await fs.readFile(file);
	} catch (error) {
		if (errorCode(error) === "ENOENT") return void 0;
		throw error;
	}
	const { records, validLength } = decodeRecords(bytes, file);
	if (records.length !== 1 || validLength !== bytes.length) throw new CorruptionError(file, "a checkpoint is one complete record", { offset: validLength });
	return parseCheckpoint(records[0], file);
}
var isObject$2 = (value) => typeof value === "object" && value !== null && !Array.isArray(value);
function parseCheckpoint(record, file) {
	const invalid = (reason) => new CorruptionError(file, reason);
	if (!isObject$2(record)) throw invalid("the record is not an object");
	const { format, generation, snapshot } = record;
	if (typeof format === "number" && Number.isSafeInteger(format) && format > 1) throw new Error(`${file} was written in format ${format}, by a newer version of @mdaemon/persistent-queue; this version reads format 1`);
	if (format !== 1) throw invalid(`unknown format ${JSON.stringify(format)}`);
	if (typeof generation !== "number" || !Number.isSafeInteger(generation) || generation < 0) throw invalid(`invalid generation ${JSON.stringify(generation)}`);
	if (!isObject$2(snapshot)) throw invalid("the snapshot is not an object");
	return {
		generation,
		snapshot
	};
}
// src/internal/journal.ts
/**
* Reads a journal's records. A torn write at the end is left out, and `validLength` stops
* before it (so it is below `size`, the file's length); damage anywhere else throws CorruptionError.
*/
async function readJournal(fs, file) {
	const bytes = await fs.readFile(file);
	return {
		...decodeRecords(bytes, file),
		size: bytes.length
	};
}
/**
* Marks a promise as handled, so a caller that doesn't await it (an event listener, say) can't
* cause an unhandled rejection; a caller that does still sees the rejection.
*/
function handled$1(promise) {
	promise.catch(() => void 0);
	return promise;
}
var segment = (file, created) => ({
	file,
	chunks: [],
	waiters: [],
	created
});
/**
* Appends records to a journal with group commit: the records appended while a flush is running,
* or in the same tick, share one write and one datasync. Any failure stops the writer for good.
*/
var JournalWriter = class JournalWriter {
	fs;
	handle;
	/** The file being written first; later ones are rotations waiting their turn */
	segments;
	running = false;
	loop = Promise.resolve();
	closing;
	failed = false;
	error;
	fileBytes;
	fileRecords = 0;
	/** The newest append's promise */
	last = Promise.resolve();
	constructor(fs, handle, file, size) {
		this.fs = fs;
		this.handle = handle;
		this.segments = [segment(file)];
		this.fileBytes = size;
	}
	/**
	* Opens a journal for appending, creating it if it is missing, and syncs its directory so the
	* file's name is durable before any record in it is acknowledged (on Windows, the first datasync
	* makes it durable, as NTFS logs metadata changes in order). With `truncateTo` (readJournal's
	* validLength), a torn tail is cut off, durably, first.
	*/
	static async open(fs, file, { truncateTo } = {}) {
		const handle = await fs.open(file, "a");
		try {
			let size = await handle.size();
			if (truncateTo !== void 0 && size > truncateTo) {
				const repair = await fs.open(file, "r+");
				try {
					await repair.truncate(truncateTo);
					await repair.datasync();
				} finally {
					await closeQuietly(repair);
				}
				size = truncateTo;
			}
			await fs.syncDir(node_path.default.dirname(file));
			return new JournalWriter(fs, handle, file, size);
		} catch (error) {
			await closeQuietly(handle);
			throw error;
		}
	}
	/** The error that stopped the writer, if one did */
	get failure() {
		return this.error;
	}
	/** The size of the newest journal file, counting records not yet written */
	get bytes() {
		return this.fileBytes;
	}
	/** The records appended to the newest journal file since it was opened */
	get records() {
		return this.fileRecords;
	}
	/**
	* Adds a record. Resolves once it is on disk. Throws a TypeError at once, writing nothing, for a
	* value JSON cannot encode.
	*/
	append(record) {
		const line = encodeRecord(record);
		const refused = this.refusal();
		if (refused) return refused;
		const target = this.segments[this.segments.length - 1];
		const done = new Promise((resolve, reject) => target.waiters.push({
			resolve,
			reject
		}));
		target.chunks.push(line);
		this.fileBytes += line.length;
		this.fileRecords++;
		this.schedule();
		this.last = handled$1(done);
		return this.last;
	}
	/**
	* Resolves once every record appended so far is on disk; rejects with the failure that stopped
	* the writer. Batches settle in order, so the last append's promise stands for all of them.
	*/
	sync() {
		return this.failed ? handled$1(Promise.reject(this.error)) : this.last;
	}
	/**
	* Sends every later append to a new journal file. Resolves once the file exists (durably, except
	* on Windows, where its creation reaches the disk with the next datasync, before any record in
	* it is acknowledged). The
	* current file is finished (written, synced and closed) before the new one is created, so a
	* record in the new file on disk means the old one is complete. The new file must not exist:
	* if it does, the writer stops.
	*/
	rotate(file) {
		const refused = this.refusal();
		if (refused) return refused;
		const created = new Promise((resolve, reject) => this.segments.push(segment(file, {
			resolve,
			reject
		})));
		this.fileBytes = 0;
		this.fileRecords = 0;
		this.schedule();
		return handled$1(created);
	}
	/** Writes what is pending, then closes the file. Rejects with the failure that stopped the writer, if one did. */
	close() {
		this.closing ??= handled$1(this.shutdown());
		return this.closing;
	}
	async shutdown() {
		await this.loop;
		if (this.failed) throw this.error;
		try {
			await this.handle.close();
		} catch (error) {
			this.failed = true;
			this.error = error;
			throw error;
		}
	}
	refusal() {
		if (this.failed) return handled$1(Promise.reject(this.error));
		if (this.closing) return handled$1(Promise.reject(/* @__PURE__ */ new Error("The journal is closed")));
	}
	schedule() {
		if (this.running) return;
		this.running = true;
		this.loop = Promise.resolve().then(() => this.run());
	}
	async run() {
		try {
			while (!this.failed) {
				const [current, next] = this.segments;
				if (current.chunks.length > 0) await this.flush(current);
				else if (next) await this.advance(next);
				else break;
			}
		} finally {
			this.running = false;
		}
	}
	/** Writes and syncs what is buffered for the current file */
	async flush(current) {
		const { chunks, waiters } = current;
		current.chunks = [];
		current.waiters = [];
		try {
			await this.handle.write(Buffer.concat(chunks));
			await this.handle.datasync();
		} catch (error) {
			await this.fail(error, waiters);
			return;
		}
		waiters.forEach((waiter) => waiter.resolve());
	}
	/** Closes the finished file, then creates the next one and makes its name durable */
	async advance(next) {
		try {
			await this.handle.close();
			this.segments.shift();
			this.handle = await this.fs.open(next.file, "wx");
			await this.fs.syncDir(node_path.default.dirname(next.file));
		} catch (error) {
			await this.fail(error, []);
			return;
		}
		next.created?.resolve();
		next.created = void 0;
	}
	/**
	* Stops the writer for good, rejecting everything pending. A failed datasync is never retried:
	* the kernel may already have dropped the pages it couldn't write, so a later success would
	* prove nothing.
	*/
	async fail(error, inFlight) {
		this.failed = true;
		this.error = error;
		const waiters = [...inFlight];
		for (const pending of this.segments) {
			waiters.push(...pending.waiters);
			if (pending.created) waiters.push(pending.created);
			pending.chunks = [];
			pending.waiters = [];
		}
		waiters.forEach((waiter) => waiter.reject(error));
		await closeQuietly(this.handle);
	}
};
// src/internal/limits.ts
var QueueLimits = class {
	queue;
	options;
	/** Ids awaiting a retry; one that is queued or in process has since fired, and is dropped when seen */
	awaiting = /* @__PURE__ */ new Set();
	/** When each queued item arrived, for drop-oldest */
	arrivals = /* @__PURE__ */ new Map();
	nextArrival = 0;
	constructor(queue, options) {
		this.queue = queue;
		this.options = options;
	}
	/**
	* Sets the state a recovered snapshot implies, as ProcessQueue.deserialize's restore does with a
	* worker: interrupted items join the ready ones, and arrive in snapshot order with emplace or a
	* comparator, newest-first otherwise.
	*/
	restore({ queue, inProcess = [], itemState = [] }) {
		const retrying = new Set(itemState.filter((state) => state.retryAt !== void 0).map((state) => state.id));
		const ready = [...inProcess, ...queue.filter((item) => !retrying.has(item.id))];
		retrying.forEach((id) => this.awaiting.add(id));
		(this.options.emplace || this.options.comparator ? ready : [...ready].reverse()).forEach((item) => this.arrive(item.id));
	}
	/** Follows the queue's changes, from the records recordEvents writes */
	observe(record) {
		switch (record.op) {
			case "put": {
				const { id } = record.item;
				this.awaiting.delete(id);
				if (!(this.options.emplace && this.arrivals.has(id))) this.arrive(id);
				break;
			}
			case "requeue":
				this.arrive(record.id);
				break;
			case "retry":
				this.awaiting.add(record.id);
				break;
			case "take":
				record.ids.forEach((id) => this.leave(id));
				break;
			case "delete":
				this.leave(record.id);
				break;
			case "dead":
				this.leave(record.item.id);
				break;
			case "clear":
				this.awaiting.clear();
				this.arrivals.clear();
		}
	}
	/**
	* Decides whether an item may go to queueItem. For a new item when the queue is full: throws
	* for 'reject', returns false for 'drop-newest', and for 'drop-oldest' removes the oldest queued
	* item first (or returns false if only retries fill the queue). An id in process or awaiting a
	* retry, and an update, are left to queueItem, which never overflows on them.
	*/
	admit(item) {
		const { id } = item;
		if (this.queue.isProcessing(id) || this.isAwaiting(id) || this.queue.has(id)) return true;
		if (this.count() < this.options.maxSize) return true;
		switch (this.options.overflowStrategy) {
			case "reject": throw new Error("Queue size limit reached");
			case "drop-newest": return false;
			case "drop-oldest": {
				const oldest = this.oldest();
				if (oldest === void 0) return false;
				this.queue.removeFromQueue(oldest);
				return true;
			}
		}
	}
	/** Queued items plus those awaiting a retry, which hold their places */
	count() {
		this.awaiting.forEach((id) => this.isAwaiting(id));
		return this.queue.length() + this.awaiting.size;
	}
	isAwaiting(id) {
		if (!this.awaiting.has(id)) return false;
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
	oldest() {
		let oldest;
		let earliest = Infinity;
		for (const { id } of this.queue.getQueue()) {
			if (!this.arrivals.has(id)) this.arrive(id);
			const arrival = this.arrivals.get(id);
			if (arrival < earliest) {
				earliest = arrival;
				oldest = id;
			}
		}
		return oldest;
	}
	arrive(id) {
		this.arrivals.set(id, this.nextArrival++);
	}
	leave(id) {
		this.awaiting.delete(id);
		this.arrivals.delete(id);
	}
};
// src/internal/lock.ts
/** Thrown when another process, or this one, already has the queue directory open */
var LockedError = class extends Error {
	directory;
	pid;
	code = "ELOCKED";
	constructor(directory, pid) {
		super(`${directory} is already open in process ${pid}`);
		this.directory = directory;
		this.pid = pid;
		this.name = "LockedError";
	}
};
/** Attempts to create the lock, taking over a stale one in between */
var CREATE_ATTEMPTS = 3;
/** Unreadable content is read again this often, for about 5 seconds, before the lock counts as stale */
var UNREADABLE_DELAY = 50;
var UNREADABLE_RETRIES = 100;
var CONTENT = /^([1-9]\d*) ([0-9a-f]{32})\n$/;
/**
* The tokens of the locks this process holds. A lock file is matched by its content, not its
* path, so another spelling of the same directory (a symlink, an 8.3 name, a \\?\ prefix) is
* still recognised as ours. Kept on globalThis, so the ES module and CommonJS bundles, if both
* are loaded, share it.
*/
var HELD_KEY = Symbol.for("@mdaemon/persistent-queue/held-locks");
var processHeld = globalThis[HELD_KEY] ??= /* @__PURE__ */ new Set();
var wait = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
/**
* Whether a process is running. process.kill(pid, 0) checks without signalling: ESRCH means no
* such process, and EPERM means one owned by another user. Any other error counts as alive, so an
* unexpected answer refuses the directory rather than sharing it.
*/
function isProcessAlive(pid) {
	try {
		process.kill(pid, 0);
		return true;
	} catch (error) {
		return errorCode(error) !== "ESRCH";
	}
}
/**
* Locks a queue directory for this process. Throws LockedError if this process or another live
* one holds it. A lock left by a dead process, or holding this process's pid but a token it
* doesn't hold (a restarted container often reuses its pid), is taken over.
*/
async function acquireLock(fs, directory, options = {}) {
	const { pid = process.pid, isAlive = isProcessAlive, sleep = wait, held = processHeld } = options;
	const token = (0, node_crypto.randomBytes)(16).toString("hex");
	const file = node_path.default.join(directory, LOCK);
	held.add(token);
	try {
		let owner;
		for (let attempt = 1; attempt <= CREATE_ATTEMPTS; attempt++) {
			try {
				await create(fs, file, `${pid} ${token}\n`);
				return lock(fs, file, pid, token, held);
			} catch (error) {
				if (errorCode(error) !== "EEXIST") throw error;
			}
			const content = await readContent(fs, file, sleep);
			if (content === "gone") continue;
			owner = content?.pid;
			if (content && (held.has(content.token) || content.pid !== pid && isAlive(content.pid))) throw new LockedError(directory, content.pid);
			await fs.unlink(file).catch(ignoreMissing);
		}
		throw new LockedError(directory, owner ?? pid);
	} catch (error) {
		held.delete(token);
		throw error;
	}
}
function ignoreMissing(error) {
	if (errorCode(error) !== "ENOENT") throw error;
}
/** Creates the lock file with 'wx', so only one process can, and syncs its content; removes it again if that fails */
async function create(fs, file, content) {
	const handle = await fs.open(file, "wx");
	try {
		await handle.write(Buffer.from(content));
		await handle.datasync();
		await handle.close();
	} catch (error) {
		await closeQuietly(handle);
		await fs.unlink(file).catch(() => void 0);
		throw error;
	}
}
/** A lock file's pid and token, or undefined if it isn't complete, well-formed content */
function parseContent(bytes) {
	const match = CONTENT.exec(Buffer.from(bytes).toString("utf8"));
	const pid = match ? Number(match[1]) : NaN;
	return match && Number.isSafeInteger(pid) ? {
		pid,
		token: match[2]
	} : void 0;
}
/**
* The lock's content; undefined if it stays unreadable, because its owner died between creating
* the file and writing to it, or the write never reached the disk; 'gone' if it was removed.
*/
async function readContent(fs, file, sleep) {
	for (let retry = 0;; retry++) {
		let bytes;
		try {
			bytes = await fs.readFile(file);
		} catch (error) {
			if (errorCode(error) === "ENOENT") return "gone";
			throw error;
		}
		const content = parseContent(bytes);
		if (content || retry >= UNREADABLE_RETRIES) return content;
		await sleep(UNREADABLE_DELAY);
	}
}
function lock(fs, file, pid, token, held) {
	let releasing;
	const release = async () => {
		try {
			const bytes = await fs.readFile(file).catch((error) => {
				ignoreMissing(error);
			});
			const content = bytes && parseContent(bytes);
			if (content?.pid === pid && content.token === token) await fs.unlink(file).catch(ignoreMissing);
		} finally {
			held.delete(token);
		}
	};
	return { release: () => releasing ??= release() };
}
// src/internal/records.ts
/** As ProcessQueue's own check: a non-empty string, or a number other than NaN */
var isItemID = (id) => typeof id === "string" && id.length > 0 || typeof id === "number" && !Number.isNaN(id);
var isObject$1 = (value) => typeof value === "object" && value !== null && !Array.isArray(value);
/** A plain object with a valid id */
var isItem = (value) => isObject$1(value) && isItemID(value.id);
var invalid = (op, field) => /* @__PURE__ */ new TypeError(`a "${op}" record needs a valid ${field}`);
var check = (ok, op, field) => {
	if (!ok) throw invalid(op, field);
};
var checkId = (record, op) => check(isItemID(record.id), op, "id");
var checkItem = (record, op) => check(isItem(record.item), op, "item");
var checkTime = (record, op, field) => check(typeof record[field] === "number" && Number.isFinite(record[field]), op, field);
var checkAttempt = (record, op) => check(Number.isSafeInteger(record.attempt) && record.attempt >= 1, op, "attempt");
/** The checks for each op's fields */
var CHECKS = {
	put: (record, op) => {
		checkItem(record, op);
		checkTime(record, op, "at");
	},
	take: (record, op) => check(Array.isArray(record.ids) && record.ids.every(isItemID), op, "ids"),
	ack: checkId,
	ackAll: () => void 0,
	delete: checkId,
	retry: (record, op) => {
		checkId(record, op);
		checkAttempt(record, op);
		checkTime(record, op, "retryAt");
	},
	requeue: (record, op) => {
		checkId(record, op);
		checkAttempt(record, op);
	},
	dead: (record, op) => {
		checkItem(record, op);
		check(typeof record.error === "string", op, "error");
	},
	release: checkId,
	clear: () => void 0,
	clearDead: () => void 0
};
/**
* Checks a decoded record's shape. Extra fields are ignored.
* @throws {TypeError} For an unknown op or a malformed field
*/
function parseRecord(value) {
	if (!isObject$1(value)) throw new TypeError("the record is not an object");
	const { op } = value;
	if (typeof op !== "string" || !Object.hasOwn(CHECKS, op)) throw new TypeError(`unknown op ${JSON.stringify(op)}`);
	CHECKS[op](value, op);
	return value;
}
/**
* Turns a queue's events into records, written as each event fires. Register it before any other
* listener, so a listener's re-entrant change is recorded after the event that led to it.
*
* Some changes have no event, and the wrapper writes their records itself: `clear` and `clearDead`
* before it calls ProcessQueue, and `release` for a timed-out item it couldn't queue again. A
* timeout writes nothing here: the wrapper's re-queue is recorded as a put, which stands for the
* release too, so a torn write can't keep a release and lose the put.
* @param write - Must not throw: ProcessQueue would report the error to onListenerError and go on
* @param now - The clock, which must agree with the one ProcessQueue uses for enqueue and retry times
*/
function recordEvents(queue, write, now = () => Date.now()) {
	queue.on("added", (item) => write({
		op: "put",
		item,
		at: now()
	}));
	queue.on("processing", (taken) => write({
		op: "take",
		ids: (Array.isArray(taken) ? taken : [taken]).map((item) => item.id)
	}));
	queue.on("done", (item) => write(item ? {
		op: "ack",
		id: item.id
	} : { op: "ackAll" }));
	queue.on("removed", (item) => write({
		op: "delete",
		id: item.id
	}));
	queue.on("expired", (item) => write({
		op: "delete",
		id: item.id
	}));
	const recordedAtError = /* @__PURE__ */ new Map();
	queue.on("error", (item, error, retry) => {
		if (!retry) {
			recordedAtError.set(item.id, (recordedAtError.get(item.id) ?? 0) + 1);
			write({
				op: "dead",
				item,
				error: error.message
			});
			return;
		}
		write(retry.delay > 0 ? {
			op: "retry",
			id: item.id,
			attempt: retry.attempt,
			retryAt: now() + retry.delay
		} : {
			op: "requeue",
			id: item.id,
			attempt: retry.attempt
		});
	});
	queue.on("failed", (item, error) => {
		const pending = recordedAtError.get(item.id) ?? 0;
		if (pending > 0) {
			if (pending === 1) recordedAtError.delete(item.id);
			else recordedAtError.set(item.id, pending - 1);
			return;
		}
		write({
			op: "dead",
			item,
			error: error.message
		});
	});
}
// src/internal/recovery.ts
/**
* Rebuilds the queue's state from the checkpoint and the journals.
* @returns The snapshot to pass to ProcessQueue.deserialize, which checks it against the options
* @throws {CorruptionError} For a malformed snapshot or record
* @throws Whatever the comparator throws
*/
function recover({ checkpoint, journals, options = {} }) {
	const state = new QueueState(options);
	if (checkpoint) state.load(checkSnapshot(checkpoint.snapshot, checkpoint.file));
	for (const { file, records } of journals) records.forEach((value, record) => {
		let parsed;
		try {
			parsed = parseRecord(value);
		} catch (error) {
			throw new CorruptionError(file, error.message, { record });
		}
		state.apply(parsed);
	});
	return state.snapshot();
}
var isObject = (value) => typeof value === "object" && value !== null && !Array.isArray(value);
var isTime = (value) => value === void 0 || typeof value === "number" && Number.isFinite(value);
/**
* Checks the shape the fold relies on, and that no id is queued or in process twice.
* ProcessQueue.deserialize checks the rest, such as the size limits, on the recovered snapshot.
*/
function checkSnapshot(value, file) {
	const fail = (reason) => {
		throw new CorruptionError(file, `the snapshot's ${reason}`);
	};
	if (!isObject(value) || !Array.isArray(value.queue)) fail("queue is not an array");
	const snapshot = value;
	for (const name of [
		"queue",
		"inProcess",
		"deadLetterQueue"
	]) {
		const list = snapshot[name] ?? [];
		if (!Array.isArray(list)) fail(`${name} is not an array`);
		if (!list.every(isItem)) fail(`${name} holds an item without a valid id`);
	}
	const ids = /* @__PURE__ */ new Set();
	for (const item of [...snapshot.queue, ...snapshot.inProcess ?? []]) {
		if (ids.has(item.id)) fail(`id ${JSON.stringify(item.id)} appears twice`);
		ids.add(item.id);
	}
	const itemState = snapshot.itemState ?? [];
	if (!Array.isArray(itemState)) fail("itemState is not an array");
	for (const entry of itemState) if (!(isObject(entry) && isItemID(entry.id) && (entry.attempts === void 0 || Number.isSafeInteger(entry.attempts) && entry.attempts >= 0) && isTime(entry.retryAt) && isTime(entry.enqueuedAt))) fail(`itemState holds an invalid entry: ${JSON.stringify(entry)}`);
	return snapshot;
}
/** The queue's state as the records describe it, changed by the rules ProcessQueue follows */
var QueueState = class {
	/** Queued items ready to process, in order */
	queue = [];
	/** Enqueue times of ready items, kept only with a TTL; retried items have none */
	enqueuedAt = /* @__PURE__ */ new Map();
	/** Items awaiting a retry, in the order their retries were scheduled */
	awaiting = /* @__PURE__ */ new Map();
	/** In-process items, in the order they started */
	inProcess = /* @__PURE__ */ new Map();
	/** Failed attempts of queued, awaiting and in-process items */
	attempts = /* @__PURE__ */ new Map();
	dead = [];
	emplace;
	comparator;
	ttl;
	maxDeadLetterSize;
	constructor(options) {
		this.emplace = options.emplace ?? false;
		this.comparator = options.comparator;
		this.ttl = options.ttl ?? 0;
		this.maxDeadLetterSize = options.maxDeadLetterSize ?? 1e3;
	}
	load({ queue, inProcess = [], deadLetterQueue = [], itemState = [] }) {
		const states = new Map(itemState.map((state) => [state.id, state]));
		for (const item of queue) {
			const state = states.get(item.id);
			if (state?.retryAt !== void 0) this.awaiting.set(item.id, {
				item,
				retryAt: state.retryAt
			});
			else {
				this.queue.push(item);
				if (state?.enqueuedAt !== void 0) this.enqueuedAt.set(item.id, state.enqueuedAt);
			}
		}
		inProcess.forEach((item) => this.inProcess.set(item.id, item));
		for (const item of [...queue, ...inProcess]) {
			const attempts = states.get(item.id)?.attempts;
			if (attempts) this.attempts.set(item.id, attempts);
		}
		this.addDead(deadLetterQueue);
	}
	apply(record) {
		switch (record.op) {
			case "put": return this.put(record.item, record.at);
			case "take": return record.ids.forEach((id) => this.take(id));
			case "ack":
			case "release": return this.release(record.id);
			case "ackAll": return [...this.inProcess.keys()].forEach((id) => this.release(id));
			case "delete": return this.delete(record.id);
			case "retry": return this.retry(record.id, record.attempt, record.retryAt);
			case "requeue": return this.requeue(record.id, record.attempt);
			case "dead": return this.fail(record.item);
			case "clear": return this.clear();
			case "clearDead": this.dead = [];
		}
	}
	snapshot() {
		const queue = [...[...this.awaiting.values()].map(({ item }) => item), ...this.queue];
		const inProcess = [...this.inProcess.values()];
		const itemState = [];
		for (const { id } of [...queue, ...inProcess]) {
			const attempts = this.attempts.get(id) ?? 0;
			const retryAt = this.awaiting.get(id)?.retryAt;
			const enqueuedAt = this.ttl > 0 ? this.enqueuedAt.get(id) : void 0;
			if (attempts === 0 && retryAt === void 0 && enqueuedAt === void 0) continue;
			const state = { id };
			if (attempts > 0) state.attempts = attempts;
			if (retryAt !== void 0) state.retryAt = retryAt;
			if (enqueuedAt !== void 0) state.enqueuedAt = enqueuedAt;
			itemState.push(state);
		}
		return {
			queue,
			inProcess,
			deadLetterQueue: [...this.dead],
			itemState
		};
	}
	/** ProcessQueue's queueItem, which emitted 'added' */
	put(item, at) {
		const { id } = item;
		if (this.inProcess.has(id)) this.release(id);
		this.resumeRetry(id);
		const existing = this.indexOf(id);
		if (this.emplace && existing >= 0) this.queue[existing] = item;
		else {
			const insertAt = this.insertIndex(item, existing);
			if (existing >= 0) this.queue.splice(existing, 1);
			this.queue.splice(insertAt, 0, item);
		}
		this.enqueuedAt.set(id, at);
	}
	take(id) {
		this.resumeRetry(id);
		const index = this.indexOf(id);
		if (index < 0) return;
		const [item] = this.queue.splice(index, 1);
		this.enqueuedAt.delete(id);
		this.inProcess.set(id, item);
	}
	/** An in-process item finished or was released: it and its attempts are forgotten */
	release(id) {
		if (!this.inProcess.delete(id)) return;
		this.attempts.delete(id);
	}
	/** A queued item, or one awaiting a retry, was removed, evicted or expired */
	delete(id) {
		if (!this.removeQueued(id) && !this.awaiting.delete(id)) return;
		this.attempts.delete(id);
	}
	retry(id, attempt, retryAt) {
		const item = this.inProcess.get(id);
		if (!item) return;
		this.inProcess.delete(id);
		this.attempts.set(id, attempt);
		this.awaiting.set(id, {
			item,
			retryAt
		});
	}
	requeue(id, attempt) {
		const item = this.inProcess.get(id);
		if (!item) return;
		this.inProcess.delete(id);
		this.attempts.set(id, attempt);
		this.insertRetry(item);
	}
	/** An item failed for good, from wherever it was */
	fail(item) {
		const { id } = item;
		this.inProcess.delete(id);
		this.awaiting.delete(id);
		this.removeQueued(id);
		this.attempts.delete(id);
		this.addDead([item]);
	}
	clear() {
		this.queue = [];
		this.enqueuedAt.clear();
		this.awaiting.clear();
		this.inProcess.clear();
		this.attempts.clear();
	}
	/** Appends dead letters, dropping the oldest beyond maxDeadLetterSize */
	addDead(items) {
		this.dead.push(...items);
		const excess = this.dead.length - this.maxDeadLetterSize;
		if (excess > 0) this.dead.splice(0, excess);
	}
	/** Puts an item awaiting a retry back in the queue, as its timer firing did */
	resumeRetry(id) {
		const awaiting = this.awaiting.get(id);
		if (!awaiting) return;
		this.awaiting.delete(id);
		this.insertRetry(awaiting.item);
	}
	/** OrderedQueue.insertRetry: comparator order, or the front. Retried items have no enqueue time. */
	insertRetry(item) {
		this.queue.splice(this.comparator ? this.insertIndex(item, -1) : 0, 0, item);
	}
	removeQueued(id) {
		const index = this.indexOf(id);
		if (index < 0) return false;
		this.queue.splice(index, 1);
		this.enqueuedAt.delete(id);
		return true;
	}
	indexOf(id) {
		return this.queue.findIndex((item) => item.id === id);
	}
	/**
	* OrderedQueue._findInsertIndex: before the first item the comparator puts after this one, or
	* the back with emplace, or the front. `skip` is the index of the item's old copy, which is
	* removed before inserting.
	*/
	insertIndex(item, skip) {
		const remaining = this.queue.length - (skip >= 0 ? 1 : 0);
		if (!this.comparator) return this.emplace ? remaining : 0;
		let position = 0;
		for (let i = 0; i < this.queue.length; i++) {
			if (i === skip) continue;
			if (this.comparator(item, this.queue[i]) < 0) return position;
			position++;
		}
		return position;
	}
};
// src/persistentQueue.ts
var OWN_EVENTS = ["fatal", "compactionError"];
var COMPACT_BYTES = 16777216;
var COMPACT_RECORDS = 1e5;
/** After an automatic compaction fails, the next waits this long, doubling to the maximum */
var COMPACT_BACKOFF_MIN = 1e3;
var COMPACT_BACKOFF_MAX = 6e4;
/** Marks a promise as handled; a caller that awaits it still sees the rejection */
function handled(promise) {
	promise.catch(() => void 0);
	return promise;
}
/** Checks the options before anything touches the disk; ProcessQueue checks its own */
function resolveOptions(options) {
	if (typeof options !== "object" || options === null) throw new TypeError("PersistentQueue: options must be an object");
	const { directory, worker, paused = false, ...queueOptions } = options;
	if (typeof directory !== "string" || directory === "") throw new TypeError("PersistentQueue: options.directory must be a non-empty string");
	if (worker !== void 0 && typeof worker !== "function") throw new TypeError("PersistentQueue: options.worker must be a function when given");
	new _mdaemon_process_queue.default({
		...queueOptions,
		worker
	});
	return {
		directory: node_path.default.resolve(directory),
		worker,
		paused,
		maxSize: queueOptions.maxSize ?? 1e3,
		overflowStrategy: queueOptions.overflowStrategy ?? "reject",
		emplace: queueOptions.emplace ?? false,
		queueOptions
	};
}
/**
* An item as it is stored: its JSON form, so the queue in memory and on disk always agree.
* @throws {TypeError} If JSON can't encode it, or its JSON form has no valid id
*/
function toStored(item) {
	let stored;
	try {
		stored = JSON.parse(JSON.stringify(item) ?? "null");
	} catch (error) {
		throw new TypeError(`PersistentQueue: the item can't be stored as JSON: ${error.message}`, { cause: error });
	}
	if (!isItem(stored)) throw new TypeError("PersistentQueue: an item must be an object whose JSON form has a valid id (a non-empty string or a finite number)");
	return stored;
}
var CLOSED = "The queue is closed";
/**
* Runs a step of restoring the queue, naming the directory in any error but a CorruptionError
* (which names its file): the comparator's, or ProcessQueue's own checks of the restored snapshot
*/
function restoring(directory, step) {
	try {
		return step();
	} catch (error) {
		if (error instanceof CorruptionError) throw error;
		throw new Error(`PersistentQueue: can't restore the queue in ${directory}: ${error?.message ?? String(error)}`, { cause: error });
	}
}
/**
* A durable job queue: a ProcessQueue whose every change is written to a journal on disk before
* the call that made it resolves, and which recovers from that journal after a crash.
*/
var PersistentQueue = class PersistentQueue {
	fs;
	options;
	queue;
	journal;
	generation;
	limits;
	lock;
	thresholds;
	state = "open";
	closing;
	/** The compaction running now; callers share it */
	compacting;
	compactionScheduled = false;
	compactionBackoff = 0;
	/** No automatic compaction before this time, after one failed */
	compactAfter = 0;
	/** The disk failure that stopped the queue, if one did */
	failure;
	/** Rejects when the queue fails or starts closing, ending every onIdle() wait */
	ended;
	end;
	/** Checks for runs past processingTimeout */
	timer;
	recording = true;
	/**
	* The user's handlers of each event, on() ones and once() ones. Each registration has a token, so
	* a handler removed and added again during an emit counts as a new one, as in ProcessQueue.
	*/
	registry = /* @__PURE__ */ new Map();
	/** Set while close() clears up, so no user handler sees it */
	silenced = false;
	/** The current lease of each taken item; one that is gone, or replaced, is stale */
	leases = /* @__PURE__ */ new Map();
	/** Ids being released: their ack is neither recorded nor reported as done */
	releasing = /* @__PURE__ */ new Set();
	/** Counts clear() calls, so a take can tell that a listener cleared what it took */
	clears = 0;
	/** User worker runs, including the time each waits for its take to reach the disk */
	running = /* @__PURE__ */ new Set();
	constructor(fs, options, queue, journal, generation, limits, lock, thresholds) {
		this.fs = fs;
		this.options = options;
		this.queue = queue;
		this.journal = journal;
		this.generation = generation;
		this.limits = limits;
		this.lock = lock;
		this.thresholds = thresholds;
		this.ended = handled(new Promise((_, reject) => {
			this.end = reject;
		}));
	}
	/**
	* Opens a queue directory, making it if needed, and recovers the queue it holds. Processing
	* starts unless `paused` is set.
	*/
	static open(options) {
		return PersistentQueue._open(options);
	}
	/**
	* open(), with parts that tests replace.
	* @internal
	*/
	static async _open(options, internals = {}) {
		const resolved = resolveOptions(options);
		const fs = internals.fs ?? nodeFileSystem;
		const { directory } = resolved;
		await ensureDirectory(fs, directory);
		const lock = await acquireLock(fs, directory, internals.lock);
		let queue;
		let journal;
		try {
			const { snapshot, generation: last } = await PersistentQueue.load(fs, resolved);
			const owner = {};
			const worker = resolved.worker && ((item) => owner.queue.work(item));
			queue = restoring(directory, () => _mdaemon_process_queue.default.deserialize(snapshot, {
				...resolved.queueOptions,
				maxSize: Infinity,
				worker
			}));
			queue.pause();
			const limits = new QueueLimits(queue, resolved);
			limits.restore(snapshot);
			const generation = last + 1;
			await writeCheckpoint(fs, directory, {
				generation,
				snapshot: structuredClone(queue.serialize())
			});
			journal = await JournalWriter.open(fs, node_path.default.join(directory, journalName(generation)));
			const thresholds = {
				bytes: internals.compactBytes ?? COMPACT_BYTES,
				records: internals.compactRecords ?? COMPACT_RECORDS
			};
			const self = new PersistentQueue(fs, resolved, queue, journal, generation, limits, lock, thresholds);
			owner.queue = self;
			await self.deleteOldFiles();
			self.start();
			return self;
		} catch (error) {
			queue?.clear();
			await journal?.close().catch(() => void 0);
			await lock.release().catch(() => void 0);
			throw error;
		}
	}
	/** Recovers the snapshot the directory holds, and the highest generation in it (-1 for none) */
	static async load(fs, options) {
		const { directory } = options;
		const checkpoint = await readCheckpoint(fs, directory);
		const generations = await listJournals(fs, directory);
		const checkpointFile = node_path.default.join(directory, CHECKPOINT);
		if (!checkpoint && generations.length > 0) throw new CorruptionError(checkpointFile, "the checkpoint is missing, but journals exist");
		const base = checkpoint?.generation ?? 0;
		const replayed = generations.filter((generation) => generation >= base);
		const journals = [];
		for (const [index, generation] of replayed.entries()) {
			const file = node_path.default.join(directory, journalName(generation));
			if (generation !== base + index) throw new CorruptionError(file, `journal ${base + index} is missing`);
			const { records, validLength, size } = await readJournal(fs, file);
			if (validLength < size && index < replayed.length - 1) throw new CorruptionError(file, "a journal before the newest has a damaged end", { offset: validLength });
			journals.push({
				file,
				records
			});
		}
		const snapshot = restoring(directory, () => recover({
			checkpoint: checkpoint && {
				file: checkpointFile,
				snapshot: checkpoint.snapshot
			},
			journals,
			options: options.queueOptions
		}));
		return {
			snapshot: {
				...snapshot,
				queue: [...snapshot.inProcess, ...snapshot.queue],
				inProcess: []
			},
			generation: Math.max(checkpoint?.generation ?? -1, ...generations)
		};
	}
	/**
	* Records every change from now on, re-queues timed-out items, then starts processing unless
	* opened paused. These listeners come before any user listener.
	*/
	start() {
		recordEvents(this.queue, (record) => this.write(record));
		this.queue.on("done", (item) => {
			if (item) this.leases.delete(item.id);
			else this.leases.clear();
		});
		this.queue.on("timeout", (item) => {
			this.leases.delete(item.id);
			this.requeue(item);
		});
		const timeout = this.options.queueOptions.processingTimeout ?? 0;
		if (timeout > 0) {
			const interval = Math.min(1e3, Math.max(10, timeout / 2));
			this.timer = setInterval(() => this.queue.checkProcessingTimeouts(), interval);
			this.timer.unref?.();
		}
		if (!this.options.paused) this.queue.resume();
	}
	/**
	* Adds an item, or updates the queued item with its id. Resolves once the change is on disk.
	* @returns False if the id is in process or awaiting a retry, or the queue is full with 'drop-newest'
	* @throws {TypeError} If the item can't be stored as JSON with a valid id
	* @throws {Error} If the queue is full with 'reject'
	*/
	async add(item) {
		this.checkOpen();
		const stored = toStored(item);
		const added = this.limits.admit(stored) && this.queue.queueItem(stored);
		await this.durable();
		return added;
	}
	/**
	* Adds items in order; each is checked before any is added. Resolves once all are on disk.
	* Not atomic: if the queue fills with 'reject', the items before it stay added.
	*/
	async addMany(items) {
		this.checkOpen();
		if (!Array.isArray(items)) throw new TypeError("PersistentQueue: addMany takes an array");
		const stored = items.map(toStored);
		const results = [];
		try {
			for (const item of stored) results.push(this.limits.admit(item) && this.queue.queueItem(item));
		} finally {
			await this.durable();
		}
		return results;
	}
	/**
	* Removes a queued item, or one awaiting a retry. Resolves once that is on disk.
	* @returns False if no such item is queued
	*/
	async remove(id) {
		this.checkOpen();
		const removed = this.queue.removeFromQueue(id);
		await this.durable();
		return removed;
	}
	/**
	* Empties the queue, the in-process items and the retries; the dead letter queue stays.
	* Running workers go on, but their results are ignored. Resolves once that is on disk.
	*/
	async clear() {
		this.checkOpen();
		this.write({ op: "clear" });
		this.leases.clear();
		this.clears++;
		this.queue.clear();
		await this.durable();
	}
	/** Empties the dead letter queue. Resolves once that is on disk. */
	async clearDeadLetterQueue() {
		this.checkOpen();
		this.write({ op: "clearDead" });
		this.queue.clearDeadLetterQueue();
		await this.durable();
	}
	/** Whether an item with the id is queued (not in process, nor awaiting a retry) */
	has(id) {
		this.checkOpen();
		return this.queue.has(id);
	}
	/** The number of queued items */
	size() {
		this.checkOpen();
		return this.queue.length();
	}
	/**
	* Takes the next item, as the worker would, and resolves once that is on disk. Undefined when
	* nothing is queued, or the queue is paused.
	*/
	async take() {
		this.checkOpen();
		const clears = this.clears;
		const item = this.queue.getNextItem();
		if (!item) return void 0;
		const lease = this.clears === clears ? this.lease(item) : void 0;
		await this.durable();
		return lease;
	}
	/**
	* Takes up to `count` items from the front of the queue, as the worker would, and resolves once
	* that is on disk. Empty when nothing is queued, or the queue is paused.
	* @throws {RangeError} If count isn't an integer >= 0
	*/
	async takeMany(count) {
		this.checkOpen();
		if (!Number.isInteger(count) || count < 0) throw new RangeError("PersistentQueue: takeMany needs an integer count >= 0");
		if (count === 0) return [];
		const clears = this.clears;
		const taken = this.queue.processBatch(count);
		const leases = this.clears === clears ? taken.map((item) => this.lease(item)) : [];
		await this.durable();
		return leases;
	}
	lease(item) {
		const { id } = item;
		const token = {};
		this.leases.set(id, token);
		return {
			item: structuredClone(item),
			ack: async () => {
				this.checkOpen();
				if (this.leases.get(id) !== token) return false;
				this.leases.delete(id);
				this.queue.doneProcessing(id);
				await this.durable();
				return true;
			},
			release: async () => {
				this.checkOpen();
				if (this.leases.get(id) !== token) return false;
				this.leases.delete(id);
				this.releasing.add(id);
				try {
					this.queue.doneProcessing(id);
				} finally {
					this.releasing.delete(id);
				}
				const error = this.requeue(item);
				if (error !== void 0) throw error;
				await this.durable();
				return true;
			}
		};
	}
	/** Copies of the queued items, in processing order */
	getQueue() {
		this.checkOpen();
		return structuredClone(this.queue.getQueue());
	}
	/** Copies of the items being processed */
	getInProcess() {
		this.checkOpen();
		return structuredClone(this.queue.getInProcess());
	}
	/** Copies of the items that failed for good, oldest first */
	getDeadLetterQueue() {
		this.checkOpen();
		return structuredClone(this.queue.getDeadLetterQueue());
	}
	pause() {
		this.checkOpen();
		this.queue.pause();
	}
	resume() {
		this.checkOpen();
		this.queue.resume();
	}
	/**
	* Registers a handler for an event: ProcessQueue's (typed as its ProcessQueueEvents), or
	* 'fatal' or 'compactionError'. Registering a handler again changes nothing; on() and once()
	* registrations are separate, as in ProcessQueue.
	*/
	on(event, handler) {
		this.listen("on", event, handler);
	}
	/** As on(), for the next emit only */
	once(event, handler) {
		this.listen("once", event, handler);
	}
	/** Removes a handler registered with on() or once(), or both */
	off(event, handler) {
		const registered = this.registry.get(event);
		registered?.on.delete(handler);
		registered?.once.delete(handler);
	}
	listen(mode, event, handler) {
		let registered = this.registry.get(event);
		if (!registered) {
			registered = {
				on: /* @__PURE__ */ new Map(),
				once: /* @__PURE__ */ new Map()
			};
			this.registry.set(event, registered);
			if (!OWN_EVENTS.includes(event)) this.queue.on(event, ((...args) => this.deliver(event, args)));
		}
		if (!registered[mode].has(handler)) registered[mode].set(handler, Symbol(event));
	}
	/**
	* Calls an event's handlers as ProcessQueue's own event bus does: the on() handlers, then the
	* once() ones; a handler added during the emit is first called on the next one, and one removed
	* during it isn't called. Each handler's error goes to onListenerError, and the others still run.
	*/
	deliver(event, args) {
		const registered = this.registry.get(event);
		if (!registered || this.silenced || this.hidden(event, args)) return;
		const always = [...registered.on];
		const once = [...registered.once];
		for (const [handler, token] of always) if (registered.on.get(handler) === token) this.call(event, handler, args);
		for (const [handler, token] of once) {
			if (registered.once.get(handler) !== token) continue;
			registered.once.delete(handler);
			this.call(event, handler, args);
		}
	}
	/**
	* What a release hides from the user's handlers: its item's done, and the moment ProcessQueue
	* sees an empty, idle queue before the item is back
	*/
	hidden(event, args) {
		if (this.releasing.size === 0) return false;
		if (event === "done") return args[0] !== void 0 && this.releasing.has(args[0].id);
		return event === "empty" || event === "drain";
	}
	call(event, handler, args) {
		try {
			handler(...args);
		} catch (listenerError) {
			const report = this.options.queueOptions.onListenerError ?? ((thrown) => console.error(`PersistentQueue: "${event}" listener threw`, thrown));
			try {
				report(listenerError, event);
			} catch {}
		}
	}
	/** Calls the handlers of one of the queue's own events */
	emit(event, error) {
		this.deliver(event, [error]);
	}
	/**
	* Compacts now: the queue's state becomes a new checkpoint, later changes go to a new journal,
	* and the old journal is deleted. Calls during a compaction share it. A failed checkpoint
	* write rejects but isn't fatal; a failed journal is, as always.
	*/
	compact() {
		try {
			this.checkOpen();
		} catch (error) {
			return handled(Promise.reject(error));
		}
		return this.compaction();
	}
	compaction() {
		this.compacting ??= handled(this.compactNow().finally(() => {
			this.compacting = void 0;
		}));
		return this.compacting;
	}
	async compactNow() {
		const snapshot = structuredClone(this.queue.serialize());
		const generation = this.generation + 1;
		const rotated = this.journal.rotate(node_path.default.join(this.options.directory, journalName(generation)));
		this.generation = generation;
		try {
			await rotated;
		} catch (error) {
			this.fail(error);
			throw error;
		}
		await writeCheckpoint(this.fs, this.options.directory, {
			generation,
			snapshot
		});
		await this.deleteOldFiles();
	}
	/** Starts a compaction soon, outside ProcessQueue's event, if the journal has grown enough */
	scheduleCompaction() {
		if (this.compactionScheduled || this.compacting || this.state !== "open" || this.failure) return;
		if (this.journal.bytes < this.thresholds.bytes && this.journal.records < this.thresholds.records) return;
		if (Date.now() < this.compactAfter) return;
		this.compactionScheduled = true;
		setImmediate(() => {
			this.compactionScheduled = false;
			if (this.state !== "open" || this.failure) return;
			this.compaction().then(() => {
				this.compactionBackoff = 0;
			}, (error) => {
				if (this.failure) return;
				this.compactionBackoff = Math.min(COMPACT_BACKOFF_MAX, Math.max(COMPACT_BACKOFF_MIN, this.compactionBackoff * 2));
				this.compactAfter = Date.now() + this.compactionBackoff;
				this.emit("compactionError", error);
			});
		});
	}
	/**
	* Resolves when nothing is queued, in process or awaiting a retry. Rejects if the queue fails
	* or closes first, since a stopped queue may never become idle.
	*/
	onIdle() {
		try {
			this.checkOpen();
		} catch (error) {
			return handled(Promise.reject(error));
		}
		return this.idle();
	}
	async idle() {
		for (;;) {
			await Promise.race([this.queue.onIdle(), this.ended]);
			if (this.isIdle()) return;
		}
	}
	/** Nothing queued, in process or awaiting a retry */
	isIdle() {
		return this.queue.length() === 0 && this.queue.processSize() === 0 && !this.queue.serialize().itemState.some((state) => state.retryAt !== void 0);
	}
	/**
	* Stops taking new work, waits for running workers, saves a checkpoint and releases the lock.
	* Every caller shares one promise.
	*/
	close() {
		this.closing ??= this.shutdown();
		return this.closing;
	}
	async shutdown() {
		this.state = "closing";
		this.end(/* @__PURE__ */ new Error(CLOSED));
		clearInterval(this.timer);
		this.queue.pause();
		await this.compacting?.catch(() => void 0);
		while (this.running.size > 0) await Promise.allSettled([...this.running]);
		this.recording = false;
		try {
			if (this.failure) {
				await this.journal.close().catch(() => void 0);
				return;
			}
			await this.journal.close();
			const generation = this.generation + 1;
			await writeCheckpoint(this.fs, this.options.directory, {
				generation,
				snapshot: structuredClone(this.queue.serialize())
			});
			this.generation = generation;
			await this.deleteOldFiles();
		} finally {
			this.silenced = true;
			this.queue.clear();
			this.state = "closed";
			await this.lock.release().catch(() => void 0);
		}
	}
	/**
	* Waits until everything recorded so far is on disk. Rejects if the queue failed meanwhile:
	* a record that couldn't be encoded is a failure the journal itself never sees.
	*/
	async durable() {
		await this.journal.sync();
		if (this.failure) throw this.failure.error;
	}
	/** The wrapped worker: the user's runs only once the take is on disk, with a copy of the item */
	work(item) {
		const run = (async () => {
			await this.durable();
			await this.options.worker(structuredClone(item));
		})();
		this.running.add(run);
		const forget = () => {
			this.running.delete(run);
		};
		run.then(forget, forget);
		return run;
	}
	/**
	* Queues a released in-process item again: a timed-out one, or one a lease released. The inner
	* queue has no limit, so it goes in past maxSize if the queue filled while it was out, and its
	* put record stands for the release too. Only a throwing comparator can stop it; ProcessQueue
	* offers no way to dead-letter the item, so that is fatal: nothing records the release, and the
	* item comes back after a restart.
	* @returns The comparator's error, if it threw
	*/
	requeue(item) {
		try {
			this.queue.queueItem(item);
			return;
		} catch (error) {
			this.fail(error);
			return error;
		}
	}
	write(record) {
		if (!this.recording || this.failure) return;
		if (record.op === "ack" && this.releasing.has(record.id)) return;
		this.limits.observe(record);
		try {
			this.journal.append(record).catch((error) => this.fail(error));
		} catch (error) {
			this.fail(error);
			return;
		}
		this.scheduleCompaction();
	}
	/**
	* Stops the queue for good after a disk failure: no user worker starts, every call rejects with
	* the error, 'fatal' is emitted once, and the queue closes.
	*/
	fail(error) {
		if (this.failure) return;
		this.failure = { error };
		this.end(error);
		this.queue.pause();
		this.emit("fatal", error);
		this.close();
	}
	/** Deletes the journals before the current generation, and a leftover checkpoint temp file */
	async deleteOldFiles() {
		const { directory } = this.options;
		const old = (await listJournals(this.fs, directory).catch(() => [])).filter((generation) => generation < this.generation);
		for (const file of [...old.map(journalName), CHECKPOINT_TEMP]) await this.fs.unlink(node_path.default.join(directory, file)).catch(() => void 0);
	}
	checkOpen() {
		if (this.failure) throw this.failure.error;
		if (this.state !== "open") throw new Error(CLOSED);
	}
};
exports.FORMAT_VERSION = FORMAT_VERSION;
exports.PersistentQueue = PersistentQueue;
exports.default = PersistentQueue;
