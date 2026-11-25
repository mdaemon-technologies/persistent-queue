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
let node_buffer = require("node:buffer");
let node_zlib = require("node:zlib");
node_zlib = __toESM(node_zlib, 1);
let node_fs = require("node:fs");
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
/** The CRC-32 of some bytes, as an unsigned 32-bit integer, in JavaScript: for Node 20.0 to 20.14 */
function portableCrc32(data) {
	let crc = 4294967295;
	for (let i = 0; i < data.length; i++) crc = TABLE[(crc ^ data[i]) & 255] ^ crc >>> 8;
	return (crc ^ 4294967295) >>> 0;
}
/** Node's native CRC-32 if it has one, which is about 8 times faster, or else the portable one */
function pickCrc32(native) {
	return native ?? portableCrc32;
}
/** The CRC-32 of some bytes, as an unsigned 32-bit integer */
var crc32 = pickCrc32(node_zlib.default.crc32);
// src/internal/format.ts
/**
* The version of the on-disk format: the checkpoint and journal files a queue directory holds.
* A queue only opens a directory written in a format it knows.
*/
var FORMAT_VERSION = 2;
/** The most bytes an item's JSON may have */
var MAX_ITEM_BYTES = 67108864;
/**
* The most bytes a record line may have: an item, and room for the record around it. A longer
* line is damage, and is never read whole.
*/
var MAX_LINE_BYTES = 68157440;
/**
* The most bytes of record lines the journal writes and syncs at once, unless one line is longer
* and goes alone. A crash can tear only the batch being written, so damage within this many
* bytes of the end of the newest journal is a torn write; earlier damage is corruption.
*/
var MAX_BATCH_BYTES = 1048576;
var SPACE = 32;
var CRC_DIGITS = 8;
/** Where the JSON starts: after the CRC and its space */
var BODY = 9;
/**
* Encodes a value as one record line. Throws a TypeError for a value JSON cannot encode:
* undefined, a function or symbol, a BigInt, or a cycle; and for a line longer than
* MAX_LINE_BYTES, which every reader would take for damage.
*/
function encodeRecord(value) {
	let json;
	try {
		json = JSON.stringify(value);
	} catch (error) {
		throw new TypeError(`Cannot encode the record as JSON: ${error.message}`, { cause: error });
	}
	if (typeof json !== "string") throw new TypeError(`Cannot encode ${typeof value} as JSON`);
	return encodeJson(json);
}
/** The length of the record line of JSON this many bytes long: its checksum and space, the JSON and the newline */
var lineLength = (jsonBytes) => BODY + jsonBytes + 1;
/** Whether a record of this JSON fits in a line, with its checksum and newline */
function fitsInLine(json) {
	return lineLength(Buffer.byteLength(json, "utf8")) <= MAX_LINE_BYTES;
}
/**
* The record line of a value's JSON, as JSON.stringify wrote it (the caller vouches for that).
* Throws a TypeError for a line longer than MAX_LINE_BYTES.
*/
function encodeJson(json) {
	const length = Buffer.byteLength(json, "utf8");
	const size = lineLength(length);
	if (size > 68157440) throw new TypeError(`Cannot encode the record: its line would be longer than ${MAX_LINE_BYTES} bytes`);
	const line = Buffer.allocUnsafe(size);
	line.write(json, BODY, "utf8");
	line.write(crc32(line.subarray(BODY, BODY + length)).toString(16).padStart(CRC_DIGITS, "0"), 0, "latin1");
	line[CRC_DIGITS] = SPACE;
	line[BODY + length] = 10;
	return line;
}
/**
* String(value), for any value: one String can't convert (an object with no prototype, or whose
* toString or Symbol.toPrimitive throws) is described as Object.prototype.toString does, or failing
* that, by its type.
*/
function safeString(value) {
	try {
		return String(value);
	} catch {
		try {
			return Object.prototype.toString.call(value);
		} catch {
			return `[${typeof value}]`;
		}
	}
}
/**
* A value from a damaged file, for an error message: its JSON, cut to 100 characters, or its type
* if JSON can't write it (nested too deeply for the stack, say)
*/
function describeValue(value) {
	let json;
	try {
		json = JSON.stringify(value);
	} catch {}
	if (json === void 0) return Array.isArray(value) ? "an array" : value === void 0 ? "undefined" : `a${typeof value === "object" ? "n" : ""} ${typeof value}`;
	return json.length > 100 ? `${json.slice(0, 100)}...` : json;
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
/** Decodes one record line, without its newline */
function decodeLine(line) {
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
/** Ignores ENOENT, as from removing a file already gone; rethrows anything else */
function ignoreMissing(error) {
	if (errorCode(error) !== "ENOENT") throw error;
}
/** Closes a handle after a failure, when its own errors no longer matter. */
async function closeQuietly(handle) {
	try {
		await handle.close();
	} catch {}
}
/** The error openRead fails with for anything but a regular file */
function notRegularFile(file) {
	return Object.assign(/* @__PURE__ */ new Error(`EFTYPE: not a regular file, open '${file}'`), {
		code: "EFTYPE",
		path: file
	});
}
/**
* Flags to open a file to read without following a link, nor waiting for a FIFO's writer. Windows
* has neither flag (constants leaves them undefined).
*/
var READ_FLAGS = node_fs.constants.O_RDONLY | (node_fs.constants.O_NOFOLLOW ?? 0) | (node_fs.constants.O_NONBLOCK ?? 0);
/** The FileSystem backed by node:fs, for a platform (process.platform by default). */
function createNodeFileSystem(platform = process.platform) {
	return {
		platform,
		get uid() {
			return platform === "win32" ? void 0 : process.geteuid?.();
		},
		async open(file, flags) {
			return wrapHandle(await node_fs_promises.default.open(file, flags, 384));
		},
		async openRead(file) {
			const linked = await node_fs_promises.default.lstat(file);
			if (!linked.isFile()) throw notRegularFile(file);
			const handle = await node_fs_promises.default.open(file, READ_FLAGS);
			try {
				const opened = await handle.stat();
				if (!opened.isFile() || opened.ino !== linked.ino || opened.dev !== linked.dev) throw notRegularFile(file);
			} catch (error) {
				await handle.close().catch(() => void 0);
				throw error;
			}
			return {
				read: async (buffer, position) => (await handle.read(buffer, 0, buffer.length, position)).bytesRead,
				close: () => handle.close()
			};
		},
		async stat(file) {
			const stats = await node_fs_promises.default.stat(file);
			return {
				isDirectory: stats.isDirectory(),
				mode: stats.mode,
				uid: stats.uid,
				gid: stats.gid
			};
		},
		async lstat(file) {
			const stats = await node_fs_promises.default.lstat(file);
			return {
				isDirectory: stats.isDirectory(),
				isSymbolicLink: stats.isSymbolicLink(),
				mode: stats.mode,
				uid: stats.uid,
				gid: stats.gid
			};
		},
		async realpath(file) {
			if (platform === "win32") {
				await node_fs_promises.default.stat(file);
				return node_path.default.resolve(file);
			}
			return node_fs_promises.default.realpath(file);
		},
		readdir: (dir) => node_fs_promises.default.readdir(dir),
		async mkdir(dir) {
			const first = await node_fs_promises.default.mkdir(dir, {
				recursive: true,
				mode: 448
			});
			return first === void 0 ? void 0 : node_path.default.resolve(plainPath(first));
		},
		rename: (from, to) => node_fs_promises.default.rename(from, to),
		unlink: (file) => node_fs_promises.default.unlink(file),
		async syncDir(dir) {
			if (platform === "win32") return;
			const handle = await node_fs_promises.default.open(dir, node_fs.constants.O_RDONLY | node_fs.constants.O_DIRECTORY | node_fs.constants.O_NONBLOCK);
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
		close: () => handle.close()
	};
}
/** The FileSystem backed by node:fs. */
var nodeFileSystem = createNodeFileSystem();
// src/internal/layout.ts
/** The newest checkpoint: in format 2, a header record line, then one record line per entry */
var CHECKPOINT = "checkpoint";
/** Where a checkpoint is written before it is renamed over CHECKPOINT; a leftover one is ignored */
var CHECKPOINT_TEMP = "checkpoint.tmp";
/** The lock 0.1.0 wrote, holding the pid of the process that had the directory open */
var LOCK = "lock";
/** The lock of one open, named by its random token: each open has its own (see lock.ts) */
var lockName = (token) => `lock.${token}`;
var LOCK_NAME = /^lock\.[0-9a-f]{32}$/;
/** Whether a name is an open's lock, as lockName names it */
var isLockName = (name) => LOCK_NAME.test(name);
/** The journal of changes made after checkpoint `generation` */
var journalName = (generation) => `journal.${generation}.log`;
/** Where the journal of changes made after checkpoint `generation` is, in the queue's directory */
var journalPath = (dir, generation) => node_path.default.join(dir, journalName(generation));
var JOURNAL = /^journal\.(0|[1-9]\d*)\.log$/;
/** The generations of the journals among a directory's names, oldest first. Other names are ignored. */
function journalGenerations(names) {
	return names.map((name) => JOURNAL.exec(name)?.[1]).filter((digits) => digits !== void 0).map(Number).filter(Number.isSafeInteger).sort((a, b) => a - b);
}
/**
* The highest generation on disk: the checkpoint's, or the newest journal's (-1 for neither).
* Not Math.max(...generations), which overflows the stack for a long list.
* @param generations - Sorted, oldest first, as journalGenerations returns them
*/
function newestGeneration(checkpoint, generations) {
	return Math.max(checkpoint ?? -1, generations.at(-1) ?? -1);
}
/** The generations of the journals in a directory, oldest first. Other files are ignored. */
async function listJournals(fs, dir) {
	return journalGenerations(await fs.readdir(dir));
}
/**
* Names a new queue's directory may hold, besides locks: a crash in the first open can leave the
* first two, file browsers the next three, mkfs puts lost+found at a volume's root, and the last
* three keep an empty directory in a git repository. The queue never writes or deletes any of them.
*/
var NEW_QUEUE_NAMES = /* @__PURE__ */ new Set([
	LOCK,
	CHECKPOINT_TEMP,
	".DS_Store",
	"Thumbs.db",
	"desktop.ini",
	"lost+found",
	".gitkeep",
	".keep",
	".gitignore"
]);
/**
* Refuses, with code ENOTQUEUE, a directory that holds no queue (no checkpoint and no journals)
* but other files: the queue would take the ones named like its own for its own.
*/
function checkNotForeign(dir, names, hasCheckpoint) {
	if (hasCheckpoint || journalGenerations(names).length > 0) return;
	const foreign = names.filter((name) => !NEW_QUEUE_NAMES.has(name) && !isLockName(name));
	if (foreign.length > 0) throw directoryError("ENOTQUEUE", dir, `PersistentQueue: ${dir} holds no queue, but other files (${foreign.slice(0, 3).join(", ")}${foreign.length > 3 ? ", ..." : ""}); open a queue in an empty or new directory`);
}
/** An error with a `code`, and the `path` it is about, as node:fs's errors have */
function directoryError(code, dir, message) {
	return Object.assign(new Error(message), {
		code,
		path: dir
	});
}
var S_ISVTX = 512;
/** How every EINSECURE message ends: the way out for a setup that needs it */
var TRUST_HINT = "or the trust option for a container or volume that needs it";
/** The write permission, the group's and every user's, that `trust` doesn't accept in a directory of group `gid` */
function untrustedWrite(gid, { groups = [], everyone = false }) {
	return everyone ? 0 : groups.includes(gid) ? 2 : 18;
}
/**
* Refuses, with code EINSECURE, a path another user could change between its check and its use, to
* point the queue at another of this user's directories. Each entry along it is refused:
* - in a directory another user owns, who can rename any entry in it and put a link in its place;
* - in a directory every user can write without the sticky bit, where any user can replace any entry;
* - in a sticky one every user can write (/tmp), if another user owns it, so could replace it;
* - a link another user owns, in a directory other users can write.
* Root's entries and directories are fine (macOS's /tmp is root's link to /private/tmp), and so are
* directories the user's own group can write (umask 002 makes home directories 0775). Linux follows
* no other user's link in a sticky directory, but macOS does. Windows is skipped, as by
* checkDirectory. The path is walked as written, so the path a link leads to is checked apart.
* `trust` makes the user's exceptions: its owners count as root, write permission its groups have
* counts as none, and with `everyone`, so does every user's.
* @param mustExist - False before the directory is made: the walk stops at the first missing entry,
* as what follows can't be anyone's yet. True after: a missing entry was removed meanwhile.
*/
async function checkLinks(fs, dir, { mustExist = false, trust = {} } = {}) {
	const me = fs.uid;
	if (me === void 0) return;
	const { owners = [] } = trust;
	const mine = (uid) => uid === me || uid === 0 || owners.includes(uid);
	const entries = [];
	for (let entry = node_path.default.resolve(dir); node_path.default.dirname(entry) !== entry; entry = node_path.default.dirname(entry)) entries.unshift(entry);
	for (const entry of entries) {
		let stat;
		try {
			stat = await fs.lstat(entry);
		} catch (error) {
			if (!mustExist && errorCode(error) === "ENOENT") return;
			throw error;
		}
		const parent = await fs.stat(node_path.default.dirname(entry));
		const writable = parent.mode & untrustedWrite(parent.gid, trust);
		const everyone = (writable & 2) !== 0;
		const group = (writable & 16) !== 0;
		const refuse = (why) => directoryError("EINSECURE", entry, `PersistentQueue: ${entry} ${why}, so it could be replaced, or pointed elsewhere; use a directory of your own, ${TRUST_HINT}`);
		if (!mine(parent.uid)) throw refuse(`is in a directory user ${parent.uid} owns`);
		if (everyone && (parent.mode & S_ISVTX) === 0) throw refuse("is in a directory every user can write, with no sticky bit");
		if (mine(stat.uid)) continue;
		if (everyone) throw refuse(`is user ${stat.uid}'s, in a directory every user can write`);
		if (stat.isSymbolicLink && group) throw refuse(`is a link user ${stat.uid} owns, in a directory other users can write`);
	}
}
/**
* Refuses, with code EINSECURE, a directory another user (not root, nor one of the trusted
* owners) owns, or one others can write, unless trusted to: they could plant links and special
* files in it, or replace the queue's files. Windows is skipped:
* its files have ACLs, which a new directory inherits, rather than an owner and mode bits.
*/
async function checkDirectory(fs, dir, trust = {}) {
	if (fs.uid === void 0) return;
	const { owners = [] } = trust;
	const { uid, gid, mode } = await fs.stat(dir);
	const untrusted = untrustedWrite(gid, trust);
	const rootsTrusted = uid === 0 && (mode & 18 & ~untrusted) !== 0;
	if (uid !== fs.uid && !rootsTrusted && !owners.includes(uid)) throw directoryError("EINSECURE", dir, `PersistentQueue: ${dir} is owned by user ${uid}, not by this process's user ${fs.uid}, who must own the queue directory, unless the trust option allows it`);
	if ((mode & untrusted) !== 0) throw directoryError("EINSECURE", dir, `PersistentQueue: other users can write to ${dir} (its mode is ${(mode & 4095).toString(8)}); run chmod go-w ${dir}, use a directory only its owner can write, ${TRUST_HINT}`);
}
/**
* Creates a directory and any missing parents. A new directory's entry is in its parent, so the
* parent of each one created is synced; otherwise a crash could lose the directory, and every
* file in it, after their own data was synced. The parent of an existing directory is synced
* too: the process that made it may have died before syncing. On Windows, where syncDir does
* nothing, the next datasync of any file makes the directory durable.
*
* Syncing a directory opens it, which needs read permission. A parent this user can enter or write
* but not read (mode 0711 or 0733, say) can't be synced, and is left as it is: the directory is
* still usable, and a new one's entry reaches the disk as the file system writes it back.
*/
async function ensureDirectory(fs, dir) {
	const first = await fs.mkdir(dir);
	const resolved = node_path.default.resolve(dir);
	if (first === void 0) {
		await syncParent(fs, resolved);
		return;
	}
	const stop = node_path.default.dirname(node_path.default.resolve(first));
	for (let d = resolved; d !== stop && node_path.default.dirname(d) !== d; d = node_path.default.dirname(d)) await syncParent(fs, d);
}
async function syncParent(fs, dir) {
	try {
		await fs.syncDir(node_path.default.dirname(dir));
	} catch (error) {
		const code = errorCode(error);
		if (code !== "EACCES" && code !== "EPERM") throw error;
	}
}
// src/internal/lineReader.ts
/** Bytes read at a time */
var CHUNK$1 = 1048576;
/** Opens a file to read; anything but a regular file is a CorruptionError naming it */
async function openFile(fs, file) {
	try {
		return await fs.openRead(file);
	} catch (error) {
		if (errorCode(error) === "EFTYPE") throw new CorruptionError(file, "it is not a regular file");
		throw error;
	}
}
var LineReader = class LineReader {
	handle;
	chunk;
	/** The chunk being read, from `start` on */
	buffer = Buffer.alloc(0);
	start = 0;
	/** Where the next chunk starts in the file */
	position = 0;
	/** The file offset of the next unread byte */
	offset = 0;
	constructor(handle, chunk) {
		this.handle = handle;
		this.chunk = chunk;
	}
	/**
	* Opens a regular file to read. Anything else is a CorruptionError naming it; other errors,
	* such as ENOENT, pass on.
	* @param chunk - Bytes read at a time, 1 MiB by default
	*/
	static async open(fs, file, { chunk = CHUNK$1 } = {}) {
		return new LineReader(await openFile(fs, file), chunk);
	}
	/** The next line, keeping its bytes only if there are at most `limit` of them; undefined at the end */
	async next(limit) {
		const offset = this.offset;
		const parts = [];
		let length = 0;
		for (;;) {
			if (this.start >= this.buffer.length && !await this.fill()) return length === 0 ? void 0 : {
				kind: "partial",
				offset
			};
			const newline = this.buffer.indexOf(10, this.start);
			const stop = newline < 0 ? this.buffer.length : newline;
			const part = this.buffer.subarray(this.start, stop);
			length += part.length;
			if (length <= limit) parts.push(part);
			this.offset += part.length;
			this.start = stop;
			if (newline >= 0) {
				this.start++;
				this.offset++;
				if (length > limit) return {
					kind: "long",
					offset,
					end: this.offset
				};
				return {
					kind: "line",
					bytes: parts.length === 1 ? parts[0] : Buffer.concat(parts),
					offset,
					end: this.offset
				};
			}
		}
	}
	/** Whether the file ends where reading stopped */
	async atEnd() {
		return this.start >= this.buffer.length && !await this.fill();
	}
	close() {
		return this.handle.close();
	}
	/** Reads the next chunk; false at the end of the file */
	async fill() {
		const buffer = Buffer.allocUnsafe(this.chunk);
		const count = await this.handle.read(buffer, this.position);
		this.position += count;
		this.buffer = buffer.subarray(0, count);
		this.start = 0;
		return count > 0;
	}
};
/**
* Reads a small file whole, reading no more than `limit` bytes and one more.
* @returns Its bytes, or undefined if it has more than `limit`
* @throws {CorruptionError} If it isn't a regular file
*/
async function readSmallFile(fs, file, limit) {
	const handle = await openFile(fs, file);
	try {
		const buffer = Buffer.alloc(limit + 1);
		let length = 0;
		for (let count = -1; count !== 0 && length < buffer.length; length += count) count = await handle.read(buffer.subarray(length), length);
		return length > limit ? void 0 : buffer.subarray(0, length);
	} finally {
		await closeQuietly(handle);
	}
}
/**
* Decodes the record lines from where a reader is to the end of its file. A torn write at the end
* is left out, and validLength stops before it: a last line with no newline, a damaged last line,
* or a damaged line that starts within `tornTail` bytes of the end, with everything after it. Any
* other damaged line throws CorruptionError. A line of more than `limit` bytes is damaged. `path`
* names the file in errors.
*/
async function decodeRecords(reader, path, limit = Infinity, tornTail = 0) {
	const records = [];
	let validLength = reader.offset;
	for (let line = await reader.next(limit); line && line.kind !== "partial"; line = await reader.next(limit)) {
		const decoded = line.kind === "line" ? decodeLine(line.bytes) : {
			ok: false,
			reason: `a record line longer than ${limit} bytes`
		};
		if (!decoded.ok) {
			if (await endsWithin(reader, line.offset, tornTail)) break;
			throw new CorruptionError(path, decoded.reason, { offset: line.offset });
		}
		records.push(decoded.value);
		validLength = line.end;
	}
	return {
		records,
		validLength,
		size: reader.offset
	};
}
/**
* Whether the file ends where the reader is, or within `tail` bytes of `offset`. Reads on, keeping
* none of the bytes, to the end or until it passes the tail.
*/
async function endsWithin(reader, offset, tail) {
	if (await reader.atEnd()) return true;
	for (let line = await reader.next(0); line; line = await reader.next(0)) if (reader.offset - offset > tail) return false;
	return true;
}
// src/internal/promises.ts
/**
* Marks a promise as handled, so a caller that doesn't await it (an event listener, say) can't
* cause an unhandled rejection; a caller that does still sees the rejection.
*/
function handled(promise) {
	promise.catch(() => void 0);
	return promise;
}
/** Resolves after `ms` milliseconds */
var wait = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
// src/internal/records.ts
/** About how many bytes of ids one take record holds */
var TAKE_BYTES = 1048576;
/** How much of a dead item's error message is recorded: recovery doesn't use it, and it has no size limit */
var ERROR_CHARS = 1024;
/**
* The JSON of a put record, built around the item's JSON rather than encoding the item again: the
* same text as JSON.stringify of `{ op: 'put', item, at }`, the record recordEvents writes.
* @param itemJson - What JSON.stringify wrote for the item, or for a value the item was parsed from
*/
function putJson(itemJson, at) {
	return `{"op":"put","item":${itemJson},"at":${JSON.stringify(at)}}`;
}
/**
* The start of an error's message, as a dead record keeps it. Never throws, though the message may
* be anything, or a getter that throws: write() must not throw.
*/
function messageOf(error) {
	let message;
	try {
		message = error.message;
	} catch {
		return "";
	}
	return safeString(message).slice(0, ERROR_CHARS);
}
/**
* A non-empty string, or a finite number. ProcessQueue also takes Infinity, but JSON can't write it
* (JSON.stringify writes null), so an id read as Infinity (JSON.parse reads 1e400 so) would be
* written back as no id at all.
*/
var isItemID = (id) => typeof id === "string" && id.length > 0 || typeof id === "number" && Number.isFinite(id);
/** An object or an array: what JSON nests */
var isNested = (value) => typeof value === "object" && value !== null;
/** An object, not an array: a JSON object */
var isObject = (value) => isNested(value) && !Array.isArray(value);
/** A safe integer of 0 or more: a count, a generation, an id of a user or group */
var isCount = (value) => Number.isSafeInteger(value) && value >= 0;
/** A finite number: a time, in ms since the epoch */
var isTime = (value) => Number.isFinite(value);
/** A plain object with a valid id */
var isItem = (value) => isObject(value) && isItemID(value.id);
/**
* Whether a value JSON.parse returned nests at most `max` levels deep, an object or array being one
* level. Iterative, so a value nested too deeply for the stack is measured too. Only the objects
* and arrays still to see are kept, and an array's values aren't copied: a wide item of plain values
* needs no more memory than it has.
*/
function nestsWithin(value, max) {
	if (!isNested(value)) return true;
	const pending = [[value, 1]];
	for (let next = pending.pop(); next; next = pending.pop()) {
		const [current, depth] = next;
		if (depth > max) return false;
		if (Array.isArray(current)) for (let index = 0; index < current.length; index++) {
			const child = current[index];
			if (isNested(child)) pending.push([child, depth + 1]);
		}
		else for (const key of Object.keys(current)) {
			const child = current[key];
			if (isNested(child)) pending.push([child, depth + 1]);
		}
	}
	return true;
}
/** An item as read from disk: a plain object with a valid id, nested at most MAX_STORED_DEPTH levels */
var isStoredItem = (value) => isItem(value) && nestsWithin(value, 512);
var invalid = (op, field) => /* @__PURE__ */ new TypeError(`a "${op}" record needs a valid ${field}`);
var check = (ok, op, field) => {
	if (!ok) throw invalid(op, field);
};
var checkId = (record, op) => check(isItemID(record.id), op, "id");
var checkItem = (record, op) => check(isStoredItem(record.item), op, "item");
var checkTime = (record, op, field) => check(isTime(record[field]), op, field);
var checkAttempt = (record, op) => check(isCount(record.attempt) && record.attempt >= 1, op, "attempt");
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
	dead: checkItem,
	release: checkId,
	clear: () => void 0,
	clearDead: () => void 0
};
/**
* Checks a decoded record's shape. Extra fields are ignored.
* @throws {TypeError} For an unknown op or a malformed field
*/
function parseRecord(value) {
	if (!isObject(value)) throw new TypeError("the record is not an object");
	const { op } = value;
	if (typeof op !== "string" || !Object.hasOwn(CHECKS, op)) throw new TypeError(`unknown op ${describeValue(op)}`);
	CHECKS[op](value, op);
	return value;
}
/** A 'processing' event's items as a list: ProcessQueue passes one item for a take, a list for a batch */
var asList = (taken) => Array.isArray(taken) ? taken : [taken];
/**
* Turns a queue's events into records, written as each event fires. Register it before any other
* listener, so a listener's re-entrant change is recorded after the event that led to it.
*
* Some changes have no event, and the wrapper writes their records itself: `clear` and `clearDead`
* before it calls ProcessQueue, and `release` for a timed-out item it couldn't queue again. A
* timeout writes nothing here: the wrapper's re-queue is recorded as a put, which stands for the
* release too, so a torn write can't keep a release and lose the put.
* @param write - Must not throw: ProcessQueue would report the error to onListenerError and go on.
* Its second argument is true for the delete record of an expired item.
* @param now - The clock, which must agree with the one ProcessQueue uses for enqueue and retry times
*/
function recordEvents(queue, write, now = () => Date.now()) {
	queue.on("added", (item) => write({
		op: "put",
		item,
		at: now()
	}));
	queue.on("processing", (taken) => {
		let ids = [];
		let bytes = 0;
		for (const { id } of asList(taken)) {
			const size = Buffer.byteLength(JSON.stringify(id)) + 1;
			if (ids.length > 0 && bytes + size > TAKE_BYTES) {
				write({
					op: "take",
					ids
				});
				ids = [];
				bytes = 0;
			}
			ids.push(id);
			bytes += size;
		}
		write({
			op: "take",
			ids
		});
	});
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
	}, true));
	const recordedAtError = /* @__PURE__ */ new Map();
	queue.on("error", (item, error, retry) => {
		if (!retry) {
			recordedAtError.set(item.id, (recordedAtError.get(item.id) ?? 0) + 1);
			write({
				op: "dead",
				item,
				error: messageOf(error)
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
			error: messageOf(error)
		});
	});
}
// src/internal/checkpoint.ts
/** The snapshot's lists, in the order format 2 writes them */
var LISTS = [
	"queue",
	"inProcess",
	"deadLetterQueue",
	"itemState"
];
/** Bytes written at a time, about */
var CHUNK = 1048576;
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
/**
* Encodes a checkpoint in the current format, synchronously, so it holds the snapshot as it is
* now, whatever happens to the queue before it is written.
*/
function encodeCheckpoint({ generation, snapshot }) {
	const lists = LISTS.map((name) => snapshot[name] ?? []);
	const counts = Object.fromEntries(LISTS.map((name, index) => [name, lists[index].length]));
	const chunks = [];
	let pending = [];
	let size = 0;
	const add = (record) => {
		const line = encodeRecord(record);
		pending.push(line);
		size += line.length;
		if (size >= CHUNK) {
			chunks.push(Buffer.concat(pending));
			pending = [];
			size = 0;
		}
	};
	add({
		format: 2,
		generation,
		counts
	});
	for (const list of lists) for (const entry of list) add(entry);
	if (pending.length > 0) chunks.push(Buffer.concat(pending));
	return { chunks };
}
/**
* Replaces the checkpoint. It is written to a temp file and synced, renamed over the checkpoint,
* and then the directory is synced, so a crash at any point leaves the old checkpoint or the new
* one, both complete. Rejects, leaving the old checkpoint, if any step fails; a failed directory
* sync may leave the new one in place, but not yet durable. Callers run one at a time: two at
* once would share the temp file.
*
* A leftover temp file is removed first, and the new one created exclusively, so a link planted
* in its place is never written through.
*/
async function writeCheckpoint(fs, dir, checkpoint, { sleep = wait, abort } = {}) {
	const temp = node_path.default.join(dir, CHECKPOINT_TEMP);
	const target = node_path.default.join(dir, CHECKPOINT);
	const { chunks } = "chunks" in checkpoint ? checkpoint : encodeCheckpoint(checkpoint);
	try {
		await fs.unlink(temp).catch(ignoreMissing);
		const handle = await fs.open(temp, "wx");
		try {
			for (const chunk of chunks) await handle.write(chunk);
			await handle.datasync();
		} catch (error) {
			await closeQuietly(handle);
			throw error;
		}
		await handle.close();
		const aborted = abort?.();
		if (aborted) throw aborted.error;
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
* Reads the checkpoint, in format 2 or 1, a chunk at a time; undefined if there is none. Throws
* CorruptionError for a damaged one (it is only ever renamed into place complete and synced), or
* one that isn't a regular file, and an Error for one written in a newer format.
*/
async function readCheckpoint(fs, dir) {
	const file = node_path.default.join(dir, CHECKPOINT);
	let reader;
	try {
		reader = await LineReader.open(fs, file);
	} catch (error) {
		if (errorCode(error) === "ENOENT") return void 0;
		throw error;
	}
	try {
		return await readFrom(reader, file, await startsAsFormat1(fs, file) ? FORMAT_1_HEADER_BYTES : MAX_LINE_BYTES);
	} finally {
		await closeQuietly(reader);
	}
}
/**
* The most a format 1 header can be: it holds the whole snapshot, as long as the queue's JSON, up to
* the most a string can decode from, a UTF-16 unit taking at most 3 bytes
*/
var FORMAT_1_HEADER_BYTES = 3 * node_buffer.constants.MAX_STRING_LENGTH + 10;
/** How 0.1.0 began its checkpoint's one line: the CRC, then JSON.stringify of { format: 1, ... } */
var FORMAT_1_START = /^[0-9a-f]{8} \{"format":1,/;
/**
* Whether the checkpoint begins as 0.1.0 wrote it. Only then is its header read up to
* FORMAT_1_HEADER_BYTES: any other header is short, and damage with no newline (a zero-filled file,
* say) would otherwise be kept up to that size, about 1.5 GiB, before it was refused.
*/
async function startsAsFormat1(fs, file) {
	const handle = await fs.openRead(file);
	try {
		const start = Buffer.alloc(21);
		const length = await handle.read(start, 0);
		return FORMAT_1_START.test(start.subarray(0, length).toString("latin1"));
	} finally {
		await closeQuietly(handle);
	}
}
async function readFrom(reader, file, headerBytes) {
	const corrupt = (reason, offset) => new CorruptionError(file, reason, offset === void 0 ? {} : { offset });
	const next = async (limit) => {
		const line = await reader.next(limit);
		if (!line || line.kind === "partial") throw corrupt("it ends early", line?.offset ?? reader.offset);
		if (line.kind === "long") throw corrupt(`a record line longer than ${limit} bytes`, line.offset);
		const decoded = decodeLine(line.bytes);
		if (!decoded.ok) throw corrupt(decoded.reason, line.offset);
		return decoded.value;
	};
	const header = await next(headerBytes);
	if (!isObject(header)) throw corrupt("the record is not an object");
	const { format, generation } = header;
	if (typeof format === "number" && Number.isSafeInteger(format) && format > 2) throw new Error(`${file} was written in format ${format}, by a newer version of @mdaemon/persistent-queue; this version reads format 2 and earlier`);
	if (format !== 1 && format !== 2) throw corrupt(`unknown format ${describeValue(format)}`);
	if (!isCount(generation)) throw corrupt(`invalid generation ${describeValue(generation)}`);
	let snapshot;
	if (format === 1) {
		snapshot = header.snapshot;
		if (!isObject(snapshot)) throw corrupt("the snapshot is not an object");
		for (const name of LISTS) {
			const list = snapshot[name];
			const tooLarge = (entry) => nestsWithin(entry, 512) && !fitsInLine(putJson(JSON.stringify(entry), Number.MAX_SAFE_INTEGER));
			if (Array.isArray(list) && list.some(tooLarge)) throw corrupt(`its ${name} holds an entry too long for a record line, over ${MAX_LINE_BYTES} bytes`);
		}
	} else {
		const { counts } = header;
		if (!isObject(counts) || !LISTS.every((name) => isCount(counts[name]))) throw corrupt(`invalid counts ${describeValue(counts)}`);
		const lists = {};
		for (const name of LISTS) {
			const entries = [];
			for (let index = 0; index < counts[name]; index++) entries.push(await next(MAX_LINE_BYTES));
			lists[name] = entries;
		}
		snapshot = lists;
	}
	if (!await reader.atEnd()) throw corrupt("more records follow the snapshot", reader.offset);
	return {
		generation,
		snapshot
	};
}
// src/internal/compactor.ts
/** After an automatic compaction fails, the next waits this long, doubling to the maximum */
var BACKOFF_MIN = 1e3;
var BACKOFF_MAX = 6e4;
/** 16 MiB, or 100,000 records */
var DEFAULT_THRESHOLDS = {
	bytes: 16777216,
	records: 1e5
};
var byteSize = ({ chunks }) => chunks.reduce((total, chunk) => total + chunk.length, 0);
var Compactor = class {
	fs;
	directory;
	journal;
	generation;
	thresholds;
	host;
	/** The compaction running now; callers share it */
	compacting;
	scheduled = false;
	/** The checkpoint before the newest journal, which the compaction that started it failed to write */
	unwritten;
	backoff = 0;
	/** Tries an automatic compaction again, after one failed; none starts meanwhile */
	retry;
	/**
	* @param journal - The journal the queue writes; the compactor rotates it
	* @param generation - The current checkpoint's, and the journal's
	*/
	constructor(fs, directory, journal, generation, thresholds, host) {
		this.fs = fs;
		this.directory = directory;
		this.journal = journal;
		this.generation = generation;
		this.thresholds = thresholds;
		this.host = host;
	}
	/**
	* Compacts now. Calls during a compaction share it. A failed checkpoint write rejects but isn't
	* fatal; a failed rotation is the journal failing, which fails the host.
	*/
	compact() {
		this.compacting ??= handled(this.compactNow().finally(() => {
			this.compacting = void 0;
		}));
		return this.compacting;
	}
	/** Starts a compaction soon, outside the caller's event, if the journal has grown enough */
	schedule() {
		if (this.scheduled || this.compacting || this.retry || !this.host.isOpen() || this.host.failure()) return;
		if (this.journal.bytes < this.thresholds.bytes && this.journal.records < this.thresholds.records) return;
		this.scheduled = true;
		setImmediate(() => {
			this.scheduled = false;
			this.autoCompact();
		});
	}
	/** Tries a failed compaction no more */
	stopRetrying() {
		clearTimeout(this.retry);
		this.retry = void 0;
	}
	/** Waits for the compaction running, if any, whatever its outcome */
	async idle() {
		await this.compacting?.catch(() => void 0);
	}
	/** Forgets the checkpoint a compaction failed to write: close() writes one of its own */
	dropUnwritten() {
		this.unwritten = void 0;
	}
	/** Writes the checkpoint of the queue as it is, once the journal is closed, then deletes the old files */
	async writeFinal() {
		const generation = this.generation + 1;
		await writeCheckpoint(this.fs, this.directory, {
			generation,
			snapshot: this.host.snapshot()
		});
		this.generation = generation;
		await this.deleteOldFiles();
	}
	/** Deletes the journals before the current generation, and a leftover checkpoint temp file */
	async deleteOldFiles() {
		const old = (await listJournals(this.fs, this.directory).catch(() => [])).filter((generation) => generation < this.generation);
		for (const file of [...old.map(journalName), CHECKPOINT_TEMP]) await this.fs.unlink(node_path.default.join(this.directory, file)).catch(() => void 0);
	}
	async compactNow() {
		let fresh;
		if (this.unwritten) {
			if (this.journal.records > 0) {
				fresh = encodeCheckpoint({
					generation: this.generation + 1,
					snapshot: this.host.snapshot()
				});
				if (byteSize(fresh) >= byteSize(this.unwritten)) fresh = void 0;
			}
			if (!fresh) {
				await this.writeUnwritten(this.unwritten);
				if (this.journal.records === 0) return;
			}
		}
		const generation = this.generation + 1;
		const checkpoint = fresh ?? encodeCheckpoint({
			generation,
			snapshot: this.host.snapshot()
		});
		const rotated = this.journal.rotate(journalPath(this.directory, generation));
		this.generation = generation;
		try {
			await rotated;
		} catch (error) {
			this.host.fail(error);
			throw error;
		}
		this.unwritten = checkpoint;
		await this.writeUnwritten(checkpoint);
	}
	/** Writes the checkpoint for the current journal, then deletes the old files */
	async writeUnwritten(checkpoint) {
		await writeCheckpoint(this.fs, this.directory, checkpoint, { abort: () => this.host.failure() });
		const failure = this.host.failure();
		if (failure) throw failure.error;
		this.unwritten = void 0;
		await this.deleteOldFiles();
		this.backoff = 0;
		this.stopRetrying();
	}
	/**
	* Compacts, unless the queue stopped. One that fails is tried again on a timer, after a second,
	* then after waits that double, up to a minute; the old journals hold everything meanwhile.
	*/
	autoCompact() {
		if (!this.host.isOpen() || this.host.failure()) return;
		this.compact().catch((error) => {
			if (this.host.failure()) return;
			if (this.host.isOpen()) {
				this.backoff = Math.min(BACKOFF_MAX, Math.max(BACKOFF_MIN, this.backoff * 2));
				this.retry = setTimeout(() => {
					this.retry = void 0;
					this.autoCompact();
				}, this.backoff);
				this.retry.unref?.();
			}
			this.host.onError(error);
		});
	}
};
// src/internal/events.ts
var EventRegistry = class {
	onListenerError;
	/**
	* Each event's on() and once() handlers. Each registration has a token, so a handler removed and
	* added again during an emit counts as a new one, as in ProcessQueue.
	*/
	events = /* @__PURE__ */ new Map();
	/** @param onListenerError - Called when a handler throws, with the event's name; console.error by default */
	constructor(onListenerError) {
		this.onListenerError = onListenerError;
	}
	/**
	* Registers a handler for an event. Registering it again changes nothing; on() and once()
	* registrations are separate, as in ProcessQueue.
	* @returns True for the event's first registration
	*/
	add(mode, event, handler) {
		let registered = this.events.get(event);
		const first = registered === void 0;
		if (!registered) {
			registered = {
				on: /* @__PURE__ */ new Map(),
				once: /* @__PURE__ */ new Map()
			};
			this.events.set(event, registered);
		}
		if (!registered[mode].has(handler)) registered[mode].set(handler, Symbol(event));
		return first;
	}
	/** Removes a handler registered with on() or once(), or both */
	remove(event, handler) {
		const registered = this.events.get(event);
		registered?.on.delete(handler);
		registered?.once.delete(handler);
	}
	/** Whether the event was ever registered, though its handlers may since have been removed */
	has(event) {
		return this.events.has(event);
	}
	/**
	* Calls an event's handlers as ProcessQueue's own event bus does: the on() handlers, then the
	* once() ones; a handler added during the emit is first called on the next one, and one removed
	* during it isn't called. Each handler's error goes to onListenerError, and the others still run.
	*/
	emit(event, args) {
		const registered = this.events.get(event);
		if (!registered) return;
		const always = [...registered.on];
		const once = [...registered.once];
		for (const [handler, token] of always) if (registered.on.get(handler) === token) this.call(event, handler, args);
		for (const [handler, token] of once) {
			if (registered.once.get(handler) !== token) continue;
			registered.once.delete(handler);
			this.call(event, handler, args);
		}
	}
	call(event, handler, args) {
		try {
			handler(...args);
		} catch (listenerError) {
			const report = this.onListenerError ?? ((thrown) => console.error(`PersistentQueue: "${event}" listener threw`, thrown));
			try {
				report(listenerError, event);
			} catch {}
		}
	}
};
// src/internal/journal.ts
/**
* Reads a journal's records, a chunk at a time. A torn write at the end is left out, and
* `validLength` stops before it (so it is below `size`, the file's length): damage in the last
* line, or starting within MAX_BATCH_BYTES of the end, and everything after it. Damage anywhere
* else, a line longer than MAX_LINE_BYTES included, throws CorruptionError, and so does a journal
* that isn't a regular file.
*/
async function readJournal(fs, file) {
	const reader = await LineReader.open(fs, file);
	try {
		return await decodeRecords(reader, file, MAX_LINE_BYTES, MAX_BATCH_BYTES);
	} finally {
		await closeQuietly(reader);
	}
}
function deferred() {
	let settle;
	return {
		promise: handled(new Promise((resolve, reject) => {
			settle = {
				resolve,
				reject
			};
		})),
		...settle
	};
}
/**
* Appends records to a journal with group commit: the records appended while a flush is running,
* or in the same tick, share one write and one datasync, up to MAX_BATCH_BYTES of them. Any
* failure stops the writer for good.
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
	fileBytes = 0;
	fileRecords = 0;
	/** The newest append's promise */
	last = Promise.resolve();
	constructor(fs, handle, file) {
		this.fs = fs;
		this.handle = handle;
		this.segments = [{
			file,
			batches: []
		}];
	}
	/**
	* Creates a journal, and syncs its directory so the file's name is durable before any record
	* in it is acknowledged (on Windows, the first datasync makes it durable, as NTFS logs metadata
	* changes in order). A journal is always new: if anything exists at `file`, a link included,
	* this fails with EEXIST and leaves it alone.
	*/
	static async open(fs, file) {
		const handle = await fs.open(file, "wx");
		try {
			await fs.syncDir(node_path.default.dirname(file));
			return new JournalWriter(fs, handle, file);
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
		return this.appendLine(encodeRecord(record));
	}
	/**
	* Adds a record line, as encodeRecord or encodeJson made it. Resolves once it is on disk. The
	* lines appended until the next flush starts share it, and so share one promise, as long as
	* they fit in MAX_BATCH_BYTES; the next line starts another batch.
	*/
	appendLine(line) {
		const refused = this.refusal();
		if (refused) return refused;
		const { batches } = this.segments[this.segments.length - 1];
		let batch = batches.at(-1);
		if (!batch || batch.bytes + line.length > 1048576) {
			batch = {
				chunks: [],
				bytes: 0,
				done: deferred()
			};
			batches.push(batch);
		}
		batch.chunks.push(line);
		batch.bytes += line.length;
		this.fileBytes += line.length;
		this.fileRecords++;
		this.schedule();
		this.last = batch.done.promise;
		return this.last;
	}
	/**
	* Resolves once every record appended so far is on disk; rejects with the failure that stopped
	* the writer. Batches settle in order, so the last batch's promise stands for all of them.
	*/
	sync() {
		return this.failed ? this.rejection() : this.last;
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
		const created = deferred();
		this.segments.push({
			file,
			batches: [],
			created
		});
		this.fileBytes = 0;
		this.fileRecords = 0;
		this.schedule();
		return created.promise;
	}
	/** Writes what is pending, then closes the file. Rejects with the failure that stopped the writer, if one did. */
	close() {
		this.closing ??= handled(this.shutdown());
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
	/** A promise, already handled, rejected with `error`: by default, the failure that stopped the writer */
	rejection(error = this.error) {
		return handled(Promise.reject(error));
	}
	refusal() {
		if (this.failed) return this.rejection();
		if (this.closing) return this.rejection(/* @__PURE__ */ new Error("The journal is closed"));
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
				const batch = current.batches.shift();
				if (batch) await this.flush(batch);
				else if (next) await this.advance(next);
				else break;
			}
		} finally {
			this.running = false;
		}
	}
	/** Writes and syncs the current file's oldest batch, which run() took off its list; later appends start the next one */
	async flush(batch) {
		try {
			await this.handle.write(Buffer.concat(batch.chunks));
			await this.handle.datasync();
		} catch (error) {
			await this.fail(error, batch.done);
			return;
		}
		batch.done.resolve();
	}
	/** Closes the finished file, then creates the next one and makes its name durable */
	async advance(next) {
		try {
			await this.handle.close();
			this.segments.shift();
			this.handle = await this.fs.open(next.file, "wx");
			await this.fs.syncDir(node_path.default.dirname(next.file));
		} catch (error) {
			await this.fail(error);
			return;
		}
		next.created?.resolve();
		next.created = void 0;
	}
	/**
	* Stops the writer for good, rejecting everything pending: the batch being written, if any, then
	* each file's waiting batches and creation, in order. A failed datasync is never retried: the
	* kernel may already have dropped the pages it couldn't write, so a later success would prove
	* nothing.
	*/
	async fail(error, inFlight) {
		this.failed = true;
		this.error = error;
		inFlight?.reject(error);
		for (const pending of this.segments) {
			for (const batch of pending.batches) batch.done.reject(error);
			pending.batches = [];
			pending.created?.reject(error);
		}
		await closeQuietly(this.handle);
	}
};
// src/internal/limits.ts
var QueueLimits = class {
	queue;
	options;
	/** Ids awaiting a retry; one that is queued or in process has since fired, and is dropped when seen */
	awaiting = /* @__PURE__ */ new Set();
	/**
	* Queued ids in the order they arrived, the earliest first, for drop-oldest. The records that
	* take an id out of the queue (take, delete, dead, clear) remove it, but not at once for every
	* one: ProcessQueue takes all expired items out, then emits 'expired' for each, so a listener
	* can see ids here that are gone. The queued ids not here are retries that re-entered with no
	* record.
	*/
	arrivals = /* @__PURE__ */ new Set();
	/**
	* Ids oldest() found gone from the queue with their records still to come: expired items, as
	* ProcessQueue takes every expired item out, then emits 'expired' for each
	*/
	gone = /* @__PURE__ */ new Set();
	/** A retry was seen back in the queue or in process, with no record: it may have no arrival */
	refired = false;
	/**
	* The items admit() is evicting for, which aren't queued yet, the earliest first. They count as
	* queued, so an add by a 'removed' listener finds the queue full, as it would in ProcessQueue,
	* which emits 'removed' once the new item is in; one of the same id finds room, as an update
	* would; and with nothing else queued, one evicts the earliest, as ProcessQueue's would.
	*/
	incoming = [];
	/** The items being admitted that were evicted so, not to be queued */
	evictedIncoming = /* @__PURE__ */ new WeakSet();
	/**
	* Counts the records that move items in the queue's order, as ProcessQueue counts its changes:
	* place() tells from it that the comparator made one. Updating an item in place, a retry or a
	* dead letter leaving process, an ack or clearing the dead letters doesn't count.
	*/
	changes = 0;
	constructor(queue, options) {
		this.queue = queue;
		this.options = options;
	}
	/**
	* Whether admit() is evicting for an item not yet queued. ProcessQueue evicts once the new item
	* is in, so the queue is neither empty nor idle meanwhile, whatever it emits.
	*/
	get evicting() {
		return this.admitting() > 0;
	}
	/**
	* Whether an item admit() let in was evicted meanwhile, by an add while it evicted for it: then
	* it isn't to be queued. Asked once, for the item admit() was given.
	*/
	wasEvicted(item) {
		return this.evictedIncoming.delete(item);
	}
	/** The items being admitted, and not evicted */
	admitting() {
		return this.incoming.reduce((count, { evicted }) => count + (evicted ? 0 : 1), 0);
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
				if (!(this.options.emplace && this.arrivals.has(id))) {
					this.arrive(id);
					this.changes++;
				}
				break;
			}
			case "requeue":
				this.arrive(record.id);
				this.changes++;
				break;
			case "retry":
				this.awaiting.add(record.id);
				break;
			case "take":
				record.ids.forEach((id) => this.leave(id));
				this.changes++;
				break;
			case "delete":
				if (!this.awaiting.has(record.id)) this.changes++;
				if (!this.present(record.id)) this.leave(record.id);
				break;
			case "dead":
				this.leave(record.item.id);
				break;
			case "clear": {
				this.changes++;
				const pending = [...this.arrivals, ...this.gone].filter((id) => !this.present(id));
				this.awaiting.clear();
				this.arrivals.clear();
				this.gone.clear();
				this.incoming.length = 0;
				pending.forEach((id) => this.gone.add(id));
				break;
			}
		}
	}
	/**
	* Decides whether an item may go to queueItem. For a new item when the queue is full: throws
	* for 'reject', returns false for 'drop-newest', and for 'drop-oldest' removes the oldest queued
	* item first: with nothing else queued, the earliest item being admitted, which wasEvicted() then
	* reports (or returns false if only retries fill the queue). An id in process or awaiting a
	* retry, and an update, are left to queueItem, which never overflows on them.
	* @throws Whatever the comparator throws, before anything is evicted
	*/
	admit(item) {
		if (this.queue.length() + this.awaiting.size + this.admitting() < this.options.maxSize) return true;
		const { id } = item;
		if (this.incoming.some((other) => !other.evicted && other.id === id) || this.queue.isProcessing(id) || this.isAwaiting(id) || this.queue.has(id)) return true;
		if (this.count() < this.options.maxSize) return true;
		switch (this.options.overflowStrategy) {
			case "reject": throw new Error("Queue size limit reached");
			case "drop-newest": return false;
			case "drop-oldest": {
				const oldest = this.oldest();
				const victim = oldest === void 0 ? this.incoming.find((other) => !other.evicted) : void 0;
				if (oldest === void 0 && !victim) return false;
				this.place(item, oldest ?? victim.id);
				this.incoming.push({
					id,
					item,
					evicted: false
				});
				try {
					if (victim) {
						victim.evicted = true;
						this.evictedIncoming.add(victim.item);
						this.options.onEvictIncoming?.(victim.item);
					} else this.queue.removeFromQueue(oldest);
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
	* throws, or changes the queue, leaves the rest of it as it was; here, too, it throws before
	* anything is evicted.
	*/
	place(item, evicting) {
		const { comparator } = this.options;
		if (!comparator) return;
		const changes = this.changes;
		for (const other of this.queue) {
			if (other.id === evicting) continue;
			const order = comparator(item, other);
			if (this.changes !== changes) throw new Error("ProcessQueue: the comparator changed the queue");
			if (order < 0) return;
		}
	}
	/** Queued items plus those awaiting a retry, which hold their places, and those being admitted */
	count() {
		this.awaiting.forEach((id) => this.isAwaiting(id));
		return this.queue.length() + this.awaiting.size + this.admitting();
	}
	isAwaiting(id) {
		if (!this.awaiting.has(id)) return false;
		if (this.present(id)) {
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
	oldest() {
		if (this.refired || this.arrivals.size < this.queue.length()) {
			this.refired = false;
			for (const { id } of this.queue.getQueue()) if (!this.arrivals.has(id)) this.arrive(id);
		}
		for (const id of this.arrivals) {
			if (this.queue.has(id)) return id;
			this.arrivals.delete(id);
			this.gone.add(id);
		}
	}
	/**
	* Whether the id left the queue, but the record of that is still to come: an item that expired
	* with the one a listener is handling 'expired' for
	*/
	removalPending(id) {
		return (this.arrivals.has(id) || this.gone.has(id)) && !this.present(id);
	}
	/** Whether the id is queued or in process */
	present(id) {
		return this.queue.has(id) || this.queue.isProcessing(id);
	}
	/** The id arrives now: the newest */
	arrive(id) {
		this.gone.delete(id);
		this.arrivals.delete(id);
		this.arrivals.add(id);
	}
	leave(id) {
		this.awaiting.delete(id);
		this.arrivals.delete(id);
		this.gone.delete(id);
	}
};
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
var isOptionalTime = (value) => value === void 0 || isTime(value);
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
	const listOf = (name) => snapshot[name] === void 0 ? [] : snapshot[name];
	for (const name of [
		"queue",
		"inProcess",
		"deadLetterQueue"
	]) {
		const list = listOf(name);
		if (!Array.isArray(list)) fail(`${name} is not an array`);
		if (!list.every(isStoredItem)) fail(`${name} holds an item without a valid id, or nested too deeply`);
	}
	const ids = /* @__PURE__ */ new Set();
	for (const item of [...snapshot.queue, ...listOf("inProcess")]) {
		if (ids.has(item.id)) fail(`id ${describeValue(item.id)} appears twice`);
		ids.add(item.id);
	}
	const itemState = listOf("itemState");
	if (!Array.isArray(itemState)) fail("itemState is not an array");
	for (const entry of itemState) if (!(isObject(entry) && isItemID(entry.id) && (entry.attempts === void 0 || isCount(entry.attempts)) && isOptionalTime(entry.retryAt) && isOptionalTime(entry.enqueuedAt))) fail(`itemState holds an invalid entry: ${describeValue(entry)}`);
	return snapshot;
}
/** The queue's state as the records describe it, changed by the rules ProcessQueue follows */
var QueueState = class {
	/** Queued items ready to process, in order */
	queue = new OrderedItems();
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
				this.queue.insert(item, null);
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
		const queue = [...[...this.awaiting.values()].map(({ item }) => item), ...this.queue.values()];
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
		this.trimDead();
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
		const existing = this.queue.get(id);
		if (this.emplace && existing) existing.item = item;
		else {
			const before = this.insertionPoint(item, existing);
			this.queue.remove(id);
			this.queue.insert(item, before);
		}
		this.enqueuedAt.set(id, at);
	}
	take(id) {
		this.resumeRetry(id);
		const item = this.queue.remove(id);
		if (!item) return;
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
		const item = this.leaveFailed(id, attempt);
		if (item) this.awaiting.set(id, {
			item,
			retryAt
		});
	}
	requeue(id, attempt) {
		const item = this.leaveFailed(id, attempt);
		if (item) this.insertRetry(item);
	}
	/**
	* An in-process item failed `attempt` times, and leaves process to be tried again
	* @returns The item; undefined if it wasn't in process
	*/
	leaveFailed(id, attempt) {
		const item = this.inProcess.get(id);
		if (!item) return void 0;
		this.inProcess.delete(id);
		this.attempts.set(id, attempt);
		return item;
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
		this.queue.clear();
		this.enqueuedAt.clear();
		this.awaiting.clear();
		this.inProcess.clear();
		this.attempts.clear();
	}
	/** Appends dead letters, dropping the oldest beyond maxDeadLetterSize */
	addDead(items) {
		for (const item of items) this.dead.push(item);
		if (this.dead.length > 2 * this.maxDeadLetterSize + 1024) this.trimDead();
	}
	/** Drops the oldest dead letters beyond maxDeadLetterSize */
	trimDead() {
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
		this.queue.insert(item, this.comparator ? this.insertionPoint(item) : this.queue.first());
	}
	removeQueued(id) {
		if (!this.queue.remove(id)) return false;
		this.enqueuedAt.delete(id);
		return true;
	}
	/**
	* OrderedQueue._findInsertIndex: before the first item the comparator puts after this one, or
	* the back; without a comparator, the back with emplace, or the front. `skip` is the item's old
	* copy, which is removed before inserting.
	* @returns The entry to insert before, or null for the back
	*/
	insertionPoint(item, skip) {
		const { comparator } = this;
		if (!comparator) return this.emplace ? null : this.queue.first(skip);
		return this.queue.find((other) => comparator(item, other) < 0, skip);
	}
};
/**
* Queued items in order: a linked list indexed by id, so taking or removing an item anywhere, or
* adding one at either end, takes the same time however long the queue is
*/
var OrderedItems = class {
	head = null;
	tail = null;
	entries = /* @__PURE__ */ new Map();
	get(id) {
		return this.entries.get(id);
	}
	/** The first entry other than `skip`, or null if there is none */
	first(skip) {
		return this.head === skip ? this.head?.next ?? null : this.head;
	}
	/** The first entry other than `skip` whose item passes `test`, or null if there is none */
	find(test, skip) {
		for (let entry = this.head; entry; entry = entry.next) if (entry !== skip && test(entry.item)) return entry;
		return null;
	}
	/** Inserts an item whose id isn't queued before `before`, or at the back for null */
	insert(item, before) {
		const prev = before ? before.prev : this.tail;
		const entry = {
			item,
			prev,
			next: before
		};
		if (prev) prev.next = entry;
		else this.head = entry;
		if (before) before.prev = entry;
		else this.tail = entry;
		this.entries.set(item.id, entry);
	}
	/** Removes the item with the id, and returns it; undefined if none is queued */
	remove(id) {
		const entry = this.entries.get(id);
		if (!entry) return void 0;
		this.entries.delete(id);
		if (entry.prev) entry.prev.next = entry.next;
		else this.head = entry.next;
		if (entry.next) entry.next.prev = entry.prev;
		else this.tail = entry.prev;
		return entry.item;
	}
	clear() {
		this.head = null;
		this.tail = null;
		this.entries.clear();
	}
	/** The items, in order */
	values() {
		const items = [];
		for (let entry = this.head; entry; entry = entry.next) items.push(entry.item);
		return items;
	}
};
// src/internal/loader.ts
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
* Recovers the queue a directory holds, and the highest generation in it
* @throws {CorruptionError} For damage, a missing checkpoint or journal included
*/
async function loadQueue(fs, directory, options) {
	const checkpoint = await readCheckpoint(fs, directory);
	const names = await fs.readdir(directory);
	const generations = journalGenerations(names);
	const checkpointFile = node_path.default.join(directory, CHECKPOINT);
	if (!checkpoint && generations.length > 0) throw new CorruptionError(checkpointFile, "the checkpoint is missing, but journals exist");
	checkNotForeign(directory, names, checkpoint !== void 0);
	const base = checkpoint?.generation ?? 0;
	const replayed = generations.filter((generation) => generation >= base);
	const journals = [];
	let torn;
	for (const [index, generation] of replayed.entries()) {
		const file = journalPath(directory, generation);
		if (generation !== base + index) throw new CorruptionError(file, `journal ${base + index} is missing`);
		const { records, validLength, size } = await readJournal(fs, file);
		if (validLength < size && index < replayed.length - 1) throw new CorruptionError(file, "a journal before the newest has a damaged end", { offset: validLength });
		if (validLength < size) torn = {
			file,
			offset: validLength,
			bytes: size - validLength
		};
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
		options
	}));
	return {
		snapshot: {
			...snapshot,
			queue: [...snapshot.inProcess, ...snapshot.queue],
			inProcess: []
		},
		generation: newestGeneration(checkpoint?.generation, generations),
		torn
	};
}
// src/internal/lock.ts
/** Thrown when another process, or this one, already has the queue directory open */
var LockedError = class extends Error {
	directory;
	code = "ELOCKED";
	constructor(directory, pid, state = "open") {
		super(state === "open" ? `${directory} is already open in process ${pid}` : state === "opening" ? `${directory} is being opened in process ${pid} too` : `${directory} couldn't be locked, as its lock file kept being removed`);
		this.directory = directory;
		this.name = "LockedError";
		if (pid !== void 0) this.pid = pid;
	}
};
/**
* Tries before giving up while other opens contend. An open backs off for a random time below
* BACKOFF ms the first time, and below twice as long each time after.
*/
var ATTEMPTS = 6;
var BACKOFF = 10;
/** Unreadable content is read again this often, for about 5 seconds, before the lock counts as stale */
var UNREADABLE_DELAY = 50;
var UNREADABLE_RETRIES = 100;
/**
* The start is missing in a lock 0.1.0 wrote, and below zero if a time namespace offsets the clock.
* The mark follows once the lock's open has the directory.
*/
var CONTENT = /^([1-9]\d*) ([0-9a-f]{32})(?: (-?(?:0|[1-9]\d*)))?\n(held\n)?$/;
var MARK = "held\n";
/** Starts this close, in microseconds, are the same process's: threads measure it a microsecond or two apart */
var SAME_START = 1e3;
/** processStart() reads the clock again until the uptime moved by at most this much, in microseconds, around it */
var START_WINDOW = 20;
var START_ATTEMPTS = 1e3;
/** Real content is about 45 bytes; a longer lock is unreadable, and only this much of it is read */
var MAX_CONTENT = 1024;
/**
* The tokens of the locks this process holds. A lock file is matched by its content, not its
* path, so another spelling of the same directory (a symlink, an 8.3 name, a \\?\ prefix) is
* still recognised as ours. Kept on globalThis, so the ES module and CommonJS bundles, if both
* are loaded, share it.
*/
var HELD_KEY = Symbol.for("@mdaemon/persistent-queue/held-locks");
var processHeld = globalThis[HELD_KEY] ??= /* @__PURE__ */ new Set();
/** The tokens of locks this realm released without removing the file, which may still hold them */
var ABANDONED_KEY = Symbol.for("@mdaemon/persistent-queue/abandoned-locks");
var processAbandoned = globalThis[ABANDONED_KEY] ??= /* @__PURE__ */ new Set();
/**
* When this process started, in microseconds on the monotonic clock: the same in every thread and
* realm of the process, which share its pid but not their globals (so not the held tokens), and
* unchanged by changes to the system clock. Another process with the same pid, as after a
* container restart, started at another time.
*/
function processStart() {
	let best;
	for (let attempt = 0; attempt < START_ATTEMPTS && !(best && best.window <= START_WINDOW); attempt++) {
		const before = process.uptime() * 1e6;
		const now = Number(process.hrtime.bigint() / 1000n);
		const after = process.uptime() * 1e6;
		if (!best || after - before < best.window) best = {
			start: Math.round(now - (before + after) / 2),
			window: after - before
		};
	}
	return best.start;
}
/**
* Whether a process is running. process.kill(pid, 0) checks without signalling: ESRCH means no
* such process, and EPERM means one owned by another user. Node refuses a pid that isn't a 32-bit
* integer itself (an ERR_ code), and no process can have one. Any other error counts as alive, so
* an unexpected answer refuses the directory rather than sharing it.
*/
function isProcessAlive(pid) {
	try {
		process.kill(pid, 0);
		return true;
	} catch (error) {
		const code = errorCode(error);
		return code !== "ESRCH" && !code?.startsWith("ERR_");
	}
}
/**
* Locks a queue directory for this open. Throws LockedError if another open, in this process (any
* thread of it) or another live one, has it. A lock left by a dead process, or holding this
* process's pid but another start (a restarted container often reuses its pid), is stale.
*/
async function acquireLock(fs, directory, options = {}) {
	const { pid = process.pid, isAlive = isProcessAlive, sleep = wait, held = processHeld, start = processStart(), abandoned = processAbandoned } = options;
	const own = {
		pid,
		start,
		held,
		abandoned,
		isAlive,
		sleep
	};
	/** The open still checking that this one last backed off from, unless its lock was lost since */
	let owner;
	let claim;
	/** The stale locks seen so far, with their tokens if readable */
	const stale = /* @__PURE__ */ new Map();
	try {
		for (let attempt = 0, lost = 0; attempt < ATTEMPTS; attempt++) {
			if (attempt > 0) await sleep((0, node_crypto.randomInt)(BACKOFF * 2 ** (attempt - 1)));
			if (!claim && attempt > 0) {
				const live = await others(fs, directory, void 0, own, sleep, stale);
				owner = failIfHeld(directory, live) ?? owner;
				if (live.length > 0) continue;
			}
			claim ??= await create(fs, directory, own);
			const live = await others(fs, directory, claim.file, own, sleep, stale);
			if (live.length === 0) {
				await claim.handle.write(Buffer.from(MARK));
				await claim.handle.datasync();
				await claim.handle.close();
				claim.handle = void 0;
				const ours = await readContent(fs, claim.file, sleep, 0);
				if (ours === "gone" || ours?.token !== claim.token) {
					held.delete(claim.token);
					claim = void 0;
					owner = void 0;
					if (lost++ < ATTEMPTS) attempt--;
					continue;
				}
				for (const [name, token] of stale) if (await fs.unlink(node_path.default.join(directory, name)).then(() => true, (error) => errorCode(error) === "ENOENT") && token !== void 0) abandoned.delete(token);
				const mine = claim;
				claim = void 0;
				return lock(fs, mine, own);
			}
			owner = failIfHeld(directory, live);
			const mine = claim.token;
			if (live.some(({ token }) => token < mine)) {
				await claim.handle.close();
				const dropped = claim;
				claim = void 0;
				await remove(fs, dropped, own).catch(() => void 0);
			}
		}
		throw owner === void 0 ? new LockedError(directory, void 0, "lost") : new LockedError(directory, owner, "opening");
	} catch (error) {
		if (claim) await discard(fs, claim, own);
		throw error;
	}
}
/**
* Throws LockedError if one of the live locks has the directory
* @returns The pid of the first, if any: opens still checking
*/
function failIfHeld(directory, live) {
	const holder = live.find(({ holds }) => holds);
	if (holder) throw new LockedError(directory, holder.pid);
	return live[0]?.pid;
}
/**
* Reads the other locks in the directory, returning the live ones, and adding the stale ones to
* `stale`. A lock removed as it is read is neither. A `lock.<token>` found stale from its content
* stays stale, as its name is never used again, so it isn't read again. One found stale because it
* stayed unreadable is read again at every check, though no longer waited on: its open may only
* have stalled, and written it since. So is `lock`, as 0.1.0 reused its name. The locks are read at
* once, so unreadable ones, each read again for about five seconds, take that in all.
* @param file - This open's lock, if it has one, which is left out
*/
async function others(fs, directory, file, own, sleep, stale) {
	const names = [];
	for (const name of await fs.readdir(directory)) {
		if (node_path.default.join(directory, name) === file || !(name === "lock" || isLockName(name) && stale.get(name) === void 0)) continue;
		const token = name.slice(LOCK.length + 1);
		if (own.abandoned.has(token)) stale.set(name, token);
		else names.push(name);
	}
	const results = await Promise.allSettled(names.map((name) => readContent(fs, node_path.default.join(directory, name), sleep, stale.has(name) ? 0 : UNREADABLE_RETRIES)));
	const live = [];
	for (const [index, result] of results.entries()) {
		if (result.status === "rejected") throw result.reason;
		const name = names[index];
		const content = result.value;
		stale.delete(name);
		if (content === "gone") continue;
		if (content && isHeld(content, own)) live.push({
			name,
			pid: content.pid,
			token: content.token,
			holds: content.held || name === "lock"
		});
		else stale.set(name, content?.token);
	}
	return live;
}
/**
* Whether readable lock content belongs to a live owner: a token this thread holds, whatever the
* pid; our pid and start, so another thread of this process; or another live process's pid. Our
* pid with another start, or none (0.1.0 wrote none), is from before a restart. (A lock this realm
* couldn't remove is known stale by its name, before it is read.)
*/
function isHeld(content, own) {
	if (own.held.has(content.token)) return true;
	if (content.pid === own.pid) return content.start !== void 0 && Math.abs(content.start - own.start) <= SAME_START;
	return own.isAlive(content.pid);
}
/**
* Creates a lock file for this open, under a new token, with 'wx', and writes its content, leaving
* it open, to be synced once the directory is ours. Removes it again if the write fails.
*/
async function create(fs, directory, own) {
	const { pid, start, held } = own;
	const token = (0, node_crypto.randomBytes)(16).toString("hex");
	const file = node_path.default.join(directory, lockName(token));
	held.add(token);
	try {
		const handle = await fs.open(file, "wx");
		try {
			await handle.write(Buffer.from(`${pid} ${token} ${start}\n`));
			return {
				token,
				file,
				handle
			};
		} catch (error) {
			await discard(fs, {
				token,
				file,
				handle
			}, own);
			throw error;
		}
	} catch (error) {
		held.delete(token);
		throw error;
	}
}
/** The largest pid any platform has: Windows' are 32-bit */
var MAX_PID = 2 ** 32 - 1;
/** A lock file's content, or undefined if it isn't complete, well-formed content */
function parseContent(bytes) {
	const match = bytes && CONTENT.exec(Buffer.from(bytes).toString("utf8"));
	const pid = match ? Number(match[1]) : NaN;
	const start = match?.[3] === void 0 ? void 0 : Number(match[3]);
	if (!match || !(pid <= MAX_PID) || start !== void 0 && !Number.isSafeInteger(start)) return void 0;
	return {
		pid,
		token: match[2],
		start,
		held: match[4] !== void 0
	};
}
/**
* Whether Windows refused a file for a moment: one being deleted while another process has it
* open, or one a program such as a virus scanner has open without sharing it
*/
function isBusy(error) {
	const code = errorCode(error);
	return code === "EPERM" || code === "EBUSY";
}
/**
* The lock's content; undefined if it stays unreadable, because its owner died between creating
* the file and writing to it, or the write never reached the disk; 'gone' if it was removed.
* EPERM and EBUSY are read again too: Windows can't open a file being deleted while another
* process has it open, and lists it until that process closes it, nor one that a program such as a
* virus scanner has open without sharing it.
* @param unreadableRetries - How often unreadable content is read again, 50 ms apart; EPERM and
* EBUSY are read again for about five seconds whatever it is
*/
async function readContent(fs, file, sleep, unreadableRetries) {
	for (let unreadable = 0, busy = 0;;) {
		let bytes;
		try {
			bytes = await readSmallFile(fs, file, MAX_CONTENT);
		} catch (error) {
			if (errorCode(error) === "ENOENT") return "gone";
			if (!isBusy(error) || busy++ >= UNREADABLE_RETRIES) throw error;
			await sleep(UNREADABLE_DELAY);
			continue;
		}
		const content = parseContent(bytes);
		if (content || unreadable++ >= unreadableRetries) return content;
		await sleep(UNREADABLE_DELAY);
	}
}
/**
* Removes this open's lock, if another open hasn't removed it as stale. EPERM and EBUSY are tried
* again for about five seconds, as Windows refuses to delete a file another program, such as a virus
* scanner, has open without sharing it. One it can't remove is stale to this realm from now on,
* though it has this process's pid and start; otherwise every open here would take it for one still
* checking, or having the directory, until the process exits.
*/
async function remove(fs, claim, own) {
	try {
		for (let retry = 0;; retry++) {
			try {
				await fs.unlink(claim.file).catch(ignoreMissing);
				return;
			} catch (error) {
				if (!isBusy(error) || retry >= UNREADABLE_RETRIES) throw error;
			}
			await own.sleep(UNREADABLE_DELAY);
		}
	} catch (error) {
		own.abandoned.add(claim.token);
		throw error;
	} finally {
		own.held.delete(claim.token);
	}
}
/** Closes and removes a lock after a failure, which is the error to report: theirs are ignored */
async function discard(fs, claim, own) {
	if (claim.handle) await closeQuietly(claim.handle);
	await remove(fs, claim, own).catch(() => void 0);
}
function lock(fs, claim, own) {
	let releasing;
	return { release: () => releasing ??= remove(fs, claim, own) };
}
// src/internal/options.ts
/** Checks the options before anything touches the disk; ProcessQueue checks its own */
function resolveOptions(options) {
	if (typeof options !== "object" || options === null) throw new TypeError("PersistentQueue: options must be an object");
	const { directory, worker, paused = false, trust = {}, ...queueOptions } = options;
	if (typeof directory !== "string" || directory === "") throw new TypeError("PersistentQueue: options.directory must be a non-empty string");
	if (worker !== void 0 && typeof worker !== "function") throw new TypeError("PersistentQueue: options.worker must be a function when given");
	if (typeof trust !== "object" || trust === null || Array.isArray(trust)) throw new TypeError("PersistentQueue: options.trust must be an object when given");
	const unknown = Object.keys(trust).find((name) => ![
		"owners",
		"groups",
		"everyone"
	].includes(name));
	if (unknown !== void 0) throw new TypeError(`PersistentQueue: options.trust has no "${unknown}"; its exceptions are owners, groups and everyone`);
	const ids = (name, kind) => {
		const given = trust[name] ?? [];
		if (!Array.isArray(given) || !given.every(isCount)) throw new TypeError(`PersistentQueue: options.trust.${name} must be an array of ${kind} ids, integers of 0 or more, when given`);
		return [...given];
	};
	const owners = ids("owners", "user");
	const groups = ids("groups", "group");
	const everyone = trust.everyone ?? false;
	if (typeof everyone !== "boolean") throw new TypeError("PersistentQueue: options.trust.everyone must be a boolean when given");
	new _mdaemon_process_queue.default({
		...queueOptions,
		worker
	});
	const { comparator, retryDelay } = queueOptions;
	if (comparator) queueOptions.comparator = (a, b) => convertible(() => Number(comparator(a, b)));
	if (typeof retryDelay === "function") queueOptions.retryDelay = (attempt) => convertible(() => Number(retryDelay(attempt)));
	return {
		directory: node_path.default.resolve(directory),
		worker,
		paused,
		trust: {
			owners,
			groups,
			everyone
		},
		maxSize: queueOptions.maxSize ?? 1e3,
		overflowStrategy: queueOptions.overflowStrategy ?? "reject",
		emplace: queueOptions.emplace ?? false,
		queueOptions
	};
}
/**
* Runs a user function ProcessQueue calls, rethrowing what it throws, unless String can't convert it
* (an object with no prototype, say): that becomes an Error. ProcessQueue makes an Error of a
* comparator's or retryDelay's throw with Error(String(value)), which would throw in turn, and leave
* an item in process for good, lose it from memory, or, in a retry timer, crash the process.
*/
function convertible(run) {
	try {
		return run();
	} catch (error) {
		throw error;
	}
}
/**
* An item as it is stored: its JSON form, so the queue in memory and on disk always agree.
* @throws {TypeError} If JSON can't encode it, its JSON form has no valid id, is over
* MAX_ITEM_BYTES, or nests more than MAX_ITEM_DEPTH levels deep
*/
function toStored(item) {
	let json;
	try {
		json = JSON.stringify(item) ?? "null";
	} catch (error) {
		throw new TypeError(`PersistentQueue: the item can't be stored as JSON: ${error.message}`, { cause: error });
	}
	if (Buffer.byteLength(json) > 67108864) throw new TypeError(`PersistentQueue: the item's JSON is over ${MAX_ITEM_BYTES / 1024 / 1024} MiB`);
	const stored = JSON.parse(json);
	if (!isItem(stored)) throw new TypeError("PersistentQueue: an item must be an object whose JSON form has a valid id (a non-empty string or a finite number)");
	if (!nestsWithin(stored, 64)) throw new TypeError(`PersistentQueue: the item is nested more than 64 levels deep`);
	return {
		item: stored,
		json
	};
}
// src/persistentQueue.ts
var OWN_EVENTS = [
	"fatal",
	"compactionError",
	"tornWrite"
];
var CLOSED = "The queue is closed";
/**
* A durable job queue: a ProcessQueue whose every change is written to a journal on disk before
* the call that made it resolves, and which recovers from that journal after a crash.
*/
var PersistentQueue = class PersistentQueue {
	options;
	queue;
	journal;
	limits;
	lock;
	state = "open";
	closing;
	/** Compacts, and owns the generations of the checkpoint and journal files */
	compactor;
	/** The disk failure that stopped the queue, if one did */
	failure;
	/**
	* Rejects each pending onIdle() wait, when the queue fails or starts closing. One each, removed
	* as its wait ends: a promise that settles only then would keep a reaction for every call.
	*/
	idleWaits = /* @__PURE__ */ new Set();
	/** Checks for runs past processingTimeout */
	timer;
	recording = true;
	/** The user's handlers of each event */
	events;
	/** Set while close() clears up, so no user handler sees it */
	silenced = false;
	/** The current lease of each taken item; one that is gone, or replaced, is stale */
	leases = /* @__PURE__ */ new Map();
	/** Ids being released: their ack is neither recorded nor reported as done */
	releasing = /* @__PURE__ */ new Set();
	/** The 'paused' or 'resumed' that the queue's own pause or resume is emitting, which no user handler sees */
	quietEvent;
	/** Counts pause() calls, so a release can tell that a listener paused the queue meanwhile */
	pauses = 0;
	/** The 'empty' and 'drain' hidden while an eviction ran, emitted after it if still so */
	hiddenWhileEvicting = /* @__PURE__ */ new Set();
	/** Set while a release holds the queue paused, with the pause() count then */
	hold;
	/** Counts clear() calls, so a take can tell that a listener cleared what it took */
	clears = 0;
	/** The clear() count when each item was last taken: a take leases only what no clear has released since */
	takenAt = /* @__PURE__ */ new WeakMap();
	/** The current worker run of each item, until it times out: a run that timed out before it started doesn't start */
	currentRuns = /* @__PURE__ */ new Map();
	/** User worker runs, including the time each waits for its take to reach the disk */
	running = /* @__PURE__ */ new Set();
	/** Expired ids whose delete record was written early, before an 'expired' listener's put of the id; their own is skipped */
	deletedEarly = /* @__PURE__ */ new Set();
	/** The item queueStored is queueing, and its JSON, for its put record; only during that call */
	pendingPut;
	/** The newest journal promise watched for a failure */
	watched;
	constructor(fs, options, queue, journal, generation, limits, lock, thresholds) {
		this.options = options;
		this.queue = queue;
		this.journal = journal;
		this.limits = limits;
		this.lock = lock;
		this.events = new EventRegistry(options.queueOptions.onListenerError);
		this.compactor = new Compactor(fs, options.directory, journal, generation, thresholds, {
			snapshot: () => this.queue.serialize(),
			failure: () => this.failure,
			fail: (error) => this.fail(error),
			isOpen: () => this.state === "open",
			onError: (error) => this.emit("compactionError", error)
		});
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
		const given = resolveOptions(options);
		const fs = internals.fs ?? nodeFileSystem;
		const { trust } = given;
		await checkLinks(fs, given.directory, { trust });
		await ensureDirectory(fs, given.directory);
		await checkLinks(fs, given.directory, {
			mustExist: true,
			trust
		});
		const directory = await fs.realpath(given.directory);
		await checkLinks(fs, directory, {
			mustExist: true,
			trust
		});
		const resolved = {
			...given,
			directory
		};
		await checkDirectory(fs, directory, trust);
		const names = await fs.readdir(directory);
		checkNotForeign(directory, names, names.includes(CHECKPOINT));
		const lock = await acquireLock(fs, directory, internals.lock);
		let queue;
		let journal;
		try {
			const { snapshot, generation: last, torn } = await loadQueue(fs, directory, resolved.queueOptions);
			const owner = {};
			const worker = resolved.worker && ((item) => owner.queue.work(item));
			queue = restoring(directory, () => _mdaemon_process_queue.default.deserialize(snapshot, {
				...resolved.queueOptions,
				maxSize: Infinity,
				worker
			}));
			queue.pause();
			const onEvictIncoming = (item) => owner.queue.deliver("removed", [item]);
			const limits = new QueueLimits(queue, {
				...resolved,
				comparator: resolved.queueOptions.comparator,
				onEvictIncoming
			});
			limits.restore(snapshot);
			const generation = last + 1;
			await writeCheckpoint(fs, directory, {
				generation,
				snapshot: queue.serialize()
			});
			journal = await JournalWriter.open(fs, journalPath(directory, generation));
			const thresholds = {
				bytes: internals.compactBytes ?? DEFAULT_THRESHOLDS.bytes,
				records: internals.compactRecords ?? DEFAULT_THRESHOLDS.records
			};
			const self = new PersistentQueue(fs, resolved, queue, journal, generation, limits, lock, thresholds);
			owner.queue = self;
			await self.compactor.deleteOldFiles();
			self.start();
			if (torn) setImmediate(() => self.emit("tornWrite", torn));
			return self;
		} catch (error) {
			queue?.clear();
			await journal?.close().catch(() => void 0);
			await lock.release().catch(() => void 0);
			throw error;
		}
	}
	/**
	* Records every change from now on, re-queues timed-out items, then starts processing unless
	* opened paused. These listeners come before any user listener.
	*/
	start() {
		recordEvents(this.queue, (record, expired) => this.write(record, expired));
		this.queue.on("processing", (taken) => {
			for (const item of asList(taken)) this.takenAt.set(item, this.clears);
		});
		this.queue.on("done", (item) => {
			if (item) this.leases.delete(item.id);
			else this.leases.clear();
		});
		this.queue.on("timeout", (item) => {
			this.leases.delete(item.id);
			this.currentRuns.delete(item.id);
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
	* (or with 'drop-oldest', when only items awaiting a retry fill it)
	* @throws {TypeError} If the item can't be stored as JSON with a valid id
	* @throws {Error} If the queue is full with 'reject'
	*/
	async add(item) {
		this.checkOpen();
		const added = this.addStored(toStored(item));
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
			for (const item of stored) results.push(this.addStored(item));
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
		this.endHold();
		const item = this.queue.getNextItem();
		if (!item) return void 0;
		const lease = this.stillTaken(item) ? this.lease(item) : void 0;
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
		this.endHold();
		const leases = this.queue.processBatch(count).filter((item) => this.stillTaken(item)).map((item) => this.lease(item));
		await this.durable();
		return leases;
	}
	/**
	* Resumes the queue a release holds paused, unless a listener paused it since, or the queue
	* failed or is closing, which pause it for good. A take() or takeMany() ends the hold early: no
	* user code runs before the released item is back, so any such call comes after it.
	*/
	endHold() {
		const { hold } = this;
		this.hold = void 0;
		if (hold && this.pauses === hold.pauses && this.queue.isPaused() && this.state === "open" && !this.failure) this.quietly("resumed", () => this.queue.resume());
	}
	/** Whether no clear() has released the item since it was taken */
	stillTaken(item) {
		return this.takenAt.get(item) === this.clears;
	}
	lease(item) {
		const { id } = item;
		const token = {};
		this.leases.set(id, token);
		return {
			item: structuredClone(item),
			ack: async () => {
				if (!this.endLease(id, token)) return false;
				this.queue.doneProcessing(id);
				await this.durable();
				return true;
			},
			release: async () => {
				if (!this.endLease(id, token)) return false;
				const holding = !this.queue.isPaused();
				if (holding) {
					this.quietly("paused", () => this.queue.pause());
					this.hold = { pauses: this.pauses };
				}
				let error;
				try {
					this.releasing.add(id);
					try {
						this.queue.doneProcessing(id);
					} finally {
						this.releasing.delete(id);
					}
					error = this.requeue(item);
				} finally {
					if (holding) this.endHold();
				}
				if (error !== void 0) throw error;
				await this.durable();
				return true;
			}
		};
	}
	/**
	* Ends a lease, if it is the item's current one
	* @returns False if it is stale
	* @throws Unless the queue is open, or closing with workers still running
	*/
	endLease(id, token) {
		this.checkOpen();
		if (this.leases.get(id) !== token) return false;
		this.leases.delete(id);
		return true;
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
		this.pauses++;
		this.queue.pause();
	}
	resume() {
		this.checkOpen(false);
		this.queue.resume();
	}
	/**
	* Registers a handler for an event: ProcessQueue's (typed as its ProcessQueueEvents), or
	* 'fatal', 'compactionError' or 'tornWrite'. Registering a handler again changes nothing; on() and once()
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
		this.events.remove(event, handler);
	}
	listen(mode, event, handler) {
		if (this.events.add(mode, event, handler) && !OWN_EVENTS.includes(event)) this.queue.on(event, ((...args) => this.deliver(event, args)));
	}
	/** Calls an event's handlers, unless it is one the user's handlers don't see */
	deliver(event, args) {
		if (!this.events.has(event) || this.silenced || this.hidden(event, args)) return;
		if (this.failure && !OWN_EVENTS.includes(event)) return;
		this.events.emit(event, args);
	}
	/**
	* What a release hides from the user's handlers: its item's done, and the moment ProcessQueue
	* sees an empty, idle queue before the item is back. A drop-oldest eviction hides that moment
	* too, before the new item is in.
	*/
	hidden(event, args) {
		if (event === this.quietEvent) {
			this.quietEvent = void 0;
			return true;
		}
		if (event === "done") return this.releasing.size > 0 && args[0] !== void 0 && this.releasing.has(args[0].id);
		if (event !== "empty" && event !== "drain") return false;
		if (this.releasing.size > 0) return true;
		if (!this.limits.evicting) {
			this.hiddenWhileEvicting.delete(event);
			return false;
		}
		this.hiddenWhileEvicting.add(event);
		return true;
	}
	/**
	* Pauses or resumes the queue for the wrapper's own purposes: the event it emits first is hidden
	* from the user's handlers. Only that one: resume() goes on to start workers, whose listeners may
	* pause or resume the queue themselves.
	*/
	quietly(event, change) {
		this.quietEvent = this.events.has(event) ? event : void 0;
		try {
			change();
		} finally {
			this.quietEvent = void 0;
		}
	}
	/** Calls the handlers of one of the queue's own events */
	emit(event, value) {
		this.deliver(event, [value]);
	}
	/**
	* Compacts now: the queue's state becomes a new checkpoint, later changes go to a new journal,
	* and the old journal is deleted. Calls during a compaction share it. A failed checkpoint
	* write rejects but isn't fatal; a failed journal is, as always.
	*/
	compact() {
		return this.unlessClosed(() => this.compactor.compact());
	}
	/**
	* Resolves when nothing is queued, in process or awaiting a retry. Rejects if the queue fails
	* or closes first, since a stopped queue may never become idle.
	*/
	onIdle() {
		return this.unlessClosed(() => this.idle());
	}
	/** Runs what would start work or wait for it, or rejects as checkOpen(false) throws */
	unlessClosed(run) {
		try {
			this.checkOpen(false);
		} catch (error) {
			return handled(Promise.reject(error));
		}
		return run();
	}
	idle() {
		return new Promise((resolve, reject) => {
			const stop = (error) => {
				this.idleWaits.delete(stop);
				reject(error);
			};
			this.idleWaits.add(stop);
			const wait = () => {
				this.queue.onIdle().then(() => {
					if (!this.idleWaits.has(stop)) return;
					if (!this.isIdle()) return wait();
					this.idleWaits.delete(stop);
					resolve();
				});
			};
			wait();
		});
	}
	/** Rejects every pending onIdle() wait */
	end(error) {
		for (const stop of [...this.idleWaits]) stop(error);
	}
	/** Nothing queued, in process or awaiting a retry */
	isIdle() {
		return this.queue.length() === 0 && this.queue.processSize() === 0 && !this.queue.serialize().itemState.some((state) => state.retryAt !== void 0);
	}
	/**
	* Stops taking new work, waits for running workers, saves a checkpoint and releases the lock.
	* Every caller shares one promise. Until the workers settle, the queue's methods still work (a
	* worker may add a follow-up item), except resume(), compact() and onIdle(); take() finds nothing.
	*/
	close() {
		this.closing ??= this.shutdown();
		return this.closing;
	}
	async shutdown() {
		this.state = "closing";
		this.end(/* @__PURE__ */ new Error(CLOSED));
		clearInterval(this.timer);
		this.compactor.stopRetrying();
		this.queue.pause();
		await this.compactor.idle();
		while (this.running.size > 0) await Promise.allSettled([...this.running]);
		this.recording = false;
		this.compactor.dropUnwritten();
		try {
			if (this.failure) {
				await this.journal.close().catch(() => void 0);
				return;
			}
			await this.journal.close();
			await this.compactor.writeFinal();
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
	/**
	* The wrapped worker: the user's runs only once the take is on disk, with a copy of the item, and
	* not at all if a clear() took the item away meanwhile, or it timed out. What it throws that isn't an Error becomes
	* one here, as ProcessQueue would make it with Error(String(value)): String can throw, and
	* ProcessQueue would then leave the item in process for good.
	*/
	work(item) {
		const clears = this.clears;
		const token = {};
		this.currentRuns.set(item.id, token);
		const run = (async () => {
			await this.durable();
			if (this.clears !== clears || this.currentRuns.get(item.id) !== token) return;
			try {
				await this.options.worker(structuredClone(item));
			} catch (error) {
				throw error instanceof Error ? error : new Error(safeString(error));
			}
		})();
		this.running.add(run);
		const forget = () => {
			this.running.delete(run);
			if (this.currentRuns.get(item.id) === token) this.currentRuns.delete(item.id);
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
	/**
	* Adds a checked item within maxSize, as overflowStrategy says
	* @throws {Error} If the queue is full with 'reject', or the comparator throws
	*/
	addStored(stored) {
		try {
			return this.admitAndQueue(stored);
		} finally {
			if (!this.limits.evicting && this.hiddenWhileEvicting.size > 0) {
				const hidden = this.hiddenWhileEvicting;
				const empty = hidden.has("empty") && this.queue.length() === 0;
				const drain = hidden.has("drain") && this.isIdle();
				hidden.clear();
				if (empty) this.deliver("empty", []);
				if (drain) this.deliver("drain", []);
			}
		}
	}
	admitAndQueue(stored) {
		const { id } = stored.item;
		if (this.limits.removalPending(id)) {
			this.write({
				op: "delete",
				id
			});
			this.deletedEarly.add(id);
		}
		const before = this.limits.present(id);
		const clears = this.clears;
		if (!this.limits.admit(stored.item)) return false;
		if (this.limits.wasEvicted(stored.item)) return true;
		if (!before && this.limits.present(id) || this.clears !== clears) return true;
		return this.queueStored(stored);
	}
	/**
	* Queues a checked item, handing its JSON to the put record that queueing it writes. The record
	* is written in ProcessQueue's 'added', before any user listener can change the item, and the
	* JSON is forgotten when the call ends: a later put of the same object (released, or timed out)
	* encodes it as it is then. A comparator sees the item before 'added', and could change it, so
	* with one the record encodes the item whole.
	*/
	queueStored(stored) {
		if (this.options.queueOptions.comparator) return this.queue.queueItem(stored.item);
		this.pendingPut = stored;
		try {
			return this.queue.queueItem(stored.item);
		} finally {
			this.pendingPut = void 0;
		}
	}
	/** A record's line; the put of the item queueStored is queueing reuses its JSON, once */
	encode(record) {
		const pending = this.pendingPut;
		if (record.op === "put" && pending !== void 0 && record.item === pending.item) {
			this.pendingPut = void 0;
			return encodeJson(putJson(pending.json, record.at));
		}
		try {
			return encodeRecord(record);
		} catch (error) {
			if (record.op === "dead" && record.error !== "") return encodeRecord({
				...record,
				error: ""
			});
			if (record.op === "retry") return encodeRecord({
				op: "requeue",
				id: record.id,
				attempt: record.attempt
			});
			throw error;
		}
	}
	write(record, expired = false) {
		if (!this.recording || this.failure) return;
		if (record.op === "ack" && this.releasing.has(record.id)) return;
		if (expired && record.op === "delete" && this.deletedEarly.delete(record.id)) return;
		this.limits.observe(record);
		try {
			const written = this.journal.appendLine(this.encode(record));
			if (written !== this.watched) {
				this.watched = written;
				written.catch((error) => this.fail(error));
			}
		} catch (error) {
			this.fail(error);
			return;
		}
		this.compactor.schedule();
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
	/**
	* Throws unless the queue is open, or close() is still waiting for running workers: they, and
	* other callers meanwhile, may still use it, as a worker adding a follow-up job does.
	* @param whileClosing - False for what would start work or wait for it: resume(), compact(), onIdle()
	*/
	checkOpen(whileClosing = true) {
		if (this.failure) throw this.failure.error;
		if (this.state === "open" || whileClosing && this.state === "closing" && this.recording) return;
		throw new Error(CLOSED);
	}
};
exports.FORMAT_VERSION = FORMAT_VERSION;
exports.PersistentQueue = PersistentQueue;
exports.default = PersistentQueue;
