// An in-memory FileSystem for tests, which can crash, lose what wasn't synced, and fail on demand.
// Not part of the package: tsconfig.build.json leaves it out.
//
// The crash model:
// - Each file has its current bytes and its synced bytes; datasync copies the first to the second.
// - Creating, renaming and unlinking a file, and making a directory, are pending metadata changes
//   until syncDir of the directory they happen in. In win32 mode, syncDir does nothing (as on
//   Windows, where a directory can't be opened), and any datasync makes every pending change
//   durable, as NTFS's metadata log does.
// - A failed datasync poisons the file: as on Linux, the unwritten pages are marked clean, so no
//   later datasync makes them durable.
// - After crash(), every operation fails. restart() returns the disk as the next process sees it.
import path from 'node:path';
import { DIRECTORY_MODE, FILE_MODE, notRegularFile, type FileHandle, type FileStat, type FileSystem, type LinkStat, type OpenFlags, type ReadHandle } from '../internal/fileSystem.js';

export type OperationName =
  | 'open' | 'write' | 'datasync' | 'truncate' | 'size' | 'close'
  | 'openRead' | 'read' | 'stat' | 'lstat' | 'realpath' | 'readdir' | 'mkdir' | 'rename' | 'unlink' | 'syncDir';

/**
 * The fake also opens files as the queue no longer does, for its own tests of the crash model:
 * 'a' appends, creating the file if it is missing, and 'w' writes from the start, creating or
 * emptying the file. Both follow a link.
 */
export type FakeOpenFlags = OpenFlags | 'a' | 'w';

/** A FileHandle, which can also report and change the file's length */
export interface FakeHandle extends FileHandle {
  truncate(length: number): Promise<void>;
  size(): Promise<number>;
}

/** An operation about to run, as a fault sees it */
export interface Operation {
  name: OperationName;
  path: string;
  flags?: FakeOpenFlags;
  /** For rename */
  to?: string;
  /** For write */
  data?: Uint8Array;
}

/** A write that writes its first `written` bytes, then fails with `error` */
export interface PartialWrite {
  error: Error;
  written: number;
}

/**
 * What a fault does to an operation: nothing (undefined), fail it with an error, or, for a write,
 * write the first `written` bytes and then fail.
 */
export type Fault = (operation: Operation) => Error | PartialWrite | undefined;

/** A file whose current bytes differ from its synced bytes when the disk crashed */
export interface UnsyncedFile {
  path: string;
  synced: Uint8Array;
  current: Uint8Array;
}

/** What survives a crash, beyond what was synced */
export interface CrashOutcome {
  /** How many pending metadata changes survive, oldest first (default 0) */
  metadata?: number;
  /** The bytes an unsynced file holds after the crash (default: its synced bytes) */
  data?: (file: UnsyncedFile) => Uint8Array;
}

/** The error every operation fails with after crash() */
export class CrashError extends Error {
  readonly code = 'ECRASHED';

  constructor(operation: OperationName) {
    super(`The file system crashed; ${operation} did not run`);
    this.name = 'CrashError';
  }
}

const MESSAGES: Record<string, string> = {
  EBADF: 'bad file descriptor',
  EEXIST: 'file already exists',
  EISDIR: 'illegal operation on a directory',
  ENOENT: 'no such file or directory',
  ENOTDIR: 'not a directory',
  EPERM: 'operation not permitted',
};

/** An error shaped like the ones node:fs throws */
export function fsError(code: string, syscall: string, file: string): Error {
  return Object.assign(new Error(`${code}: ${MESSAGES[code] ?? code}, ${syscall} '${file}'`), { code, syscall, path: file });
}

/** The permission bits and owner of a file or directory */
export interface Attributes {
  mode: number;
  uid?: number;
  /** The fake's user's own group, whose id is its uid, by default */
  gid?: number;
}

/** What the fake models besides files and directories: a symbolic link, or a FIFO */
type Special = { kind: 'symlink'; target: string; uid?: number } | { kind: 'fifo' };

const S_IFREG = 0o100000;
const S_IFLNK = 0o120000;
const S_IFIFO = 0o10000;
const S_IFDIR = 0o40000;

interface Inode extends Attributes {
  data: Uint8Array;
  synced: Uint8Array;
  /** A datasync failed: as on Linux, the unwritten pages were marked clean, so no later sync helps */
  poisoned?: boolean;
}

/** Whether a file's current bytes extend its synced bytes (no truncate since the last sync) */
const extendsSynced = ({ synced, current }: UnsyncedFile) =>
  current.length >= synced.length && Buffer.compare(current.subarray(0, synced.length), synced) === 0;

/**
 * A crash outcome's `data` that keeps a fraction (0 to 1) of each file's unsynced appended bytes,
 * as a write cut short by a crash does. A truncated file keeps its synced bytes.
 */
export function tornWrite(fraction: number): (file: UnsyncedFile) => Uint8Array {
  return file => {
    if (!extendsSynced(file))
      return file.synced;
    const extra = file.current.length - file.synced.length;
    return file.current.subarray(0, file.synced.length + Math.floor(extra * fraction));
  };
}

/**
 * A crash outcome's `data` that keeps each file's new length but none of its unsynced bytes, as a
 * file system that commits the size before the data leaves zeros. A truncated file keeps its synced bytes.
 */
export function zeroFilled(file: UnsyncedFile): Uint8Array {
  if (!extendsSynced(file))
    return file.synced;
  const data = new Uint8Array(file.current.length);
  data.set(file.synced);
  return data;
}

/**
 * A crash outcome's `data` that keeps each file's new length and its unsynced bytes, but zeros
 * the first fraction (0 to 1) of them: a disk or file system that doesn't order its writes kept
 * a later page of a write and lost an earlier one. A truncated file keeps its synced bytes.
 */
export function lostStart(fraction: number): (file: UnsyncedFile) => Uint8Array {
  return file => {
    if (!extendsSynced(file))
      return file.synced;
    const data = Uint8Array.from(file.current);
    data.fill(0, file.synced.length, file.synced.length + Math.floor((file.current.length - file.synced.length) * fraction));
    return data;
  };
}

interface Namespace {
  files: Map<string, Inode>;
  dirs: Set<string>;
}

interface PendingChange {
  /** The directory whose syncDir makes the change durable */
  dir: string;
  apply(namespace: Namespace): void;
}

const EMPTY = new Uint8Array(0);

const isRoot = (dir: string) => path.dirname(dir) === dir;

const sameBytes = (a: Uint8Array, b: Uint8Array) => Buffer.compare(a, b) === 0;

const copyNamespace = (namespace: Namespace): Namespace =>
  ({ files: new Map(namespace.files), dirs: new Set(namespace.dirs) });

export class MemoryFileSystem implements FileSystem {
  readonly platform: string;
  readonly uid?: number;
  /** Operations started so far, including any that failed */
  operations = 0;
  crashed = false;
  private current: Namespace = { files: new Map(), dirs: new Set() };
  private durable: Namespace = { files: new Map(), dirs: new Set() };
  private pending: PendingChange[] = [];
  private faults: Fault[] = [];
  /** The modes and owners of directories; a file's are in its inode */
  private directories = new Map<string, Attributes>();
  /** Links and FIFOs, which only tests create; a crash doesn't affect them */
  private specials = new Map<string, Special>();

  /** `uid` is the user the fake runs as: 1000 by default, and none in win32 mode, as on Windows */
  constructor({ platform = 'linux', uid }: { platform?: string; uid?: number } = {}) {
    this.platform = platform;
    this.uid = uid ?? (platform === 'win32' ? undefined : 1000);
  }

  // --- Test controls ---

  /** Adds a fault, which runs before every operation; returns a function that removes it */
  inject(fault: Fault): () => void {
    this.faults.push(fault);
    return () => { this.faults = this.faults.filter(f => f !== fault); };
  }

  /** Lets `count` more operations run, and crashes on the one after */
  crashAfter(count: number): void {
    const last = this.operations + count;
    this.inject(() => {
      if (this.operations > last)
        this.crash();
      return undefined;
    });
  }

  /** Crashes now: this operation, if a fault calls it, and every later one fail with CrashError */
  crash(): void {
    this.crashed = true;
  }

  /**
   * The disk as the next process sees it: everything synced, plus what `outcome` says survived.
   * Everything on the new file system is durable.
   */
  restart(outcome: CrashOutcome = {}): MemoryFileSystem {
    const namespace = copyNamespace(this.durable);
    this.pending.slice(0, outcome.metadata ?? 0).forEach(change => change.apply(namespace));
    const reachable = (entry: string) => {
      for (let dir = path.dirname(entry); !isRoot(dir); dir = path.dirname(dir)) {
        if (!namespace.dirs.has(dir))
          return false;
      }
      return true;
    };
    const chooseData = outcome.data ?? (file => file.synced);

    const after = new MemoryFileSystem({ platform: this.platform, uid: this.uid });
    after.directories = new Map(this.directories);
    after.specials = new Map(this.specials);
    for (const dir of namespace.dirs) {
      if (reachable(dir))
        after.current.dirs.add(dir);
    }
    for (const [file, inode] of namespace.files) {
      if (!reachable(file))
        continue;
      const data = sameBytes(inode.data, inode.synced) ? inode.synced : chooseData({ path: file, synced: inode.synced, current: inode.data });
      after.current.files.set(file, { data, synced: data, mode: inode.mode, uid: inode.uid });
    }
    after.durable = copyNamespace(after.current);
    return after;
  }

  /** Creates a directory, or a file with some content, and its parents, all durably */
  seed(entry: string, content?: string | Uint8Array): void {
    const target = path.resolve(entry);
    const dir = content === undefined ? target : path.dirname(target);
    // Stops at a parent already made durably, which has its own parents
    for (let d = dir; !isRoot(d) && !(this.current.dirs.has(d) && this.durable.dirs.has(d)); d = path.dirname(d)) {
      this.current.dirs.add(d);
      this.durable.dirs.add(d);
      if (!this.directories.has(d))
        this.directories.set(d, { mode: DIRECTORY_MODE, uid: this.uid });
    }
    if (content !== undefined) {
      const data = typeof content === 'string' ? Buffer.from(content) : content;
      const inode: Inode = { data, synced: data, mode: FILE_MODE, uid: this.uid };
      this.current.files.set(target, inode);
      this.durable.files.set(target, inode);
    }
  }

  /** Creates a symbolic link to `target`, and its parents; owned by `uid`, or the fake's user */
  seedLink(entry: string, target: string, uid?: number): void {
    this.seed(path.dirname(path.resolve(entry)));
    this.specials.set(path.resolve(entry), { kind: 'symlink', target: path.resolve(target), uid });
  }

  /** Creates a FIFO, and its parents */
  seedFifo(entry: string): void {
    this.seed(path.dirname(path.resolve(entry)));
    this.specials.set(path.resolve(entry), { kind: 'fifo' });
  }

  /** Changes a file's or directory's mode (permission bits and setgid or sticky bits only), owner or group */
  setAttributes(entry: string, change: Partial<Attributes>): void {
    const target = path.resolve(entry);
    const attributes = this.current.files.get(target) ?? this.directories.get(target);
    if (!attributes)
      throw fsError('ENOENT', 'chmod', target);
    Object.assign(attributes, change);
  }

  /** A file's or directory's permission bits, or undefined if it doesn't exist; not an operation */
  modeOf(entry: string): number | undefined {
    const target = path.resolve(entry);
    return (this.current.files.get(target) ?? (this.isDir(target) ? this.directories.get(target) : undefined))?.mode;
  }

  /** A file's current content as text, or undefined if it doesn't exist; not an operation */
  contents(file: string): string | undefined {
    const inode = this.current.files.get(path.resolve(file));
    return inode && Buffer.from(inode.data).toString();
  }

  // --- FileSystem ---

  async open(file: string, flags: FakeOpenFlags): Promise<FakeHandle> {
    const target = path.resolve(file);
    this.begin({ name: 'open', path: target, flags });
    return this.openResolved(target, flags);
  }

  private async openResolved(target: string, flags: FakeOpenFlags): Promise<FakeHandle> {
    const special = this.specials.get(target);
    // O_EXCL refuses any existing entry, and never follows a link
    if (special && flags === 'wx')
      throw fsError('EEXIST', 'open', target);
    if (special?.kind === 'symlink')
      return this.openResolved(special.target, flags);
    // Opening a FIFO to write waits for a reader
    if (special)
      return new Promise<FakeHandle>(() => undefined);
    // O_EXCL fails for any existing entry, a directory included
    if (this.isDir(target))
      throw fsError(flags === 'wx' ? 'EEXIST' : 'EISDIR', 'open', target);
    if (!this.isDir(path.dirname(target)))
      throw fsError('ENOENT', 'open', target);
    let inode = this.current.files.get(target);
    if (inode && flags === 'wx')
      throw fsError('EEXIST', 'open', target);
    if (!inode && flags === 'r+')
      throw fsError('ENOENT', 'open', target);
    if (!inode) {
      const created: Inode = { data: EMPTY, synced: EMPTY, mode: FILE_MODE, uid: this.uid };
      inode = created;
      this.mutate(target, namespace => { namespace.files.set(target, created); });
    } else if (flags === 'w') {
      inode.data = EMPTY;
    }
    return this.handle(target, inode, flags);
  }

  async openRead(file: string): Promise<ReadHandle> {
    const target = path.resolve(file);
    this.begin({ name: 'openRead', path: target });
    if (this.specials.has(target) || this.isDir(target))
      throw notRegularFile(target);
    const inode = this.current.files.get(target);
    if (!inode)
      throw fsError('ENOENT', 'open', target);
    let closed = false;
    const use = this.onHandle(target, () => closed);
    return {
      read: async (buffer, position) => {
        use('read');
        const bytes = inode.data.subarray(position, position + buffer.length);
        buffer.set(bytes);
        return bytes.length;
      },
      close: async () => {
        use('close');
        closed = true;
      },
    };
  }

  async stat(file: string): Promise<FileStat> {
    const target = this.followLinks(path.resolve(file));
    this.begin({ name: 'stat', path: target });
    return this.attributesOf(target, 'stat');
  }

  async lstat(file: string): Promise<LinkStat> {
    const target = path.resolve(file);
    this.begin({ name: 'lstat', path: target });
    const special = this.specials.get(target);
    if (special?.kind === 'symlink')
      return { isDirectory: false, isSymbolicLink: true, mode: S_IFLNK | 0o777, uid: special.uid ?? this.owner, gid: this.owner };
    if (special)
      return { isDirectory: false, isSymbolicLink: false, mode: S_IFIFO | FILE_MODE, uid: this.owner, gid: this.owner };
    return { ...this.attributesOf(target, 'lstat'), isSymbolicLink: false };
  }

  private attributesOf(target: string, syscall: string): FileStat {
    const inode = this.current.files.get(target);
    const directory = this.isDir(target) ? (this.directories.get(target) ?? { mode: DIRECTORY_MODE }) : undefined;
    const attributes = inode ?? directory;
    if (!attributes)
      throw fsError('ENOENT', syscall, target);
    return { isDirectory: !inode, mode: (inode ? S_IFREG : S_IFDIR) | attributes.mode, uid: attributes.uid ?? this.owner, gid: attributes.gid ?? this.owner };
  }

  async realpath(entry: string): Promise<string> {
    const target = this.followLinks(path.resolve(entry));
    this.begin({ name: 'realpath', path: target });
    if (!this.isDir(target) && !this.current.files.has(target) && !this.specials.has(target))
      throw fsError('ENOENT', 'realpath', target);
    return target;
  }

  async readdir(dir: string): Promise<string[]> {
    const target = path.resolve(dir);
    this.begin({ name: 'readdir', path: target });
    if (!this.isDir(target))
      throw fsError('ENOENT', 'scandir', target);
    return [...this.current.dirs, ...this.current.files.keys(), ...this.specials.keys()]
      .filter(entry => path.dirname(entry) === target)
      .map(entry => path.basename(entry));
  }

  async mkdir(dir: string): Promise<string | undefined> {
    const target = path.resolve(dir);
    this.begin({ name: 'mkdir', path: target });
    const missing: string[] = [];
    for (let d = target; !this.isDir(this.followLinks(d)); d = path.dirname(d)) {
      if (this.current.files.has(d))
        throw fsError('ENOTDIR', 'mkdir', target);
      // A FIFO, or a link to nothing: not replaced, nor followed to make a directory
      if (this.specials.has(d))
        throw fsError(d === target ? 'EEXIST' : 'ENOTDIR', 'mkdir', target);
      missing.unshift(d);
    }
    for (const d of missing) {
      this.directories.set(d, { mode: DIRECTORY_MODE, uid: this.uid });
      this.mutate(d, namespace => { namespace.dirs.add(d); });
    }
    return missing[0];
  }

  async rename(from: string, to: string): Promise<void> {
    const source = path.resolve(from);
    const target = path.resolve(to);
    this.begin({ name: 'rename', path: source, to: target });
    if (path.dirname(source) !== path.dirname(target)) {
      throw new Error('MemoryFileSystem renames within one directory only');
    }
    const inode = this.current.files.get(source);
    if (!inode)
      throw fsError('ENOENT', 'rename', source);
    if (this.isDir(target))
      throw fsError('EISDIR', 'rename', target);
    // A link or FIFO there is replaced, not written through (and, unlike files, not crash-modeled)
    this.specials.delete(target);
    this.mutate(target, namespace => {
      namespace.files.delete(source);
      namespace.files.set(target, inode);
    });
  }

  async unlink(file: string): Promise<void> {
    const target = path.resolve(file);
    this.begin({ name: 'unlink', path: target });
    if (this.specials.delete(target))
      return;
    if (this.isDir(target))
      throw fsError('EISDIR', 'unlink', target);
    if (!this.current.files.has(target))
      throw fsError('ENOENT', 'unlink', target);
    this.mutate(target, namespace => { namespace.files.delete(target); });
  }

  async syncDir(dir: string): Promise<void> {
    const target = path.resolve(dir);
    this.begin({ name: 'syncDir', path: target });
    if (this.platform === 'win32')
      return;
    if (!this.isDir(target))
      throw fsError('ENOENT', 'open', target);
    this.commit(change => change.dir === target);
  }

  // --- Internals ---

  /** Counts the operation, and fails it if the disk crashed or a fault says so */
  private begin(operation: Operation): PartialWrite | undefined {
    this.operations++;
    if (this.crashed)
      throw new CrashError(operation.name);
    for (const fault of this.faults) {
      const result = fault(operation);
      if (this.crashed)
        throw new CrashError(operation.name);
      if (result instanceof Error)
        throw result;
      if (result)
        return result;
    }
    return undefined;
  }

  /** Where a chain of links ends; the fake follows a link only as the whole path */
  private followLinks(entry: string): string {
    let target = entry;
    for (let special = this.specials.get(target); special?.kind === 'symlink'; special = this.specials.get(target))
      target = special.target;
    return target;
  }

  private isDir(dir: string): boolean {
    return isRoot(dir) || this.current.dirs.has(dir);
  }

  /** Makes a metadata change to `entry` now, durable once its directory is synced */
  private mutate(entry: string, apply: (namespace: Namespace) => void): void {
    apply(this.current);
    this.pending.push({ dir: path.dirname(entry), apply });
  }

  /** An open handle's operations: counted and failed as any, and EBADF once it is closed */
  private onHandle(file: string, isClosed: () => boolean): (name: OperationName, data?: Uint8Array) => PartialWrite | undefined {
    return (name, data) => {
      const partial = this.begin({ name, path: file, ...(data && { data }) });
      if (isClosed())
        throw fsError('EBADF', name, file);
      return partial;
    };
  }

  /** Who owns what the fake doesn't say: this user, or root on Windows, which has no uid */
  private get owner(): number {
    return this.uid ?? 0;
  }

  private commit(which: (change: PendingChange) => boolean): void {
    this.pending = this.pending.filter(change => {
      if (!which(change))
        return true;
      change.apply(this.durable);
      return false;
    });
  }

  private handle(file: string, inode: Inode, flags: FakeOpenFlags): FakeHandle {
    let closed = false;
    let position = 0;
    const use = this.onHandle(file, () => closed);
    const writeAt = (data: Uint8Array) => {
      const at = flags === 'a' ? inode.data.length : position;
      const end = Math.max(inode.data.length, at + data.length);
      const next = new Uint8Array(end);
      next.set(inode.data);
      next.set(data, at);
      inode.data = next;
      position = at + data.length;
    };
    return {
      write: async data => {
        const partial = use('write', data);
        if (partial) {
          writeAt(data.subarray(0, partial.written));
          throw partial.error;
        }
        writeAt(data);
      },
      datasync: async () => {
        try {
          use('datasync');
        } catch (error) {
          if (!(error instanceof CrashError) && !closed)
            inode.poisoned = true;
          throw error;
        }
        if (!inode.poisoned)
          inode.synced = inode.data;
        if (this.platform === 'win32')
          this.commit(() => true);
      },
      truncate: async length => {
        use('truncate');
        if (flags === 'a' && this.platform === 'win32')
          throw fsError('EPERM', 'ftruncate', file);
        const next = new Uint8Array(length);
        next.set(inode.data.subarray(0, length));
        inode.data = next;
      },
      size: async () => {
        use('size');
        return inode.data.length;
      },
      close: async () => {
        use('close');
        closed = true;
      },
    };
  }
}
