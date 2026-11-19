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
import type { FileHandle, FileSystem, OpenFlags } from '../internal/fileSystem.js';

export type OperationName =
  | 'open' | 'write' | 'datasync' | 'truncate' | 'size' | 'close'
  | 'readFile' | 'readdir' | 'mkdir' | 'rename' | 'unlink' | 'syncDir';

/** An operation about to run, as a fault sees it */
export interface Operation {
  name: OperationName;
  path: string;
  flags?: OpenFlags;
  /** For rename */
  to?: string;
  /** For write */
  data?: Uint8Array;
}

/**
 * What a fault does to an operation: nothing (undefined), fail it with an error, or, for a write,
 * write the first `written` bytes and then fail.
 */
export type Fault = (operation: Operation) => Error | { error: Error; written: number } | undefined;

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

interface Inode {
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
  /** Operations started so far, including any that failed */
  operations = 0;
  crashed = false;
  private current: Namespace = { files: new Map(), dirs: new Set() };
  private durable: Namespace = { files: new Map(), dirs: new Set() };
  private pending: PendingChange[] = [];
  private faults: Fault[] = [];

  constructor({ platform = 'linux' }: { platform?: string } = {}) {
    this.platform = platform;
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

    const after = new MemoryFileSystem({ platform: this.platform });
    for (const dir of namespace.dirs) {
      if (reachable(dir))
        after.current.dirs.add(dir);
    }
    for (const [file, inode] of namespace.files) {
      if (!reachable(file))
        continue;
      const data = sameBytes(inode.data, inode.synced) ? inode.synced : chooseData({ path: file, synced: inode.synced, current: inode.data });
      after.current.files.set(file, { data, synced: data });
    }
    after.durable = copyNamespace(after.current);
    return after;
  }

  /** Creates a directory, or a file with some content, and its parents, all durably */
  seed(entry: string, content?: string | Uint8Array): void {
    const target = path.resolve(entry);
    const dir = content === undefined ? target : path.dirname(target);
    for (let d = dir; !isRoot(d); d = path.dirname(d)) {
      this.current.dirs.add(d);
      this.durable.dirs.add(d);
    }
    if (content !== undefined) {
      const data = typeof content === 'string' ? Buffer.from(content) : content;
      const inode = { data, synced: data };
      this.current.files.set(target, inode);
      this.durable.files.set(target, inode);
    }
  }

  /** A file's current content as text, or undefined if it doesn't exist; not an operation */
  contents(file: string): string | undefined {
    const inode = this.current.files.get(path.resolve(file));
    return inode && Buffer.from(inode.data).toString();
  }

  // --- FileSystem ---

  async open(file: string, flags: OpenFlags): Promise<FileHandle> {
    const target = path.resolve(file);
    this.begin({ name: 'open', path: target, flags });
    if (this.isDir(target))
      throw fsError('EISDIR', 'open', target);
    if (!this.isDir(path.dirname(target)))
      throw fsError('ENOENT', 'open', target);
    let inode = this.current.files.get(target);
    if (inode && flags === 'wx')
      throw fsError('EEXIST', 'open', target);
    if (!inode && flags === 'r+')
      throw fsError('ENOENT', 'open', target);
    if (!inode) {
      const created: Inode = { data: EMPTY, synced: EMPTY };
      inode = created;
      const create = (namespace: Namespace) => { namespace.files.set(target, created); };
      create(this.current);
      this.change(target, create);
    } else if (flags === 'w') {
      inode.data = EMPTY;
    }
    return this.handle(target, inode, flags);
  }

  async readFile(file: string): Promise<Uint8Array> {
    const target = path.resolve(file);
    this.begin({ name: 'readFile', path: target });
    if (this.isDir(target))
      throw fsError('EISDIR', 'read', target);
    const inode = this.current.files.get(target);
    if (!inode)
      throw fsError('ENOENT', 'open', target);
    return Uint8Array.from(inode.data);
  }

  async readdir(dir: string): Promise<string[]> {
    const target = path.resolve(dir);
    this.begin({ name: 'readdir', path: target });
    if (!this.isDir(target))
      throw fsError('ENOENT', 'scandir', target);
    return [...this.current.dirs, ...this.current.files.keys()]
      .filter(entry => path.dirname(entry) === target)
      .map(entry => path.basename(entry));
  }

  async mkdir(dir: string): Promise<string | undefined> {
    const target = path.resolve(dir);
    this.begin({ name: 'mkdir', path: target });
    const missing: string[] = [];
    for (let d = target; !this.isDir(d); d = path.dirname(d)) {
      if (this.current.files.has(d))
        throw fsError('ENOTDIR', 'mkdir', target);
      missing.unshift(d);
    }
    for (const d of missing) {
      this.current.dirs.add(d);
      this.change(d, namespace => namespace.dirs.add(d));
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
    const move = (namespace: Namespace) => {
      namespace.files.delete(source);
      namespace.files.set(target, inode);
    };
    move(this.current);
    this.change(target, move);
  }

  async unlink(file: string): Promise<void> {
    const target = path.resolve(file);
    this.begin({ name: 'unlink', path: target });
    if (this.isDir(target))
      throw fsError('EISDIR', 'unlink', target);
    if (!this.current.files.has(target))
      throw fsError('ENOENT', 'unlink', target);
    const remove = (namespace: Namespace) => { namespace.files.delete(target); };
    remove(this.current);
    this.change(target, remove);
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
  private begin(operation: Operation): { error: Error; written: number } | undefined {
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

  private isDir(dir: string): boolean {
    return isRoot(dir) || this.current.dirs.has(dir);
  }

  /** Records a metadata change to `entry`, durable once its directory is synced */
  private change(entry: string, apply: (namespace: Namespace) => void): void {
    this.pending.push({ dir: path.dirname(entry), apply });
  }

  private commit(which: (change: PendingChange) => boolean): void {
    this.pending = this.pending.filter(change => {
      if (!which(change))
        return true;
      change.apply(this.durable);
      return false;
    });
  }

  private handle(file: string, inode: Inode, flags: OpenFlags): FileHandle {
    let closed = false;
    let position = 0;
    const use = (name: OperationName, data?: Uint8Array) => {
      const partial = this.begin({ name, path: file, ...(data && { data }) });
      if (closed)
        throw fsError('EBADF', name, file);
      return partial;
    };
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
