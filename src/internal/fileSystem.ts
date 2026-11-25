// The file operations storage needs, behind an interface, so tests can swap in a fake that
// crashes, loses unsynced data and fails on demand (src/testing/memoryFileSystem.ts).
import { constants } from 'node:fs';
import fsp from 'node:fs/promises';
import path from 'node:path';

/**
 * How a file is opened to write:
 * - 'wx': create a new file; fails with EEXIST if anything exists at the path, a link included,
 *   so a planted link is never written through. The queue writes every file it creates this way.
 * - 'r+': open an existing file without changing it; only to flush a renamed checkpoint on Windows
 */
export type OpenFlags = 'r+' | 'wx';

/** A file opened to write. Errors carry Node's `code`. */
export interface FileHandle {
  /** Writes every byte of `data` at the current position, which then moves past it */
  write(data: Uint8Array): Promise<void>;
  /** Waits until the data written so far is on disk (fdatasync) */
  datasync(): Promise<void>;
  close(): Promise<void>;
}

/** A file opened to read */
export interface ReadHandle {
  /** Reads up to `buffer.length` bytes from `position` into `buffer`; resolves to the count, 0 at the end */
  read(buffer: Uint8Array, position: number): Promise<number>;
  close(): Promise<void>;
}

export interface FileStat {
  isDirectory: boolean;
  /** The type and permission bits */
  mode: number;
  /** The owner's user id */
  uid: number;
  /** The owning group's id */
  gid: number;
}

/** A FileStat of the path itself, a link included */
export interface LinkStat extends FileStat {
  isSymbolicLink: boolean;
}


/** The file operations storage uses. Errors carry Node's `code`, such as ENOENT or EEXIST. */
export interface FileSystem {
  /** process.platform, or the platform a fake imitates */
  readonly platform: string;
  /**
   * The user id that owns the files this process creates (its effective one), read when used;
   * undefined on Windows, where files have ACLs instead of an owner and mode
   */
  readonly uid?: number;
  /** Opens a file to write. A file it creates can be read and written by its owner only. */
  open(path: string, flags: OpenFlags): Promise<FileHandle>;
  /**
   * Opens a regular file to read. Anything else, a symbolic link included, fails with code EFTYPE
   * without being opened, so a planted FIFO can't hang the read, nor a link redirect it.
   */
  openRead(path: string): Promise<ReadHandle>;
  /** Follows a link, as for a queue directory given as a link */
  stat(path: string): Promise<FileStat>;
  /** Doesn't follow a link: describes the link itself */
  lstat(path: string): Promise<LinkStat>;
  /** The path with every link in it resolved; on Windows, only made absolute */
  realpath(path: string): Promise<string>;
  readdir(dir: string): Promise<string[]>;
  /** Creates a directory and its missing parents, usable by their owner only; resolves to the first one it created, or undefined */
  mkdir(dir: string): Promise<string | undefined>;
  /** Renames a file, replacing any file at `to` */
  rename(from: string, to: string): Promise<void>;
  unlink(path: string): Promise<void>;
  /** Makes the directory's entries (creates, renames, unlinks) durable. A no-op on Windows. */
  syncDir(dir: string): Promise<void>;
}

/** What reads files: each module asks only for the file operations it uses */
export type FileReader = Pick<FileSystem, 'openRead'>;

/** The `code` of a Node file system error, or undefined. */
export function errorCode(error: unknown): string | undefined {
  const code = (error as { code?: unknown } | null)?.code;
  return typeof code === 'string' ? code : undefined;
}

/** Ignores ENOENT, as from removing a file already gone; rethrows anything else */
export function ignoreMissing(error: unknown): void {
  if (errorCode(error) !== 'ENOENT')
    throw error;
}

/** Closes a handle after a failure, when its own errors no longer matter. */
export async function closeQuietly(handle: { close(): Promise<void> }): Promise<void> {
  try {
    await handle.close();
  } catch {
    // The failure that led here is the one to report
  }
}

/** The error openRead fails with for anything but a regular file */
export function notRegularFile(file: string): Error {
  return Object.assign(new Error(`EFTYPE: not a regular file, open '${file}'`), { code: 'EFTYPE', path: file });
}

/** Mode of the files and directories the queue creates: their owner's only */
export const FILE_MODE = 0o600;
export const DIRECTORY_MODE = 0o700;

/**
 * Flags to open a file to read without following a link, nor waiting for a FIFO's writer. Windows
 * has neither flag (constants leaves them undefined).
 */
const READ_FLAGS = constants.O_RDONLY | (constants.O_NOFOLLOW ?? 0) | (constants.O_NONBLOCK ?? 0);

/** The FileSystem backed by node:fs, for a platform (process.platform by default). */
export function createNodeFileSystem(platform: string = process.platform): FileSystem {
  return {
    platform,
    get uid() {
      return platform === 'win32' ? undefined : process.geteuid?.();
    },
    async open(file, flags) {
      return wrapHandle(await fsp.open(file, flags, FILE_MODE));
    },
    async openRead(file) {
      // lstat first: opening a FIFO would wait for a writer, and the flags can't refuse a directory
      const linked = await fsp.lstat(file);
      if (!linked.isFile())
        throw notRegularFile(file);
      const handle = await fsp.open(file, READ_FLAGS);
      try {
        // The file opened must be the one checked, not one swapped in since
        const opened = await handle.stat();
        if (!opened.isFile() || opened.ino !== linked.ino || opened.dev !== linked.dev)
          throw notRegularFile(file);
      } catch (error) {
        await handle.close().catch(() => undefined);
        throw error;
      }
      return {
        read: async (buffer, position) => (await handle.read(buffer, 0, buffer.length, position)).bytesRead,
        close: () => handle.close(),
      };
    },
    async stat(file) {
      const stats = await fsp.stat(file);
      return { isDirectory: stats.isDirectory(), mode: stats.mode, uid: stats.uid, gid: stats.gid };
    },
    async lstat(file) {
      const stats = await fsp.lstat(file);
      return { isDirectory: stats.isDirectory(), isSymbolicLink: stats.isSymbolicLink(), mode: stats.mode, uid: stats.uid, gid: stats.gid };
    },
    async realpath(file) {
      // Windows isn't checked, and its native call turns mapped drives into UNC paths and fails on
      // some virtual volumes: the path is only made absolute, once it is known to exist
      if (platform === 'win32') {
        await fsp.stat(file);
        return path.resolve(file);
      }
      return fsp.realpath(file);
    },
    readdir: dir => fsp.readdir(dir),
    async mkdir(dir) {
      const first = await fsp.mkdir(dir, { recursive: true, mode: DIRECTORY_MODE });
      return first === undefined ? undefined : path.resolve(plainPath(first));
    },
    rename: (from, to) => fsp.rename(from, to),
    unlink: file => fsp.unlink(file),
    async syncDir(dir) {
      // Windows can't open a directory (EPERM), and NTFS journals directory changes itself
      if (platform === 'win32')
        return;
      // Not a FIFO, which opening would wait on for a writer: one swapped in for a directory fails at once
      const handle = await fsp.open(dir, constants.O_RDONLY | constants.O_DIRECTORY | constants.O_NONBLOCK);
      try {
        await handle.sync();
      } finally {
        await handle.close();
      }
    },
  };
}

/**
 * A Windows long path (\\?\C:\dir, or \\?\UNC\server\share\dir), which fs.mkdir returns there, as
 * the plain path callers build; other paths are unchanged.
 */
export function plainPath(file: string): string {
  return file.replace(/^\\\\\?\\UNC\\/, '\\\\').replace(/^\\\\\?\\/, '');
}

/** Adapts a node:fs FileHandle to FileHandle. */
export function wrapHandle(handle: fsp.FileHandle): FileHandle {
  return {
    async write(data) {
      // A file write can write fewer bytes than asked; keep going until all are written
      for (let offset = 0; offset < data.length;) {
        const { bytesWritten } = await handle.write(data, offset, data.length - offset);
        // Rather than loop forever on a file system that makes no progress
        if (bytesWritten <= 0)
          throw Object.assign(new Error(`EIO: wrote 0 of ${data.length - offset} bytes`), { code: 'EIO' });
        offset += bytesWritten;
      }
    },
    datasync: () => handle.datasync(),
    close: () => handle.close(),
  };
}

/** The FileSystem backed by node:fs. */
export const nodeFileSystem: FileSystem = createNodeFileSystem();
