// The file operations storage needs, behind an interface, so tests can swap in a fake that
// crashes, loses unsynced data and fails on demand (src/testing/memoryFileSystem.ts).
import fsp from 'node:fs/promises';
import path from 'node:path';

/**
 * How a file is opened:
 * - 'a': append, creating the file if it is missing
 * - 'r+': read and write an existing file; used to truncate, which an 'a' handle can't do on Windows
 * - 'w': write from the start, creating or emptying the file
 * - 'wx': like 'w', but fails with EEXIST if the file exists
 */
export type OpenFlags = 'a' | 'r+' | 'w' | 'wx';

/** An open file. Errors carry Node's `code`. */
export interface FileHandle {
  /** Writes every byte of `data`, at the end for 'a' and at the current position otherwise */
  write(data: Uint8Array): Promise<void>;
  /** Waits until the data written so far is on disk (fdatasync) */
  datasync(): Promise<void>;
  truncate(length: number): Promise<void>;
  size(): Promise<number>;
  close(): Promise<void>;
}

/** The file operations storage uses. Errors carry Node's `code`, such as ENOENT or EEXIST. */
export interface FileSystem {
  /** process.platform, or the platform a fake imitates */
  readonly platform: string;
  open(path: string, flags: OpenFlags): Promise<FileHandle>;
  readFile(path: string): Promise<Uint8Array>;
  readdir(dir: string): Promise<string[]>;
  /** Creates a directory and its missing parents; resolves to the first one it created, or undefined */
  mkdir(dir: string): Promise<string | undefined>;
  /** Renames a file, replacing any file at `to` */
  rename(from: string, to: string): Promise<void>;
  unlink(path: string): Promise<void>;
  /** Makes the directory's entries (creates, renames, unlinks) durable. A no-op on Windows. */
  syncDir(dir: string): Promise<void>;
}

/** The `code` of a Node file system error, or undefined. */
export function errorCode(error: unknown): string | undefined {
  const code = (error as { code?: unknown } | null)?.code;
  return typeof code === 'string' ? code : undefined;
}

/** Closes a handle after a failure, when its own errors no longer matter. */
export async function closeQuietly(handle: FileHandle): Promise<void> {
  try {
    await handle.close();
  } catch {
    // The failure that led here is the one to report
  }
}

/** The FileSystem backed by node:fs, for a platform (process.platform by default). */
export function createNodeFileSystem(platform: string = process.platform): FileSystem {
  return {
    platform,
    async open(file, flags) {
      return wrapHandle(await fsp.open(file, flags));
    },
    async readFile(file) {
      return fsp.readFile(file);
    },
    readdir: dir => fsp.readdir(dir),
    async mkdir(dir) {
      const first = await fsp.mkdir(dir, { recursive: true });
      return first === undefined ? undefined : path.resolve(plainPath(first));
    },
    rename: (from, to) => fsp.rename(from, to),
    unlink: file => fsp.unlink(file),
    async syncDir(dir) {
      // Windows can't open a directory (EPERM), and NTFS journals directory changes itself
      if (platform === 'win32')
        return;
      const handle = await fsp.open(dir, 'r');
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
    truncate: length => handle.truncate(length),
    size: async () => (await handle.stat()).size,
    close: () => handle.close(),
  };
}

/** The FileSystem backed by node:fs. */
export const nodeFileSystem: FileSystem = createNodeFileSystem();
