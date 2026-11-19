import fsp from 'node:fs/promises';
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
export declare function errorCode(error: unknown): string | undefined;
/** Closes a handle after a failure, when its own errors no longer matter. */
export declare function closeQuietly(handle: FileHandle): Promise<void>;
/** The FileSystem backed by node:fs, for a platform (process.platform by default). */
export declare function createNodeFileSystem(platform?: string): FileSystem;
/**
 * A Windows long path (\\?\C:\dir, or \\?\UNC\server\share\dir), which fs.mkdir returns there, as
 * the plain path callers build; other paths are unchanged.
 */
export declare function plainPath(file: string): string;
/** Adapts a node:fs FileHandle to FileHandle. */
export declare function wrapHandle(handle: fsp.FileHandle): FileHandle;
/** The FileSystem backed by node:fs. */
export declare const nodeFileSystem: FileSystem;
