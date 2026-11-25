import fsp from 'node:fs/promises';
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
export declare function errorCode(error: unknown): string | undefined;
/** Ignores ENOENT, as from removing a file already gone; rethrows anything else */
export declare function ignoreMissing(error: unknown): void;
/** Closes a handle after a failure, when its own errors no longer matter. */
export declare function closeQuietly(handle: {
    close(): Promise<void>;
}): Promise<void>;
/** The error openRead fails with for anything but a regular file */
export declare function notRegularFile(file: string): Error;
/** Mode of the files and directories the queue creates: their owner's only */
export declare const FILE_MODE = 384;
export declare const DIRECTORY_MODE = 448;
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
