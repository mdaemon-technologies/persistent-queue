import { type Decoded } from './codec.js';
import { type FileSystem } from './fileSystem.js';
/**
 * Reads a journal's records. A torn write at the end is left out, and `validLength` stops
 * before it (so it is below `size`, the file's length); damage anywhere else throws CorruptionError.
 */
export declare function readJournal(fs: FileSystem, file: string): Promise<Decoded & {
    size: number;
}>;
/**
 * Appends records to a journal with group commit: the records appended while a flush is running,
 * or in the same tick, share one write and one datasync. Any failure stops the writer for good.
 */
export declare class JournalWriter {
    private readonly fs;
    private handle;
    /** The file being written first; later ones are rotations waiting their turn */
    private segments;
    private running;
    private loop;
    private closing?;
    private failed;
    private error;
    private fileBytes;
    private fileRecords;
    /** The newest append's promise */
    private last;
    private constructor();
    /**
     * Opens a journal for appending, creating it if it is missing, and syncs its directory so the
     * file's name is durable before any record in it is acknowledged (on Windows, the first datasync
     * makes it durable, as NTFS logs metadata changes in order). With `truncateTo` (readJournal's
     * validLength), a torn tail is cut off, durably, first.
     */
    static open(fs: FileSystem, file: string, { truncateTo }?: {
        truncateTo?: number;
    }): Promise<JournalWriter>;
    /** The error that stopped the writer, if one did */
    get failure(): unknown;
    /** The size of the newest journal file, counting records not yet written */
    get bytes(): number;
    /** The records appended to the newest journal file since it was opened */
    get records(): number;
    /**
     * Adds a record. Resolves once it is on disk. Throws a TypeError at once, writing nothing, for a
     * value JSON cannot encode.
     */
    append(record: unknown): Promise<void>;
    /**
     * Resolves once every record appended so far is on disk; rejects with the failure that stopped
     * the writer. Batches settle in order, so the last append's promise stands for all of them.
     */
    sync(): Promise<void>;
    /**
     * Sends every later append to a new journal file. Resolves once the file exists (durably, except
     * on Windows, where its creation reaches the disk with the next datasync, before any record in
     * it is acknowledged). The
     * current file is finished (written, synced and closed) before the new one is created, so a
     * record in the new file on disk means the old one is complete. The new file must not exist:
     * if it does, the writer stops.
     */
    rotate(file: string): Promise<void>;
    /** Writes what is pending, then closes the file. Rejects with the failure that stopped the writer, if one did. */
    close(): Promise<void>;
    private shutdown;
    private refusal;
    private schedule;
    private run;
    /** Writes and syncs what is buffered for the current file */
    private flush;
    /** Closes the finished file, then creates the next one and makes its name durable */
    private advance;
    /**
     * Stops the writer for good, rejecting everything pending. A failed datasync is never retried:
     * the kernel may already have dropped the pages it couldn't write, so a later success would
     * prove nothing.
     */
    private fail;
}
