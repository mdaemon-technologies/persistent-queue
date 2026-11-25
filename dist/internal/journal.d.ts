import { type FileReader, type FileSystem } from './fileSystem.js';
import { type Decoded } from './lineReader.js';
/**
 * Reads a journal's records, a chunk at a time. A torn write at the end is left out, and
 * `validLength` stops before it (so it is below `size`, the file's length): damage in the last
 * line, or starting within MAX_BATCH_BYTES of the end, and everything after it. Damage anywhere
 * else, a line longer than MAX_LINE_BYTES included, throws CorruptionError, and so does a journal
 * that isn't a regular file.
 */
export declare function readJournal(fs: FileReader, file: string): Promise<Decoded>;
/** What the writer does with the file system: create journal files, and make their names durable */
type JournalFiles = Pick<FileSystem, 'open' | 'syncDir'>;
/**
 * Appends records to a journal with group commit: the records appended while a flush is running,
 * or in the same tick, share one write and one datasync, up to MAX_BATCH_BYTES of them. Any
 * failure stops the writer for good.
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
     * Creates a journal, and syncs its directory so the file's name is durable before any record
     * in it is acknowledged (on Windows, the first datasync makes it durable, as NTFS logs metadata
     * changes in order). A journal is always new: if anything exists at `file`, a link included,
     * this fails with EEXIST and leaves it alone.
     */
    static open(fs: JournalFiles, file: string): Promise<JournalWriter>;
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
     * Adds a record line, as encodeRecord or encodeJson made it. Resolves once it is on disk. The
     * lines appended until the next flush starts share it, and so share one promise, as long as
     * they fit in MAX_BATCH_BYTES; the next line starts another batch.
     */
    appendLine(line: Uint8Array): Promise<void>;
    /**
     * Resolves once every record appended so far is on disk; rejects with the failure that stopped
     * the writer. Batches settle in order, so the last batch's promise stands for all of them.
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
    /** A promise, already handled, rejected with `error`: by default, the failure that stopped the writer */
    private rejection;
    private refusal;
    private schedule;
    private run;
    /** Writes and syncs the current file's oldest batch, which run() took off its list; later appends start the next one */
    private flush;
    /** Closes the finished file, then creates the next one and makes its name durable */
    private advance;
    /**
     * Stops the writer for good, rejecting everything pending: the batch being written, if any, then
     * each file's waiting batches and creation, in order. A failed datasync is never retried: the
     * kernel may already have dropped the pages it couldn't write, so a later success would prove
     * nothing.
     */
    private fail;
}
export {};
