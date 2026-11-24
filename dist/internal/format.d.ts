/**
 * The version of the on-disk format: the checkpoint and journal files a queue directory holds.
 * A queue only opens a directory written in a format it knows.
 */
export declare const FORMAT_VERSION = 2;
/** The deepest an item's JSON may nest, the item itself being level 1: far below any stack limit */
export declare const MAX_ITEM_DEPTH = 64;
/** The most bytes an item's JSON may have */
export declare const MAX_ITEM_BYTES: number;
/**
 * The most bytes a record line may have: an item, and room for the record around it. A longer
 * line is damage, and is never read whole.
 */
export declare const MAX_LINE_BYTES: number;
/**
 * The most bytes of record lines the journal writes and syncs at once, unless one line is longer
 * and goes alone. A crash can tear only the batch being written, so damage within this many
 * bytes of the end of the newest journal is a torn write; earlier damage is corruption.
 */
export declare const MAX_BATCH_BYTES: number;
/**
 * The deepest an item read from disk may nest. 0.1.0 had no limit on what it accepted, and items
 * up to this deep still copy safely; a deeper one is damage.
 */
export declare const MAX_STORED_DEPTH = 512;
