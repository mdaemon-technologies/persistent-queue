/**
 * The version of the on-disk format: the checkpoint and journal files a queue directory holds.
 * A queue only opens a directory written in a format it knows.
 */
export const FORMAT_VERSION = 2;

/** The deepest an item's JSON may nest, the item itself being level 1: far below any stack limit */
export const MAX_ITEM_DEPTH = 64;

/** The most bytes an item's JSON may have */
export const MAX_ITEM_BYTES = 64 * 1024 * 1024;

/**
 * The most bytes a record line may have: an item, and room for the record around it. A longer
 * line is damage, and is never read whole.
 */
export const MAX_LINE_BYTES = MAX_ITEM_BYTES + 1024 * 1024;

/**
 * The most bytes of record lines the journal writes and syncs at once, unless one line is longer
 * and goes alone. A crash can tear only the batch being written, so damage within this many
 * bytes of the end of the newest journal is a torn write; earlier damage is corruption.
 */
export const MAX_BATCH_BYTES = 1024 * 1024;

/**
 * The deepest an item read from disk may nest. 0.1.0 had no limit on what it accepted, and items
 * up to this deep still copy safely; a deeper one is damage.
 */
export const MAX_STORED_DEPTH = 512;
