/**
 * Marks a promise as handled, so a caller that doesn't await it (an event listener, say) can't
 * cause an unhandled rejection; a caller that does still sees the rejection.
 */
export declare function handled<T>(promise: Promise<T>): Promise<T>;
/** Resolves after `ms` milliseconds */
export declare const wait: (ms: number) => Promise<void>;
