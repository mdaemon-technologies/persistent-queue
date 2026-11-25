// Promise helpers the modules share.

/**
 * Marks a promise as handled, so a caller that doesn't await it (an event listener, say) can't
 * cause an unhandled rejection; a caller that does still sees the rejection.
 */
export function handled<T>(promise: Promise<T>): Promise<T> {
  promise.catch(() => undefined);
  return promise;
}

/** Resolves after `ms` milliseconds */
export const wait = (ms: number): Promise<void> => new Promise<void>(resolve => setTimeout(resolve, ms));
