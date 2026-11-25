export type AnyHandler = (...args: any[]) => void;
export declare class EventRegistry {
    private readonly onListenerError?;
    /**
     * Each event's on() and once() handlers. Each registration has a token, so a handler removed and
     * added again during an emit counts as a new one, as in ProcessQueue.
     */
    private readonly events;
    /** @param onListenerError - Called when a handler throws, with the event's name; console.error by default */
    constructor(onListenerError?: ((error: unknown, event: string) => void) | undefined);
    /**
     * Registers a handler for an event. Registering it again changes nothing; on() and once()
     * registrations are separate, as in ProcessQueue.
     * @returns True for the event's first registration
     */
    add(mode: 'on' | 'once', event: string, handler: AnyHandler): boolean;
    /** Removes a handler registered with on() or once(), or both */
    remove(event: string, handler: AnyHandler): void;
    /** Whether the event was ever registered, though its handlers may since have been removed */
    has(event: string): boolean;
    /**
     * Calls an event's handlers as ProcessQueue's own event bus does: the on() handlers, then the
     * once() ones; a handler added during the emit is first called on the next one, and one removed
     * during it isn't called. Each handler's error goes to onListenerError, and the others still run.
     */
    emit(event: string, args: unknown[]): void;
    private call;
}
