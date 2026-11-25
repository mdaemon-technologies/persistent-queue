// The handlers of PersistentQueue's events, called as ProcessQueue's own event bus calls its own.

// eslint-disable-next-line @typescript-eslint/no-explicit-any -- a registry of handlers of every event's signature
export type AnyHandler = (...args: any[]) => void;

/** An event's handlers of one kind, each with the token of its registration */
type Registrations = Map<AnyHandler, symbol>;

export class EventRegistry {
  /**
   * Each event's on() and once() handlers. Each registration has a token, so a handler removed and
   * added again during an emit counts as a new one, as in ProcessQueue.
   */
  private readonly events = new Map<string, { on: Registrations; once: Registrations }>();

  /** @param onListenerError - Called when a handler throws, with the event's name; console.error by default */
  constructor(private readonly onListenerError?: (error: unknown, event: string) => void) {}

  /**
   * Registers a handler for an event. Registering it again changes nothing; on() and once()
   * registrations are separate, as in ProcessQueue.
   * @returns True for the event's first registration
   */
  add(mode: 'on' | 'once', event: string, handler: AnyHandler): boolean {
    let registered = this.events.get(event);
    const first = registered === undefined;
    if (!registered) {
      registered = { on: new Map(), once: new Map() };
      this.events.set(event, registered);
    }
    if (!registered[mode].has(handler))
      registered[mode].set(handler, Symbol(event));
    return first;
  }

  /** Removes a handler registered with on() or once(), or both */
  remove(event: string, handler: AnyHandler): void {
    const registered = this.events.get(event);
    registered?.on.delete(handler);
    registered?.once.delete(handler);
  }

  /** Whether the event was ever registered, though its handlers may since have been removed */
  has(event: string): boolean {
    return this.events.has(event);
  }

  /**
   * Calls an event's handlers as ProcessQueue's own event bus does: the on() handlers, then the
   * once() ones; a handler added during the emit is first called on the next one, and one removed
   * during it isn't called. Each handler's error goes to onListenerError, and the others still run.
   */
  emit(event: string, args: unknown[]): void {
    const registered = this.events.get(event);
    if (!registered)
      return;
    const always = [...registered.on];
    const once = [...registered.once];
    for (const [handler, token] of always) {
      if (registered.on.get(handler) === token)
        this.call(event, handler, args);
    }
    for (const [handler, token] of once) {
      if (registered.once.get(handler) !== token)
        continue;
      registered.once.delete(handler);
      this.call(event, handler, args);
    }
  }

  private call(event: string, handler: AnyHandler, args: unknown[]): void {
    try {
      handler(...args);
    } catch (listenerError) {
      const report = this.onListenerError ?? ((thrown: unknown) => console.error(`PersistentQueue: "${event}" listener threw`, thrown));
      try {
        report(listenerError, event);
      } catch {
        // The reporter failed too; there is nowhere left to report it
      }
    }
  }
}
