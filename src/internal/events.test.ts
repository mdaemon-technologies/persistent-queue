import { EventRegistry } from './events';

describe('EventRegistry', () => {
  test("add() is true only for an event's first registration, on() or once()", () => {
    const events = new EventRegistry();
    expect(events.add('once', 'done', () => undefined)).toBe(true);
    expect(events.add('on', 'done', () => undefined)).toBe(false);
    expect(events.add('on', 'added', () => undefined)).toBe(true);
  });

  test('has() is whether the event was ever registered, though its handlers were removed', () => {
    const events = new EventRegistry();
    const handler = vi.fn();
    expect(events.has('done')).toBe(false);
    events.add('on', 'done', handler);
    events.remove('done', handler);
    expect(events.has('done')).toBe(true);
    events.emit('done', []);
    expect(handler).not.toHaveBeenCalled();
  });

  test('emit() calls the on() handlers, then the once() ones, which it then forgets', () => {
    const events = new EventRegistry();
    const calls: string[] = [];
    events.add('once', 'done', (value: number) => calls.push(`once ${value}`));
    events.add('on', 'done', (value: number) => calls.push(`on ${value}`));
    events.emit('done', [1]);
    events.emit('done', [2]);
    expect(calls).toEqual(['on 1', 'once 1', 'on 2']);
  });

  test('registering a handler again changes nothing; on() and once() registrations are separate', () => {
    const events = new EventRegistry();
    const handler = vi.fn();
    events.add('on', 'done', handler);
    events.add('on', 'done', handler);
    events.add('once', 'done', handler);
    events.emit('done', []);
    expect(handler).toHaveBeenCalledTimes(2);
  });

  test('a handler added during an emit is first called on the next; one removed during it is not called', () => {
    const events = new EventRegistry();
    const later = vi.fn();
    const removed = vi.fn();
    events.add('on', 'done', () => {
      events.add('on', 'done', later);
      events.remove('done', removed);
    });
    events.add('on', 'done', removed);
    events.emit('done', []);
    expect(later).not.toHaveBeenCalled();
    expect(removed).not.toHaveBeenCalled();
    events.emit('done', []);
    expect(later).toHaveBeenCalledOnce();
  });

  test('a handler removed and added again during an emit counts as a new one', () => {
    const events = new EventRegistry();
    const handler = vi.fn();
    events.add('on', 'done', () => {
      events.remove('done', handler);
      events.add('on', 'done', handler);
    });
    events.add('on', 'done', handler);
    events.emit('done', []);
    expect(handler).not.toHaveBeenCalled();
  });

  test("a handler's error goes to onListenerError, with the event's name, and the others still run", () => {
    const reported = vi.fn();
    const events = new EventRegistry(reported);
    const error = new Error('boom');
    const after = vi.fn();
    events.add('on', 'done', () => { throw error; });
    events.add('on', 'done', after);
    events.emit('done', []);
    expect(reported).toHaveBeenCalledWith(error, 'done');
    expect(after).toHaveBeenCalledOnce();
  });

  test('without onListenerError, the error goes to console.error; a reporter that throws is ignored', () => {
    const logged = vi.spyOn(console, 'error').mockImplementation(() => undefined);
    try {
      const events = new EventRegistry();
      events.add('on', 'done', () => { throw new Error('boom'); });
      events.emit('done', []);
      expect(logged).toHaveBeenCalledWith('PersistentQueue: "done" listener threw', expect.any(Error));
    } finally {
      logged.mockRestore();
    }
    const throwing = new EventRegistry(() => { throw new Error('reporter'); });
    throwing.add('on', 'done', () => { throw new Error('boom'); });
    expect(() => throwing.emit('done', [])).not.toThrow();
  });
});
