import { handled, wait } from './promises';

describe('handled', () => {
  test('returns the same promise, which a caller that awaits it still sees reject', async () => {
    const promise = Promise.reject(new Error('boom'));
    expect(handled(promise)).toBe(promise);
    await expect(promise).rejects.toThrow('boom');
  });

  test('a rejection nobody awaits is not unhandled', async () => {
    const unhandled = vi.fn();
    process.on('unhandledRejection', unhandled);
    try {
      handled(Promise.reject(new Error('ignored')));
      await new Promise(resolve => setImmediate(resolve));
      expect(unhandled).not.toHaveBeenCalled();
    } finally {
      process.off('unhandledRejection', unhandled);
    }
  });
});

describe('wait', () => {
  test('resolves after the time given', async () => {
    vi.useFakeTimers();
    try {
      const done = vi.fn();
      const waiting = wait(50).then(done);
      await vi.advanceTimersByTimeAsync(49);
      expect(done).not.toHaveBeenCalled();
      await vi.advanceTimersByTimeAsync(1);
      await waiting;
      expect(done).toHaveBeenCalledOnce();
    } finally {
      vi.useRealTimers();
    }
  });
});
