import { spawnSync } from 'node:child_process';
import { mkdirSync, mkdtempSync, readFileSync, rmSync, symlinkSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { MemoryFileSystem } from '../testing/memoryFileSystem';
import { createNodeFileSystem, nodeFileSystem } from './fileSystem';
import { LockedError, acquireLock, isProcessAlive } from './lock';

const dir = resolve('/queue');
const file = join(dir, 'lock');
const ME = 1000;
const OTHER = 2000;
const noSleep = () => Promise.resolve();
/** Lock content as another process (or an earlier run) writes it */
const held = (pid: number) => `${pid} ${'ab'.repeat(16)}\n`;
const LOCK_CONTENT = /^(\d+) [0-9a-f]{32}\n$/;

function setup(platform?: string) {
  const fs = new MemoryFileSystem({ platform });
  fs.seed(dir);
  return fs;
}

const errorOf = (promise: Promise<unknown>) => promise.then(() => undefined, (error: unknown) => error);

describe('acquireLock', () => {
  test('creates the lock file holding the pid and a random token', async () => {
    const fs = setup();
    const lock = await acquireLock(fs, dir, { pid: ME });
    expect(fs.contents(file)).toMatch(LOCK_CONTENT);
    expect(LOCK_CONTENT.exec(fs.contents(file)!)![1]).toBe(String(ME));
    const other = setup();
    const second = await acquireLock(other, dir, { pid: ME });
    expect(other.contents(file)).not.toBe(fs.contents(file));
    await lock.release();
    await second.release();
  });

  // Otherwise a power loss can leave the file empty, and the next open waits out the unreadable-content grace period
  test('syncs the content, so a crash leaves a readable lock', async () => {
    const fs = setup();
    const lock = await acquireLock(fs, dir, { pid: ME });
    await fs.syncDir(dir);
    expect(fs.restart().contents(file)).toMatch(new RegExp(`^${ME} `));
    await lock.release();
  });

  test('fails for a directory this process already holds, and leaves the lock alone', async () => {
    const fs = setup();
    const lock = await acquireLock(fs, dir, { pid: ME });
    const content = fs.contents(file);
    const error = await errorOf(acquireLock(fs, dir, { pid: ME, sleep: noSleep })) as LockedError;
    expect(error).toBeInstanceOf(LockedError);
    expect(error.code).toBe('ELOCKED');
    expect(error.pid).toBe(ME);
    expect(fs.contents(file)).toBe(content);
    await lock.release();
  });

  // A held token means this process has it, whatever pid the file shows
  test('fails for a lock whose token this process holds, even under another pid', async () => {
    const fs = setup();
    const lock = await acquireLock(fs, dir, { pid: ME });
    const isAlive = vi.fn(() => false);
    await expect(acquireLock(fs, dir, { pid: OTHER, isAlive, sleep: noSleep })).rejects.toMatchObject({ pid: ME });
    expect(isAlive).not.toHaveBeenCalled();
    await lock.release();
  });

  // Tests simulate separate processes in one: each has its own set of held tokens
  test('uses the held tokens it is given, instead of the process-wide set', async () => {
    const fs = setup();
    const first = new Set<string>();
    const lock = await acquireLock(fs, dir, { pid: ME, held: first });
    expect(first.size).toBe(1);
    // Another "process", whose own set doesn't hold the token, sees a dead owner
    const second = await acquireLock(fs, dir, { pid: OTHER, isAlive: () => false, held: new Set() });
    await lock.release();
    expect(first.size).toBe(0);
    await second.release();
  });

  test('fails when two opens in this process race for the same directory', async () => {
    const fs = setup();
    const results = await Promise.allSettled([acquireLock(fs, dir, { pid: ME, sleep: noSleep }), acquireLock(fs, dir, { pid: ME, sleep: noSleep })]);
    expect(results.map(result => result.status).sort()).toEqual(['fulfilled', 'rejected']);
    await (results.find(result => result.status === 'fulfilled') as PromiseFulfilledResult<{ release(): Promise<void> }>).value.release();
  });

  // Another spelling of a directory this process holds: a \\?\ path on Windows, a symlink elsewhere
  // (also 8.3 short names, case differences on case-insensitive disks, a second FileSystem object)
  test('fails for another spelling of a directory this process holds', async () => {
    const tmp = mkdtempSync(join(tmpdir(), 'pq-lock-'));
    try {
      const real = join(tmp, 'queue');
      mkdirSync(real);
      let alias: string;
      if (process.platform === 'win32') {
        alias = `\\\\?\\${real}`;
      } else {
        alias = join(tmp, 'alias');
        symlinkSync(real, alias);
      }
      const lock = await acquireLock(nodeFileSystem, real);
      await expect(acquireLock(createNodeFileSystem(), alias, { sleep: noSleep })).rejects.toBeInstanceOf(LockedError);
      expect(readFileSync(join(real, 'lock'), 'utf8')).toMatch(new RegExp(`^${process.pid} `));
      await lock.release();
    } finally {
      rmSync(tmp, { recursive: true, force: true });
    }
  });

  test('locks the same path on separate file systems independently', async () => {
    const first = setup();
    const second = setup();
    const lock = await acquireLock(first, dir, { pid: ME });
    const other = await acquireLock(second, dir, { pid: ME });
    await lock.release();
    await other.release();
  });

  test('fails for a lock held by another live process, naming it, and changes nothing', async () => {
    const fs = setup();
    fs.seed(file, held(OTHER));
    const isAlive = vi.fn(() => true);
    const error = await errorOf(acquireLock(fs, dir, { pid: ME, isAlive })) as LockedError;

    expect(error).toBeInstanceOf(LockedError);
    expect(error.pid).toBe(OTHER);
    expect(error.message).toContain(String(OTHER));
    expect(error.message).toContain(dir);
    expect(isAlive).toHaveBeenCalledWith(OTHER);
    expect(fs.contents(file)).toBe(held(OTHER));
    // It can try again later
    const lock = await acquireLock(fs, dir, { pid: ME, isAlive: () => false });
    await lock.release();
  });

  test('takes over a lock left by a dead process', async () => {
    const fs = setup();
    fs.seed(file, held(OTHER));
    const lock = await acquireLock(fs, dir, { pid: ME, isAlive: () => false });
    expect(fs.contents(file)).toMatch(new RegExp(`^${ME} `));
    await lock.release();
  });

  // A restarted container often gets the same pid as the process that crashed; its token tells them apart
  test('takes over a lock holding its own pid with a token this process does not hold', async () => {
    const fs = setup();
    fs.seed(file, held(ME));
    const isAlive = vi.fn(() => true);
    const lock = await acquireLock(fs, dir, { pid: ME, isAlive });
    expect(isAlive).not.toHaveBeenCalled();
    expect(fs.contents(file)).not.toBe(held(ME));
    await lock.release();
  });

  // Its owner may be between creating the file and writing to it, or the write never reached the
  // disk before a power loss. It is read again for about five seconds before it counts as stale.
  test.each(['', 'abc', '0 ' + 'ab'.repeat(16) + '\n', '-5\n', '1.5\n', '99999999999999999999\n', `${OTHER}\n`, `${OTHER} xyz\n`])(
    'reads unreadable content %j again for about five seconds, then takes the lock over', async content => {
      const fs = setup();
      fs.seed(file, content);
      const sleeps: number[] = [];
      const isAlive = vi.fn(() => true);
      const lock = await acquireLock(fs, dir, { pid: ME, isAlive, sleep: async ms => { sleeps.push(ms); } });
      const total = sleeps.reduce((a, b) => a + b, 0);
      expect(total).toBeGreaterThanOrEqual(5000);
      expect(total).toBeLessThan(5100);
      expect(isAlive).not.toHaveBeenCalled();
      expect(fs.contents(file)).toMatch(new RegExp(`^${ME} `));
      await lock.release();
    });

  // A read during the owner's write can see part of its pid; "12" of "12345" must not pass for pid 12
  test('waits for the newline rather than read a partial pid', async () => {
    const fs = setup();
    fs.seed(file, '12');
    const isAlive = vi.fn((pid: number) => pid === OTHER);
    const sleep = async () => { fs.seed(file, held(OTHER)); };
    await expect(acquireLock(fs, dir, { pid: ME, isAlive, sleep })).rejects.toMatchObject({ pid: OTHER });
    expect(isAlive).not.toHaveBeenCalledWith(12);
  });

  test('creates the lock if it disappears before it is read', async () => {
    const fs = setup();
    fs.seed(file, held(OTHER));
    let first = true;
    fs.inject(operation => {
      if (operation.name === 'readFile' && first) {
        first = false;
        // Its owner releases it just as it is about to be read
        void fs.unlink(file);
      }
      return undefined;
    });
    const lock = await acquireLock(fs, dir, { pid: ME, isAlive: () => true });
    expect(fs.contents(file)).toMatch(new RegExp(`^${ME} `));
    await lock.release();
  });

  test('gives up with LockedError after a few attempts if the lock keeps coming back', async () => {
    const fs = setup();
    const eexist = Object.assign(new Error('EEXIST'), { code: 'EEXIST' });
    let opens = 0;
    fs.inject(operation => {
      if (operation.name === 'open')
        opens++;
      return undefined;
    });
    fs.inject(operation => (operation.name === 'open' ? eexist : undefined));
    fs.seed(file, held(OTHER));
    const error = await errorOf(acquireLock(fs, dir, { pid: ME, isAlive: () => false, sleep: noSleep })) as LockedError;
    expect(error).toBeInstanceOf(LockedError);
    expect(error.pid).toBe(OTHER);
    expect(opens).toBe(3);
  });

  test.each(['write', 'close'])('removes a half-made lock, and can try again, when %s fails', async name => {
    const fs = setup();
    const error = new Error('ENOSPC');
    const remove = fs.inject(operation => (operation.name === name ? error : undefined));
    await expect(acquireLock(fs, dir, { pid: ME })).rejects.toBe(error);
    expect(fs.contents(file)).toBeUndefined();
    remove();
    const lock = await acquireLock(fs, dir, { pid: ME });
    await lock.release();
  });

  test('rethrows a read error', async () => {
    const fs = setup();
    fs.seed(file, held(OTHER));
    const error = new Error('EIO');
    const remove = fs.inject(operation => (operation.name === 'readFile' ? error : undefined));
    await expect(acquireLock(fs, dir, { pid: ME })).rejects.toBe(error);
    remove();
    const lock = await acquireLock(fs, dir, { pid: ME, isAlive: () => false });
    await lock.release();
  });

  test('rethrows an unlink error other than ENOENT', async () => {
    const fs = setup();
    fs.seed(file, held(OTHER));
    const error = Object.assign(new Error('EACCES'), { code: 'EACCES' });
    fs.inject(operation => (operation.name === 'unlink' ? error : undefined));
    await expect(acquireLock(fs, dir, { pid: ME, isAlive: () => false })).rejects.toBe(error);
  });

  test('waits for real between reads by default', async () => {
    const fs = setup();
    fs.seed(file, '');
    let reads = 0;
    fs.inject(operation => {
      if (operation.name === 'readFile' && ++reads === 2)
        fs.seed(file, held(OTHER));
      return undefined;
    });
    const started = Date.now();
    await expect(acquireLock(fs, dir, { pid: ME, isAlive: () => true })).rejects.toMatchObject({ pid: OTHER });
    expect(Date.now() - started).toBeGreaterThanOrEqual(40);
  });

  test('uses process.pid by default', async () => {
    const fs = setup();
    const lock = await acquireLock(fs, dir);
    expect(fs.contents(file)).toMatch(new RegExp(`^${process.pid} `));
    await lock.release();
  });
});

describe('Lock.release', () => {
  test('removes the lock file and lets the directory be locked again', async () => {
    const fs = setup();
    const lock = await acquireLock(fs, dir, { pid: ME });
    await lock.release();
    expect(fs.contents(file)).toBeUndefined();
    const again = await acquireLock(fs, dir, { pid: ME });
    await again.release();
  });

  test('leaves a lock another process has taken over, even one with the same pid', async () => {
    const fs = setup();
    const lock = await acquireLock(fs, dir, { pid: ME });
    fs.seed(file, held(ME));
    await lock.release();
    expect(fs.contents(file)).toBe(held(ME));
  });

  test('is fine with the lock file already gone, and with being called twice', async () => {
    const fs = setup();
    const lock = await acquireLock(fs, dir, { pid: ME });
    await fs.unlink(file);
    const first = lock.release();
    expect(lock.release()).toBe(first);
    await first;
  });

  test('rethrows an unexpected error, still letting the directory be locked again', async () => {
    const fs = setup();
    const lock = await acquireLock(fs, dir, { pid: ME });
    const error = new Error('EIO');
    const remove = fs.inject(operation => (operation.name === 'unlink' ? error : undefined));
    await expect(lock.release()).rejects.toBe(error);
    remove();
    // The token is no longer held, so the leftover file counts as stale
    const again = await acquireLock(fs, dir, { pid: ME });
    await again.release();
  });
});

describe('isProcessAlive', () => {
  test('is true for this process', () => {
    expect(isProcessAlive(process.pid)).toBe(true);
  });

  test('is false for a process that has exited', () => {
    const { pid } = spawnSync(process.execPath, ['-e', '']);
    expect(isProcessAlive(pid!)).toBe(false);
  });

  // EPERM: the process exists but belongs to another user. Anything unexpected counts as alive,
  // so the queue refuses the directory rather than share it.
  test.each([['EPERM', true], ['ESRCH', false], ['EINVAL', true]])('treats %s from process.kill as alive: %s', (code, alive) => {
    const kill = vi.spyOn(process, 'kill').mockImplementation(() => { throw Object.assign(new Error(code), { code }); });
    try {
      expect(isProcessAlive(1234)).toBe(alive);
      expect(kill).toHaveBeenCalledWith(1234, 0);
    } finally {
      kill.mockRestore();
    }
  });
});
