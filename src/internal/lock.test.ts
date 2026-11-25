import { spawnSync } from 'node:child_process';
import { mkdirSync, mkdtempSync, readFileSync, readdirSync, rmSync, symlinkSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { basename, join, resolve } from 'node:path';
import fc from 'fast-check';
import { MemoryFileSystem } from '../testing/memoryFileSystem';
import { createNodeFileSystem, nodeFileSystem, type FileSystem } from './fileSystem';
import { LOCK, isLockName, lockName } from './layout';
import { LockedError, acquireLock, isProcessAlive, processStart } from './lock';

const dir = resolve('/queue');
const ME = 1000;
const OTHER = 2000;
const noSleep = () => Promise.resolve();
/** Lock content as 0.1.0 wrote it */
const held = (pid: number) => `${pid} ${'ab'.repeat(16)}\n`;
/** Lock content as an open that has the directory writes it, with the mark */
const having = (pid: number, start = 7) => `${pid} ${'ab'.repeat(16)} ${start}\nheld\n`;

/** The name of the lock another open writes holding held()'s token */
const OTHER_LOCK = lockName('ab'.repeat(16));

function setup(platform?: string) {
  const fs = new MemoryFileSystem({ platform });
  fs.seed(dir);
  return fs;
}

/** The names of the locks in the directory: 0.1.0's, and every open's */
const locks = async (fs: MemoryFileSystem) => (await fs.readdir(dir)).filter(name => name === LOCK || isLockName(name));

/** The content of the one open's lock in the directory */
async function ownContent(fs: MemoryFileSystem) {
  const names = (await fs.readdir(dir)).filter(isLockName);
  expect(names).toHaveLength(1);
  return fs.contents(join(dir, names[0]));
}

const errorOf = (promise: Promise<unknown>) => promise.then(() => undefined, (error: unknown) => error);

/**
 * The file system as one opener sees it: each of its operations, and each operation on a file it
 * opened, waits for fast-check's scheduler, which picks the order every opener's operations run in
 */
function scheduled(fs: MemoryFileSystem, s: fc.Scheduler, opener: string): FileSystem {
  const step = async <R>(label: string, run: () => Promise<R>): Promise<R> => {
    await s.schedule(Promise.resolve(), `${opener} ${label}`);
    return run();
  };
  const handle = (target: any, file: string) => Object.fromEntries(Object.keys(target).map(key => [key, (...args: any[]) => step(`${key} ${file}`, () => target[key](...args))]));
  return {
    platform: fs.platform,
    uid: fs.uid,
    open: async (file, flags) => handle(await step(`open ${file}`, () => fs.open(file, flags)), file) as any,
    openRead: async file => handle(await step(`openRead ${file}`, () => fs.openRead(file)), file) as any,
    stat: file => step(`stat ${file}`, () => fs.stat(file)),
    lstat: file => step(`lstat ${file}`, () => fs.lstat(file)),
    realpath: file => step(`realpath ${file}`, () => fs.realpath(file)),
    readdir: file => step(`readdir ${file}`, () => fs.readdir(file)),
    mkdir: file => step(`mkdir ${file}`, () => fs.mkdir(file)),
    rename: (from, to) => step(`rename ${from}`, () => fs.rename(from, to)),
    unlink: file => step(`unlink ${file}`, () => fs.unlink(file)),
    syncDir: file => step(`syncDir ${file}`, () => fs.syncDir(file)),
  };
}

/** Lock options for a simulated process of its own: its pid and start, held and abandoned locks; every pid is alive */
const separate = (pid: number) => ({ pid, start: pid, isAlive: () => true, held: new Set<string>(), abandoned: new Set<string>(), sleep: noSleep });

/**
 * The file system as an open sees it that stalls between creating its first lock file and writing
 * it, until resumed, as a paused process or a blocked event loop would
 */
function stalledOpen(fs: MemoryFileSystem) {
  let resume: () => void = () => undefined;
  const gate = new Promise<void>(resolve => { resume = resolve; });
  let created: () => void = () => undefined;
  const createdLock = new Promise<void>(resolve => { created = resolve; });
  let stalled = false;
  const stalling: FileSystem = {
    platform: fs.platform,
    uid: fs.uid,
    open: async (file, flags) => {
      const handle = await fs.open(file, flags);
      if (stalled || !isLockName(basename(file)))
        return handle;
      stalled = true;
      created();
      return {
        write: async data => {
          await gate;
          return handle.write(data);
        },
        datasync: () => handle.datasync(),
        close: () => handle.close(),
      };
    },
    openRead: file => fs.openRead(file),
    stat: file => fs.stat(file),
    lstat: file => fs.lstat(file),
    realpath: file => fs.realpath(file),
    readdir: file => fs.readdir(file),
    mkdir: file => fs.mkdir(file),
    rename: (from, to) => fs.rename(from, to),
    unlink: file => fs.unlink(file),
    syncDir: file => fs.syncDir(file),
  };
  return { fs: stalling, created: createdLock, resume: () => resume() };
}

describe('acquireLock', () => {
  // Processes and threads opening one directory at once, with a lock left by a dead process (DEAD),
  // as 0.1.0 named it or as this version does, or none. Threads share a pid and start; processes
  // don't; opens in the same thread also share the held tokens. Each opener may release the
  // directory once it has it.
  test('never lets two openers hold a directory at once, however their operations interleave', async () => {
    const DEAD = 9;
    await fc.assert(fc.asyncProperty(
      fc.scheduler(),
      fc.constantFrom('none', LOCK, lockName('cd'.repeat(16))),
      fc.array(fc.record({ kind: fc.constantFrom('process', 'thread', 'same thread'), release: fc.boolean() }), { minLength: 2, maxLength: 3 }),
      async (s, leftover, openers) => {
        const fs = setup();
        const sameThread = new Set<string>();
        const sameRealm = new Set<string>();
        if (leftover !== 'none')
          fs.seed(join(dir, leftover), `${DEAD} ${'ef'.repeat(16)} 1\n`);
        let holding = 0;
        let most = 0;
        const runs = openers.map(async ({ kind, release }, index) => {
          const lock = await acquireLock(scheduled(fs, s, `#${index}`), dir, {
            pid: kind === 'process' ? OTHER + index : ME, start: 5000, isAlive: pid => pid !== DEAD,
            held: kind === 'same thread' ? sameThread : new Set(), abandoned: kind === 'same thread' ? sameRealm : new Set(),
            sleep: () => s.schedule(Promise.resolve(), `#${index} sleep`),
          });
          most = Math.max(most, ++holding);
          if (release) {
            await s.schedule(Promise.resolve(), `#${index} done`);
            holding--;
            await lock.release();
          }
        });
        await s.waitIdle();
        await Promise.allSettled(runs);
        expect(most).toBeLessThanOrEqual(1);
      }), { numRuns: 500 });
  });

  test('creates a lock file of its own, named by a random token, holding the pid, the token and the start, then the mark', async () => {
    const fs = setup();
    const lock = await acquireLock(fs, dir, { pid: ME, start: 123 });
    const [name] = await locks(fs);
    expect(await locks(fs)).toEqual([name]);
    const token = name.slice('lock.'.length);
    expect(isLockName(name)).toBe(true);
    expect(fs.contents(join(dir, name))).toBe(`${ME} ${token} 123\nheld\n`);
    const other = setup();
    const second = await acquireLock(other, dir, { pid: ME, start: 123 });
    expect(await locks(other)).not.toEqual([name]);
    await lock.release();
    await second.release();
  });

  // Otherwise a power loss can leave the file empty, and the next open waits out the unreadable-content grace period
  test('syncs the content, so a crash leaves a readable lock', async () => {
    const fs = setup();
    const lock = await acquireLock(fs, dir, { pid: ME });
    await fs.syncDir(dir);
    const after = fs.restart();
    expect(await ownContent(after)).toMatch(new RegExp(`^${ME} `));
    await lock.release();
  });

  // A contending open that backs off spends no fsync, so the time two opens overlap stays short
  test('marks and syncs its lock once it has checked the others, not before, then checks it is still there', async () => {
    const fs = setup();
    const operations: string[] = [];
    fs.inject(operation => {
      operations.push(operation.name);
      return undefined;
    });
    const lock = await acquireLock(fs, dir, { pid: ME });
    // Then reads its lock back: to its end, and closes it
    expect(operations).toEqual(['open', 'write', 'readdir', 'write', 'datasync', 'close', 'openRead', 'read', 'read', 'close']);
    await lock.release();
  });

  test('fails for a directory this process already holds, and leaves the lock alone', async () => {
    const fs = setup();
    const lock = await acquireLock(fs, dir, { pid: ME });
    const before = await locks(fs);
    const content = await ownContent(fs);
    const error = await errorOf(acquireLock(fs, dir, { pid: ME, sleep: noSleep })) as LockedError;
    expect(error).toBeInstanceOf(LockedError);
    expect(error.code).toBe('ELOCKED');
    expect(error.pid).toBe(ME);
    expect(await locks(fs)).toEqual(before);
    expect(await ownContent(fs)).toBe(content);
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

  // Each sees the other's lock, and backs off for a random time: the first to come back has it
  test('lets one of two opens racing for the same directory in this process have it', async () => {
    const fs = setup();
    const results = await Promise.allSettled([acquireLock(fs, dir, { pid: ME }), acquireLock(fs, dir, { pid: ME })]);
    expect(results.map(result => result.status).sort()).toEqual(['fulfilled', 'rejected']);
    expect(await locks(fs)).toHaveLength(1);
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
      const names = readdirSync(real);
      expect(names).toHaveLength(1);
      expect(readFileSync(join(real, names[0]), 'utf8')).toMatch(new RegExp(`^${process.pid} `));
      await lock.release();
      expect(readdirSync(real)).toEqual([]);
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

  // 0.1.0 created its lock only if there was none, so a live one has the directory, as a marked one does
  test.each([[LOCK, held(OTHER)], [OTHER_LOCK, having(OTHER)]])('fails at once for a %s held by another live process, naming it, and changes nothing', async (name, content) => {
    const fs = setup();
    fs.seed(join(dir, name), content);
    const isAlive = vi.fn(() => true);
    const sleeps: number[] = [];
    const error = await errorOf(acquireLock(fs, dir, { pid: ME, isAlive, sleep: async ms => { sleeps.push(ms); } })) as LockedError;

    expect(error).toBeInstanceOf(LockedError);
    expect(error.pid).toBe(OTHER);
    expect(error.message).toContain(String(OTHER));
    expect(error.message).toContain(dir);
    expect(isAlive).toHaveBeenCalledWith(OTHER);
    expect(sleeps).toEqual([]);
    expect(await locks(fs)).toEqual([name]);
    expect(fs.contents(join(dir, name))).toBe(content);
    // It can try again later
    const lock = await acquireLock(fs, dir, { pid: ME, isAlive: () => false });
    await lock.release();
  });

  test.each([LOCK, OTHER_LOCK])('takes over a %s left by a dead process, removing it', async name => {
    const fs = setup();
    fs.seed(join(dir, name), held(OTHER));
    const lock = await acquireLock(fs, dir, { pid: ME, isAlive: () => false });
    expect(await locks(fs)).toHaveLength(1);
    expect(await ownContent(fs)).toMatch(new RegExp(`^${ME} `));
    await lock.release();
  });

  test('removes every stale lock once it has the directory, and leaves other files', async () => {
    const fs = setup();
    fs.seed(join(dir, LOCK), held(OTHER));
    fs.seed(join(dir, lockName('cd'.repeat(16))), `${OTHER + 1} ${'cd'.repeat(16)} 7\n`);
    fs.seed(join(dir, lockName('ef'.repeat(16))), `${ME} ${'ef'.repeat(16)} 7\n`);
    fs.seed(join(dir, 'lock.tmp'), 'not a lock');
    const lock = await acquireLock(fs, dir, { pid: ME, start: 5000, isAlive: () => false });
    expect(await locks(fs)).toHaveLength(1);
    expect(await ownContent(fs)).toMatch(new RegExp(`^${ME} [0-9a-f]{32} 5000\\nheld\\n$`));
    expect(fs.contents(join(dir, 'lock.tmp'))).toBe('not a lock');
    await lock.release();
  });

  test('leaves stale locks alone when another open has the directory', async () => {
    const fs = setup();
    fs.seed(join(dir, LOCK), held(OTHER + 1));
    fs.seed(join(dir, OTHER_LOCK), having(OTHER));
    await expect(acquireLock(fs, dir, { pid: ME, isAlive: pid => pid === OTHER, sleep: noSleep })).rejects.toMatchObject({ pid: OTHER });
    expect((await locks(fs)).sort()).toEqual([LOCK, OTHER_LOCK]);
  });

  // An open that sees another's lock can't tell whether that one has the directory or is still
  // checking, as it is: it backs off, and a lock still there when it comes back has the directory
  test("backs off from another open's lock, and has the directory once that lock is gone", async () => {
    const fs = setup();
    let contender = true;
    fs.inject(operation => {
      if (operation.name === 'readdir' && contender)
        fs.seed(join(dir, OTHER_LOCK), held(OTHER));
      return undefined;
    });
    const sleeps: number[] = [];
    const sleep = async (ms: number) => {
      sleeps.push(ms);
      // The other open saw this one's lock too, and backed off
      contender = false;
      await fs.unlink(join(dir, OTHER_LOCK));
    };
    const lock = await acquireLock(fs, dir, { pid: ME, isAlive: () => true, sleep });
    expect(sleeps).toHaveLength(1);
    expect(sleeps[0]).toBeGreaterThanOrEqual(0);
    expect(sleeps[0]).toBeLessThan(10);
    expect(await locks(fs)).toHaveLength(1);
    expect(await ownContent(fs)).toMatch(new RegExp(`^${ME} `));
    await lock.release();
  });

  // An open still checking may take a while, reading stale locks: it is waited for, unlike one
  // that has the directory
  // Of opens still checking, the one with the smallest token keeps its lock and checks again, and
  // the others remove theirs, so a crowd of opens at once doesn't all back off from each other
  test.each([['00', 'backs off, removing its lock, and'], ['ff', 'keeps its lock, as its token is smaller, and']])(
    'with another open still checking (token %s...), %s tries again, having the directory once that open backs off', async digits => {
      const fs = setup();
      const contender = lockName(digits.repeat(16));
      fs.seed(join(dir, contender), `${OTHER} ${digits.repeat(16)} 7\n`);
      let opens = 0;
      fs.inject(operation => {
        if (operation.name === 'open')
          opens++;
        return undefined;
      });
      const kept: string[][] = [];
      const sleep = async () => {
        kept.push((await locks(fs)).filter(name => name !== contender));
        if (kept.length === 3)
          await fs.unlink(join(dir, contender));
      };
      const lock = await acquireLock(fs, dir, { pid: ME, isAlive: () => true, sleep });
      expect(kept).toHaveLength(3);
      const [own] = await locks(fs);
      expect(await locks(fs)).toEqual([own]);
      expect(kept).toEqual(digits === '00' ? [[], [], []] : [[own], [own], [own]]);
      // Once it has backed off, it looks before it writes a lock again: none while the other is there
      expect(opens).toBe(digits === '00' ? 2 : 1);
      expect(await ownContent(fs)).toMatch(new RegExp(`^${ME} `));
      await lock.release();
    });

  test('fails without writing a lock again, once an open it backed off from has the directory', async () => {
    const fs = setup();
    const contender = join(dir, lockName('00'.repeat(16)));
    fs.seed(contender, `${OTHER} ${'00'.repeat(16)} 7\n`);
    let opens = 0;
    fs.inject(operation => {
      if (operation.name === 'open')
        opens++;
      return undefined;
    });
    const sleeps: number[] = [];
    const sleep = async (ms: number) => {
      sleeps.push(ms);
      fs.seed(contender, `${OTHER} ${'00'.repeat(16)} 7\nheld\n`);
    };
    await expect(acquireLock(fs, dir, { pid: ME, isAlive: () => true, sleep })).rejects.toMatchObject({ code: 'ELOCKED', pid: OTHER });
    expect(sleeps).toHaveLength(1);
    expect(opens).toBe(1);
    expect(await locks(fs)).toEqual([lockName('00'.repeat(16))]);
  });

  // Each time, a new open's lock is there
  test('gives up with LockedError after six tries, backing off for longer each time, while other opens keep contending', async () => {
    const fs = setup();
    let contenders = 0;
    let previous: string | undefined;
    const remove = fs.inject(operation => {
      if (operation.name === 'readdir') {
        if (previous)
          void fs.unlink(previous);
        const token = (++contenders).toString(16).padStart(32, '0');
        previous = join(dir, lockName(token));
        fs.seed(previous, `${OTHER} ${token}\n`);
      }
      return undefined;
    });
    const sleeps: number[] = [];
    const heldTokens = new Set<string>();
    const error = await errorOf(acquireLock(fs, dir, { pid: ME, isAlive: () => true, held: heldTokens, sleep: async ms => {
      sleeps.push(ms);
      // Each lock it backed off from is no longer held
      expect(heldTokens.size).toBe(0);
    } })) as LockedError;
    expect(heldTokens.size).toBe(0);
    expect(error).toBeInstanceOf(LockedError);
    expect(error.pid).toBe(OTHER);
    // No open has the directory, so it isn't "already open"
    expect(error.message).toBe(`${dir} is being opened in process ${OTHER} too`);
    expect(contenders).toBe(6);
    expect(sleeps).toHaveLength(5);
    sleeps.forEach((ms, index) => {
      expect(ms).toBeGreaterThanOrEqual(0);
      expect(ms).toBeLessThan(10 * 2 ** index);
    });
    // Only the last contender's lock is left
    remove();
    expect(await locks(fs)).toEqual([lockName((6).toString(16).padStart(32, '0'))]);
  });

  // Every thread of a process has the same pid and start, but its own set of held tokens
  test('fails for a lock holding its own pid and start, as another thread of this process holds it', async () => {
    const fs = setup();
    fs.seed(join(dir, OTHER_LOCK), having(ME, 5000000));
    const error = await errorOf(acquireLock(fs, dir, { pid: ME, start: 5000400, sleep: noSleep })) as LockedError;
    expect(error).toBeInstanceOf(LockedError);
    expect(error.pid).toBe(ME);
    expect(await locks(fs)).toEqual([OTHER_LOCK]);
    expect(fs.contents(join(dir, OTHER_LOCK))).toBe(having(ME, 5000000));
  });

  test('takes a start up to a millisecond away for its own, as threads measure it a little apart', async () => {
    const fs = setup();
    fs.seed(join(dir, OTHER_LOCK), having(ME, 5000000));
    await expect(acquireLock(fs, dir, { pid: ME, start: 5001000, sleep: noSleep })).rejects.toMatchObject({ code: 'ELOCKED', pid: ME });
    await expect(acquireLock(fs, dir, { pid: ME, start: 4999000, sleep: noSleep })).rejects.toMatchObject({ code: 'ELOCKED', pid: ME });
  });

  // A restarted container often gets the same pid as the process that crashed; its start tells them apart
  test('takes over a lock holding its own pid with another process start', async () => {
    const fs = setup();
    fs.seed(join(dir, OTHER_LOCK), `${ME} ${'ab'.repeat(16)} 5000000\n`);
    const isAlive = vi.fn(() => true);
    const lock = await acquireLock(fs, dir, { pid: ME, start: 5001001, isAlive });
    expect(isAlive).not.toHaveBeenCalled();
    expect(await locks(fs)).toHaveLength(1);
    expect(await ownContent(fs)).toMatch(new RegExp(`^${ME} [0-9a-f]{32} 5001001\\nheld\\n$`));
    await lock.release();
  });

  // A time namespace can offset the monotonic clock; a start below zero must still read back
  test('reads back a start below zero', async () => {
    const fs = setup();
    fs.seed(join(dir, OTHER_LOCK), having(ME, -5000000));
    await expect(acquireLock(fs, dir, { pid: ME, start: -5000400, sleep: noSleep })).rejects.toMatchObject({ code: 'ELOCKED', pid: ME });
  });

  // As 0.1.0 wrote it, with no start: the token alone tells a restarted process from this one
  test('takes over a lock holding its own pid with a token this process does not hold', async () => {
    const fs = setup();
    fs.seed(join(dir, LOCK), held(ME));
    const isAlive = vi.fn(() => true);
    const lock = await acquireLock(fs, dir, { pid: ME, isAlive });
    expect(isAlive).not.toHaveBeenCalled();
    expect(fs.contents(join(dir, LOCK))).toBeUndefined();
    await lock.release();
  });

  // process.kill refuses a pid that isn't a 32-bit integer with a TypeError, which counted as alive:
  // the directory stayed locked for good
  test('takes over a lock holding a pid no process can have, at once', async () => {
    const fs = setup();
    fs.seed(join(dir, LOCK), held(2 ** 32 - 1));
    const sleeps: number[] = [];
    const lock = await acquireLock(fs, dir, { pid: ME, sleep: async ms => { sleeps.push(ms); } });
    expect(sleeps).toEqual([]);
    expect(await ownContent(fs)).toMatch(new RegExp(`^${ME} `));
    await lock.release();
  });

  // Its owner may be between creating the file and writing to it, or the write never reached the
  // disk before a power loss. It is read again for about five seconds before it counts as stale.
  test.each(['', 'abc', '0 ' + 'ab'.repeat(16) + '\n', '-5\n', '1.5\n', '99999999999999999999\n', held(2 ** 32), `${OTHER}\n`, `${OTHER} xyz\n`,
    `${OTHER} ${'ab'.repeat(16)} \n`, `${OTHER} ${'ab'.repeat(16)} 01\n`, `${OTHER} ${'ab'.repeat(16)} 1.5\n`, `${OTHER} ${'ab'.repeat(16)} 99999999999999999999\n`,
    `${OTHER} ${'ab'.repeat(16)} 1\nheld`, `${OTHER} ${'ab'.repeat(16)} 1\nhold\n`, `${OTHER} ${'ab'.repeat(16)} 1\nheld\nheld\n`])(
    'reads unreadable content %j again for about five seconds, then takes the lock over', async content => {
      for (const name of [LOCK, OTHER_LOCK]) {
        const fs = setup();
        fs.seed(join(dir, name), content);
        const sleeps: number[] = [];
        const isAlive = vi.fn(() => true);
        const lock = await acquireLock(fs, dir, { pid: ME, isAlive, sleep: async ms => { sleeps.push(ms); } });
        const total = sleeps.reduce((a, b) => a + b, 0);
        expect(total).toBeGreaterThanOrEqual(5000);
        expect(total).toBeLessThan(5100);
        expect(isAlive).not.toHaveBeenCalled();
        expect(await locks(fs)).toHaveLength(1);
        expect(await ownContent(fs)).toMatch(new RegExp(`^${ME} `));
        await lock.release();
      }
    });

  // A read during the owner's write can see part of its pid; "12" of "12345" must not pass for pid 12
  test('waits for the newline rather than read a partial pid', async () => {
    const fs = setup();
    fs.seed(join(dir, LOCK), '12');
    const isAlive = vi.fn((pid: number) => pid === OTHER);
    const sleep = async () => { fs.seed(join(dir, LOCK), held(OTHER)); };
    await expect(acquireLock(fs, dir, { pid: ME, isAlive, sleep })).rejects.toMatchObject({ pid: OTHER });
    expect(isAlive).not.toHaveBeenCalledWith(12);
  });

  test('has the directory if the other lock disappears before it is read', async () => {
    const fs = setup();
    fs.seed(join(dir, LOCK), held(OTHER));
    let first = true;
    fs.inject(operation => {
      if (operation.name === 'openRead' && first) {
        first = false;
        // Its owner releases it just as it is about to be read
        void fs.unlink(join(dir, LOCK));
      }
      return undefined;
    });
    const lock = await acquireLock(fs, dir, { pid: ME, isAlive: () => true });
    expect(await locks(fs)).toHaveLength(1);
    expect(await ownContent(fs)).toMatch(new RegExp(`^${ME} `));
    await lock.release();
  });

  // On Windows, a file being deleted while another process has it open stays listed, and can't be
  // opened (EPERM), until that process closes it; one a program such as a virus scanner has open
  // without sharing it can't be opened either, for now (EBUSY)
  test.each(['EPERM', 'EBUSY'])('reads a lock again while opening it fails with %s, and counts it gone once it is', async code => {
    const fs = setup('win32');
    fs.seed(join(dir, OTHER_LOCK), held(OTHER));
    let opens = 0;
    fs.inject(operation => {
      if (operation.name !== 'openRead' || ++opens > 2)
        return undefined;
      if (opens === 2)
        void fs.unlink(join(dir, OTHER_LOCK));
      return Object.assign(new Error(code), { code });
    });
    const sleeps: number[] = [];
    const lock = await acquireLock(fs, dir, { pid: ME, isAlive: () => true, sleep: async ms => { sleeps.push(ms); } });
    expect(sleeps).toEqual([50, 50]);
    expect(await locks(fs)).toHaveLength(1);
    await lock.release();
  });

  test.each(['EPERM', 'EBUSY'])('rethrows %s that lasts for about five seconds, leaving no lock of its own', async code => {
    const fs = setup('win32');
    fs.seed(join(dir, OTHER_LOCK), held(OTHER));
    const eperm = Object.assign(new Error(code), { code });
    fs.inject(operation => (operation.name === 'openRead' ? eperm : undefined));
    const sleeps: number[] = [];
    await expect(acquireLock(fs, dir, { pid: ME, isAlive: () => true, sleep: async ms => { sleeps.push(ms); } })).rejects.toBe(eperm);
    expect(sleeps.reduce((a, b) => a + b, 0)).toBeGreaterThanOrEqual(5000);
    expect(await locks(fs)).toEqual([OTHER_LOCK]);
  });

  test.each(['write', 'datasync', 'close'])('removes its half-made lock, and can try again, when %s fails', async name => {
    const fs = setup();
    const error = new Error('ENOSPC');
    const remove = fs.inject(operation => (operation.name === name ? error : undefined));
    const heldTokens = new Set<string>();
    await expect(acquireLock(fs, dir, { pid: ME, held: heldTokens })).rejects.toBe(error);
    expect(heldTokens.size).toBe(0);
    expect(await locks(fs)).toEqual([]);
    remove();
    const lock = await acquireLock(fs, dir, { pid: ME });
    await lock.release();
  });

  // A random 128-bit name that already exists was put there by something else: it is left
  test('rethrows a failure to create its lock, EEXIST included', async () => {
    const fs = setup();
    const eexist = Object.assign(new Error('EEXIST'), { code: 'EEXIST' });
    fs.inject(operation => (operation.name === 'open' ? eexist : undefined));
    const heldTokens = new Set<string>();
    await expect(acquireLock(fs, dir, { pid: ME, held: heldTokens })).rejects.toBe(eexist);
    expect(heldTokens.size).toBe(0);
  });

  test.each(['readdir', 'openRead'])('rethrows a %s error, leaving no lock of its own', async name => {
    const fs = setup();
    fs.seed(join(dir, LOCK), held(OTHER));
    const error = new Error('EIO');
    const remove = fs.inject(operation => (operation.name === name ? error : undefined));
    const heldTokens = new Set<string>();
    await expect(acquireLock(fs, dir, { pid: ME, held: heldTokens })).rejects.toBe(error);
    expect(heldTokens.size).toBe(0);
    remove();
    expect(await locks(fs)).toEqual([LOCK]);
    const lock = await acquireLock(fs, dir, { pid: ME, isAlive: () => false });
    await lock.release();
  });

  // A power loss can leave the locks of opens that were checking empty: they were never synced. A
  // stale lock stays stale (its name is never used again), so it is read only once per open.
  test('waits about five seconds for an unreadable lock only once, however often it checks', async () => {
    const fs = setup();
    const contender = join(dir, lockName('00'.repeat(16)));
    fs.seed(contender, `${OTHER} ${'00'.repeat(16)} 7\n`);
    fs.seed(join(dir, lockName('ee'.repeat(16))), '');
    let waits = 0;
    let backoffs = 0;
    const sleep = async (ms: number) => {
      if (ms === 50)
        waits++;
      else if (++backoffs === 2)
        await fs.unlink(contender);
    };
    const lock = await acquireLock(fs, dir, { pid: ME, isAlive: () => true, sleep });
    expect(backoffs).toBe(2);
    expect(waits).toBe(100);
    expect(await locks(fs)).toHaveLength(1);
    await lock.release();
  });

  // 0.1.0 reused its lock's name, so `lock` is read at every check; once found stale, though, it
  // isn't waited on again
  test("waits about five seconds for an unreadable 0.1.0 lock only once, however often it checks", async () => {
    const fs = setup();
    fs.seed(join(dir, lockName('00'.repeat(16))), `${OTHER} ${'00'.repeat(16)} 7
`);
    fs.seed(join(dir, LOCK), '');
    let reads = 0;
    fs.inject(operation => {
      if (operation.name === 'openRead' && operation.path === join(dir, LOCK))
        reads++;
      return undefined;
    });
    const error = await errorOf(acquireLock(fs, dir, { pid: ME, isAlive: () => true, sleep: noSleep }));
    expect(error).toBeInstanceOf(LockedError);
    // Six checks: the first reads it 101 times, about five seconds, and the others once each
    expect(reads).toBe(101 + 5);
  });

  // Not waiting on its content again doesn't mean giving up on a file Windows won't open for now
  test('still reads a stale 0.1.0 lock again while Windows refuses to open it for a moment', async () => {
    const fs = setup();
    fs.seed(join(dir, lockName('00'.repeat(16))), `${OTHER} ${'00'.repeat(16)} 7
`);
    fs.seed(join(dir, LOCK), '');
    let reads = 0;
    fs.inject(operation => {
      if (operation.name === 'openRead' && operation.path === join(dir, LOCK) && ++reads === 102)
        return Object.assign(new Error('EBUSY'), { code: 'EBUSY' });
      return undefined;
    });
    const error = await errorOf(acquireLock(fs, dir, { pid: ME, isAlive: () => true, sleep: noSleep }));
    expect(error).toBeInstanceOf(LockedError);
    expect(reads).toBe(101 + 1 + 5);
  });

  test('reads the other locks at once, so unreadable ones take about five seconds in all, not each', async () => {
    const fs = setup();
    const first = join(dir, lockName('ee'.repeat(16)));
    const second = join(dir, lockName('ef'.repeat(16)));
    fs.seed(first, '');
    fs.seed(second, '');
    const reads: string[] = [];
    fs.inject(operation => {
      if (operation.name === 'openRead')
        reads.push(operation.path);
      return undefined;
    });
    const lock = await acquireLock(fs, dir, { pid: ME, sleep: noSleep });
    expect(reads.slice(0, 2).sort()).toEqual([first, second]);
    expect(reads.filter(read => read === first || read === second)).toHaveLength(2 * 101);
    expect(await locks(fs)).toHaveLength(1);
    await lock.release();
  });

  // A planted /dev/zero, or any huge file, must not fill the memory: only 1 KiB and a byte is read
  test('counts a lock over 1 KiB as unreadable content, and takes it over after about five seconds', async () => {
    const fs = setup();
    fs.seed(join(dir, LOCK), held(OTHER) + ' '.repeat(1024));
    const sleeps: number[] = [];
    const isAlive = vi.fn(() => true);
    const lock = await acquireLock(fs, dir, { pid: ME, isAlive, sleep: async ms => { sleeps.push(ms); } });
    expect(sleeps.reduce((a, b) => a + b, 0)).toBeGreaterThanOrEqual(5000);
    expect(isAlive).not.toHaveBeenCalled();
    expect(await ownContent(fs)).toMatch(new RegExp(`^${ME} `));
    await lock.release();
  });

  // A FIFO would hang the read; a directory can't be removed as a lock
  test.each([[LOCK, 'a FIFO'], [LOCK, 'a directory'], [OTHER_LOCK, 'a FIFO'], [OTHER_LOCK, 'a directory']])('refuses a %s that is %s, as damage, and leaves it alone', async (name, kind) => {
    const fs = setup();
    const file = join(dir, name);
    if (kind === 'a FIFO')
      fs.seedFifo(file);
    else
      fs.seed(file);
    await expect(acquireLock(fs, dir, { pid: ME, sleep: noSleep })).rejects.toMatchObject({ code: 'ECORRUPT', path: file });
    expect(await fs.readdir(dir)).toEqual([name]);
  });

  // Removing stale locks only tidies up: each open finds a stale lock stale again
  test("has the directory even if it can't remove a stale lock, leaving it for the next open", async () => {
    const fs = setup();
    fs.seed(join(dir, LOCK), held(OTHER));
    const error = Object.assign(new Error('EBUSY'), { code: 'EBUSY' });
    const removeFault = fs.inject(operation => (operation.name === 'unlink' && operation.path === join(dir, LOCK) ? error : undefined));
    const lock = await acquireLock(fs, dir, { pid: ME, isAlive: () => false });
    expect((await locks(fs)).sort()).toEqual([LOCK, (await locks(fs)).find(isLockName)].sort());
    await lock.release();
    removeFault();
    const again = await acquireLock(fs, dir, { pid: ME, isAlive: () => false });
    expect(await locks(fs)).toHaveLength(1);
    expect(await locks(fs)).not.toContain(LOCK);
    await again.release();
  });

  // Its content is incomplete, so without this the next open would wait five seconds before
  // finding it stale
  test("counts a half-made lock it can't remove as stale, so the directory can be locked again at once", async () => {
    const fs = setup();
    const enospc = new Error('ENOSPC');
    const eperm = Object.assign(new Error('EPERM'), { code: 'EPERM' });
    const removeFaults = fs.inject(operation => (operation.name === 'write' ? enospc : operation.name === 'unlink' ? eperm : undefined));
    const options = { pid: ME, start: 5000, held: new Set<string>(), sleep: async (ms: number) => { sleeps.push(ms); } };
    const sleeps: number[] = [];
    await expect(acquireLock(fs, dir, options)).rejects.toBe(enospc);
    expect(options.held.size).toBe(0);
    removeFaults();
    const [leftover] = await locks(fs);
    expect(leftover).toBeDefined();
    // Its removal was tried again for about five seconds; the next open doesn't wait at all
    expect(sleeps).toEqual(Array(100).fill(50));
    sleeps.length = 0;
    const lock = await acquireLock(fs, dir, options);
    expect(sleeps).toEqual([]);
    expect(await locks(fs)).not.toContain(leftover);
    await lock.release();
  });

  test('is fine with a stale lock removed by another open first', async () => {
    const fs = setup();
    fs.seed(join(dir, LOCK), held(OTHER));
    fs.inject(operation => {
      if (operation.name === 'datasync')
        void fs.unlink(join(dir, LOCK));
      return undefined;
    });
    const lock = await acquireLock(fs, dir, { pid: ME, isAlive: () => false });
    expect(await locks(fs)).toHaveLength(1);
    await lock.release();
  });

  // Its lock holds this process's pid and start, so without this every open would take it for one
  // still checking, until the process exits
  test.each(['after a failure', 'when backing off'])("counts its lock as stale if it can't remove it %s, so the directory can be locked again", async when => {
    const fs = setup();
    const contender = join(dir, lockName('00'.repeat(16)));
    if (when === 'when backing off')
      fs.seed(contender, `${OTHER} ${'00'.repeat(16)} 7\n`);
    const eio = new Error('EIO');
    const eperm = Object.assign(new Error('EPERM'), { code: 'EPERM' });
    const removeFaults = fs.inject(operation => {
      if (operation.name === 'unlink' && operation.path !== contender)
        return eperm;
      return operation.name === 'readdir' && when === 'after a failure' ? eio : undefined;
    });
    const heldTokens = new Set<string>();
    const options = { pid: ME, start: 5000, isAlive: () => true, held: heldTokens, abandoned: new Set<string>(), sleep: noSleep };
    // Backing off, it goes on without its old lock, and fails only as the contender stays
    const error = await errorOf(acquireLock(fs, dir, options));
    if (when === 'after a failure')
      expect(error).toBe(eio);
    else
      expect(error).toBeInstanceOf(LockedError);
    expect(heldTokens.size).toBe(0);
    removeFaults();
    await fs.unlink(contender).catch(() => undefined);
    const [leftover] = await locks(fs);
    expect(fs.contents(join(dir, leftover))).toMatch(new RegExp(`^${ME} [0-9a-f]{32} 5000\\n$`));
    const lock = await acquireLock(fs, dir, options);
    expect(await locks(fs)).toHaveLength(1);
    expect(await locks(fs)).not.toContain(leftover);
    await lock.release();
  });

  // Windows refuses to delete a file another program has open without sharing it, as a virus
  // scanner may for a moment
  test.each(['EPERM', 'EBUSY'])('removes its lock when backing off, once a passing %s is over', async code => {
    const fs = setup();
    const contender = join(dir, lockName('00'.repeat(16)));
    fs.seed(contender, `${OTHER} ${'00'.repeat(16)} 7
`);
    let refusals = 3;
    fs.inject(operation => (operation.name === 'unlink' && operation.path !== contender && refusals-- > 0 ? Object.assign(new Error(code), { code }) : undefined));
    const sleeps: number[] = [];
    const sleep = async (ms: number) => {
      sleeps.push(ms);
      if (refusals < 0)
        await fs.unlink(contender).catch(() => undefined);
    };
    const options = { pid: ME, isAlive: () => true, held: new Set<string>(), abandoned: new Set<string>(), sleep };
    const lock = await acquireLock(fs, dir, options);
    expect(sleeps.slice(0, 3)).toEqual([50, 50, 50]);
    expect(options.abandoned.size).toBe(0);
    expect(await locks(fs)).toHaveLength(1);
    await lock.release();
  });

  // A lock that looked unreadable for five seconds (its open stalled between creating and writing
  // it), or whose pid was taken for dead, may be removed by another open
  test('goes on if its lock was removed while it was checking', async () => {
    const fs = setup();
    const contender = join(dir, lockName('00'.repeat(16)));
    fs.seed(contender, `${OTHER} ${'00'.repeat(16)} 7\n`);
    let removed = false;
    fs.inject(operation => {
      if (operation.name === 'close' && operation.path !== contender && isLockName(basename(operation.path)) && !removed) {
        removed = true;
        void fs.unlink(operation.path);
      }
      return undefined;
    });
    const lock = await acquireLock(fs, dir, { pid: ME, isAlive: () => true, sleep: () => fs.unlink(contender).catch(() => undefined) });
    expect(removed).toBe(true);
    expect(await locks(fs)).toHaveLength(1);
    await lock.release();
  });

  // Its lock removed as stale on its last try, it didn't look again, and blamed the last open it had
  // backed off from (or itself), not the open that removed it and has the directory
  test('names the open that has the directory when its lock was removed as stale on its last try', async () => {
    const fs = setup();
    let lists = 0;
    let previous: string | undefined;
    fs.inject(operation => {
      if (operation.name === 'readdir') {
        if (previous)
          void fs.unlink(previous);
        previous = undefined;
        // Five tries contend with an open still checking; the sixth finds none
        if (++lists <= 5) {
          const token = lists.toString(16).padStart(32, '0');
          previous = join(dir, lockName(token));
          fs.seed(previous, `${OTHER} ${token} 7\n`);
        }
      }
      // Once marked, its lock is removed, and the open that removed it has the directory
      if (operation.name === 'close' && lists === 7 && isLockName(basename(operation.path)) && basename(operation.path) !== OTHER_LOCK) {
        void fs.unlink(operation.path);
        fs.seed(join(dir, OTHER_LOCK), having(3000));
      }
      return undefined;
    });
    const error = await errorOf(acquireLock(fs, dir, { pid: ME, isAlive: () => true, sleep: noSleep, held: new Set(), abandoned: new Set() })) as LockedError;
    expect(error).toBeInstanceOf(LockedError);
    expect(error.message).toBe(`${dir} is already open in process 3000`);
    expect(error.pid).toBe(3000);
  });

  // No open removes a lock while its open is checking, so only something that deletes lock files
  // could: it gives up, saying so, rather than name an open, or loop for good
  test('gives up after twelve tries if its lock keeps being removed, naming no other open', async () => {
    const fs = setup();
    let created = 0;
    fs.inject(operation => {
      if (operation.name === 'open' && operation.flags === 'wx')
        created++;
      if (operation.name === 'close' && isLockName(basename(operation.path)))
        void fs.unlink(operation.path);
      return undefined;
    });
    const error = await errorOf(acquireLock(fs, dir, { pid: ME, isAlive: () => true, sleep: noSleep, held: new Set(), abandoned: new Set() })) as LockedError;
    expect(error).toBeInstanceOf(LockedError);
    expect(error.message).toBe(`${dir} couldn't be locked, as its lock file kept being removed`);
    // No open has it: a pid, its own, would only mislead, as to a script that kills it
    expect(error).not.toHaveProperty('pid');
    expect(created).toBe(12);
    expect(await locks(fs)).toEqual([]);
  });

  // B stalls between creating its lock and writing it, so A takes the empty lock for stale, removes
  // it, has the directory, and lets it go. B then has the directory, and must have a lock for it.
  test('writes its lock again if it was removed as stale before it had the directory', async () => {
    const fs = setup();
    const b = stalledOpen(fs);
    const bLocked = acquireLock(b.fs, dir, separate(2));
    await b.created;
    const a = await acquireLock(fs, dir, separate(1));
    expect(await locks(fs)).toHaveLength(1);
    await a.release();
    b.resume();
    const bLock = await bLocked;
    expect(await locks(fs)).toHaveLength(1);
    expect(await errorOf(acquireLock(fs, dir, separate(3)))).toBeInstanceOf(LockedError);
    await bLock.release();
    expect(await locks(fs)).toEqual([]);
  });

  // Node 20 on Windows lists a deleted file until every handle to it is closed (another open's read,
  // a virus scanner's), and refuses to open it with EPERM meanwhile: its lock looked still there
  test("looks for its lock by reading it, so one being deleted on Windows isn't taken for there", async () => {
    const fs = setup('win32');
    let reads = 0;
    let wx = 0;
    fs.inject(operation => {
      if (operation.name === 'open' && operation.flags === 'wx')
        wx++;
      // Its first lock, once marked: being deleted, then gone once the other handle is closed
      if (operation.name === 'openRead' && wx === 1 && isLockName(basename(operation.path)) && ++reads <= 3) {
        if (reads < 3)
          return Object.assign(new Error('EPERM'), { code: 'EPERM' });
        void fs.unlink(operation.path);
      }
      return undefined;
    });
    const lock = await acquireLock(fs, dir, separate(ME));
    expect([reads, wx]).toEqual([3, 2]);
    await lock.release();
  });

  // A took B's empty lock for stale, then backed off from C. A stale verdict made from unreadable
  // content was kept, so when A came back it neither read B's lock again, now written and marked,
  // nor left it alone: it had the directory too, and removed B's lock.
  test("reads an unreadable lock again after backing off, rather than remove it once it is another open's", async () => {
    const fs = setup();
    const contender = join(dir, lockName('00'.repeat(16)));
    fs.seed(contender, `300 ${'00'.repeat(16)} 3\n`);
    const b = stalledOpen(fs);
    const bLocked = acquireLock(b.fs, dir, separate(200));
    await b.created;
    let backOff: () => void = () => undefined;
    let backingOff: () => void = () => undefined;
    const backedOff = new Promise<void>(resolve => { backingOff = resolve; });
    const sleep = (ms: number) => {
      // Unreadable content is read again at once; backing off waits for the test
      if (ms === 50)
        return Promise.resolve();
      backingOff();
      return new Promise<void>(resolve => { backOff = resolve; });
    };
    const aLocked = errorOf(acquireLock(fs, dir, { ...separate(100), sleep }));
    await backedOff;
    // C gives up meanwhile, and B, no longer stalled, has the directory
    await fs.unlink(contender);
    b.resume();
    const bLock = await bLocked;
    const [bName] = await locks(fs);
    backOff();
    expect(await aLocked).toBeInstanceOf(LockedError);
    expect(await locks(fs)).toEqual([bName]);
    await bLock.release();
  });

  test('waits for real between reads by default', async () => {
    const fs = setup();
    fs.seed(join(dir, LOCK), '');
    let reads = 0;
    fs.inject(operation => {
      if (operation.name === 'openRead' && ++reads === 2)
        fs.seed(join(dir, LOCK), held(OTHER));
      return undefined;
    });
    const started = Date.now();
    await expect(acquireLock(fs, dir, { pid: ME, isAlive: () => true })).rejects.toMatchObject({ pid: OTHER });
    expect(Date.now() - started).toBeGreaterThanOrEqual(40);
  });

  test('uses process.pid by default', async () => {
    const fs = setup();
    const lock = await acquireLock(fs, dir);
    expect(await ownContent(fs)).toMatch(new RegExp(`^${process.pid} `));
    await lock.release();
  });
});

describe('Lock.release', () => {
  test('removes its lock file and lets the directory be locked again', async () => {
    const fs = setup();
    const lock = await acquireLock(fs, dir, { pid: ME });
    await lock.release();
    expect(await locks(fs)).toEqual([]);
    const again = await acquireLock(fs, dir, { pid: ME });
    await again.release();
  });

  test('removes only its own lock file', async () => {
    const fs = setup();
    const lock = await acquireLock(fs, dir, { pid: ME });
    fs.seed(join(dir, OTHER_LOCK), held(ME));
    fs.seed(join(dir, LOCK), held(ME));
    await lock.release();
    expect((await locks(fs)).sort()).toEqual([LOCK, OTHER_LOCK]);
  });

  test('is fine with the lock file already gone, and with being called twice', async () => {
    const fs = setup();
    const lock = await acquireLock(fs, dir, { pid: ME });
    await fs.unlink(join(dir, (await locks(fs))[0]));
    const first = lock.release();
    expect(lock.release()).toBe(first);
    await first;
  });

  test.each(['EPERM', 'EBUSY'])('removes its lock once a passing %s is over', async code => {
    const fs = setup();
    const sleeps: number[] = [];
    const lock = await acquireLock(fs, dir, { pid: ME, sleep: async ms => { sleeps.push(ms); } });
    let refusals = 2;
    fs.inject(operation => (operation.name === 'unlink' && refusals-- > 0 ? Object.assign(new Error(code), { code }) : undefined));
    await lock.release();
    expect(sleeps).toEqual([50, 50]);
    expect(await locks(fs)).toEqual([]);
  });

  test('rethrows an unexpected error, still letting the directory be locked again', async () => {
    const fs = setup();
    const lock = await acquireLock(fs, dir, { pid: ME });
    const [leftover] = await locks(fs);
    const error = new Error('EIO');
    const remove = fs.inject(operation => (operation.name === 'unlink' ? error : undefined));
    await expect(lock.release()).rejects.toBe(error);
    remove();
    // The token is no longer held, so the leftover file counts as stale, and is removed
    const again = await acquireLock(fs, dir, { pid: ME });
    expect(await locks(fs)).toHaveLength(1);
    expect(await locks(fs)).not.toContain(leftover);
    await again.release();
  });
});

describe('processStart', () => {
  // Measured from the monotonic clock and the uptime, it stays the same as time passes
  test('is the same each time it is measured', async () => {
    const first = processStart();
    await new Promise(resolve => setTimeout(resolve, 50));
    expect(Number.isSafeInteger(first)).toBe(true);
    expect(Math.abs(processStart() - first)).toBeLessThanOrEqual(50);
  });

  // A thread paused between reading the clock and the uptime would see a start off by the pause
  test('is not skewed by a pause between its reads of the clock', () => {
    const start = 1_000_000_000;
    // Microseconds since the process started: each read takes one, and the thread pauses for 50 ms
    // right after its first read of the clock
    let elapsed = 10_000_000;
    let clockReads = 0;
    const uptime = vi.spyOn(process, 'uptime').mockImplementation(() => ++elapsed / 1e6);
    const hrtime = vi.spyOn(process.hrtime, 'bigint').mockImplementation(() => {
      const now = BigInt(start + ++elapsed) * 1000n;
      if (++clockReads === 1)
        elapsed += 50_000;
      return now;
    });
    try {
      expect(processStart()).toBe(start);
    } finally {
      uptime.mockRestore();
      hrtime.mockRestore();
    }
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
  // Node refuses a pid that isn't a 32-bit integer itself, before asking the system: no process has it
  test.each([2 ** 31, 2 ** 32 - 1, 2 ** 32])('is false for %d, a pid process.kill refuses', pid => {
    expect(isProcessAlive(pid)).toBe(false);
  });

  test.each([['EPERM', true], ['ESRCH', false], ['EINVAL', true], ['ERR_INVALID_ARG_TYPE', false], ['ERR_OUT_OF_RANGE', false]])('treats %s from process.kill as alive: %s', (code, alive) => {
    const kill = vi.spyOn(process, 'kill').mockImplementation(() => { throw Object.assign(new Error(code), { code }); });
    try {
      expect(isProcessAlive(1234)).toBe(alive);
      expect(kill).toHaveBeenCalledWith(1234, 0);
    } finally {
      kill.mockRestore();
    }
  });
});
