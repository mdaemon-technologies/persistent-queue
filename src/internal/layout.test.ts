import { join, resolve } from 'node:path';
import { MemoryFileSystem, fsError } from '../testing/memoryFileSystem';
import { CHECKPOINT, CHECKPOINT_TEMP, LOCK, checkLinks, checkNotForeign, ensureDirectory, isLockName, journalName, journalPath, listJournals, lockName, newestGeneration } from './layout';

const root = resolve('/data');

describe('file names', () => {
  test('are fixed, apart from the journal generation', () => {
    expect([CHECKPOINT, CHECKPOINT_TEMP, LOCK]).toEqual(['checkpoint', 'checkpoint.tmp', 'lock']);
    expect(journalName(0)).toBe('journal.0.log');
    expect(journalName(12)).toBe('journal.12.log');
  });

  test("a journal's path is its name in the queue's directory", () => {
    expect(journalPath(root, 3)).toBe(join(root, 'journal.3.log'));
  });

  // Each open has a lock file of its own, named by its token; 0.1.0's is LOCK
  test('name a lock by its token', () => {
    expect(lockName('ab'.repeat(16))).toBe(`lock.${'ab'.repeat(16)}`);
    expect(isLockName(lockName('0123456789abcdef'.repeat(2)))).toBe(true);
    for (const name of ['lock', 'lock.', `lock.${'ab'.repeat(15)}`, `lock.${'ab'.repeat(17)}`, `lock.${'AB'.repeat(16)}`, `lock.${'gh'.repeat(16)}`, `lock.${'ab'.repeat(16)}.tmp`, `xlock.${'ab'.repeat(16)}`])
      expect(isLockName(name)).toBe(false);
  });
});

describe('listJournals', () => {
  test('lists the journal generations in numeric order, ignoring other files', async () => {
    const fs = new MemoryFileSystem();
    for (const name of ['journal.10.log', 'journal.9.log', 'journal.0.log', 'checkpoint', 'lock', 'journal.x.log',
      'journal.01.log', 'journal.-1.log', 'journal.1.log.bak', 'journal.99999999999999999999.log']) {
      fs.seed(join(root, name), '');
    }
    expect(await listJournals(fs, root)).toEqual([0, 9, 10]);
  });
});

describe('checkNotForeign', () => {
  const refusal = (names: string[], hasCheckpoint = false) => {
    try {
      checkNotForeign(root, names, hasCheckpoint);
      return undefined;
    } catch (error) {
      return error as Error & { code: string; path: string };
    }
  };

  test('accepts a queue: a checkpoint or journals, whatever else is there', () => {
    expect(refusal(['notes.txt'], true)).toBeUndefined();
    expect(refusal(['notes.txt', 'journal.3.log'])).toBeUndefined();
  });

  // A crash in the first open leaves the first two; file browsers, mkfs and git the rest
  test('accepts a new directory holding only names a new queue may find', () => {
    expect(refusal([])).toBeUndefined();
    expect(refusal([LOCK, CHECKPOINT_TEMP, '.DS_Store', 'Thumbs.db', 'desktop.ini', 'lost+found', '.gitkeep', '.keep', '.gitignore'])).toBeUndefined();
    // Every open's lock: its own, and those that crashed or were contending with it
    expect(refusal([lockName('ab'.repeat(16)), lockName('cd'.repeat(16))])).toBeUndefined();
  });

  test('refuses anything else with ENOTQUEUE, naming the directory and up to three of the files', () => {
    const error = refusal(['a', 'b', LOCK, 'c', 'd'])!;
    expect(error).toMatchObject({ code: 'ENOTQUEUE', path: root });
    expect(error.message).toContain(root);
    expect(error.message).toContain('(a, b, c, ...)');
    expect(refusal(['checkpoint.tmp.old'])!.message).toContain('(checkpoint.tmp.old)');
    expect(refusal(['lock.tmp'])!.message).toContain('(lock.tmp)');
  });
});

describe('newestGeneration', () => {
  test("is the checkpoint's generation or the newest journal's, whichever is higher, or -1 for neither", () => {
    expect(newestGeneration(undefined, [])).toBe(-1);
    expect(newestGeneration(4, [])).toBe(4);
    expect(newestGeneration(undefined, [0, 1])).toBe(1);
    expect(newestGeneration(4, [2, 3, 4, 5])).toBe(5);
    expect(newestGeneration(9, [2, 3])).toBe(9);
  });

  // Math.max(...generations) passed one argument per journal, which overflowed the stack
  test('takes 200,000 journals', () => {
    const generations = Array.from({ length: 200_000 }, (_, n) => n);
    expect(newestGeneration(5, generations)).toBe(199_999);
  });
});

describe('ensureDirectory', () => {
  test('creates the directory and its parents durably', async () => {
    const fs = new MemoryFileSystem();
    fs.seed(root);
    const dir = join(root, 'a', 'b');
    await ensureDirectory(fs, dir);

    expect(await fs.restart().readdir(join(root, 'a'))).toEqual(['b']);
  });

  // Another process may have made it and died before syncing its parent: it exists, but not durably
  test('syncs the parent of a directory that already exists', async () => {
    const fs = new MemoryFileSystem();
    fs.seed(root);
    const dir = join(root, 'q');
    await fs.mkdir(dir);
    const syncs: string[] = [];
    fs.inject(operation => {
      if (operation.name === 'syncDir')
        syncs.push(operation.path);
      return undefined;
    });
    await ensureDirectory(fs, dir);

    expect(syncs).toEqual([root]);
    expect(await fs.restart().readdir(root)).toEqual(['q']);
  });

  test('syncs the parent of every directory it created, and no others', async () => {
    const fs = new MemoryFileSystem();
    fs.seed(root);
    const syncs: string[] = [];
    fs.inject(operation => {
      if (operation.name === 'syncDir')
        syncs.push(operation.path);
      return undefined;
    });
    await ensureDirectory(fs, join(root, 'a', 'b', 'c'));
    expect(syncs).toEqual([join(root, 'a', 'b'), join(root, 'a'), root]);
  });

  // Syncing a directory opens it, which needs read permission: a parent made mode 0711 or 0733, say
  describe.each(['EACCES', 'EPERM'])("a parent that can't be opened (%s)", code => {
    const denied = (fs: MemoryFileSystem, dir: string) =>
      fs.inject(operation => (operation.name === 'syncDir' && operation.path === dir ? fsError(code, 'open', dir) : undefined));

    test("doesn't stop a directory that already exists from being used", async () => {
      const fs = new MemoryFileSystem();
      fs.seed(join(root, 'q'));
      denied(fs, root);
      await expect(ensureDirectory(fs, join(root, 'q'))).resolves.toBeUndefined();
    });

    test("doesn't stop a new one, whose other parents are still synced", async () => {
      const fs = new MemoryFileSystem();
      fs.seed(root);
      denied(fs, root);
      const syncs: string[] = [];
      fs.inject(operation => {
        if (operation.name === 'syncDir')
          syncs.push(operation.path);
        return undefined;
      });
      await expect(ensureDirectory(fs, join(root, 'a', 'b'))).resolves.toBeUndefined();
      expect(syncs).toEqual([join(root, 'a')]);
    });
  });

  test('rejects when syncing a parent fails otherwise', async () => {
    const fs = new MemoryFileSystem();
    fs.seed(join(root, 'q'));
    const error = fsError('EIO', 'fsync', root);
    fs.inject(operation => (operation.name === 'syncDir' ? error : undefined));
    await expect(ensureDirectory(fs, join(root, 'q'))).rejects.toBe(error);
  });
});

// Linux doesn't follow a link in a sticky directory others can write (/tmp) unless its follower or
// the directory's owner owns it; macOS does. There, another user's link could point the queue at
// another of this user's directories.
describe('checkLinks', () => {
  const shared = join(root, 'tmp');
  const mine = join(root, 'mine');

  function linked(linkUid: number, sharedMode = 0o1777, platform?: string) {
    const fs = new MemoryFileSystem({ platform });
    fs.seed(mine);
    fs.seed(shared);
    fs.setAttributes(shared, { mode: sharedMode, uid: 0 });
    fs.seedLink(join(shared, 'q'), mine, linkUid);
    return fs;
  }

  test('refuses a link another user owns, in a directory other users can write', async () => {
    for (const mode of [0o1777, 0o777, 0o775])
      await expect(checkLinks(linked(2000, mode), join(shared, 'q'))).rejects.toMatchObject({ code: 'EINSECURE', path: join(shared, 'q') });
  });

  test('refuses it anywhere in the path', async () => {
    await expect(checkLinks(linked(2000), join(shared, 'q', 'sub'))).rejects.toMatchObject({ code: 'EINSECURE', path: join(shared, 'q') });
  });

  // macOS's /tmp is a link root owns, to /private/tmp
  test.each([['this user', 1000], ['root', 0]])('accepts a link %s owns', async (_, uid) => {
    await expect(checkLinks(linked(uid), join(shared, 'q'))).resolves.toBeUndefined();
  });

  test("accepts another user's link in a directory only its owner can write", async () => {
    await expect(checkLinks(linked(2000, 0o755), join(shared, 'q'))).resolves.toBeUndefined();
  });

  test('checks the part of the path that exists, before the rest is made', async () => {
    await expect(checkLinks(linked(2000), join(shared, 'q', 'a', 'b'))).rejects.toMatchObject({ code: 'EINSECURE' });
    await expect(checkLinks(linked(1000), join(shared, 'q', 'a', 'b'))).resolves.toBeUndefined();
    await expect(checkLinks(linked(2000), join(root, 'missing', 'q'))).resolves.toBeUndefined();
  });

  // Run again once the directory exists: then all of it must be there
  test('with mustExist, rejects for a part of the path that is missing', async () => {
    await expect(checkLinks(linked(1000), join(shared, 'q', 'a'), { mustExist: true })).rejects.toMatchObject({ code: 'ENOENT' });
    await expect(checkLinks(linked(1000), join(shared, 'q'), { mustExist: true })).resolves.toBeUndefined();
  });

  // In a sticky directory every user can write, only an entry's owner can replace it: another
  // user's could be swapped for a link at any moment, after the check
  test("refuses another user's directory in a directory every user can write", async () => {
    const fs = linked(1000);
    fs.seed(join(shared, 'theirs'));
    fs.setAttributes(join(shared, 'theirs'), { uid: 2000 });
    await expect(checkLinks(fs, join(shared, 'theirs', 'q'))).rejects.toMatchObject({ code: 'EINSECURE', path: join(shared, 'theirs') });
    fs.seed(join(shared, 'roots'));
    fs.setAttributes(join(shared, 'roots'), { uid: 0 });
    fs.seed(join(shared, 'mine'));
    await expect(checkLinks(fs, join(shared, 'roots'))).resolves.toBeUndefined();
    await expect(checkLinks(fs, join(shared, 'mine'))).resolves.toBeUndefined();
  });

  // Without the sticky bit, any user can rename or remove any entry in it, this user's too
  test('refuses a path through a directory every user can write that has no sticky bit', async () => {
    const fs = linked(1000, 0o777);
    fs.seed(join(shared, 'mine'));
    await expect(checkLinks(fs, join(shared, 'mine', 'q'))).rejects.toMatchObject({ code: 'EINSECURE', path: join(shared, 'mine') });
  });

  // Its owner can point it elsewhere whenever they like
  test('refuses a link another user owns in a directory that user owns', async () => {
    const fs = linked(2000, 0o755);
    fs.setAttributes(shared, { uid: 2000 });
    await expect(checkLinks(fs, join(shared, 'q'))).rejects.toMatchObject({ code: 'EINSECURE', path: join(shared, 'q') });
  });

  // A directory's owner can rename any entry in it and put a link in its place, sticky bit or not
  test.each([
    ['only its owner can write', 0o755],
    ['its group can write', 0o775],
    ['every user can write, with the sticky bit', 0o1777],
  ])("refuses a path through a directory another user owns that %s", async (_, mode) => {
    const fs = new MemoryFileSystem();
    fs.seed(join(root, 'theirs', 'q'));
    fs.setAttributes(join(root, 'theirs'), { uid: 2000, mode });
    await expect(checkLinks(fs, join(root, 'theirs', 'q'), { mustExist: true })).rejects.toMatchObject({ code: 'EINSECURE', path: join(root, 'theirs', 'q') });
  });

  // umask 002 makes home directories 0775, writable by the user's own group
  test('accepts a path through directories its group can write', async () => {
    const fs = new MemoryFileSystem();
    fs.seed(join(root, 'home', 'q'));
    fs.setAttributes(join(root, 'home'), { mode: 0o775 });
    await expect(checkLinks(fs, join(root, 'home', 'q'), { mustExist: true })).resolves.toBeUndefined();
  });

  test('rethrows a failure to look at a part of the path', async () => {
    const fs = linked(1000);
    const error = fsError('EACCES', 'lstat', shared);
    fs.inject(operation => (operation.name === 'lstat' && operation.path === shared ? error : undefined));
    await expect(checkLinks(fs, join(shared, 'q'))).rejects.toBe(error);
  });

  test('is skipped on Windows, which has ACLs instead', async () => {
    await expect(checkLinks(linked(2000, 0o1777, 'win32'), join(shared, 'q'))).resolves.toBeUndefined();
  });
});
