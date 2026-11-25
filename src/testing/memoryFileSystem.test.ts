import { join, resolve } from 'node:path';
import { errorCode } from '../internal/fileSystem';
import { CrashError, MemoryFileSystem, lostStart, tornWrite, zeroFilled, type Operation } from './memoryFileSystem';

const dir = resolve('/queue');
const file = join(dir, 'f');
const bytes = (text: string) => Buffer.from(text);
const text = (data: Uint8Array | undefined) => (data === undefined ? undefined : Buffer.from(data).toString());
const rejectionCode = (promise: Promise<unknown>) => promise.then(() => undefined, errorCode);

// A directory that already exists, durably, as when the queue directory was made long ago
async function fresh(platform?: string) {
  const fs = new MemoryFileSystem({ platform });
  fs.seed(dir);
  return fs;
}

async function writeFile(fs: MemoryFileSystem, path: string, content: string, flags: 'a' | 'w' | 'wx' = 'w', sync = true) {
  const handle = await fs.open(path, flags);
  await handle.write(bytes(content));
  if (sync)
    await handle.datasync();
  await handle.close();
}

describe('MemoryFileSystem', () => {
  describe('as a file system', () => {
    test('reports the platform it imitates, linux by default', () => {
      expect(new MemoryFileSystem().platform).toBe('linux');
      expect(new MemoryFileSystem({ platform: 'win32' }).platform).toBe('win32');
    });

    test("'a' creates and appends; size reports the length", async () => {
      const fs = await fresh();
      const handle = await fs.open(file, 'a');
      await handle.write(bytes('one'));
      await handle.write(bytes('two'));
      expect(await handle.size()).toBe(6);
      await handle.close();
      const again = await fs.open(file, 'a');
      await again.write(bytes('!'));
      await again.close();
      expect(fs.contents(file)).toBe('onetwo!');
    });

    test("'w' empties an existing file; 'wx' fails with EEXIST; 'r+' fails with ENOENT for a missing file", async () => {
      const fs = await fresh();
      await writeFile(fs, file, 'old content');
      await writeFile(fs, file, 'new');
      expect(fs.contents(file)).toBe('new');
      expect(await rejectionCode(fs.open(file, 'wx'))).toBe('EEXIST');
      expect(await rejectionCode(fs.open(join(dir, 'missing'), 'r+'))).toBe('ENOENT');
    });

    test("'r+' writes from the start, over the existing bytes", async () => {
      const fs = await fresh();
      await writeFile(fs, file, 'abcdef');
      const handle = await fs.open(file, 'r+');
      await handle.write(bytes('XY'));
      await handle.close();
      expect(fs.contents(file)).toBe('XYcdef');
    });

    test('truncate shortens, or extends with zeros', async () => {
      const fs = await fresh();
      await writeFile(fs, file, 'abcdef');
      const handle = await fs.open(file, 'r+');
      await handle.truncate(2);
      expect(fs.contents(file)).toBe('ab');
      await handle.truncate(4);
      expect([...Buffer.from(fs.contents(file)!)]).toEqual([0x61, 0x62, 0, 0]);
      await handle.close();
    });

    // As on Windows, where an append handle lacks the right to set the file's end
    test("truncate on an 'a' handle fails with EPERM in win32 mode only", async () => {
      const windows = await fresh('win32');
      const handle = await windows.open(file, 'a');
      expect(await rejectionCode(handle.truncate(0))).toBe('EPERM');

      const linux = await fresh();
      await expect((await linux.open(file, 'a')).truncate(0)).resolves.toBeUndefined();
    });

    test('a closed handle fails with EBADF', async () => {
      const fs = await fresh();
      const handle = await fs.open(file, 'a');
      await handle.close();
      expect(await rejectionCode(handle.write(bytes('x')))).toBe('EBADF');
      expect(await rejectionCode(handle.datasync())).toBe('EBADF');
      expect(await rejectionCode(handle.close())).toBe('EBADF');
    });

    test('open fails with ENOENT without the parent directory, and EISDIR on a directory', async () => {
      const fs = await fresh();
      expect(await rejectionCode(fs.open(join(dir, 'no', 'f'), 'a'))).toBe('ENOENT');
      expect(await rejectionCode(fs.open(dir, 'a'))).toBe('EISDIR');
      expect(await rejectionCode(fs.open(dir, 'wx'))).toBe('EEXIST');
    });

    test('openRead reads a file a part at a time; it fails with ENOENT for a missing file and EFTYPE for a directory', async () => {
      const fs = await fresh();
      expect(await rejectionCode(fs.openRead(file))).toBe('ENOENT');
      expect(await rejectionCode(fs.openRead(dir))).toBe('EFTYPE');
      await writeFile(fs, file, 'abcde');
      const handle = await fs.openRead(file);
      const buffer = Buffer.alloc(3);
      expect(await handle.read(buffer, 0)).toBe(3);
      expect(text(buffer)).toBe('abc');
      expect(await handle.read(buffer, 3)).toBe(2);
      expect(text(buffer.subarray(0, 2))).toBe('de');
      expect(await handle.read(buffer, 5)).toBe(0);
      await handle.close();
      expect(await rejectionCode(handle.read(buffer, 0))).toBe('EBADF');
    });

    test("stat reports a directory or file, with its mode, owner and group; uid is 1000, or undefined in win32 mode, and the group is the user's own", async () => {
      const fs = await fresh();
      expect(fs.uid).toBe(1000);
      expect(new MemoryFileSystem({ platform: 'win32' }).uid).toBeUndefined();
      expect(new MemoryFileSystem({ uid: 7 }).uid).toBe(7);
      await writeFile(fs, file, '');
      expect(await fs.stat(dir)).toEqual({ isDirectory: true, mode: 0o40700, uid: 1000, gid: 1000 });
      expect(await fs.stat(file)).toEqual({ isDirectory: false, mode: 0o100600, uid: 1000, gid: 1000 });
      expect(await rejectionCode(fs.stat(join(dir, 'missing')))).toBe('ENOENT');
    });

    // As node:fs's, whatever the umask
    test('files are created with mode 0600 and directories with 0700; tests can change both, and the owner and group', async () => {
      const fs = await fresh();
      await writeFile(fs, file, '', 'wx');
      await fs.mkdir(join(dir, 'sub'));
      expect(fs.modeOf(file)).toBe(0o600);
      expect(fs.modeOf(join(dir, 'sub'))).toBe(0o700);
      fs.setAttributes(dir, { mode: 0o2777, uid: 5, gid: 6 });
      expect(await fs.stat(dir)).toEqual({ isDirectory: true, mode: 0o42777, uid: 5, gid: 6 });
      expect(fs.modeOf(join(dir, 'missing'))).toBeUndefined();
      expect(() => fs.setAttributes(join(dir, 'missing'), { mode: 0 })).toThrow(/ENOENT/);
    });

    test('a symbolic link: writing follows it, except with wx; openRead refuses it; unlink removes the link only', async () => {
      const fs = await fresh();
      const target = join(dir, 'target');
      fs.seed(target, 'secret');
      fs.seedLink(file, target);
      expect(await fs.readdir(dir)).toEqual(expect.arrayContaining(['f', 'target']));
      expect(await rejectionCode(fs.openRead(file))).toBe('EFTYPE');
      expect(await rejectionCode(fs.open(file, 'wx'))).toBe('EEXIST');
      await writeFile(fs, file, 'overwritten');
      expect(fs.contents(target)).toBe('overwritten');
      await fs.unlink(file);
      expect(await fs.readdir(dir)).toEqual(['target']);
      expect(fs.contents(target)).toBe('overwritten');
    });

    test("stat follows links; lstat describes a link or FIFO itself, with the link's owner", async () => {
      const fs = await fresh();
      fs.seed(join(dir, 'real'));
      fs.seedLink(join(dir, 'link'), join(dir, 'real'), 2000);
      fs.seedLink(join(dir, 'mine'), join(dir, 'real'));
      fs.seedFifo(join(dir, 'fifo'));
      expect(await fs.stat(join(dir, 'link'))).toEqual({ isDirectory: true, mode: 0o40700, uid: 1000, gid: 1000 });
      expect(await fs.lstat(join(dir, 'link'))).toEqual({ isDirectory: false, isSymbolicLink: true, mode: 0o120777, uid: 2000, gid: 1000 });
      expect((await fs.lstat(join(dir, 'mine'))).uid).toBe(1000);
      expect(await fs.lstat(join(dir, 'fifo'))).toEqual({ isDirectory: false, isSymbolicLink: false, mode: 0o10600, uid: 1000, gid: 1000 });
      expect(await fs.lstat(join(dir, 'real'))).toEqual({ isDirectory: true, isSymbolicLink: false, mode: 0o40700, uid: 1000, gid: 1000 });
      expect(await rejectionCode(fs.lstat(join(dir, 'missing')))).toBe('ENOENT');
      await expect(fs.lstat(join(dir, 'missing'))).rejects.toThrow(/lstat/);
      expect(new MemoryFileSystem({ platform: 'win32' }).uid).toBeUndefined();
      const windows = new MemoryFileSystem({ platform: 'win32' });
      windows.seedLink(join(dir, 'link'), join(dir, 'real'));
      windows.seedFifo(join(dir, 'fifo'));
      expect((await windows.lstat(join(dir, 'link'))).uid).toBe(0);
      expect((await windows.lstat(join(dir, 'fifo'))).uid).toBe(0);
    });

    test('realpath follows links, also to a directory, and fails with ENOENT for a missing path', async () => {
      const fs = await fresh();
      fs.seed(join(dir, 'real', 'f'), 'x');
      fs.seedLink(join(dir, 'link'), join(dir, 'real'));
      fs.seedLink(join(dir, 'link2'), join(dir, 'link'));
      expect(await fs.realpath(join(dir, 'link2'))).toBe(join(dir, 'real'));
      expect(await fs.realpath(dir)).toBe(dir);
      expect(await rejectionCode(fs.realpath(join(dir, 'missing')))).toBe('ENOENT');
      // A link to a directory counts as one when making directories
      expect(await fs.mkdir(join(dir, 'link'))).toBeUndefined();
    });

    test('a FIFO: openRead refuses it; opening it to write waits for a reader that never comes', async () => {
      const fs = await fresh();
      fs.seedFifo(file);
      expect(await fs.readdir(dir)).toEqual(['f']);
      expect(await rejectionCode(fs.openRead(file))).toBe('EFTYPE');
      expect(await rejectionCode(fs.open(file, 'wx'))).toBe('EEXIST');
      let settled = false;
      fs.open(file, 'a').finally(() => { settled = true; });
      await new Promise(resolve => setTimeout(resolve, 10));
      expect(settled).toBe(false);
      await fs.unlink(file);
      expect(await fs.readdir(dir)).toEqual([]);
    });

    test('readdir lists the files and directories directly inside, and fails with ENOENT otherwise', async () => {
      const fs = await fresh();
      await writeFile(fs, join(dir, 'b'), '');
      await fs.mkdir(join(dir, 'a', 'deep'));
      expect((await fs.readdir(dir)).sort()).toEqual(['a', 'b']);
      expect(await rejectionCode(fs.readdir(join(dir, 'missing')))).toBe('ENOENT');
      expect(await rejectionCode(fs.readdir(join(dir, 'b')))).toBe('ENOENT');
    });

    test('mkdir creates parents and returns the first it created', async () => {
      const fs = await fresh();
      expect(await fs.mkdir(join(dir, 'a', 'b'))).toBe(join(dir, 'a'));
      expect(await fs.mkdir(join(dir, 'a', 'b'))).toBeUndefined();
      expect(await fs.readdir(join(dir, 'a'))).toEqual(['b']);
      await writeFile(fs, file, '');
      expect(await rejectionCode(fs.mkdir(join(file, 'x')))).toBe('ENOTDIR');
    });

    // As node:fs's: mkdir doesn't replace what is there, nor make a directory a dangling link names
    test('mkdir fails with EEXIST over a FIFO or a dangling link, and ENOTDIR under one', async () => {
      const fs = await fresh();
      fs.seedFifo(join(dir, 'fifo'));
      fs.seedLink(join(dir, 'dangling'), join(dir, 'nowhere'));
      expect(await rejectionCode(fs.mkdir(join(dir, 'fifo')))).toBe('EEXIST');
      expect(await rejectionCode(fs.mkdir(join(dir, 'dangling')))).toBe('EEXIST');
      expect(await rejectionCode(fs.mkdir(join(dir, 'fifo', 'x')))).toBe('ENOTDIR');
      expect((await fs.readdir(dir)).sort()).toEqual(['dangling', 'fifo']);
      expect(await rejectionCode(fs.stat(join(dir, 'nowhere')))).toBe('ENOENT');
    });

    test('rename replaces the target; a missing source fails with ENOENT', async () => {
      const fs = await fresh();
      await writeFile(fs, join(dir, 'tmp'), 'new');
      await writeFile(fs, file, 'old');
      await fs.rename(join(dir, 'tmp'), file);
      expect(fs.contents(file)).toBe('new');
      expect(await fs.readdir(dir)).toEqual(['f']);
      expect(await rejectionCode(fs.rename(join(dir, 'tmp'), file))).toBe('ENOENT');
      await fs.mkdir(join(dir, 'sub'));
      expect(await rejectionCode(fs.rename(file, join(dir, 'sub')))).toBe('EISDIR');
    });

    // rename replaces the link or FIFO, rather than writing through it
    test('rename replaces a link or FIFO at the target', async () => {
      const fs = await fresh();
      fs.seed(join(dir, 'secret'), 'secret');
      fs.seedLink(file, join(dir, 'secret'));
      fs.seedFifo(join(dir, 'fifo'));
      await writeFile(fs, join(dir, 'tmp'), 'new');
      await fs.rename(join(dir, 'tmp'), file);
      await writeFile(fs, join(dir, 'tmp'), 'other');
      await fs.rename(join(dir, 'tmp'), join(dir, 'fifo'));
      expect((await fs.readdir(dir)).sort()).toEqual(['f', 'fifo', 'secret']);
      expect([fs.contents(file), fs.contents(join(dir, 'fifo')), fs.contents(join(dir, 'secret'))]).toEqual(['new', 'other', 'secret']);
    });

    test('rename refuses to move a file to another directory, which the fake does not model', async () => {
      const fs = await fresh();
      await writeFile(fs, file, '');
      await fs.mkdir(join(dir, 'sub'));
      await expect(fs.rename(file, join(dir, 'sub', 'f'))).rejects.toThrow(/one directory/);
    });

    test('unlink removes a file; an open handle keeps working; a missing file fails with ENOENT', async () => {
      const fs = await fresh();
      const handle = await fs.open(file, 'a');
      await fs.unlink(file);
      await handle.write(bytes('x'));
      await handle.close();
      expect(await fs.readdir(dir)).toEqual([]);
      expect(await rejectionCode(fs.unlink(file))).toBe('ENOENT');
      expect(await rejectionCode(fs.unlink(dir))).toBe('EISDIR');
    });

    test('syncDir fails with ENOENT for a missing directory, except in win32 mode, where it does nothing', async () => {
      expect(await rejectionCode((await fresh()).syncDir(join(dir, 'missing')))).toBe('ENOENT');
      await expect((await fresh('win32')).syncDir(join(dir, 'missing'))).resolves.toBeUndefined();
    });

    test('seed creates files and directories durably', async () => {
      const fs = new MemoryFileSystem();
      fs.seed(join(dir, 'sub', 'f'), 'content');
      const after = fs.restart();
            expect(after.contents(join(dir, 'sub', 'f'))).toBe('content');
      expect(after.contents(join(dir, 'nothing'))).toBeUndefined();
    });
  });

  describe('after a crash', () => {
    test('a file keeps only what was datasynced, by default', async () => {
      const fs = await fresh();
      const handle = await fs.open(file, 'a');
      await handle.write(bytes('synced|'));
      await handle.datasync();
      await handle.write(bytes('lost'));
      await fs.syncDir(dir);
      fs.crash();

      expect(fs.restart().contents(file)).toBe('synced|');
    });

    test('a new file is lost unless its directory was synced', async () => {
      const fs = await fresh();
      await writeFile(fs, file, 'data');
      expect(fs.restart().contents(file)).toBeUndefined();

      await fs.syncDir(dir);
      expect(fs.restart().contents(file)).toBe('data');
    });

    test('a rename is undone unless its directory was synced', async () => {
      const fs = await fresh();
      await writeFile(fs, file, 'old');
      await fs.syncDir(dir);
      await writeFile(fs, join(dir, 'tmp'), 'new');
      await fs.rename(join(dir, 'tmp'), file);

      expect(fs.restart().contents(file)).toBe('old');
      await fs.syncDir(dir);
      expect(fs.restart().contents(file)).toBe('new');
    });

    test('an unlink is undone unless its directory was synced', async () => {
      const fs = await fresh();
      fs.seed(file, 'data');
      await fs.unlink(file);
      expect(fs.restart().contents(file)).toBe('data');
      await fs.syncDir(dir);
      expect(fs.restart().contents(file)).toBeUndefined();
    });

    test('a new directory, and the files in it, are lost unless its parent was synced', async () => {
      const fs = await fresh();
      const sub = join(dir, 'sub');
      await fs.mkdir(sub);
      await writeFile(fs, join(sub, 'f'), 'data');
      await fs.syncDir(sub);
      expect(fs.restart().contents(join(sub, 'f'))).toBeUndefined();

      await fs.syncDir(dir);
      expect(fs.restart().contents(join(sub, 'f'))).toBe('data');
    });

    test('syncing one directory leaves pending changes in another', async () => {
      const fs = await fresh();
      await fs.mkdir(join(dir, 'a'));
      await fs.syncDir(dir);
      await writeFile(fs, join(dir, 'a', 'f'), 'x');
      await writeFile(fs, file, 'y');
      await fs.syncDir(dir);

      const after = fs.restart();
      expect(after.contents(file)).toBe('y');
      expect(after.contents(join(dir, 'a', 'f'))).toBeUndefined();
    });

    test('outcome.metadata keeps that many pending metadata changes, oldest first', async () => {
      const fs = await fresh();
      await writeFile(fs, join(dir, 'one'), '1');
      await writeFile(fs, join(dir, 'two'), '2');

      expect(await fs.restart({ metadata: 1 }).readdir(dir)).toEqual(['one']);
      expect((await fs.restart({ metadata: 2 }).readdir(dir)).sort()).toEqual(['one', 'two']);
    });

    test('outcome.data chooses what an unsynced file holds', async () => {
      const fs = await fresh();
      fs.seed(file, 'base|');
      const handle = await fs.open(file, 'a');
      await handle.write(bytes('more'));
      const seen: unknown[] = [];

      const after = fs.restart({ data: unsynced => { seen.push({ ...unsynced, synced: text(unsynced.synced), current: text(unsynced.current) }); return unsynced.current.subarray(0, 7); } });
      expect(after.contents(file)).toBe('base|mo');
      expect(seen).toEqual([{ path: file, synced: 'base|', current: 'base|more' }]);
    });

    test('outcome.data is not asked about files with nothing unsynced', async () => {
      const fs = await fresh();
      fs.seed(file, 'base');
      const data = vi.fn();
      fs.restart({ data });
      expect(data).not.toHaveBeenCalled();
    });

    test('a truncate is undone unless the file was synced', async () => {
      const fs = await fresh();
      fs.seed(file, 'keep|torn');
      const handle = await fs.open(file, 'r+');
      await handle.truncate(5);
      expect(fs.restart().contents(file)).toBe('keep|torn');
      await handle.datasync();
      expect(fs.restart().contents(file)).toBe('keep|');
    });

    // NTFS writes metadata changes to its log in order, and a file flush flushes the log
    test('in win32 mode, a datasync makes every earlier metadata change durable', async () => {
      const fs = await fresh('win32');
      await writeFile(fs, join(dir, 'tmp'), 'new', 'w', false);
      await fs.rename(join(dir, 'tmp'), file);
      expect(fs.restart().contents(file)).toBeUndefined();

      const other = await fs.open(join(dir, 'other'), 'a');
      await other.datasync();
      expect(fs.restart({ data: f => f.current }).contents(file)).toBe('new');
    });

    test('the restarted file system starts with everything durable', async () => {
      const fs = await fresh();
      await writeFile(fs, file, 'data');
      await fs.syncDir(dir);
      const after = fs.restart();
      expect(after.restart().contents(file)).toBe('data');
      expect(after.platform).toBe('linux');
      expect((await fresh('win32')).restart().platform).toBe('win32');
    });

    // As on Linux: a failed fsync marks the dirty pages clean, so a later fsync succeeds without
    // writing them, and they are lost at the next crash
    test('after a failed datasync, later datasyncs no longer make the file durable', async () => {
      const fs = await fresh();
      fs.seed(file, 'synced|');
      const handle = await fs.open(file, 'a');
      await handle.write(bytes('lost'));
      const remove = fs.inject(operation => (operation.name === 'datasync' ? new Error('EIO') : undefined));
      await expect(handle.datasync()).rejects.toThrow('EIO');
      remove();
      await handle.write(bytes('|more'));
      await handle.datasync();

      expect(fs.contents(file)).toBe('synced|lost|more');
      expect(fs.restart().contents(file)).toBe('synced|');
    });

    test('a datasync on a closed handle does not poison the file', async () => {
      const fs = await fresh();
      const closed = await fs.open(file, 'a');
      await closed.close();
      await expect(closed.datasync()).rejects.toThrow('EBADF');
      await writeFile(fs, file, 'data', 'a');
      await fs.syncDir(dir);
      expect(fs.restart().contents(file)).toBe('data');
    });

    test('tornWrite keeps part of the unsynced bytes, and zeroFilled keeps the length with zeros', async () => {
      const fs = await fresh();
      fs.seed(file, 'base|');
      const handle = await fs.open(file, 'a');
      await handle.write(bytes('abcdef'));

      expect(fs.restart({ data: tornWrite(0.5) }).contents(file)).toBe('base|abc');
      expect(fs.restart({ data: tornWrite(0) }).contents(file)).toBe('base|');
      expect(fs.restart({ data: tornWrite(1) }).contents(file)).toBe('base|abcdef');
      expect(fs.restart({ data: zeroFilled }).contents(file)).toBe('base|\0\0\0\0\0\0');
      expect(fs.restart({ data: lostStart(0.5) }).contents(file)).toBe('base|\0\0\0def');
      expect(fs.restart({ data: lostStart(0) }).contents(file)).toBe('base|abcdef');
    });

    // After a truncate the current bytes don't extend the synced ones; either version may survive
    test('tornWrite and zeroFilled keep the synced bytes when the file was cut', async () => {
      const fs = await fresh();
      fs.seed(file, 'keep|torn');
      const handle = await fs.open(file, 'r+');
      await handle.truncate(5);
      expect(fs.restart({ data: tornWrite(0.5) }).contents(file)).toBe('keep|torn');
      expect(fs.restart({ data: zeroFilled }).contents(file)).toBe('keep|torn');
      expect(fs.restart({ data: lostStart(0.5) }).contents(file)).toBe('keep|torn');
    });

    test('every operation after crash() fails with CrashError, and changes nothing', async () => {
      const fs = await fresh();
      const handle = await fs.open(file, 'a');
      fs.crash();
      await expect(handle.write(bytes('x'))).rejects.toBeInstanceOf(CrashError);
      await expect(fs.open(file, 'a')).rejects.toBeInstanceOf(CrashError);
      await expect(fs.readdir(dir)).rejects.toThrow(/crashed/);
      expect(fs.contents(file)).toBe('');
    });
  });

  describe('fault injection', () => {
    test('a fault sees every operation, and the count includes it', async () => {
      const fs = await fresh();
      const seen: Operation[] = [];
      fs.inject(operation => { seen.push({ ...operation }); return undefined; });
      const handle = await fs.open(file, 'a');
      await handle.write(bytes('x'));
      await handle.datasync();
      await handle.size();
      await handle.truncate(0);
      await handle.close();
      const reader = await fs.openRead(file);
      await reader.read(Buffer.alloc(1), 0);
      await reader.close();
      await fs.stat(dir);
      await fs.readdir(dir);
      await fs.mkdir(join(dir, 'd'));
      await fs.rename(file, join(dir, 'g'));
      await fs.unlink(join(dir, 'g'));
      await fs.syncDir(dir);

      expect(seen.map(op => op.name)).toEqual(['open', 'write', 'datasync', 'size', 'truncate', 'close', 'openRead', 'read', 'close', 'stat', 'readdir', 'mkdir', 'rename', 'unlink', 'syncDir']);
      expect(seen[0]).toEqual({ name: 'open', path: file, flags: 'a' });
      expect(text(seen[1].data)).toBe('x');
      expect(seen[12]).toEqual({ name: 'rename', path: file, to: join(dir, 'g') });
      expect(fs.operations).toBe(15);
    });

    test('a fault that returns an error fails the operation without effect', async () => {
      const fs = await fresh();
      const eio = Object.assign(new Error('EIO'), { code: 'EIO' });
      const remove = fs.inject(operation => (operation.name === 'open' ? eio : undefined));
      await expect(fs.open(file, 'a')).rejects.toBe(eio);
      expect(fs.contents(file)).toBeUndefined();

      remove();
      await expect(fs.open(file, 'a')).resolves.toBeDefined();
    });

    test('a write fault can write a prefix before failing, as a full disk does', async () => {
      const fs = await fresh();
      const handle = await fs.open(file, 'a');
      const enospc = Object.assign(new Error('ENOSPC'), { code: 'ENOSPC' });
      fs.inject(operation => (operation.name === 'write' ? { error: enospc, written: 2 } : undefined));
      await expect(handle.write(bytes('abcdef'))).rejects.toBe(enospc);
      expect(fs.contents(file)).toBe('ab');
    });

    test('crashAfter(k) lets k more operations succeed and crashes on the next', async () => {
      const fs = await fresh();
      fs.crashAfter(2);
      const handle = await fs.open(file, 'a');
      await handle.write(bytes('x'));
      await expect(handle.datasync()).rejects.toBeInstanceOf(CrashError);
      expect(fs.crashed).toBe(true);
    });

    test('the first fault with an answer wins', async () => {
      const fs = await fresh();
      const first = new Error('first');
      fs.inject(() => undefined);
      fs.inject(() => first);
      fs.inject(() => new Error('second'));
      await expect(fs.readdir(dir)).rejects.toBe(first);
    });
  });
});
