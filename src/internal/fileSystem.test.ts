import { spawnSync } from 'node:child_process';
import { existsSync, mkdirSync, mkdtempSync, readFileSync, realpathSync, rmSync, statSync, symlinkSync, writeFileSync } from 'node:fs';
import fsp from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { DIRECTORY_MODE, FILE_MODE, createNodeFileSystem, errorCode, ignoreMissing, nodeFileSystem as fs, plainPath, wrapHandle } from './fileSystem';

let dir: string;

beforeEach(() => {
  dir = mkdtempSync(join(tmpdir(), 'pq-fs-'));
});

afterEach(() => {
  rmSync(dir, { recursive: true, force: true });
});

const rejectionCode = (promise: Promise<unknown>) => promise.then(() => undefined, errorCode);

describe('nodeFileSystem', () => {
  test('reports the platform it runs on', () => {
    expect(fs.platform).toBe(process.platform);
  });

  describe('open', () => {
    test("'wx' creates a file and writes to it in order", async () => {
      const path = join(dir, 'f');
      const handle = await fs.open(path, 'wx');
      await handle.write(Buffer.from('one\n'));
      await handle.write(Buffer.from('two\n'));
      await handle.datasync();
      await handle.close();
      expect(readFileSync(path, 'utf8')).toBe('one\ntwo\n');
    });

    test("'wx' fails with EEXIST when the file exists", async () => {
      const path = join(dir, 'f');
      const handle = await fs.open(path, 'wx');
      await handle.write(Buffer.from('mine'));
      await handle.close();
      expect(await rejectionCode(fs.open(path, 'wx'))).toBe('EEXIST');
      expect(readFileSync(path, 'utf8')).toBe('mine');
    });

    // Only to flush a renamed checkpoint on Windows
    test("'r+' opens an existing file without changing it, and fails with ENOENT for a missing one", async () => {
      const path = join(dir, 'f');
      writeFileSync(path, 'keep');
      const handle = await fs.open(path, 'r+');
      await handle.datasync();
      await handle.close();
      expect(readFileSync(path, 'utf8')).toBe('keep');
      expect(await rejectionCode(fs.open(join(dir, 'missing'), 'r+'))).toBe('ENOENT');
    });
  });

  // Other local users mustn't read the items, and umask 022 would make new files readable by all
  test.skipIf(process.platform === 'win32')('open creates files readable and writable by their owner only', async () => {
    const previous = process.umask(0);
    try {
      const path = join(dir, 'f');
      await (await fs.open(path, 'wx')).close();
      expect(statSync(path).mode & 0o777).toBe(0o600);
    } finally {
      process.umask(previous);
    }
  });

  describe('openRead', () => {
    test('reads a file a part at a time, from any position', async () => {
      writeFileSync(join(dir, 'f'), 'abcdé');
      const handle = await fs.openRead(join(dir, 'f'));
      const buffer = Buffer.alloc(4);
      expect(await handle.read(buffer, 0)).toBe(4);
      expect(buffer.toString()).toBe('abcd');
      expect(await handle.read(buffer, 4)).toBe(2);
      expect(buffer.subarray(0, 2)).toEqual(Buffer.from('é'));
      expect(await handle.read(buffer, 6)).toBe(0);
      await handle.close();
    });

    // Another user could swap a FIFO or link in between the check and the open
    test('fails with EFTYPE, closing what it opened, if the file changed between the check and the open', async () => {
      writeFileSync(join(dir, 'f'), 'mine');
      writeFileSync(join(dir, 'other'), 'other');
      const checked = statSync(join(dir, 'other'));
      const lstat = vi.spyOn(fsp, 'lstat').mockResolvedValueOnce(checked as any);
      const open = vi.spyOn(fsp, 'open');
      try {
        expect(await rejectionCode(fs.openRead(join(dir, 'f')))).toBe('EFTYPE');
        const handle = await open.mock.results[0].value;
        await expect(handle.stat()).rejects.toMatchObject({ code: 'EBADF' });
      } finally {
        lstat.mockRestore();
        open.mockRestore();
      }
    });

    test('fails with ENOENT for a missing file', async () => {
      expect(await rejectionCode(fs.openRead(join(dir, 'missing')))).toBe('ENOENT');
    });

    // A planted link or special file must not be followed or opened
    test('fails with EFTYPE for a directory', async () => {
      mkdirSync(join(dir, 'sub'));
      const error = await fs.openRead(join(dir, 'sub')).catch((caught: unknown) => caught);
      expect(error).toMatchObject({ code: 'EFTYPE', path: join(dir, 'sub') });
      expect(String(error)).toMatch(/not a regular file/);
    });

    test.skipIf(process.platform === 'win32')('fails with EFTYPE for a symbolic link, even to a regular file', async () => {
      writeFileSync(join(dir, 'target'), 'secret');
      symlinkSync(join(dir, 'target'), join(dir, 'link'));
      expect(await rejectionCode(fs.openRead(join(dir, 'link')))).toBe('EFTYPE');
    });

    // Opening a FIFO to read waits for a writer: the queue's open would hang
    test.skipIf(process.platform === 'win32')('fails with EFTYPE for a FIFO, without waiting for a writer', async () => {
      expect(spawnSync('mkfifo', [join(dir, 'fifo')]).status).toBe(0);
      expect(await rejectionCode(fs.openRead(join(dir, 'fifo')))).toBe('EFTYPE');
    });
  });

  test('stat tells a directory from a file, with its mode and owner', async () => {
    writeFileSync(join(dir, 'f'), '');
    const file = await fs.stat(join(dir, 'f'));
    const directory = await fs.stat(dir);
    expect(file.isDirectory).toBe(false);
    expect(directory.isDirectory).toBe(true);
    expect(directory.mode).toBe(statSync(dir).mode);
    expect(directory.uid).toBe(statSync(dir).uid);
    expect(await rejectionCode(fs.stat(join(dir, 'missing')))).toBe('ENOENT');
  });

  test('lstat describes the path itself, not what a link leads to', async () => {
    writeFileSync(join(dir, 'f'), '');
    const file = await fs.lstat(join(dir, 'f'));
    expect([file.isDirectory, file.isSymbolicLink, file.mode, file.uid]).toEqual([false, false, statSync(join(dir, 'f')).mode, statSync(join(dir, 'f')).uid]);
    expect((await fs.lstat(dir)).isDirectory).toBe(true);
    expect(await rejectionCode(fs.lstat(join(dir, 'missing')))).toBe('ENOENT');
  });

  test.skipIf(process.platform === 'win32')('lstat tells a symbolic link from what it leads to', async () => {
    symlinkSync(dir, join(dir, 'link'));
    expect(await fs.lstat(join(dir, 'link'))).toMatchObject({ isDirectory: false, isSymbolicLink: true });
    expect((await fs.stat(join(dir, 'link'))).isDirectory).toBe(true);
  });

  // Windows has ACLs rather than an owner and mode bits, and no user id
  test("uid is this process's effective user id, and undefined on Windows", () => {
    expect(fs.uid).toBe(process.geteuid?.());
    expect(createNodeFileSystem('win32').uid).toBeUndefined();
  });

  // A daemon may switch user after loading the library: files it creates belong to the new one
  test('uid is read when it is used, not when the module loads', () => {
    const original = Object.getOwnPropertyDescriptor(process, 'geteuid');
    const linux = createNodeFileSystem('linux');
    try {
      Object.defineProperty(process, 'geteuid', { value: () => 4242, configurable: true, writable: true });
      expect(linux.uid).toBe(4242);
    } finally {
      if (original)
        Object.defineProperty(process, 'geteuid', original);
      else
        delete (process as { geteuid?: unknown }).geteuid;
    }
  });

  test('realpath resolves a path to the directory it names, and fails with ENOENT for a missing one', async () => {
    const linux = createNodeFileSystem('linux');
    expect(await linux.realpath(join(dir, '.', 'x', '..'))).toBe(realpathSync.native(dir));
    expect(await rejectionCode(linux.realpath(join(dir, 'missing')))).toBe('ENOENT');
  });

  // Nothing is checked there, and the native call turns mapped drives into UNC paths, and fails on
  // some virtual volumes: the path is only made absolute
  test('realpath on Windows only makes the path absolute, and fails with ENOENT for a missing one', async () => {
    const windows = createNodeFileSystem('win32');
    expect(await windows.realpath(join(dir, '.', 'x', '..'))).toBe(resolve(dir));
    expect(await rejectionCode(windows.realpath(join(dir, 'missing')))).toBe('ENOENT');
  });

  test.skipIf(process.platform === 'win32')('realpath follows a link', async () => {
    mkdirSync(join(dir, 'target'));
    symlinkSync(join(dir, 'target'), join(dir, 'link'));
    expect(await fs.realpath(join(dir, 'link'))).toBe(realpathSync.native(join(dir, 'target')));
  });

  test('readdir lists names', async () => {
    writeFileSync(join(dir, 'b'), '');
    writeFileSync(join(dir, 'a'), '');
    expect((await fs.readdir(dir)).sort()).toEqual(['a', 'b']);
  });

  test('rename replaces the target, and unlink removes a file', async () => {
    writeFileSync(join(dir, 'tmp'), 'new');
    writeFileSync(join(dir, 'target'), 'old');
    await fs.rename(join(dir, 'tmp'), join(dir, 'target'));
    expect(readFileSync(join(dir, 'target'), 'utf8')).toBe('new');
    expect(existsSync(join(dir, 'tmp'))).toBe(false);

    await fs.unlink(join(dir, 'target'));
    expect(existsSync(join(dir, 'target'))).toBe(false);
    expect(await rejectionCode(fs.unlink(join(dir, 'target')))).toBe('ENOENT');
  });

  // Windows returns a \\?\ path; callers compare it with the paths they built
  test('mkdir creates parents and returns the first directory it created, as a plain path', async () => {
    expect(await fs.mkdir(join(dir, 'a', 'b', 'c'))).toBe(resolve(dir, 'a'));
    expect(existsSync(join(dir, 'a', 'b', 'c'))).toBe(true);
    expect(await fs.mkdir(join(dir, 'a', 'b'))).toBeUndefined();
  });

  test.skipIf(process.platform === 'win32')('mkdir creates directories only their owner can use', async () => {
    const previous = process.umask(0);
    try {
      await fs.mkdir(join(dir, 'a', 'b'));
    } finally {
      process.umask(previous);
    }
    expect(statSync(join(dir, 'a')).mode & 0o777).toBe(0o700);
    expect(statSync(join(dir, 'a', 'b')).mode & 0o777).toBe(0o700);
  });

  // A FIFO swapped in for a parent directory would otherwise hang open, waiting for a writer
  test.skipIf(process.platform === 'win32')('syncDir fails at once for a FIFO, rather than wait for a writer', async () => {
    expect(spawnSync('mkfifo', [join(dir, 'fifo')]).status).toBe(0);
    const timeout = new Promise(resolve => setTimeout(() => resolve('still waiting'), 2000));
    expect(await Promise.race([rejectionCode(fs.syncDir(join(dir, 'fifo'))), timeout])).toBe('ENOTDIR');
  });

  test('syncDir fsyncs a directory, and is a no-op on Windows, which cannot open one', async () => {
    await expect(fs.syncDir(dir)).resolves.toBeUndefined();
    await expect(createNodeFileSystem('win32').syncDir(join(dir, 'missing'))).resolves.toBeUndefined();
    // Elsewhere it really opens the directory: a missing one fails
    const code = await rejectionCode(createNodeFileSystem('linux').syncDir(join(dir, 'missing')));
    expect(code).toBe('ENOENT');
  });
});

describe('wrapHandle', () => {
  // A stand-in for node:fs's FileHandle, writing at most `chunk` bytes per call
  const stub = (chunk: number) => {
    const written: number[] = [];
    const handle = {
      write: async (data: Uint8Array, offset: number, length: number) => {
        const count = Math.min(chunk, length);
        written.push(...data.subarray(offset, offset + count));
        return { bytesWritten: count, buffer: data };
      },
    };
    return { handle: wrapHandle(handle as any), written };
  };

  test('keeps writing until every byte is written', async () => {
    const { handle, written } = stub(3);
    await handle.write(Buffer.from('abcdefgh'));
    expect(Buffer.from(written).toString()).toBe('abcdefgh');
  });

  // Rather than loop forever on a file system that reports no progress
  test('fails if a write makes no progress', async () => {
    const { handle } = stub(0);
    await expect(handle.write(Buffer.from('abc'))).rejects.toThrow(/wrote 0 of 3 bytes/);
  });
});

describe('plainPath', () => {
  test.each([
    ['\\\\?\\C:\\data\\queue', 'C:\\data\\queue'],
    ['\\\\?\\UNC\\server\\share\\queue', '\\\\server\\share\\queue'],
    ['C:\\data', 'C:\\data'],
    ['/data/queue', '/data/queue'],
  ])('turns the Windows long path %s into %s', (long, plain) => {
    expect(plainPath(long)).toBe(plain);
  });
});

describe('errorCode', () => {
  test("is a Node error's code, or undefined", () => {
    expect(errorCode(Object.assign(new Error('x'), { code: 'EIO' }))).toBe('EIO');
    expect(errorCode(new Error('x'))).toBeUndefined();
    expect(errorCode('EIO')).toBeUndefined();
    expect(errorCode(null)).toBeUndefined();
  });
});

describe('FILE_MODE and DIRECTORY_MODE', () => {
  test("are the modes of what the queue creates: its owner's only", () => {
    expect(FILE_MODE).toBe(0o600);
    expect(DIRECTORY_MODE).toBe(0o700);
  });
});

describe('ignoreMissing', () => {
  test('ignores ENOENT, and rethrows any other error', () => {
    expect(ignoreMissing(Object.assign(new Error('x'), { code: 'ENOENT' }))).toBeUndefined();
    const other = Object.assign(new Error('x'), { code: 'EACCES' });
    expect(() => ignoreMissing(other)).toThrow(other);
    expect(() => ignoreMissing('ENOENT')).toThrow();
  });
});
