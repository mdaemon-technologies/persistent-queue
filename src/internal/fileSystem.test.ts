import { mkdtempSync, readFileSync, rmSync, writeFileSync, existsSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { createNodeFileSystem, errorCode, nodeFileSystem as fs, plainPath, wrapHandle } from './fileSystem';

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
    test("'a' creates a file and appends to it", async () => {
      const path = join(dir, 'f');
      writeFileSync(path, 'one\n');
      const handle = await fs.open(path, 'a');
      await handle.write(Buffer.from('two\n'));
      await handle.write(Buffer.from('three\n'));
      await handle.datasync();
      expect(await handle.size()).toBe(14);
      await handle.close();
      expect(readFileSync(path, 'utf8')).toBe('one\ntwo\nthree\n');

      const created = await fs.open(join(dir, 'new'), 'a');
      await created.close();
      expect(existsSync(join(dir, 'new'))).toBe(true);
    });

    test("'w' replaces a file's content", async () => {
      const path = join(dir, 'f');
      writeFileSync(path, 'old content');
      const handle = await fs.open(path, 'w');
      await handle.write(Buffer.from('new'));
      await handle.close();
      expect(readFileSync(path, 'utf8')).toBe('new');
    });

    test("'wx' fails with EEXIST when the file exists", async () => {
      const path = join(dir, 'f');
      const handle = await fs.open(path, 'wx');
      await handle.write(Buffer.from('mine'));
      await handle.close();
      expect(await rejectionCode(fs.open(path, 'wx'))).toBe('EEXIST');
      expect(readFileSync(path, 'utf8')).toBe('mine');
    });

    // An 'a' handle can't truncate on Windows (EPERM), so a torn tail is cut through 'r+'
    test("'r+' truncates an existing file, and fails with ENOENT for a missing one", async () => {
      const path = join(dir, 'f');
      writeFileSync(path, 'keep|torn');
      const handle = await fs.open(path, 'r+');
      await handle.truncate(4);
      await handle.datasync();
      expect(await handle.size()).toBe(4);
      await handle.close();
      expect(readFileSync(path, 'utf8')).toBe('keep');
      expect(await rejectionCode(fs.open(join(dir, 'missing'), 'r+'))).toBe('ENOENT');
    });
  });

  test('readFile reads bytes, and fails with ENOENT for a missing file', async () => {
    writeFileSync(join(dir, 'f'), 'é');
    expect(Buffer.from(await fs.readFile(join(dir, 'f')))).toEqual(Buffer.from('é'));
    expect(await rejectionCode(fs.readFile(join(dir, 'missing')))).toBe('ENOENT');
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
