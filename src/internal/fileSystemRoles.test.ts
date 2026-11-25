// Each module asks only for the file operations it uses (interface segregation): given an object
// with just those, it type-checks, and works, touching nothing else.
import { join, resolve } from 'node:path';
import { MemoryFileSystem } from '../testing/memoryFileSystem';
import { readCheckpoint, writeCheckpoint } from './checkpoint';
import type { FileSystem } from './fileSystem';
import { JournalWriter, readJournal } from './journal';
import { checkDirectory, checkLinks, ensureDirectory, listJournals } from './layout';
import { acquireLock } from './lock';

const dir = resolve('/queue');

/** Just these members of a file system, read through to it */
function only<K extends keyof FileSystem>(fs: MemoryFileSystem, ...names: K[]): Pick<FileSystem, K> {
  const picked = {};
  for (const name of names) {
    Object.defineProperty(picked, name, {
      enumerable: true,
      get: () => {
        const value = (fs as FileSystem)[name];
        return typeof value === 'function' ? value.bind(fs) : value;
      },
    });
  }
  return picked as Pick<FileSystem, K>;
}

test('each module works given only the file operations it uses', async () => {
  const fs = new MemoryFileSystem();
  await ensureDirectory(only(fs, 'mkdir', 'syncDir'), dir);
  await checkLinks(only(fs, 'uid', 'lstat', 'stat'), dir, { mustExist: true });
  await checkDirectory(only(fs, 'uid', 'stat'), dir);

  const lock = await acquireLock(only(fs, 'open', 'openRead', 'readdir', 'unlink'), dir, { pid: 1, start: 1, isAlive: () => false, held: new Set(), abandoned: new Set() });

  await writeCheckpoint(only(fs, 'platform', 'open', 'rename', 'syncDir', 'unlink'), dir, { generation: 0, snapshot: { queue: [{ id: 1 }] } });
  expect(await readCheckpoint(only(fs, 'openRead'), dir)).toMatchObject({ generation: 0 });

  const journal = await JournalWriter.open(only(fs, 'open', 'syncDir'), join(dir, 'journal.0.log'));
  await journal.append({ op: 'clear' });
  await journal.rotate(join(dir, 'journal.1.log'));
  await journal.close();
  expect((await readJournal(only(fs, 'openRead'), join(dir, 'journal.0.log'))).records).toEqual([{ op: 'clear' }]);
  expect(await listJournals(only(fs, 'readdir'), dir)).toEqual([0, 1]);

  await lock.release();
});
