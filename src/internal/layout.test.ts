import { join, resolve } from 'node:path';
import { MemoryFileSystem } from '../testing/memoryFileSystem';
import { CHECKPOINT, CHECKPOINT_TEMP, LOCK, ensureDirectory, journalName, listJournals } from './layout';

const root = resolve('/data');

describe('file names', () => {
  test('are fixed, apart from the journal generation', () => {
    expect([CHECKPOINT, CHECKPOINT_TEMP, LOCK]).toEqual(['checkpoint', 'checkpoint.tmp', 'lock']);
    expect(journalName(0)).toBe('journal.0.log');
    expect(journalName(12)).toBe('journal.12.log');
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
});
