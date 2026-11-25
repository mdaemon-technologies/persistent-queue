import type { Item, Snapshot } from '@mdaemon/process-queue';
import { join, resolve } from 'node:path';
import { MemoryFileSystem } from '../testing/memoryFileSystem';
import { encodeCheckpoint } from './checkpoint';
import { CorruptionError, encodeRecord } from './codec';
import { loadQueue, restoring } from './loader';

const dir = resolve('/queue');
const file = (name: string) => join(dir, name);
const lines = (...records: unknown[]) => Buffer.concat(records.map(record => encodeRecord(record)));

async function seeded(files: Record<string, Uint8Array>) {
  const fs = new MemoryFileSystem();
  await fs.mkdir(dir);
  for (const [name, content] of Object.entries(files))
    fs.seed(file(name), content);
  return fs;
}

const checkpoint = (generation: number, snapshot: Snapshot<Item>) => Buffer.concat(encodeCheckpoint({ generation, snapshot }).chunks);

describe('loadQueue', () => {
  test('replays the journals over the checkpoint; items that were in process go back to the front of the queue', async () => {
    const fs = await seeded({
      checkpoint: checkpoint(1, { queue: [{ id: 1 }] }),
      'journal.1.log': lines({ op: 'put', item: { id: 2 }, at: 1 }, { op: 'take', ids: [2] }),
    });
    const loaded = await loadQueue(fs, dir, {});
    expect(loaded).toEqual({
      snapshot: { queue: [{ id: 2 }, { id: 1 }], inProcess: [], deadLetterQueue: [], itemState: [] },
      generation: 1,
      torn: undefined,
    });
  });

  test("an empty directory holds an empty queue, of generation -1", async () => {
    const loaded = await loadQueue(await seeded({}), dir, {});
    expect(loaded.generation).toBe(-1);
    expect(loaded.snapshot.queue).toEqual([]);
  });

  test('reports the torn end of the newest journal, which it leaves out', async () => {
    const journal = Buffer.concat([lines({ op: 'put', item: { id: 1 }, at: 1 }), Buffer.from('0000')]);
    const loaded = await loadQueue(await seeded({ checkpoint: checkpoint(0, { queue: [] }), 'journal.0.log': journal }), dir, {});
    expect(loaded.snapshot.queue).toEqual([{ id: 1 }]);
    expect(loaded.torn).toEqual({ file: file('journal.0.log'), offset: journal.length - 4, bytes: 4 });
  });

  test.each([
    ['journals with no checkpoint', { 'journal.0.log': lines() }, /the checkpoint is missing/],
    ['a missing journal between two', { checkpoint: checkpoint(0, { queue: [] }), 'journal.0.log': lines(), 'journal.2.log': lines() }, /journal 1 is missing/],
  ])('refuses %s as damage', async (_, files, message) => {
    await expect(loadQueue(await seeded(files), dir, {})).rejects.toThrow(CorruptionError);
    await expect(loadQueue(await seeded(files), dir, {})).rejects.toThrow(message);
  });
});

describe('restoring', () => {
  test("names the directory in a step's error, but passes a CorruptionError, which names its file, as it is", () => {
    expect(() => restoring(dir, () => { throw new Error('bad'); })).toThrow(`PersistentQueue: can't restore the queue in ${dir}: bad`);
    const damage = new CorruptionError(file('checkpoint'), 'bad');
    expect(() => restoring(dir, () => { throw damage; })).toThrow(damage);
    expect(restoring(dir, () => 1)).toBe(1);
  });
});
