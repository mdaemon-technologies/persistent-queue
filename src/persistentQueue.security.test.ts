// The fixes from the security review for 1.0.0: inputs and directories that could stop a queue
// for good, or let another local user read or change it.
import { join, resolve } from 'node:path';
import { writeCheckpoint } from './internal/checkpoint';
import { encodeRecord } from './internal/codec';
import { crc32 } from './internal/crc32';
import { MAX_ITEM_BYTES, MAX_LINE_BYTES } from './internal/format';
import { lockName } from './internal/layout';
import { MemoryFileSystem } from './testing/memoryFileSystem';
import { QUEUE_DIR, listing, openQueue, type Job } from './testHelpers';

const EMPTY = { queue: [], inProcess: [], deadLetterQueue: [], itemState: [] };

/** A record line of any length, as 0.1.0 could write: encodeRecord refuses one over the limit */
function rawRecord(value: unknown): Buffer {
  const json = Buffer.from(JSON.stringify(value));
  return Buffer.concat([Buffer.from(`${crc32(json).toString(16).padStart(8, '0')} `), json, Buffer.from('\n')]);
}

/** An item whose JSON nests `depth` levels deep: the item itself is level 1 */
function nested(depth: number, id: number | string = 1): Job {
  let value: unknown = 0;
  for (let level = 1; level < depth; level++)
    value = [value];
  return { id, value } as Job;
}

describe('PersistentQueue, from the security review', () => {
  // structuredClone, which every checkpoint used, overflows the stack about 1,330 levels deep, and
  // JSON about 1,700: an item in between was accepted, then failed every compaction, close and open
  describe('deeply nested items', () => {
    test('add and addMany refuse an item nested more than 64 levels deep, adding nothing', async () => {
      const queue = await openQueue(new MemoryFileSystem(), { paused: true });
      for (const depth of [65, 1500]) {
        await expect(queue.add(nested(depth))).rejects.toThrow(/nested more than 64 levels/);
        await expect(queue.addMany([{ id: 2 }, nested(depth)])).rejects.toBeInstanceOf(TypeError);
      }
      expect(queue.size()).toBe(0);
      await queue.close();
    });

    test('an item nested 64 levels deep is kept, compacted, and reopened', async () => {
      const fs = new MemoryFileSystem();
      const queue = await openQueue(fs, { paused: true });
      expect(await queue.add(nested(64))).toBe(true);
      expect(queue.getQueue()).toEqual([nested(64)]);
      await queue.compact();
      await queue.close();
      const reopened = await openQueue(fs, { paused: true });
      expect(reopened.getQueue()).toEqual([nested(64)]);
      await reopened.close();
    });

    // 0.1.0 had no limit: its items up to 512 levels deep still open, far below where copying fails
    test('a directory holding items nested 512 levels deep, from 0.1.0, opens and compacts', async () => {
      const fs = new MemoryFileSystem();
      // As 0.1.0 wrote it: format 1, the whole checkpoint as one record
      fs.seed(join(QUEUE_DIR, 'checkpoint'), encodeRecord({ format: 1, generation: 0, snapshot: { ...EMPTY, deadLetterQueue: [nested(512, 1)] } }));
      fs.seed(join(QUEUE_DIR, 'journal.0.log'), encodeRecord({ op: 'put', item: nested(512, 2), at: 1 }));
      const queue = await openQueue(fs, { paused: true });
      expect(queue.getQueue()).toEqual([nested(512, 2)]);
      expect(queue.getDeadLetterQueue()).toEqual([nested(512, 1)]);
      await queue.compact();
      await queue.close();
      const reopened = await openQueue(fs, { paused: true });
      expect(reopened.getDeadLetterQueue()).toEqual([nested(512, 1)]);
      await reopened.close();
    });

    // Too deep even for JSON.stringify: refused as damage, not a stack overflow
    test('a format 1 checkpoint holding an item nested 100,000 levels deep is damage', async () => {
      const fs = new MemoryFileSystem();
      fs.seed(QUEUE_DIR);
      const json = '{"format":1,"generation":0,"snapshot":{"queue":[{"id":1,"v":' + '['.repeat(100_000) + ']'.repeat(100_000) + '}]}}';
      fs.seed(join(QUEUE_DIR, 'checkpoint'), Buffer.from(`${crc32(Buffer.from(json)).toString(16).padStart(8, '0')} ${json}\n`));
      await expect(openQueue(fs)).rejects.toMatchObject({ code: 'ECORRUPT' });
      expect(await fs.readdir(QUEUE_DIR)).toEqual(['checkpoint']);
    });

    // Written by something other than this library: recovery must refuse it, not overflow the stack
    test.each([513, 2000])('a journal record holding an item nested %d levels deep is damage', async depth => {
      const fs = new MemoryFileSystem();
      await (await openQueue(fs)).close();
      fs.seed(join(QUEUE_DIR, 'journal.1.log'), Buffer.concat([
        encodeRecord({ op: 'put', item: nested(depth), at: 1 }),
        encodeRecord({ op: 'put', item: { id: 2 }, at: 1 }),
      ]));
      await expect(openQueue(fs)).rejects.toMatchObject({ code: 'ECORRUPT' });
    });

    test.each([513, 2000])('a checkpoint holding an item nested %d levels deep is damage', async depth => {
      const fs = new MemoryFileSystem();
      fs.seed(QUEUE_DIR);
      await writeCheckpoint(fs, QUEUE_DIR, { generation: 0, snapshot: { ...EMPTY, deadLetterQueue: [nested(depth)] } });
      await expect(openQueue(fs)).rejects.toMatchObject({ code: 'ECORRUPT' });
    });
  });

  describe('large items', () => {
    test('add refuses an item whose JSON is over 64 MiB', async () => {
      const queue = await openQueue(new MemoryFileSystem(), { paused: true });
      const big = { id: 1, text: 'x'.repeat(64 * 1024 * 1024) };
      await expect(queue.add(big as Job)).rejects.toThrow(/over 64 MiB/);
      expect(queue.size()).toBe(0);
      await queue.close();
    });

    // 0.1.0 had no limit. Rewritten as format 2, such an item would be a line no reader accepts:
    // refused at once instead, leaving the directory for 0.1.0
    test('a format 1 checkpoint holding an item too long for a record line is damage, and left as it was', async () => {
      const fs = new MemoryFileSystem();
      fs.seed(QUEUE_DIR);
      const content = rawRecord({ format: 1, generation: 0, snapshot: { ...EMPTY, queue: [{ id: 1, text: 'x'.repeat(MAX_LINE_BYTES - 40) }] } });
      fs.seed(join(QUEUE_DIR, 'checkpoint'), content);
      await expect(openQueue(fs)).rejects.toMatchObject({ code: 'ECORRUPT' });
      expect(await fs.readdir(QUEUE_DIR)).toEqual(['checkpoint']);
      expect(fs.contents(join(QUEUE_DIR, 'checkpoint'))?.length).toBe(content.length);
    // Encodes and decodes 64 MiB: about 2 seconds, and more on a busy machine
    }, 30000);
  });

  // Over add's 64 MiB, but as a put record within a line, a 0.1.0 journal's item opened while its
  // checkpoint's was refused: a 0.1.0 queue opened only if it had crashed rather than closed
  test('opens a format 1 checkpoint holding an item over 64 MiB whose put record fits in a line', async () => {
    const fs = new MemoryFileSystem();
    fs.seed(QUEUE_DIR);
    const item = { id: 1, text: 'x'.repeat(MAX_ITEM_BYTES) };
    fs.seed(join(QUEUE_DIR, 'checkpoint'), rawRecord({ format: 1, generation: 0, snapshot: { ...EMPTY, queue: [item] } }));
    const queue = await openQueue(fs, { paused: true });
    expect(queue.getQueue()[0]).toEqual(item);
    await queue.close();
    const after = await openQueue(fs, { paused: true });
    expect(after.size()).toBe(1);
    await after.close();
  // Encodes and decodes 64 MiB several times
  }, 60000);

  // A put record carries `at` too: one that fit only without it was let in, and the item's next put
  // (a release, a timeout) or dead record couldn't be written, failing the queue on every run
  test('a format 1 checkpoint holding an item whose put record, with its time, is too long for a line is damage', async () => {
    const fs = new MemoryFileSystem();
    fs.seed(QUEUE_DIR);
    const item = { id: 1, text: 'x'.repeat(MAX_LINE_BYTES - 60) };
    fs.seed(join(QUEUE_DIR, 'checkpoint'), rawRecord({ format: 1, generation: 0, snapshot: { ...EMPTY, queue: [item] } }));
    // Only the outcome: a failure message showing the queue, and its 65 MiB item, runs out of memory
    const outcome = await openQueue(fs, { paused: true }).then(queue => queue.close().then(() => 'opened'), (error: { code?: string }) => error.code);
    expect(outcome).toBe('ECORRUPT');
    expect(await fs.readdir(QUEUE_DIR)).toEqual(['checkpoint']);
  }, 60000);

  describe('large directories and queues', () => {
    // newestGeneration's own test has 200,000 (Math.max(...generations) overflowed the stack)
    test('opens a directory holding many old journals after its checkpoint, and deletes them', async () => {
      const fs = new MemoryFileSystem();
      fs.seed(QUEUE_DIR);
      await writeCheckpoint(fs, QUEUE_DIR, { generation: 1000, snapshot: EMPTY });
      for (let generation = 0; generation < 1000; generation++)
        fs.seed(join(QUEUE_DIR, `journal.${generation}.log`), '');
      const queue = await openQueue(fs);
      expect(await listing(fs)).toEqual(['checkpoint', 'journal.1001.log', 'lock.<token>']);
      await queue.close();
    });
  });

  // Another local user who can write the directory could plant links and special files in it, or
  // replace the queue's files
  describe('directories other users can change', () => {
    test('open refuses a directory another user owns, changing nothing', async () => {
      const fs = new MemoryFileSystem();
      fs.seed(QUEUE_DIR);
      fs.setAttributes(QUEUE_DIR, { uid: 666 });
      const error = await openQueue(fs).catch((caught: unknown) => caught) as Error;
      expect(error).toMatchObject({ code: 'EINSECURE', path: QUEUE_DIR });
      expect(error.message).toContain(QUEUE_DIR);
      expect(error.message).toMatch(/owned by user 666/);
      expect(await fs.readdir(QUEUE_DIR)).toEqual([]);
    });

    test.each(['770', '707', '775', '777', '1777'])('open refuses a directory with mode %s, which others can write, naming the fix', async mode => {
      const fs = new MemoryFileSystem();
      fs.seed(QUEUE_DIR);
      fs.setAttributes(QUEUE_DIR, { mode: parseInt(mode, 8) });
      const error = await openQueue(fs).catch((caught: unknown) => caught) as Error;
      expect(error).toMatchObject({ code: 'EINSECURE', path: QUEUE_DIR });
      expect(error.message).toContain(`chmod go-w ${QUEUE_DIR}`);
      expect(await fs.readdir(QUEUE_DIR)).toEqual([]);
    });

    // Others may read the directory's names, but its files are 0600
    test.each(['700', '750', '755'])('open accepts a directory this user owns with mode %s', async mode => {
      const fs = new MemoryFileSystem();
      fs.seed(QUEUE_DIR);
      fs.setAttributes(QUEUE_DIR, { mode: parseInt(mode, 8) });
      await (await openQueue(fs)).close();
    });

    // This user writes root's directory only through write permission others have too, so only one
    // that trust lets through is accepted; a plain one would fail later, writing a lock, with EACCES
    test('open accepts a directory root owns only when trust accepts the write permission that lets this user in', async () => {
      const fs = new MemoryFileSystem();
      fs.seed(QUEUE_DIR);
      fs.setAttributes(QUEUE_DIR, { uid: 0, mode: 0o755 });
      const refusal = await openQueue(fs).catch((caught: unknown) => caught) as Error;
      expect(refusal).toMatchObject({ code: 'EINSECURE', path: QUEUE_DIR });
      expect(refusal.message).toMatch(/owned by user 0/);
      fs.setAttributes(QUEUE_DIR, { mode: 0o2770, gid: 2000 });
      await expect(openQueue(fs)).rejects.toMatchObject({ code: 'EINSECURE' });
      await (await openQueue(fs, { trust: { groups: [2000] } })).close();
      fs.setAttributes(QUEUE_DIR, { mode: 0o777 });
      await expect(openQueue(fs, { trust: { groups: [2000] } })).rejects.toMatchObject({ code: 'EINSECURE' });
      await (await openQueue(fs, { trust: { everyone: true } })).close();
    });

    // Windows has ACLs, not an owner and mode bits; a directory inherits its parent's ACL
    test('open makes no ownership or mode check on Windows', async () => {
      const fs = new MemoryFileSystem({ platform: 'win32' });
      fs.seed(QUEUE_DIR);
      fs.setAttributes(QUEUE_DIR, { mode: 0o777, uid: 666 });
      await (await openQueue(fs)).close();
    });

    test('a directory the queue makes passes its own check', async () => {
      const fs = new MemoryFileSystem();
      await (await openQueue(fs)).close();
      expect(fs.modeOf(QUEUE_DIR)).toBe(0o700);
      await (await openQueue(fs)).close();
    });

    // The directory is resolved once and checked: repointing the link later changes nothing
    test('a queue directory given as a link is checked, and used, as the directory it points to', async () => {
      const fs = new MemoryFileSystem();
      const link = '/data/link';
      fs.seed(QUEUE_DIR);
      fs.seedLink(link, QUEUE_DIR);
      const queue = await openQueue(fs, { directory: link, paused: true });
      const elsewhere = '/data/elsewhere';
      fs.seed(elsewhere);
      await fs.unlink(link);
      fs.seedLink(link, elsewhere);
      await queue.add({ id: 1 });
      await queue.close();
      expect(await fs.readdir(QUEUE_DIR)).toEqual(['checkpoint']);
      expect(await fs.readdir(elsewhere)).toEqual([]);

      fs.setAttributes(elsewhere, { mode: 0o777 });
      await expect(openQueue(fs, { directory: link })).rejects.toMatchObject({ code: 'EINSECURE', path: resolve(elsewhere) });
    });

    // The exceptions a container or volume may need, each named by the user, and nothing more
    describe('trust', () => {
      const data = resolve(QUEUE_DIR, '..');

      test('each EINSECURE refusal points to the trust option', async () => {
        const fs = new MemoryFileSystem();
        fs.seed(data);
        fs.setAttributes(data, { uid: 2000, mode: 0o755 });
        const onPath = await openQueue(fs).catch((caught: unknown) => caught) as Error;
        fs.setAttributes(data, { uid: 1000 });
        fs.setAttributes(QUEUE_DIR, { uid: 2000 });
        const owner = await openQueue(fs).catch((caught: unknown) => caught) as Error;
        fs.setAttributes(QUEUE_DIR, { uid: 1000, mode: 0o770 });
        const mode = await openQueue(fs).catch((caught: unknown) => caught) as Error;
        for (const error of [onPath, owner, mode]) {
          expect(error).toMatchObject({ code: 'EINSECURE' });
          expect(error.message).toMatch(/the trust option/);
        }
      });

      // docker run -v $PWD/data:/data, as root; a service user's queue in a deploy user's tree
      test("trust.owners accepts a path through, or a directory, a listed user owns", async () => {
        const fs = new MemoryFileSystem({ uid: 0 });
        fs.seed(data);
        fs.setAttributes(data, { uid: 1000, mode: 0o755 });
        await expect(openQueue(fs)).rejects.toMatchObject({ code: 'EINSECURE', path: QUEUE_DIR });
        await expect(openQueue(fs, { trust: { owners: [2000] } })).rejects.toMatchObject({ code: 'EINSECURE' });
        await (await openQueue(fs, { trust: { owners: [1000] } })).close();
        fs.setAttributes(QUEUE_DIR, { uid: 1000 });
        await expect(openQueue(fs)).rejects.toMatchObject({ code: 'EINSECURE' });
        await (await openQueue(fs, { trust: { owners: [1000] } })).close();
      });

      // A user namespace shows the owners it doesn't map as 65534: host root's /home, in Flatpak
      test("trust.owners accepts a path through directories shown as 65534's, as a user namespace shows them", async () => {
        const fs = new MemoryFileSystem();
        fs.seed(data);
        fs.setAttributes(data, { uid: 65534, mode: 0o755 });
        await expect(openQueue(fs)).rejects.toMatchObject({ code: 'EINSECURE' });
        await (await openQueue(fs, { trust: { owners: [65534] } })).close();
      });

      // Kubernetes' fsGroup, with its default policy, makes a volume's directories 2770 on each mount
      test('trust.groups accepts a directory a listed group can write', async () => {
        const fs = new MemoryFileSystem();
        fs.seed(QUEUE_DIR);
        fs.setAttributes(QUEUE_DIR, { mode: 0o2770, gid: 2000 });
        await expect(openQueue(fs)).rejects.toMatchObject({ code: 'EINSECURE', path: QUEUE_DIR });
        await expect(openQueue(fs, { trust: { groups: [3000] } })).rejects.toMatchObject({ code: 'EINSECURE' });
        await (await openQueue(fs, { trust: { groups: [2000] } })).close();
        // Not the write permission of everyone else
        fs.setAttributes(QUEUE_DIR, { mode: 0o2772 });
        await expect(openQueue(fs, { trust: { groups: [2000] } })).rejects.toMatchObject({ code: 'EINSECURE' });
      });

      test("trust.groups accepts another user's link in a directory a listed group can write", async () => {
        const fs = new MemoryFileSystem();
        const shared = resolve('/shared');
        fs.seed(QUEUE_DIR);
        fs.seed(shared);
        fs.setAttributes(shared, { uid: 0, mode: 0o2775, gid: 2000 });
        fs.seedLink(join(shared, 'q'), QUEUE_DIR, 2001);
        await expect(openQueue(fs, { directory: join(shared, 'q') })).rejects.toMatchObject({ code: 'EINSECURE', path: join(shared, 'q') });
        await expect(openQueue(fs, { directory: join(shared, 'q'), trust: { groups: [3000] } })).rejects.toMatchObject({ code: 'EINSECURE' });
        await (await openQueue(fs, { directory: join(shared, 'q'), trust: { groups: [2000] } })).close();
      });

      // A Kubernetes emptyDir is 0777, with no sticky bit
      test('trust.everyone accepts directories every user can write, on the path and as the queue directory', async () => {
        const fs = new MemoryFileSystem();
        fs.seed(data);
        fs.setAttributes(data, { uid: 0, mode: 0o777 });
        await expect(openQueue(fs)).rejects.toMatchObject({ code: 'EINSECURE', path: QUEUE_DIR });
        await (await openQueue(fs, { trust: { everyone: true } })).close();
        // The emptyDir itself, which root owns, as the queue's directory
        const cache = resolve('/cache');
        fs.seed(cache);
        fs.setAttributes(cache, { uid: 0, mode: 0o777 });
        await expect(openQueue(fs, { directory: cache })).rejects.toMatchObject({ code: 'EINSECURE', path: cache });
        await (await openQueue(fs, { directory: cache, trust: { everyone: true } })).close();
        // Still not a directory another user owns
        fs.setAttributes(data, { uid: 2000 });
        await expect(openQueue(fs, { trust: { everyone: true } })).rejects.toMatchObject({ code: 'EINSECURE' });
        fs.setAttributes(cache, { uid: 2000 });
        await expect(openQueue(fs, { directory: cache, trust: { everyone: true } })).rejects.toMatchObject({ code: 'EINSECURE', path: cache });
      });

      test("trust.everyone accepts another user's link in a directory others can write", async () => {
        const fs = new MemoryFileSystem();
        const shared = resolve('/shared');
        fs.seed(QUEUE_DIR);
        fs.seed(shared);
        fs.setAttributes(shared, { uid: 0, mode: 0o777 });
        fs.seedLink(join(shared, 'q'), QUEUE_DIR, 2001);
        await expect(openQueue(fs, { directory: join(shared, 'q') })).rejects.toMatchObject({ code: 'EINSECURE' });
        await (await openQueue(fs, { directory: join(shared, 'q'), trust: { everyone: true } })).close();
      });

      test("trust.owners accepts a listed user's link in a directory every user can write", async () => {
        const fs = new MemoryFileSystem();
        const tmp = resolve('/tmp');
        fs.seed(QUEUE_DIR);
        fs.seed(tmp);
        fs.setAttributes(tmp, { uid: 0, mode: 0o1777 });
        fs.seedLink(join(tmp, 'q'), QUEUE_DIR, 2000);
        await expect(openQueue(fs, { directory: join(tmp, 'q') })).rejects.toMatchObject({ code: 'EINSECURE', path: join(tmp, 'q') });
        await (await openQueue(fs, { directory: join(tmp, 'q'), trust: { owners: [2000] } })).close();
      });
    });

    test('a link planted as checkpoint.tmp is replaced, and what it points to is left alone', async () => {
      const fs = new MemoryFileSystem();
      const victim = '/home/me/.ssh/authorized_keys';
      fs.seed(victim, 'precious');
      fs.seed(QUEUE_DIR);
      fs.seedLink(join(QUEUE_DIR, 'checkpoint.tmp'), victim);
      await (await openQueue(fs)).close();
      expect(fs.contents(victim)).toBe('precious');
    });

    // A FIFO would hang open, /dev/zero would fill the memory, and a link could point anywhere
    test.each(['checkpoint', 'journal.1.log', 'lock', lockName('ab'.repeat(16))])('open refuses a %s that is a FIFO or a link, as damage, and leaves it', async name => {
      for (const plant of ['fifo', 'link'] as const) {
        const fs = new MemoryFileSystem();
        await (await openQueue(fs)).close();
        const target = join(QUEUE_DIR, name);
        await fs.unlink(target).catch(() => undefined);
        if (plant === 'fifo')
          fs.seedFifo(target);
        else
          fs.seedLink(target, '/dev/zero');
        const before = await fs.readdir(QUEUE_DIR);
        await expect(openQueue(fs)).rejects.toMatchObject({ code: 'ECORRUPT', path: target });
        expect(await fs.readdir(QUEUE_DIR)).toEqual(before);
      }
    });
  });

  // The queue would treat any directory's files as its own, deleting or overwriting the ones
  // named like its own
  describe('directories that hold something else', () => {
    test('open refuses a directory with other files and no queue, and leaves it as it was', async () => {
      const fs = new MemoryFileSystem();
      fs.seed(join(QUEUE_DIR, 'notes.txt'), 'mine');
      fs.seed(join(QUEUE_DIR, 'checkpoint.tmp'), 'also mine');
      const error = await openQueue(fs).catch((caught: unknown) => caught) as Error;
      expect(error).toMatchObject({ code: 'ENOTQUEUE', path: QUEUE_DIR });
      expect(error.message).toContain('notes.txt');
      expect((await fs.readdir(QUEUE_DIR)).sort()).toEqual(['checkpoint.tmp', 'notes.txt']);
      expect(fs.contents(join(QUEUE_DIR, 'checkpoint.tmp'))).toBe('also mine');
    });

    // Checked before the lock is taken: taking it over would delete another program's file
    test('open refuses a directory with other files and a lock that is not its own, leaving the lock', async () => {
      const fs = new MemoryFileSystem();
      fs.seed(join(QUEUE_DIR, 'notes.txt'), 'mine');
      fs.seed(join(QUEUE_DIR, 'lock'), 'another program locks with this');
      await expect(openQueue(fs, {}, { lock: { sleep: () => Promise.resolve() } })).rejects.toMatchObject({ code: 'ENOTQUEUE' });
      expect(fs.contents(join(QUEUE_DIR, 'lock'))).toBe('another program locks with this');
    });

    // Finder and Explorer leave these in any folder they show; the queue never touches them
    // And git users keep a directory, empty but for one of the last three, in a repository
    test('open ignores .DS_Store, Thumbs.db, desktop.ini, .gitkeep, .keep and .gitignore in a new directory', async () => {
      const fs = new MemoryFileSystem();
      for (const name of ['.DS_Store', 'Thumbs.db', 'desktop.ini', '.gitkeep', '.keep', '.gitignore'])
        fs.seed(join(QUEUE_DIR, name), 'x');
      await (await openQueue(fs)).close();
    });

    test('open refuses a directory holding only a subdirectory', async () => {
      const fs = new MemoryFileSystem();
      fs.seed(join(QUEUE_DIR, 'sub'));
      await expect(openQueue(fs)).rejects.toMatchObject({ code: 'ENOTQUEUE' });
    });

    // A crash during the very first open, before the first checkpoint was in place, with its lock
    // as 0.1.0 named it, or as 1.0.0 does
    test.each(['lock', lockName('ab'.repeat(16))])('open accepts a directory holding only a %s and a checkpoint.tmp', async name => {
      const fs = new MemoryFileSystem();
      fs.seed(join(QUEUE_DIR, name),'1 ' + 'ab'.repeat(16) + '\n');
      fs.seed(join(QUEUE_DIR, 'checkpoint.tmp'), 'torn');
      const queue = await openQueue(fs);
      expect(queue.size()).toBe(0);
      await queue.close();
    });

    test('open accepts an empty directory, and a queue holding other files too', async () => {
      const fs = new MemoryFileSystem();
      fs.seed(QUEUE_DIR);
      await (await openQueue(fs)).close();
      fs.seed(join(QUEUE_DIR, 'README'), 'the queue for the mailer');
      await (await openQueue(fs)).close();
      expect(fs.contents(join(QUEUE_DIR, 'README'))).toBe('the queue for the mailer');
    });
  });
});
