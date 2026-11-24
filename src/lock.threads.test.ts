// Opens a queue in this thread, then the same directory in a worker thread running the built
// bundle, which has this process's pid but its own globals. The same check runs on Node 20 in the
// smoke suite (smoke/threads.cjs). Reads dist/, so run `npm run build` first.
import { createRequire } from 'node:module';
import { PersistentQueue } from './persistentQueue';

const { threadLockCheck } = createRequire(import.meta.url)('../smoke/threads.cjs') as {
  threadLockCheck: (queue: unknown, flavor: 'import' | 'require') => Promise<void>;
};

describe('another thread of this process', () => {
  test.each(['import', 'require'] as const)('is refused a directory this thread has open (bundle loaded by %s)', async flavor => {
    await threadLockCheck(PersistentQueue, flavor);
  }, 30000);
});
