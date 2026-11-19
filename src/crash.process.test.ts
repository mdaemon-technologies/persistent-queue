// Kills a real process that runs the built bundle in the middle of adding, and checks that every
// add it reported survived. The same check runs on Node 20 in the smoke suite (smoke/kill.cjs).
// Reads dist/, so run `npm run build` first.
import { createRequire } from 'node:module';
import { PersistentQueue } from './persistentQueue';

const { killAndCheck } = createRequire(import.meta.url)('../smoke/kill.cjs') as {
  killAndCheck: (queue: unknown, flavor: 'import' | 'require') => Promise<void>;
};

describe('a process killed while adding', () => {
  test.each(['import', 'require'] as const)('loses no add it reported (bundle loaded by %s)', async flavor => {
    await killAndCheck(PersistentQueue, flavor);
  }, 60000);
});
