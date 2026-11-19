// The ES module entry, resolved through package.json's "exports" -> "import".
import test from 'node:test';
import assert from 'node:assert/strict';
import { createRequire } from 'node:module';
import { fileURLToPath } from 'node:url';
import * as api from '@mdaemon/persistent-queue';
import smoke from './exercise.cjs';

const require = createRequire(import.meta.url);

test('import loads dist/persistentQueue.mjs', async () => {
  // import.meta.resolve needs a flag before Node 20.6; the import above has
  // already resolved either way, so this only pins down which file it chose.
  if (typeof import.meta.resolve === 'function') {
    assert.equal(
      fileURLToPath(import.meta.resolve('@mdaemon/persistent-queue')),
      fileURLToPath(new URL('../dist/persistentQueue.mjs', import.meta.url))
    );
  }
  // Named exports in both bundles: import and require() give the same names
  assert.deepEqual(Object.keys(api).sort(), Object.keys(require('@mdaemon/persistent-queue')).sort());
  await smoke.exercise(api, 'import');
});
