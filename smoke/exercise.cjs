'use strict';
/**
 * Smoke checks for the built bundles, shared by the smoke.test.* files.
 *
 * The package supports Node 20 and later. These checks run on every supported
 * Node version with nothing but node:test, node:assert and the runtime
 * dependencies, so they need no TypeScript and no toolchain, and they can run
 * where the toolchain can't. src/moduleLoading.test.ts pins down the bundles'
 * shape in detail; these check that each bundle loads and works.
 *
 * Plain JavaScript on purpose: keep it to syntax and APIs Node 20.0 has.
 */
const assert = require('node:assert/strict');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const { killAndCheck } = require('./kill.cjs');
const { threadLockCheck } = require('./threads.cjs');

/**
 * Runs every check against the package's exports as one bundle provides them.
 *
 * @param {Record<string, unknown>} api - The module as a consumer receives it.
 * @param {'import' | 'require'} flavor - How the bundle was loaded, for the child process the kill test starts.
 * @returns {Promise<void>} Settles once the checks have finished.
 */
async function exercise(api, flavor) {
  assert.equal(api.FORMAT_VERSION, 2, 'the on-disk format version');
  assert.equal(api.default, api.PersistentQueue, 'the class is the default export and a named one');
  runtimeDependency();
  await roundTrip(api.PersistentQueue);
  // A process running this bundle, killed while adding, loses no add it reported
  await killAndCheck(api.PersistentQueue, flavor);
  // A worker thread has this process's pid but its own globals; it must not share the directory
  await threadLockCheck(api.PersistentQueue, flavor);
}

/**
 * Opens a queue in a temp directory, adds items, closes it, then reopens it to process them:
 * the storage, the recovery and the worker, on this Node version's file system.
 *
 * @param {Function} PersistentQueue - The class from the bundle.
 * @returns {Promise<void>} Settles once the checks have finished.
 */
async function roundTrip(PersistentQueue) {
  const directory = fs.mkdtempSync(path.join(os.tmpdir(), 'pq-smoke-'));
  try {
    const processed = [];
    const worker = (item) => { processed.push(item.id); };
    const first = await PersistentQueue.open({ directory, worker, paused: true });
    assert.equal(await first.add({ id: 1, when: new Date(0) }), true, 'add resolves once on disk');
    assert.deepEqual(await first.addMany([{ id: 2 }, { id: 3 }]), [true, true]);
    assert.deepEqual(first.getQueue()[2], { id: 1, when: '1970-01-01T00:00:00.000Z' }, 'items are stored as JSON');
    await first.close();

    const second = await PersistentQueue.open({ directory, worker });
    await second.onIdle();
    await second.close();
    assert.deepEqual(processed.sort(), [1, 2, 3], 'the reopened queue processes what the first one held');

    const third = await PersistentQueue.open({ directory, worker, paused: true });
    assert.equal(third.size(), 0, 'processed items are not run again');
    await third.close();
    assert.deepEqual(fs.readdirSync(directory).sort(), ['checkpoint'], 'close leaves only the checkpoint');
  } finally {
    fs.rmSync(directory, { recursive: true, force: true });
  }
}

/** The bundles import @mdaemon/process-queue at runtime, so it must be installed and load. */
function runtimeDependency() {
  const ProcessQueue = require('@mdaemon/process-queue');
  assert.equal(typeof ProcessQueue, 'function', '@mdaemon/process-queue is installed');
  const queue = new ProcessQueue();
  assert.equal(typeof queue.serialize().itemState, 'object', 'version 3.1 or later, with itemState');
}

module.exports = { exercise };
