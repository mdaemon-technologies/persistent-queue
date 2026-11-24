'use strict';
/**
 * The thread lock test, shared by the smoke suite and Vitest (src/lock.threads.test.ts): a worker
 * thread, which has this process's pid but its own globals, must not open a directory this
 * thread has open.
 *
 * Plain JavaScript on purpose: keep it to syntax and APIs Node 20.0 has.
 */
const assert = require('node:assert/strict');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const { Worker } = require('node:worker_threads');

/**
 * Opens the directory in a worker thread running the built bundle, and closes it again.
 *
 * @param {string} directory - The queue's directory.
 * @param {'import' | 'require'} flavor - How the thread loads the bundle.
 * @returns {Promise<string>} 'opened', or the code of the error open rejected with.
 */
function openInThread(directory, flavor) {
  return new Promise((resolve, reject) => {
    const worker = new Worker(path.join(__dirname, 'thread-child.cjs'), { workerData: { directory, flavor } });
    worker.once('message', resolve);
    worker.once('error', reject);
    worker.once('exit', (code) => reject(new Error(`the thread exited (${code}) without an answer`)));
  });
}

/**
 * Opens a queue in this thread, then checks that another thread is refused it while it is open,
 * and can open it once it is closed.
 *
 * @param {{ open: Function }} PersistentQueue - The class this thread opens the directory with.
 * @param {'import' | 'require'} flavor - How the other thread loads the bundle.
 * @returns {Promise<void>} Settles once the checks have finished.
 */
async function threadLockCheck(PersistentQueue, flavor) {
  const directory = fs.mkdtempSync(path.join(os.tmpdir(), 'pq-thread-'));
  try {
    const queue = await PersistentQueue.open({ directory });
    try {
      assert.equal(await openInThread(directory, flavor), 'ELOCKED', 'another thread of this process is refused the directory');
    } finally {
      await queue.close();
    }
    assert.equal(await openInThread(directory, flavor), 'opened', 'once it is closed, another thread opens it');
  } finally {
    fs.rmSync(directory, { recursive: true, force: true });
  }
}

module.exports = { threadLockCheck };
