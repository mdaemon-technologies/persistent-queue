'use strict';
/**
 * The kill test, shared by the smoke suite and Vitest (src/crash.process.test.ts): a child process
 * running the built bundle adds items until it is killed, and every add it reported must survive.
 *
 * Plain JavaScript on purpose: keep it to syntax and APIs Node 20.0 has.
 */
const assert = require('node:assert/strict');
const { spawn } = require('node:child_process');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');

/**
 * Runs smoke/crash-child.mjs until it has reported at least `minimum` adds, then kills it, after a
 * random delay so the kill falls anywhere: mid-write, mid-fsync, mid-compaction.
 *
 * @param {string} directory - The queue's directory.
 * @param {'import' | 'require'} flavor - How the child loads the bundle.
 * @param {number} first - The first id the child adds.
 * @param {number} [minimum] - How many adds to wait for before killing.
 * @returns {Promise<number[]>} The ids whose adds the child reported resolved.
 */
function runAndKill(directory, flavor, first, minimum = 40) {
  return new Promise((resolve, reject) => {
    const child = spawn(process.execPath, [path.join(__dirname, 'crash-child.mjs'), directory, flavor, String(first)], {
      stdio: ['ignore', 'pipe', 'pipe'],
    });
    const ids = [];
    let pending = '';
    let errors = '';
    let killing = false;
    child.stdout.setEncoding('utf8');
    child.stdout.on('data', (chunk) => {
      pending += chunk;
      const lines = pending.split('\n');
      pending = lines.pop();
      for (const line of lines) {
        const match = /^added (\d+)$/.exec(line.trim());
        if (match)
          ids.push(Number(match[1]));
      }
      if (!killing && ids.length >= minimum) {
        killing = true;
        setTimeout(() => child.kill('SIGKILL'), Math.floor(Math.random() * 30));
      }
    });
    child.stderr.on('data', (chunk) => { errors += chunk; });
    child.on('error', reject);
    // 'close', not 'exit': every line the child wrote before it died has been read by then
    child.on('close', (code, signal) => {
      if (killing)
        resolve(ids);
      else
        reject(new Error(`the child exited by itself (${code ?? signal}): ${errors}`));
    });
  });
}

/**
 * Kills a child in the middle of adding, twice on the same directory, and checks after each kill
 * that the queue reopens with every add the child reported. The second round starts from a
 * directory the first one already recovered.
 *
 * @param {{ open: Function }} PersistentQueue - The class to reopen the directory with.
 * @param {'import' | 'require'} flavor - How the child loads the bundle.
 * @returns {Promise<void>} Settles once the checks have finished.
 */
async function killAndCheck(PersistentQueue, flavor) {
  const directory = fs.mkdtempSync(path.join(os.tmpdir(), 'pq-kill-'));
  try {
    for (let round = 1; round <= 2; round++) {
      const reported = await runAndKill(directory, flavor, round * 1000000);
      const queue = await PersistentQueue.open({ directory, worker: () => undefined, paused: true, maxSize: Infinity });
      const held = new Set(queue.getQueue().map((item) => item.id));
      await queue.close();
      for (const id of reported)
        assert.ok(held.has(id), `the add of ${id} resolved before the kill, so it must survive`);
    }
  } finally {
    fs.rmSync(directory, { recursive: true, force: true });
  }
}

module.exports = { killAndCheck, runAndKill };
