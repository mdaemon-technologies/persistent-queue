'use strict';
// The worker thread of smoke/threads.cjs. It loads the built bundle by `import` or `require()`,
// opens the queue directory it is given, closes it, and reports 'opened', or the code of the
// error open rejected with.
//
// Plain JavaScript on purpose: keep it to syntax and APIs Node 20.0 has.
const { parentPort, workerData } = require('node:worker_threads');

async function main() {
  const { directory, flavor } = workerData;
  const api = flavor === 'require' ? require('@mdaemon/persistent-queue') : await import('@mdaemon/persistent-queue');
  try {
    const queue = await api.PersistentQueue.open({ directory });
    await queue.close();
    return 'opened';
  } catch (error) {
    return String(error.code);
  }
}

main().then((answer) => parentPort.postMessage(answer), (error) => parentPort.postMessage(`failed: ${error.stack}`));
