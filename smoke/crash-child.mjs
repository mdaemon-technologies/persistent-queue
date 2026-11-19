// The process the kill tests kill. It loads the built bundle by `import` or `require()`, opens a
// queue paused (so every item stays queued), and adds items until it is killed, compacting now
// and then. It prints "added <id>" only after each add has resolved, so every id it prints must
// survive the kill.
//
// Usage: node crash-child.mjs <directory> <import|require> <first id>
// Plain JavaScript on purpose: keep it to syntax and APIs Node 20.0 has.
import { createRequire } from 'node:module';

const [directory, flavor, first] = process.argv.slice(2);

// The parent kills it within seconds. Should the parent die first, this must not run on and fill
// the disk: it gives up after a minute, or 20,000 adds.
setTimeout(() => process.exit(2), 60000);
const LAST = Number(first) + 20000;
const api = flavor === 'require'
  ? createRequire(import.meta.url)('@mdaemon/persistent-queue')
  : await import('@mdaemon/persistent-queue');

const queue = await api.PersistentQueue.open({
  directory,
  worker: () => undefined,
  paused: true,
  maxSize: Infinity,
});

for (let id = Number(first); id < LAST; id++) {
  await queue.add({ id, payload: 'x'.repeat(100) });
  process.stdout.write(`added ${id}\n`);
  if (id % 25 === 0)
    await queue.compact();
}
process.exit(3);
