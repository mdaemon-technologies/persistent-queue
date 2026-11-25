// An ES module consumer. It imports the package by name, so TypeScript resolves the
// declarations through package.json's "exports" (self-reference), as a consumer's would.
import PersistentQueueClass, { FORMAT_VERSION, PersistentQueue, type DirectoryTrust, type Lease, type PersistentQueueEvents, type PersistentQueueOptions, type TornWrite } from '@mdaemon/persistent-queue';

// The default export and the named one are the same class
const same: typeof PersistentQueue = PersistentQueueClass;

interface Job {
  id: string;
  payload: { to: string };
}

const options: PersistentQueueOptions<Job> = {
  directory: './jobs',
  worker: async job => { job.payload.to.toUpperCase(); },
  maxRetries: 3,
  retryDelay: attempt => attempt * 1000,
  processingTimeout: 30000,
  trust: { owners: [1000, 65534], groups: [2000], everyone: false },
};

async function use(): Promise<void> {
  const queue: PersistentQueue<Job> = await PersistentQueueClass.open(options);
  const added: boolean = await queue.add({ id: 'a', payload: { to: 'x' } });
  const results: boolean[] = await queue.addMany([{ id: 'b', payload: { to: 'y' } }]);
  const removed: boolean = await queue.remove('a');
  const queued: Job[] = queue.getQueue();
  const running: Job[] = queue.getInProcess();
  const dead: Job[] = queue.getDeadLetterQueue();
  const size: number = queue.size();
  const has: boolean = queue.has('b');
  queue.on('added', job => job.payload.to);
  queue.on('failed', (job, error) => error.message + job.id);
  queue.once('drain', () => undefined);
  queue.on('fatal', error => error);
  queue.on('compactionError', error => error);
  queue.on('tornWrite', torn => `${torn.file} ${torn.offset + torn.bytes}`);
  const torn: TornWrite = { file: 'journal.0.log', offset: 0, bytes: 1 };
  const trust: DirectoryTrust = { owners: [0] };
  void [torn, trust];
  const handler: PersistentQueueEvents<Job>['processing'] = () => undefined;
  queue.off('processing', handler);
  queue.pause();
  queue.resume();
  await queue.onIdle();
  await queue.clear();
  await queue.clearDeadLetterQueue();
  await queue.compact();
  await queue.close();
  void [added, results, removed, queued, running, dead, size, has];

  // The pull API
  const lease: Lease<Job> | undefined = await queue.take();
  const leases: Lease<Job>[] = await queue.takeMany(5);
  const first = leases[0];
  const job: Job = first.item;
  const acked: boolean = await first.ack();
  const released: boolean = await first.release();
  void [lease, job, acked, released];
  // @ts-expect-error a lease's item is read-only
  first.item = { id: 'x', payload: { to: 'y' } };

  // These must stay errors, so the declarations cannot silently decay to `any`.
  // @ts-expect-error an item needs every field of its type
  await queue.add({ id: 'c' });
  // @ts-expect-error not an event
  queue.on('nope', () => undefined);
  // @ts-expect-error an 'added' handler gets a Job
  queue.on('added', (job: number) => job);
  // A queue without a worker is pull-only
  await PersistentQueueClass.open<Job>({ directory: './jobs' });
  // @ts-expect-error so is the directory
  await PersistentQueueClass.open<Job>({ worker: () => undefined });
  // @ts-expect-error trusted owners are user ids
  await PersistentQueueClass.open<Job>({ directory: './jobs', trust: { owners: ['root'] } });
  // @ts-expect-error trust.everyone is a boolean
  await PersistentQueueClass.open<Job>({ directory: './jobs', trust: { everyone: 'yes' } });
  // @ts-expect-error a tornWrite handler gets a TornWrite
  queue.on('tornWrite', (torn: string) => torn);
  // onListenerError hears about the queue's own events too
  const reported: Parameters<NonNullable<PersistentQueueOptions<Job>['onListenerError']>>[1] = 'fatal';
  // A union of event names takes a handler for any of their arguments
  const either = 'added' as 'added' | 'fatal';
  queue.on(either, (...args: unknown[]) => void args);
  // @ts-expect-error not one that handles only one of them
  queue.on(either, (job: Job) => job);
  void reported;
  // @ts-expect-error the tests' way in is not part of the API
  await PersistentQueueClass._open(options, {});
}

const format: 2 = FORMAT_VERSION;
// @ts-expect-error the format version is a number
const formatName: string = FORMAT_VERSION;

export { format, formatName, same, use };
