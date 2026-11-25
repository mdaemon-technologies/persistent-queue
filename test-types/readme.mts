// The README's TypeScript examples, each in its own function, type-checked against the built
// declarations by src/typescript.test.ts. src/docs.test.ts checks that every README block is here,
// so keep them in step: change an example in both places.
import PersistentQueue from '@mdaemon/persistent-queue';

// What the examples assume. The fixtures compile without Node's types, so process is declared too.
interface Email { id: string; to: string; body: string }
declare function send(email: Email): Promise<void>;
declare function alreadySent(id: string): Promise<boolean>;
declare function markSent(id: string): Promise<void>;
declare function tooBusy(email: Email): void;
declare function run(job: { id: string; priority: number }): Promise<void>;
declare function sleep(ms: number): Promise<void>;
declare const queue: PersistentQueue<Email>;
declare const email: Email;
declare const batch: Email[];
declare const process: { once(event: string, listener: () => void): void; exit(code?: number): never };

export async function usage(): Promise<void> {
  interface Email { id: string; to: string; body: string }

  const queue = await PersistentQueue.open<Email>({
    directory: './data/emails',
    worker: async email => { await send(email); },
    concurrency: 4,
    maxRetries: 5,
    retryDelay: attempt => 1000 * 2 ** attempt,
    processingTimeout: 60_000,
  });

  await queue.add({ id: 'welcome-42', to: 'a@example.com', body: 'Hi' });  // resolves once it's on disk
  await queue.close();  // waits for running workers, saves a checkpoint, releases the directory
}

export function shutdown(): void {
  process.once('SIGTERM', () => {
    // close() waits for running workers before it saves the checkpoint
    queue.close().then(() => process.exit(0), error => {
      console.error('Closing the queue failed; its journal still holds everything', error);
      process.exit(1);
    });
  });
}

export function fatal(): void {
  queue.on('fatal', error => {
    console.error('The disk failed, so the queue stopped', error);
    // The queue closes itself. Exit once it has, and let a supervisor restart the process: the
    // next open recovers everything that reached the disk.
    void queue.close().finally(() => process.exit(1));
  });
}

export const idempotent = async (email: Email): Promise<void> => {
  const worker = async (email: Email) => {
    // At-least-once: a crash after send() but before the queue records the completion sends it again
    if (await alreadySent(email.id))
      return;
    await send(email);
    await markSent(email.id);
  };
  await worker(email);
};

export function retries(): unknown {
  const options = {
    maxRetries: 10,
    // 2 s, 4 s, 8 s ... capped at 5 minutes; retry counts and times survive a restart
    retryDelay: (attempt: number) => Math.min(300_000, 1000 * 2 ** attempt),
  };
  return options;
}

export async function deadLetters(): Promise<void> {
  const dead = queue.getDeadLetterQueue();
  // Queue them first: a crash before the clear leaves them queued and dead, never lost
  const requeued = await queue.addMany(dead);
  // false means that id is already in process or awaiting a retry
  if (requeued.every(Boolean))
    await queue.clearDeadLetterQueue();
}

export async function backpressure(): Promise<void> {
  // With overflowStrategy: 'drop-newest', a full queue refuses new items rather than throw.
  // add() is also false for an id already in process or awaiting a retry.
  if (!(await queue.add(email)))
    tooBusy(email);
}

export async function priority(): Promise<void> {
  interface Job { id: string; priority: number }

  const jobs = await PersistentQueue.open<Job>({
    directory: './data/jobs',
    worker: async job => { await run(job); },
    // Lower first; equal priorities keep their arrival order
    comparator: (a, b) => a.priority - b.priority,
  });
  await jobs.close();
}

export async function throughput(): Promise<void> {
  // One fsync for the whole batch, rather than one per awaited add
  await queue.addMany(batch);
  // Concurrent adds share one too
  await Promise.all(batch.map(email => queue.add(email)));
}

export async function drain(): Promise<void> {
  await queue.onIdle();  // rejects if the queue closes or fails first
  await queue.close();
}

export async function consumer(): Promise<void> {
  const emails = await PersistentQueue.open<Email>({ directory: './data/emails', processingTimeout: 60_000 });
  for (;;) {
    const lease = await emails.take();
    if (!lease) {
      await sleep(1000);
      continue;
    }
    try {
      await send(lease.item);
      await lease.ack();
    } catch {
      // Back in the queue to be taken again; release() counts no failure, so there is no backoff
      await lease.release();
    }
  }
}

export async function batching(): Promise<void> {
  // Slow: an fsync per email
  for (const email of batch)
    await queue.add(email);

  // Fast: the emails share their fsyncs
  await queue.addMany(batch);
}

export async function containers(): Promise<PersistentQueue<Email>> {
  // In a pod whose securityContext has fsGroup: 2000
  const emails = await PersistentQueue.open<Email>({
    directory: '/var/lib/app/queue',
    worker: send,
    trust: { groups: [2000] },
  });
  return emails;
}
