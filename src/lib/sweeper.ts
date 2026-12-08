import { config } from '../config.js';

interface PendingDelivery {
  id: string;
}

export interface SweepJob {
  getState(): Promise<string>;
  remove(): Promise<void>;
}

export interface SweepDatabase {
  query(sql: string): Promise<{ rows: PendingDelivery[] }>;
}

export interface SweepQueue {
  getJob(jobId: string): Promise<SweepJob | undefined>;
  add(
    name: 'deliver',
    data: { deliveryId: string },
    options: { jobId: string },
  ): Promise<unknown>;
}

interface SweepLogger {
  error(object: Record<string, unknown>, message: string): void;
}

const activeStates = new Set([
  'active',
  'waiting',
  'delayed',
  'paused',
  'waiting-children',
]);

export async function sweepPendingDeliveries(
  database: SweepDatabase,
  queue: SweepQueue,
): Promise<number> {
  const result = await database.query(
    `SELECT id FROM deliveries
     WHERE status = 'pending' AND (next_attempt_at IS NULL OR next_attempt_at <= now())
     ORDER BY next_attempt_at NULLS FIRST
     LIMIT 500`,
  );
  let enqueued = 0;
  for (const delivery of result.rows) {
    const job = await queue.getJob(delivery.id);
    if (job) {
      const state = await job.getState();
      if (activeStates.has(state)) continue;
      await job.remove();
    }
    await queue.add(
      'deliver',
      { deliveryId: delivery.id },
      { jobId: delivery.id },
    );
    enqueued += 1;
  }
  return enqueued;
}

export function startSweeper(
  database: SweepDatabase,
  queue: SweepQueue,
  logger: SweepLogger,
): () => void {
  const timer = setInterval(() => {
    void sweepPendingDeliveries(database, queue).catch((error: unknown) => {
      logger.error({ err: error }, 'Delivery sweeper failed');
    });
  }, config.SWEEPER_INTERVAL_MS);
  timer.unref();
  return () => clearInterval(timer);
}
