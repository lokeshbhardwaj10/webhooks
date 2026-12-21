import { pool } from './db.js';
import { deliveriesQueue, enqueueDelivery } from './redis.js';

export async function sweepPendingDeliveries(): Promise<number> {
  const overdue = await pool.query<{ id: string }>(
    `SELECT id FROM deliveries
     WHERE status = 'pending'
       AND (next_attempt_at IS NULL OR next_attempt_at <= now())
     ORDER BY created_at, id
     LIMIT 500`,
  );

  let enqueued = 0;
  for (const delivery of overdue.rows) {
    const existing = await deliveriesQueue.getJob(delivery.id);
    if (existing) continue;
    await enqueueDelivery(delivery.id);
    enqueued += 1;
  }
  return enqueued;
}

interface SweeperLogger {
  error(object: Record<string, unknown>, message: string): void;
}

export function startPendingDeliverySweeper(
  intervalMs = 5_000,
  logger?: SweeperLogger,
): {
  stop(): void;
} {
  const timer = setInterval(() => {
    void sweepPendingDeliveries().catch((error: unknown) => {
      logger?.error({ err: error }, 'Pending delivery sweep failed');
    });
  }, intervalMs);
  timer.unref();
  return {
    stop(): void {
      clearInterval(timer);
    },
  };
}
