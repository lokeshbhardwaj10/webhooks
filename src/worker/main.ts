import '../loadEnv.js';
import { Worker, type BackoffStrategy } from 'bullmq';
import { Redis } from 'ioredis';
import pino from 'pino';
import { config } from '../config.js';
import { closeDatabase, pool } from '../lib/db.js';
import { calculateBackoffMs } from '../lib/backoff.js';
import { closeRedis, deliveriesQueue } from '../lib/redis.js';
import { startSweeper } from '../lib/sweeper.js';
import {
  deliveryJobDataSchema,
  processDelivery,
  type DeliveryJobData,
} from './delivery.js';

const workerRedis = new Redis(config.REDIS_URL, { maxRetriesPerRequest: null });
const logger = pino({ level: config.LOG_LEVEL });
const workerHeartbeatKey = 'webhook:worker:ready';
const backoffStrategy: BackoffStrategy = (attemptsMade, _type, _error, job) => {
  const data = deliveryJobDataSchema.safeParse(job?.data);
  return data.success && data.data.retryDelayMs !== undefined
    ? data.data.retryDelayMs
    : calculateBackoffMs(Math.max(1, attemptsMade));
};

const worker = new Worker<DeliveryJobData>(
  'deliveries',
  async (job) => {
    const parsed = deliveryJobDataSchema.safeParse(job.data);
    if (!parsed.success) throw new Error('Invalid delivery job data');
    await processDelivery(job, logger);
  },
  {
    connection: workerRedis,
    concurrency: config.WORKER_CONCURRENCY,
    settings: { backoffStrategy },
  },
);

const heartbeatTimer = setInterval(() => {
  void workerRedis
    .set(workerHeartbeatKey, String(process.pid), 'EX', 15)
    .catch((error: unknown) => {
      logger.error({ err: error }, 'Failed to update worker heartbeat');
    });
}, 5_000);
heartbeatTimer.unref();
void worker
  .waitUntilReady()
  .then(() =>
    workerRedis.set(workerHeartbeatKey, String(process.pid), 'EX', 15),
  )
  .catch((error: unknown) => {
    logger.error({ err: error }, 'Delivery worker failed to become ready');
  });

worker.on('failed', async (job, error) => {
  logger.error(
    { deliveryId: job?.data.deliveryId, err: error },
    'Delivery job failed',
  );
  if (job && job.attemptsMade >= config.RETRY_ATTEMPTS) {
    try {
      await pool.query(
        `UPDATE deliveries SET status = 'dead', next_attempt_at = NULL, last_error = $2
         WHERE id = $1 AND status = 'pending'`,
        [job.data.deliveryId, error.message.slice(0, 1000)],
      );
    } catch (databaseError) {
      logger.error(
        { err: databaseError },
        'Failed to mark exhausted delivery dead',
      );
    }
  }
});

const stopSweeper = startSweeper(pool, deliveriesQueue, logger);
let shuttingDown = false;
async function shutdown(signal: string): Promise<void> {
  if (shuttingDown) return;
  shuttingDown = true;
  logger.info({ signal }, 'Stopping delivery worker');
  clearInterval(heartbeatTimer);
  stopSweeper();
  await worker.close();
  await workerRedis.del(workerHeartbeatKey);
  await Promise.all([closeDatabase(), closeRedis(), workerRedis.quit()]);
}

process.once('SIGTERM', () => void shutdown('SIGTERM'));
process.once('SIGINT', () => void shutdown('SIGINT'));
