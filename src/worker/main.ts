import '../loadEnv.js';
import { Worker, type BackoffStrategy } from 'bullmq';
import { Redis } from 'ioredis';
import pino from 'pino';
import { config } from '../config.js';
import { closeDatabase } from '../lib/db.js';
import { calculateBackoffMs } from '../lib/backoff.js';
import { closeRedis } from '../lib/redis.js';
import { startPendingDeliverySweeper } from '../lib/sweeper.js';
import {
  deliveryJobDataSchema,
  markDeliveryExhausted,
  processDelivery,
  type DeliveryJobData,
} from './delivery.js';

const workerRedis = new Redis(config.REDIS_URL, { maxRetriesPerRequest: null });
const logger = pino({ level: config.LOG_LEVEL });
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

const sweeper = startPendingDeliverySweeper(5_000, logger);

void worker
  .waitUntilReady()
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
      await markDeliveryExhausted(job.data.deliveryId, error.message);
    } catch (databaseError) {
      logger.error(
        { err: databaseError },
        'Failed to mark exhausted delivery dead',
      );
    }
  }
});

let shuttingDown = false;
async function shutdown(signal: string): Promise<void> {
  if (shuttingDown) return;
  shuttingDown = true;
  logger.info({ signal }, 'Stopping delivery worker');
  sweeper.stop();
  await worker.close();
  await Promise.all([closeDatabase(), closeRedis(), workerRedis.quit()]);
}

process.once('SIGTERM', () => void shutdown('SIGTERM'));
process.once('SIGINT', () => void shutdown('SIGINT'));
