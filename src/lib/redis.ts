import { Queue } from 'bullmq';
import { Redis } from 'ioredis';
import { config } from '../config.js';

export const redis = new Redis(config.REDIS_URL, {
  maxRetriesPerRequest: null,
});

export const deliveriesQueue = new Queue('deliveries', {
  connection: redis,
  defaultJobOptions: {
    attempts: config.RETRY_ATTEMPTS,
    backoff: { type: 'custom' },
    removeOnComplete: true,
    removeOnFail: true,
  },
});

export async function enqueueDelivery(deliveryId: string): Promise<void> {
  await deliveriesQueue.add(
    'deliver',
    { deliveryId },
    { jobId: deliveryId },
  );
}

export async function closeRedis(): Promise<void> {
  await deliveriesQueue.close();
  await redis.quit();
}
