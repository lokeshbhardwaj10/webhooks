import { Queue } from 'bullmq';
import { Redis } from 'ioredis';
import { config } from '../config.js';

const enqueueTimeoutMs = 3_000;

export const redis = new Redis(config.REDIS_URL, {
  maxRetriesPerRequest: 1,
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
  let timeout: ReturnType<typeof setTimeout> | undefined;
  try {
    await Promise.race([
      deliveriesQueue.add(
        'deliver',
        { deliveryId },
        { jobId: deliveryId },
      ),
      new Promise<never>((_resolve, reject) => {
        timeout = setTimeout(
          () => reject(new Error('Delivery queue enqueue timed out')),
          enqueueTimeoutMs,
        );
      }),
    ]);
  } finally {
    if (timeout) clearTimeout(timeout);
  }
}

export async function closeRedis(): Promise<void> {
  await deliveriesQueue.close();
  await redis.quit();
}
