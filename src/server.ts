import './loadEnv.js';
import { createApp } from './api/app.js';
import { config } from './config.js';
import { closeDatabase } from './lib/db.js';
import { closeRedis } from './lib/redis.js';

const app = await createApp();

try {
  await app.listen({ host: config.HOST, port: config.PORT });
} catch (error) {
  app.log.error({ err: error }, 'Failed to start API server');
  await Promise.all([closeDatabase(), closeRedis()]);
  process.exitCode = 1;
}

const shutdown = async (signal: string): Promise<void> => {
  app.log.info({ signal }, 'Shutting down API server');
  await app.close();
  await Promise.all([closeDatabase(), closeRedis()]);
};

process.once('SIGTERM', () => void shutdown('SIGTERM'));
process.once('SIGINT', () => void shutdown('SIGINT'));
