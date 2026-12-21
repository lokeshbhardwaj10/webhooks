import { z } from 'zod';

const envSchema = z.object({
  DATABASE_URL: z
    .string()
    .url()
    .default('postgres://postgres:postgres@localhost:5432/webhooks'),
  REDIS_URL: z.string().url().default('redis://localhost:6379'),
  LOG_LEVEL: z
    .enum(['trace', 'debug', 'info', 'warn', 'error', 'fatal', 'silent'])
    .default('info'),
  PORT: z.coerce.number().int().min(1).max(65535).default(3000),
  HOST: z.string().default('0.0.0.0'),
  WORKER_CONCURRENCY: z.coerce.number().int().min(1).max(1000).default(20),
  RETRY_ATTEMPTS: z.coerce.number().int().min(1).default(8),
  RETRY_BASE_MS: z.coerce.number().int().min(1).default(10_000),
  RETRY_MAX_MS: z.coerce.number().int().min(1).default(21_600_000),
  JWT_SECRET: z.string().min(32),
  JWT_EXPIRES_IN: z.string().default('24h'),
  NODE_ENV: z
    .enum(['development', 'test', 'production'])
    .default('development'),
  ALLOW_LOCAL_ENDPOINTS: z
    .enum(['true', 'false'])
    .default('false')
    .transform((value) => value === 'true'),
});

export const config = envSchema.parse(process.env);
