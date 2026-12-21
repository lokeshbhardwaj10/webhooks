import { createServer, type Server } from 'node:http';
import { Worker } from 'bullmq';
import { Redis } from 'ioredis';
import { GenericContainer } from 'testcontainers';
import { PostgreSqlContainer } from '@testcontainers/postgresql';
import type { FastifyInstance } from 'fastify';
import request from 'supertest';
import { jest } from '@jest/globals';
import { z } from 'zod';

interface Runtime {
  app: FastifyInstance;
  pool: typeof import('../src/lib/db.js').pool;
  closeDatabase: typeof import('../src/lib/db.js').closeDatabase;
  closeRedis: typeof import('../src/lib/redis.js').closeRedis;
}

describe('webhook service integration', () => {
  let postgres: Awaited<ReturnType<PostgreSqlContainer['start']>>;
  let redisContainer: Awaited<ReturnType<GenericContainer['start']>>;
  let runtime: Runtime;
  let worker: Worker;
  let workerRedis: Redis;
  let receiver: Server;
  let apiUrl: string;
  let receiverUrl: string;
  let receiverCount = 0;
  let receiverFail = false;
  let firstResponseStatusByPath: Record<string, number> = {};
  let responseStatusByPath: Record<string, number> = {};
  let pathRequestCounts = new Map<string, number>();
  let holdRetryBackoff = false;
  let releaseRetryBackoff: (() => void) | undefined;

  async function register(email: string, organizationName: string) {
    const response = await request(apiUrl)
      .post('/v1/auth/register')
      .send({ email, password: 'password123', organizationName });
    expect(response.status).toBe(201);
    expect(response.body).not.toHaveProperty('password_hash');
    return z
      .object({
        token: z.string(),
        tenant: z.object({ id: z.string().uuid(), name: z.string() }),
      })
      .parse(response.body);
  }

  async function waitForStatus(
    deliveryId: string,
    statuses: string[],
    timeoutMs = 15_000,
  ): Promise<{ status: string; attempt_count: number }> {
    const deadline = Date.now() + timeoutMs;
    while (Date.now() < deadline) {
      const result = await runtime.pool.query<{ status: string; attempt_count: number }>(
        'SELECT status, attempt_count FROM deliveries WHERE id = $1',
        [deliveryId],
      );
      const delivery = result.rows[0];
      if (delivery && statuses.includes(delivery.status)) return delivery;
      await new Promise((resolve) => setTimeout(resolve, 25));
    }
    throw new Error(`Timed out waiting for delivery ${deliveryId}`);
  }

  async function waitForAttemptCount(
    deliveryId: string,
    count: number,
    timeoutMs = 15_000,
  ): Promise<void> {
    const deadline = Date.now() + timeoutMs;
    while (Date.now() < deadline) {
      const result = await runtime.pool.query<{ count: string }>(
        'SELECT count(*)::text AS count FROM delivery_attempts WHERE delivery_id = $1',
        [deliveryId],
      );
      if (Number(result.rows[0]?.count) >= count) return;
      await new Promise((resolve) => setTimeout(resolve, 5));
    }
    throw new Error(`Timed out waiting for ${count} attempts on delivery ${deliveryId}`);
  }

  async function waitForEventStatus(
    eventId: string,
    status: string,
    timeoutMs = 15_000,
  ): Promise<void> {
    const deadline = Date.now() + timeoutMs;
    while (Date.now() < deadline) {
      const result = await runtime.pool.query<{ status: string }>(
        'SELECT status FROM events WHERE id = $1',
        [eventId],
      );
      if (result.rows[0]?.status === status) return;
      await new Promise((resolve) => setTimeout(resolve, 10));
    }
    throw new Error(`Timed out waiting for event ${eventId} to become ${status}`);
  }

  beforeAll(async () => {
    postgres = await new PostgreSqlContainer('postgres:16')
      .withDatabase('webhooks')
      .withUsername('webhooks')
      .withPassword('webhooks')
      .start();
    redisContainer = await new GenericContainer('redis:7')
      .withExposedPorts(6379)
      .start();
    process.env.DATABASE_URL = postgres.getConnectionUri();
    process.env.REDIS_URL = `redis://${redisContainer.getHost()}:${redisContainer.getMappedPort(6379)}`;
    process.env.JWT_SECRET = 'integration-test-jwt-secret-32chars';
    process.env.NODE_ENV = 'test';
    process.env.ALLOW_LOCAL_ENDPOINTS = 'true';
    process.env.RETRY_BASE_MS = '20';
    process.env.RETRY_MAX_MS = '100';
    process.env.RETRY_ATTEMPTS = '3';
    process.env.LOG_LEVEL = 'silent';

    const appModule = await import('../src/api/app.js');
    const dbModule = await import('../src/lib/db.js');
    const redisModule = await import('../src/lib/redis.js');
    const migrationsModule = await import('../src/lib/migrations.js');
    runtime = {
      app: await appModule.createApp(),
      pool: dbModule.pool,
      closeDatabase: dbModule.closeDatabase,
      closeRedis: redisModule.closeRedis,
    };
    await Promise.all([
      migrationsModule.applyPendingMigrations(runtime.pool),
      migrationsModule.applyPendingMigrations(runtime.pool),
    ]);
    await runtime.app.ready();
    apiUrl = await runtime.app.listen({ host: '127.0.0.1', port: 0 });

    receiver = createServer((request, response) => {
      const chunks: Buffer[] = [];
      request.on('data', (chunk: Buffer | string) => {
        chunks.push(Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk));
      });
      request.on('end', () => {
        receiverCount += 1;
        const path = request.url ?? '/';
        const pathCount = (pathRequestCounts.get(path) ?? 0) + 1;
        pathRequestCounts.set(path, pathCount);
        const status =
          receiverFail
            ? 500
            : pathCount === 1 && firstResponseStatusByPath[path]
              ? firstResponseStatusByPath[path]
              : responseStatusByPath[path] ?? 200;
        if (status >= 300 && status < 400) {
          response.writeHead(status, { location: `${receiverUrl}/redirect-target` }).end();
        } else {
          response.writeHead(status).end(status >= 400 ? 'failed' : 'ok');
        }
      });
    });
    await new Promise<void>((resolve) => receiver.listen(0, '127.0.0.1', resolve));
    const address = receiver.address();
    if (!address || typeof address !== 'object') throw new Error('Receiver did not bind');
    receiverUrl = `http://127.0.0.1:${address.port}`;

    workerRedis = new Redis(process.env.REDIS_URL, { maxRetriesPerRequest: null });
    worker = new Worker(
      'deliveries',
      async (job) => {
        await (await import('../src/worker/delivery.js')).processDelivery(job, console);
      },
      {
        connection: workerRedis,
        concurrency: 4,
        settings: {
          backoffStrategy: async (_attemptsMade, _type, _error, job) => {
            const delay =
              typeof job?.data.retryDelayMs === 'number'
                ? job.data.retryDelayMs
                : 20;
            if (holdRetryBackoff) {
              await new Promise<void>((resolve) => {
                releaseRetryBackoff = resolve;
              });
            }
            return delay;
          },
        },
      },
    );
  }, 120_000);

  beforeEach(async () => {
    receiverCount = 0;
    receiverFail = false;
    firstResponseStatusByPath = {};
    responseStatusByPath = {};
    pathRequestCounts = new Map();
    holdRetryBackoff = false;
    releaseRetryBackoff = undefined;
    await runtime.pool.query(
      'TRUNCATE delivery_attempts, deliveries, events, endpoints, tenant_memberships, users, tenants CASCADE',
    );
  });

  afterAll(async () => {
    if (worker) await worker.close();
    if (runtime) {
      await runtime.app.close();
      await Promise.all([runtime.closeRedis(), runtime.closeDatabase()]);
    }
    if (workerRedis) await workerRedis.quit();
    if (receiver?.listening) {
      await new Promise<void>((resolve, reject) =>
        receiver.close((error) => (error ? reject(error) : resolve())),
      );
    }
    if (postgres) await postgres.stop();
    if (redisContainer) await redisContainer.stop();
  });

  it('loads Swagger docs and health endpoint', async () => {
    const ui = await request(apiUrl).get('/docs');
    expect(ui.status).toBe(200);
    expect(ui.text).toMatch(/swagger/i);
    const docs = await request(apiUrl).get('/docs/json');
    expect(docs.status).toBe(200);
    expect(docs.body.openapi).toMatch(/^3\./);
    for (const path of [
      '/',
      '/healthz',
      '/metrics',
      '/v1/auth/register',
      '/v1/auth/login',
      '/v1/endpoints',
      '/v1/events',
      '/v1/deliveries',
      '/v1/stats',
    ]) {
      expect(docs.body.paths[path]).toBeTruthy();
    }
    expect(docs.body.paths['/v1/auth/register'].post.security).toEqual([]);
    expect(docs.body.paths['/v1/auth/login'].post.security).toEqual([]);
    expect(docs.body.paths['/v1/auth/register'].post.requestBody).toBeTruthy();
    expect(docs.body.paths['/v1/auth/register'].post.responses['201']).toBeTruthy();
    expect(docs.body.paths['/v1/endpoints'].post.requestBody).toBeTruthy();
    expect(docs.body.paths['/v1/endpoints'].post.responses['201']).toBeTruthy();
    expect(docs.body.paths['/v1/events'].post.requestBody).toBeTruthy();
    expect(docs.body.paths['/v1/events'].post.responses['202']).toBeTruthy();
    expect(docs.body.paths['/v1/events'].get.parameters.map(
      (parameter: { name: string }) => parameter.name,
    )).toEqual(['status', 'limit', 'offset']);
    expect(docs.body.paths['/v1/deliveries'].get.parameters.map(
      (parameter: { name: string }) => parameter.name,
    )).toEqual(['status', 'event_id', 'endpoint_id', 'limit', 'offset']);
    expect((await request(apiUrl).get('/healthz')).status).toBe(200);
  });

  it('registers, logs in, and isolates organizations', async () => {
    const account = await register('owner@example.com', 'Owner Org');
    const login = await request(apiUrl)
      .post('/v1/auth/login')
      .send({ email: 'owner@example.com', password: 'password123' });
    expect(login.status).toBe(200);
    expect(login.body.token).toBeTruthy();
    expect(login.body).not.toHaveProperty('password_hash');

    const other = await register('other@example.com', 'Other Org');
    const tenantA = await runtime.pool.query<{ id: string }>(
      'SELECT id FROM tenants WHERE name = $1',
      ['Owner Org'],
    );
    const event = await request(apiUrl)
      .post('/v1/events')
      .set('Authorization', `Bearer ${account.token}`)
      .set('Idempotency-Key', 'private-event')
      .send({ type: 'order.created', payload: { id: 1 } });
    expect([200, 202]).toContain(event.status);
    const read = await request(apiUrl)
      .get(`/v1/events/${event.body.id}`)
      .set('Authorization', `Bearer ${other.token}`);
    expect(read.status).toBe(404);
    expect(tenantA.rowCount).toBe(1);
  });

  it('creates, updates, disables, enables, and deletes an endpoint', async () => {
    const account = await register('endpoint@example.com', 'Endpoint Org');
    const created = await request(apiUrl)
      .post('/v1/endpoints')
      .set('Authorization', `Bearer ${account.token}`)
      .send({ url: `${receiverUrl}/webhook`, eventTypes: ['order.created'] });
    expect(created.status).toBe(201);
    const updated = await request(apiUrl)
      .patch(`/v1/endpoints/${created.body.id}`)
      .set('Authorization', `Bearer ${account.token}`)
      .send({ active: false, eventTypes: ['invoice.paid'] });
    expect(updated.status).toBe(200);
    expect(updated.body.active).toBe(false);
    expect(updated.body.event_types).toEqual(['invoice.paid']);

    const enabled = await request(apiUrl)
      .patch(`/v1/endpoints/${created.body.id}`)
      .set('Authorization', `Bearer ${account.token}`)
      .send({ active: true });
    expect(enabled.status).toBe(200);
    expect(enabled.body.active).toBe(true);

    const deleted = await request(apiUrl)
      .delete(`/v1/endpoints/${created.body.id}`)
      .set('Authorization', `Bearer ${account.token}`);
    expect(deleted.status).toBe(204);
  });

  it('returns 400 for malformed and unsupported endpoint URLs', async () => {
    const account = await register('invalid-endpoint@example.com', 'Invalid Endpoint Org');
    const malformed = await request(apiUrl)
      .post('/v1/endpoints')
      .set('Authorization', `Bearer ${account.token}`)
      .send({ url: 'not a URL', eventTypes: ['test'] });
    const unsupported = await request(apiUrl)
      .post('/v1/endpoints')
      .set('Authorization', `Bearer ${account.token}`)
      .send({ url: 'file:///etc/passwd', eventTypes: ['test'] });

    expect(malformed.status).toBe(400);
    expect(unsupported.status).toBe(400);
  });

  it('validates events and preserves tenant-scoped idempotency', async () => {
    const account = await register('events@example.com', 'Events Org');
    const invalid = await request(apiUrl)
      .post('/v1/events')
      .set('Authorization', `Bearer ${account.token}`)
      .set('Idempotency-Key', 'invalid')
      .send({ type: 'order.created' });
    expect(invalid.status).toBe(400);

    const first = await request(apiUrl)
      .post('/v1/events')
      .set('Authorization', `Bearer ${account.token}`)
      .set('Idempotency-Key', 'same-key')
      .send({ type: 'order.created', payload: { id: 1 } });
    const second = await request(apiUrl)
      .post('/v1/events')
      .set('Authorization', `Bearer ${account.token}`)
      .set('Idempotency-Key', 'same-key')
      .send({ type: 'order.created', payload: { id: 1 } });
    expect(first.status).toBe(202);
    expect(second.status).toBe(200);
    expect(second.body.id).toBe(first.body.id);
  });

  it('delivers only to matching endpoint event types', async () => {
    const account = await register('filter@example.com', 'Filter Org');
    await request(apiUrl)
      .post('/v1/endpoints')
      .set('Authorization', `Bearer ${account.token}`)
      .send({ url: `${receiverUrl}/matched`, eventTypes: ['order.created'] });

    await request(apiUrl)
      .post('/v1/events')
      .set('Authorization', `Bearer ${account.token}`)
      .set('Idempotency-Key', 'wrong-type')
      .send({ type: 'invoice.paid', payload: { id: 1 } });
    await new Promise((resolve) => setTimeout(resolve, 100));
    expect(receiverCount).toBe(0);

    await request(apiUrl)
      .post('/v1/events')
      .set('Authorization', `Bearer ${account.token}`)
      .set('Idempotency-Key', 'right-type')
      .send({ type: 'order.created', payload: { id: 2 } });
    const delivery = (await runtime.pool.query<{ id: string }>(
      'SELECT id FROM deliveries',
    )).rows[0];
    expect(delivery).toBeTruthy();
    await waitForStatus(delivery!.id, ['delivered']);
    expect(receiverCount).toBe(1);
  });

  it('retries, dead-letters, records attempts, and reports stats', async () => {
    const account = await register('retry@example.com', 'Retry Org');
    receiverFail = true;
    const endpoint = await request(apiUrl)
      .post('/v1/endpoints')
      .set('Authorization', `Bearer ${account.token}`)
      .send({ url: `${receiverUrl}/fail`, eventTypes: ['*'] });
    expect(endpoint.status).toBe(201);

    await request(apiUrl)
      .post('/v1/events')
      .set('Authorization', `Bearer ${account.token}`)
      .set('Idempotency-Key', 'retry-event')
      .send({ type: 'test.fail', payload: { id: 1 } });
    const delivery = (await runtime.pool.query<{ id: string }>(
      'SELECT id FROM deliveries',
    )).rows[0];
    expect(delivery).toBeTruthy();
    await waitForStatus(delivery!.id, ['dead']);
    const deliveryResponse = await request(apiUrl)
      .get(`/v1/deliveries/${delivery!.id}`)
      .set('Authorization', `Bearer ${account.token}`);
    expect(deliveryResponse.status).toBe(200);
    expect(deliveryResponse.body.attempts).toHaveLength(3);
    expect(deliveryResponse.body.attempts.map(
      (attempt: { status_code: number }) => attempt.status_code,
    )).toEqual([500, 500, 500]);

    const stats = await request(apiUrl)
      .get('/v1/stats')
      .set('Authorization', `Bearer ${account.token}`);
    expect(stats.status).toBe(200);
    expect(stats.body.totalEvents).toBe(1);
    expect(stats.body.failed).toBeGreaterThanOrEqual(1);

    const list = await request(apiUrl)
      .get('/v1/deliveries?status=dead')
      .set('Authorization', `Bearer ${account.token}`);
    expect(list.status).toBe(200);
    expect(list.body.deliveries).toHaveLength(1);
    expect(list.body.deliveries[0].status).toBe('dead');
    expect(list.body.total).toBe(1);
    expect(list.body.limit).toBe(50);
    expect(list.body.offset).toBe(0);
  });

  it('keeps an event active during retry and delivers after the retry succeeds', async () => {
    const account = await register('retry-gap@example.com', 'Retry Gap Org');
    firstResponseStatusByPath['/retry-gap'] = 500;
    holdRetryBackoff = true;
    const endpoint = await request(apiUrl)
      .post('/v1/endpoints')
      .set('Authorization', `Bearer ${account.token}`)
      .send({ url: `${receiverUrl}/retry-gap`, eventTypes: ['*'] });
    expect(endpoint.status).toBe(201);

    const eventResponse = await request(apiUrl)
      .post('/v1/events')
      .set('Authorization', `Bearer ${account.token}`)
      .set('Idempotency-Key', 'retry-gap-event')
      .send({ type: 'retry.gap', payload: {} });
    expect(eventResponse.status).toBe(202);
    const delivery = (await runtime.pool.query<{ id: string }>(
      'SELECT id FROM deliveries',
    )).rows[0];
    expect(delivery).toBeTruthy();

    try {
      await waitForAttemptCount(delivery!.id, 1);
      const statuses = await runtime.pool.query<{
        delivery_status: string;
        event_status: string;
      }>(
        `SELECT d.status AS delivery_status, e.status AS event_status
         FROM deliveries d JOIN events e ON e.id = d.event_id
         WHERE d.id = $1`,
        [delivery!.id],
      );
      expect(statuses.rows[0]?.delivery_status).toBe('pending');
      expect(statuses.rows[0]?.event_status).not.toBe('failed');
      expect(
        (await runtime.pool.query(
          'SELECT status_code FROM delivery_attempts WHERE delivery_id = $1',
          [delivery!.id],
        )).rows.map((attempt: { status_code: number }) => attempt.status_code),
      ).toEqual([500]);
    } finally {
      holdRetryBackoff = false;
      releaseRetryBackoff?.();
      releaseRetryBackoff = undefined;
    }

    await waitForStatus(delivery!.id, ['delivered']);
    await waitForEventStatus(eventResponse.body.id, 'delivered');
    const attempts = await runtime.pool.query<{ status_code: number }>(
      'SELECT status_code FROM delivery_attempts WHERE delivery_id = $1 ORDER BY attempted_at',
      [delivery!.id],
    );
    expect(attempts.rows.map((attempt) => attempt.status_code)).toEqual([500, 200]);
  });

  it('resumes a delivery left processing when the worker restarts', async () => {
    const account = await register('worker-restart@example.com', 'Worker Restart Org');
    const endpoint = await request(apiUrl)
      .post('/v1/endpoints')
      .set('Authorization', `Bearer ${account.token}`)
      .send({ url: `${receiverUrl}/worker-restart`, eventTypes: ['*'] });
    expect(endpoint.status).toBe(201);
    await worker.pause();

    try {
      const event = await request(apiUrl)
        .post('/v1/events')
        .set('Authorization', `Bearer ${account.token}`)
        .set('Idempotency-Key', 'worker-restart-event')
        .send({ type: 'worker.restart', payload: {} });
      expect(event.status).toBe(202);
      const delivery = (await runtime.pool.query<{ id: string }>(
        'SELECT id FROM deliveries WHERE event_id = $1',
        [event.body.id],
      )).rows[0];
      expect(delivery).toBeTruthy();
      await runtime.pool.query(
        `UPDATE deliveries SET status = 'processing' WHERE id = $1`,
        [delivery!.id],
      );
      await runtime.pool.query(
        `UPDATE events SET status = 'processing' WHERE id = $1`,
        [event.body.id],
      );
      const redisModule = await import('../src/lib/redis.js');
      const job = await redisModule.deliveriesQueue.getJob(delivery!.id);
      expect(job).toBeTruthy();
      await (await import('../src/worker/delivery.js')).processDelivery(job!, console);
      await waitForStatus(delivery!.id, ['delivered']);
      expect(receiverCount).toBe(1);
    } finally {
      await worker.resume();
    }
  });

  it('marks an exhausted processing delivery dead', async () => {
    const account = await register('processing-dead@example.com', 'Processing Dead Org');
    const endpoint = await request(apiUrl)
      .post('/v1/endpoints')
      .set('Authorization', `Bearer ${account.token}`)
      .send({ url: `${receiverUrl}/processing-dead`, eventTypes: ['*'] });
    expect(endpoint.status).toBe(201);

    const event = await request(apiUrl)
      .post('/v1/events')
      .set('Authorization', `Bearer ${account.token}`)
      .set('Idempotency-Key', 'processing-dead-event')
      .send({ type: 'processing.dead', payload: {} });
    expect(event.status).toBe(202);

    const delivery = (await runtime.pool.query<{ id: string }>(
      'SELECT id FROM deliveries WHERE event_id = $1',
      [event.body.id],
    )).rows[0];
    expect(delivery).toBeTruthy();
    await runtime.pool.query(
      `UPDATE deliveries SET status = 'processing' WHERE id = $1`,
      [delivery!.id],
    );

    const { markDeliveryExhausted } =
      await import('../src/worker/delivery.js');
    await markDeliveryExhausted(delivery!.id, 'Delivery exhausted');

    await waitForStatus(delivery!.id, ['dead']);
    await waitForEventStatus(event.body.id, 'failed');
    const result = await runtime.pool.query<{
      status: string;
      next_attempt_at: Date | null;
      last_error: string | null;
    }>(
      'SELECT status, next_attempt_at, last_error FROM deliveries WHERE id = $1',
      [delivery!.id],
    );
    expect(result.rows[0]).toMatchObject({
      status: 'dead',
      next_attempt_at: null,
      last_error: 'Delivery exhausted',
    });
  });

  it('bounds Redis queue command retries so the API can report enqueue failure', async () => {
    const redisModule = await import('../src/lib/redis.js');
    expect(redisModule.redis.options.maxRetriesPerRequest).toBe(1);

    const account = await register('queue-failure@example.com', 'Queue Failure Org');
    await request(apiUrl)
      .post('/v1/endpoints')
      .set('Authorization', `Bearer ${account.token}`)
      .send({ url: `${receiverUrl}/queue-failure`, eventTypes: ['*'] });
    const add = jest.spyOn(redisModule.deliveriesQueue, 'add')
      .mockImplementationOnce(() => new Promise<never>(() => {}));

    try {
      const started = Date.now();
      const event = await request(apiUrl)
        .post('/v1/events')
        .set('Authorization', `Bearer ${account.token}`)
        .set('Idempotency-Key', 'queue-failure-event')
        .send({ type: 'queue.failure', payload: {} });
      expect(event.status).toBe(503);
      expect(event.body.error).toMatch(/accepted.*retry/i);
      expect(Date.now() - started).toBeLessThan(4_000);
      const committed = await runtime.pool.query(
        'SELECT 1 FROM events WHERE id = $1',
        [event.body.event_id],
      );
      expect(committed.rowCount).toBe(1);
    } finally {
      add.mockRestore();
    }
  });

  it('sweeps overdue pending deliveries without duplicate jobs', async () => {
    const account = await register('sweeper@example.com', 'Sweeper Org');
    await request(apiUrl)
      .post('/v1/endpoints')
      .set('Authorization', `Bearer ${account.token}`)
      .send({ url: `${receiverUrl}/sweeper`, eventTypes: ['*'] });
    await worker.pause();

    try {
      const event = await request(apiUrl)
        .post('/v1/events')
        .set('Authorization', `Bearer ${account.token}`)
        .set('Idempotency-Key', 'sweeper-event')
        .send({ type: 'sweeper.test', payload: {} });
      expect(event.status).toBe(202);
      const delivery = (await runtime.pool.query<{ id: string }>(
        'SELECT id FROM deliveries WHERE event_id = $1',
        [event.body.id],
      )).rows[0];
      expect(delivery).toBeTruthy();

      await runtime.pool.query(
        `UPDATE deliveries
         SET status = 'pending', next_attempt_at = now() - interval '1 minute'
         WHERE id = $1`,
        [delivery!.id],
      );
      const redisModule = await import('../src/lib/redis.js');
      const existing = await redisModule.deliveriesQueue.getJob(delivery!.id);
      if (existing) await existing.remove();

      const { sweepPendingDeliveries } =
        await import('../src/lib/sweeper.js');
      expect(await sweepPendingDeliveries()).toBe(1);
      expect(await sweepPendingDeliveries()).toBe(0);
      expect(await redisModule.deliveriesQueue.getJob(delivery!.id)).toBeTruthy();
    } finally {
      await worker.resume();
    }
  });

  it('does not follow redirects', async () => {
    const account = await register('redirect@example.com', 'Redirect Org');
    responseStatusByPath['/redirect'] = 302;
    const endpoint = await request(apiUrl)
      .post('/v1/endpoints')
      .set('Authorization', `Bearer ${account.token}`)
      .send({ url: `${receiverUrl}/redirect`, eventTypes: ['*'] });
    expect(endpoint.status).toBe(201);

    const event = await request(apiUrl)
      .post('/v1/events')
      .set('Authorization', `Bearer ${account.token}`)
      .set('Idempotency-Key', 'redirect-event')
      .send({ type: 'redirect.test', payload: {} });
    expect(event.status).toBe(202);
    const delivery = (await runtime.pool.query<{ id: string }>(
      'SELECT id FROM deliveries WHERE event_id = $1',
      [event.body.id],
    )).rows[0];
    expect(delivery).toBeTruthy();

    await waitForStatus(delivery!.id, ['dead']);
    expect(pathRequestCounts.get('/redirect')).toBe(1);
    expect(pathRequestCounts.get('/redirect-target')).toBeUndefined();
  });

  it('does not retry permanent 4xx and fails the event after another delivery succeeds', async () => {
    const account = await register('permanent@example.com', 'Permanent Org');
    responseStatusByPath['/permanent'] = 400;
    for (const path of ['/successful', '/permanent']) {
      const endpoint = await request(apiUrl)
        .post('/v1/endpoints')
        .set('Authorization', `Bearer ${account.token}`)
        .send({ url: `${receiverUrl}${path}`, eventTypes: ['*'] });
      expect(endpoint.status).toBe(201);
    }

    const eventResponse = await request(apiUrl)
      .post('/v1/events')
      .set('Authorization', `Bearer ${account.token}`)
      .set('Idempotency-Key', 'permanent-event')
      .send({ type: 'permanent.test', payload: {} });
    expect(eventResponse.status).toBe(202);
    const deliveries = await runtime.pool.query<{
      id: string;
      url: string;
    }>(
      `SELECT d.id, ep.url
       FROM deliveries d JOIN endpoints ep ON ep.id = d.endpoint_id
       WHERE d.event_id = $1`,
      [eventResponse.body.id],
    );
    expect(deliveries.rows).toHaveLength(2);
    await Promise.all(
      deliveries.rows.map((delivery) =>
        waitForStatus(
          delivery.id,
          [delivery.url.endsWith('/permanent') ? 'dead' : 'delivered'],
        ),
      ),
    );
    await waitForEventStatus(eventResponse.body.id, 'failed');

    const permanentDelivery = deliveries.rows.find((delivery) =>
      delivery.url.endsWith('/permanent'),
    );
    expect(permanentDelivery).toBeTruthy();
    const attempts = await runtime.pool.query<{ status_code: number }>(
      'SELECT status_code FROM delivery_attempts WHERE delivery_id = $1',
      [permanentDelivery!.id],
    );
    expect(attempts.rows.map((attempt) => attempt.status_code)).toEqual([400]);
    expect(pathRequestCounts.get('/permanent')).toBe(1);
  });

  it('paginates event and delivery lists and enforces the maximum limit', async () => {
    const account = await register('pagination@example.com', 'Pagination Org');
    await request(apiUrl)
      .post('/v1/endpoints')
      .set('Authorization', `Bearer ${account.token}`)
      .send({ url: `${receiverUrl}/pagination`, eventTypes: ['*'] });

    for (let index = 0; index < 3; index += 1) {
      const event = await request(apiUrl)
        .post('/v1/events')
        .set('Authorization', `Bearer ${account.token}`)
        .set('Idempotency-Key', `page-${index}`)
        .send({ type: 'page.test', payload: { index } });
      expect(event.status).toBe(202);
    }

    const events = await request(apiUrl)
      .get('/v1/events?limit=1&offset=1')
      .set('Authorization', `Bearer ${account.token}`);
    expect(events.status).toBe(200);
    expect(events.body.events).toHaveLength(1);
    expect(events.body.total).toBe(3);
    expect(events.body.limit).toBe(1);
    expect(events.body.offset).toBe(1);

    const deliveries = await request(apiUrl)
      .get('/v1/deliveries?limit=1&offset=1')
      .set('Authorization', `Bearer ${account.token}`);
    expect(deliveries.status).toBe(200);
    expect(deliveries.body.deliveries).toHaveLength(1);
    expect(deliveries.body.total).toBe(3);
    expect(deliveries.body.limit).toBe(1);
    expect(deliveries.body.offset).toBe(1);

    const tooMany = await request(apiUrl)
      .get('/v1/deliveries?limit=201')
      .set('Authorization', `Bearer ${account.token}`);
    expect(tooMany.status).toBe(400);
  });

  it('rejects invalid status filters', async () => {
    const account = await register('invalid-filter@example.com', 'Invalid Filter Org');
    const deliveries = await request(apiUrl)
      .get('/v1/deliveries?status=unknown')
      .set('Authorization', `Bearer ${account.token}`);
    const events = await request(apiUrl)
      .get('/v1/events?status=unknown')
      .set('Authorization', `Bearer ${account.token}`);

    expect(deliveries.status).toBe(400);
    expect(events.status).toBe(400);
  });

  it('never returns another tenant dead-letter deliveries', async () => {
    const owner = await register('dead-owner@example.com', 'Dead Owner Org');
    const endpoint = await request(apiUrl)
      .post('/v1/endpoints')
      .set('Authorization', `Bearer ${owner.token}`)
      .send({ url: `${receiverUrl}/dead-owner`, eventTypes: ['*'] });
    expect(endpoint.status).toBe(201);
    receiverFail = true;

    await request(apiUrl)
      .post('/v1/events')
      .set('Authorization', `Bearer ${owner.token}`)
      .set('Idempotency-Key', 'owner-dead-event')
      .send({ type: 'dead.test', payload: {} });
    const delivery = (await runtime.pool.query<{ id: string }>(
      'SELECT id FROM deliveries',
    )).rows[0];
    expect(delivery).toBeTruthy();
    await waitForStatus(delivery!.id, ['dead']);

    const other = await register('dead-other@example.com', 'Other Dead Org');
    const list = await request(apiUrl)
      .get('/v1/deliveries?status=dead')
      .set('Authorization', `Bearer ${other.token}`);
    expect(list.status).toBe(200);
    expect(list.body.deliveries).toEqual([]);
    expect(list.body.total).toBe(0);
  });

  it('rejects unauthorized protected routes', async () => {
    expect((await request(apiUrl).get('/v1/endpoints')).status).toBe(401);
    expect((await request(apiUrl).get('/v1/events')).status).toBe(401);
    expect((await request(apiUrl).get('/v1/stats')).status).toBe(401);
  });
});
