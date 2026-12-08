import { createHash, randomUUID } from 'node:crypto';
import { createServer, type Server } from 'node:http';
import type { FastifyInstance } from 'fastify';
import { Worker } from 'bullmq';
import { Redis } from 'ioredis';
import { GenericContainer } from 'testcontainers';
import { PostgreSqlContainer } from '@testcontainers/postgresql';
import { z } from 'zod';
import { verify } from '../src/lib/signing.js';

const runIntegration = process.env.RUN_INTEGRATION_TESTS !== '0';
const integration = runIntegration ? describe : describe.skip;

interface ApiEventResponse {
  id: string;
  type: string;
  payload: { value: number };
  created: boolean;
}

interface ApiDeliveryResponse {
  id: string;
  status: string;
  attempt_count: number;
}

interface TestRuntime {
  app: FastifyInstance;
  pool: typeof import('../src/lib/db.js').pool;
  queue: typeof import('../src/lib/redis.js').deliveriesQueue;
  closeDatabase: typeof import('../src/lib/db.js').closeDatabase;
  closeRedis: typeof import('../src/lib/redis.js').closeRedis;
}

const apiEventResponseSchema = z.object({
  id: z.string().uuid(),
  type: z.string(),
  payload: z.object({ value: z.number() }),
  created: z.boolean(),
});

integration('webhook service integration', () => {
  let postgres: Awaited<ReturnType<PostgreSqlContainer['start']>>;
  let redisContainer: Awaited<ReturnType<GenericContainer['start']>>;
  let runtime: TestRuntime;
  let receiver: Server;
  let receiverUrl: string;
  let apiUrl: string;
  let receiverCounts: Map<string, number>;
  let endpointSecrets: Map<string, string>;
  let receiverSignatureResults: Map<string, boolean>;
  let worker: Worker;
  let workerRedis: Redis;

  async function createTenant(key: string, rateLimit = 100): Promise<string> {
    const tenantId = randomUUID();
    const hash = createHash('sha256').update(key).digest('hex');
    await runtime.pool.query(
      'INSERT INTO tenants (id, name, api_key_hash, rate_limit_per_min) VALUES ($1, $2, $3, $4)',
      [tenantId, key, hash, rateLimit],
    );
    return tenantId;
  }

  async function createEndpoint(key: string, path: string): Promise<void> {
    const response = await fetch(`${apiUrl}/v1/endpoints`, {
      method: 'POST',
      headers: {
        authorization: `Bearer ${key}`,
        'content-type': 'application/json',
      },
      body: JSON.stringify({ url: `${receiverUrl}/${path}` }),
    });
    expect(response.status).toBe(201);
    const body = z
      .object({ secret: z.string().min(1) })
      .parse(await response.json());
    endpointSecrets.set(`/${path}`, body.secret);
  }

  async function postEvent(
    key: string,
    idempotencyKey: string,
    type = 'test.event',
  ): Promise<{ statusCode: number; body: ApiEventResponse | undefined }> {
    const response = await fetch(`${apiUrl}/v1/events`, {
      method: 'POST',
      headers: {
        authorization: `Bearer ${key}`,
        'idempotency-key': idempotencyKey,
        'content-type': 'application/json',
      },
      body: JSON.stringify({ type, payload: { value: 1 } }),
    });
    const body = apiEventResponseSchema.safeParse(await response.json());
    return {
      statusCode: response.status,
      body: body.success ? body.data : undefined,
    };
  }

  async function waitForDelivery(
    deliveryId: string,
    predicate: (delivery: ApiDeliveryResponse) => boolean,
    timeoutMs = 15_000,
  ): Promise<ApiDeliveryResponse> {
    const deadline = Date.now() + timeoutMs;
    while (Date.now() < deadline) {
      const result = await runtime.pool.query<ApiDeliveryResponse>(
        'SELECT id, status, attempt_count FROM deliveries WHERE id = $1',
        [deliveryId],
      );
      const delivery = result.rows[0];
      if (delivery && predicate(delivery)) return delivery;
      await new Promise((resolve) => setTimeout(resolve, 25));
    }
    throw new Error(`Timed out waiting for delivery ${deliveryId}`);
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
    process.env.RETRY_BASE_MS = '20';
    process.env.RETRY_MAX_MS = '100';
    process.env.RETRY_ATTEMPTS = '8';
    process.env.SWEEPER_INTERVAL_MS = '1000';
    process.env.LOG_LEVEL = 'silent';

    const apiModule = await import('../src/api/app.js');
    const dbModule = await import('../src/lib/db.js');
    const redisModule = await import('../src/lib/redis.js');
    const deliveryModule = await import('../src/worker/delivery.js');
    const migrationsModule = await import('../src/lib/migrations.js');
    runtime = {
      app: apiModule.createApp(),
      pool: dbModule.pool,
      queue: redisModule.deliveriesQueue,
      closeDatabase: dbModule.closeDatabase,
      closeRedis: redisModule.closeRedis,
    };
    await migrationsModule.applyPendingMigrations(runtime.pool);
    await runtime.app.ready();
    const listeningUrl = await runtime.app.listen({
      host: '127.0.0.1',
      port: 0,
    });
    apiUrl = listeningUrl;

    receiverCounts = new Map();
    endpointSecrets = new Map();
    receiverSignatureResults = new Map();
    receiver = createServer((request, response) => {
      const requestPath = request.url ?? '/';
      const chunks: Buffer[] = [];
      request.on('data', (chunk: Buffer | string) => {
        chunks.push(Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk));
      });
      request.on('end', () => {
        const rawBody = Buffer.concat(chunks).toString('utf8');
        const timestamp = request.headers['webhook-timestamp'];
        const signature = request.headers['webhook-signature'];
        const secret = endpointSecrets.get(requestPath);
        const signatureValid =
          secret !== undefined &&
          typeof timestamp === 'string' &&
          typeof signature === 'string' &&
          verify(secret, timestamp, rawBody, signature);
        receiverSignatureResults.set(requestPath, signatureValid);
        if (!signatureValid) {
          response.writeHead(401).end('invalid signature');
          return;
        }

        const count = (receiverCounts.get(requestPath) ?? 0) + 1;
        receiverCounts.set(requestPath, count);
        if (requestPath === '/retry' && count <= 2) {
          response.writeHead(500).end('retry');
        } else if (requestPath === '/always-fail') {
          response.writeHead(500).end('failure');
        } else if (requestPath === '/fail-eight-then-success' && count <= 8) {
          response.writeHead(500).end('failure');
        } else if (requestPath === '/permanent') {
          response.writeHead(400).end('permanent');
        } else {
          response.writeHead(200).end('ok');
        }
      });
    });
    await new Promise<void>((resolve) =>
      receiver.listen(0, '127.0.0.1', resolve),
    );
    const address = receiver.address();
    if (!address || typeof address === 'string')
      throw new Error('Receiver did not bind');
    receiverUrl = `http://127.0.0.1:${address.port}`;

    workerRedis = new Redis(process.env.REDIS_URL, {
      maxRetriesPerRequest: null,
    });
    worker = new Worker(
      'deliveries',
      async (job) => {
        await deliveryModule.processDelivery(job, console);
      },
      {
        connection: workerRedis,
        concurrency: 4,
        settings: {
          backoffStrategy: (attemptsMade, _type, _error, job) => {
            const delay = job?.data.retryDelayMs;
            return typeof delay === 'number' ? delay : attemptsMade;
          },
        },
      },
    );
  }, 120_000);

  beforeEach(async () => {
    receiverCounts.clear();
    endpointSecrets.clear();
    receiverSignatureResults.clear();
    await runtime.pool.query(
      'TRUNCATE delivery_attempts, deliveries, events, endpoints, tenants CASCADE',
    );
  });

  it('serves service metadata and route links at GET / without authentication', async () => {
    const response = await fetch(`${apiUrl}/`);
    expect(response.status).toBe(200);
    expect(await response.json()).toMatchObject({
      service: 'webhook-delivery-service',
      version: '1.0.0',
      links: {
        health: '/healthz',
        metrics: '/metrics',
        endpoints: '/v1/endpoints',
        events: '/v1/events',
      },
    });
  });

  afterAll(async () => {
    if (typeof worker !== 'undefined') await worker.close();
    if (typeof runtime !== 'undefined') {
      await runtime.app.close();
      await Promise.all([runtime.closeRedis(), runtime.closeDatabase()]);
    }
    if (typeof workerRedis !== 'undefined') await workerRedis.quit();
    if (typeof receiver !== 'undefined' && receiver.listening) {
      await new Promise<void>((resolve, reject) =>
        receiver.close((error) => (error ? reject(error) : resolve())),
      );
    }
    if (typeof postgres !== 'undefined') await postgres.stop();
    if (typeof redisContainer !== 'undefined') await redisContainer.stop();
  });

  it('returns the original event and creates no duplicate deliveries', async () => {
    const key = 'idempotency-key';
    await createTenant(key);
    await createEndpoint(key, 'success');

    const first = await postEvent(key, 'same-event');
    const second = await postEvent(key, 'same-event');
    expect(first.statusCode).toBe(202);
    expect(second.statusCode).toBe(200);
    if (!first.body || !second.body)
      throw new Error('Expected event response bodies');
    expect(second.body.id).toBe(first.body.id);
    expect(second.body.type).toBe('test.event');
    expect(second.body.payload).toEqual({ value: 1 });
    expect(second.body.created).toBe(false);
    await waitForDelivery(
      (await runtime.pool.query<{ id: string }>('SELECT id FROM deliveries'))
        .rows[0]!.id,
      (delivery) => delivery.status === 'delivered',
    );
    const deliveries = await runtime.pool.query(
      'SELECT count(*)::int AS count FROM deliveries',
    );
    expect(deliveries.rows[0]?.count).toBe(1);
  });

  it('retries twice and then succeeds', async () => {
    const key = 'retry-key';
    await createTenant(key);
    await createEndpoint(key, 'retry');
    const event = await postEvent(key, 'retry-event');
    const deliveryId = (
      await runtime.pool.query<{ id: string }>('SELECT id FROM deliveries')
    ).rows[0]?.id;
    if (!deliveryId) throw new Error('Expected a delivery');
    const delivery = await waitForDelivery(
      deliveryId,
      (result) => result.status === 'delivered',
    );
    expect(delivery.attempt_count).toBe(3);
    expect(event.statusCode).toBe(202);
    expect(receiverCounts.get('/retry')).toBe(3);
    expect(receiverSignatureResults.get('/retry')).toBe(true);
  });

  it('exhausts retries to dead and allows replay', async () => {
    const key = 'replay-key';
    await createTenant(key);
    await createEndpoint(key, 'fail-eight-then-success');
    await postEvent(key, 'dead-event');
    const deliveryId = (
      await runtime.pool.query<{ id: string }>('SELECT id FROM deliveries')
    ).rows[0]?.id;
    if (!deliveryId) throw new Error('Expected a delivery');
    const dead = await waitForDelivery(
      deliveryId,
      (result) => result.status === 'dead',
    );
    expect(dead.attempt_count).toBe(8);

    const replay = await fetch(`${apiUrl}/v1/deliveries/${deliveryId}/replay`, {
      method: 'POST',
      headers: { authorization: `Bearer ${key}` },
    });
    expect(replay.status).toBe(202);
    const replayed = await waitForDelivery(
      deliveryId,
      (result) => result.status === 'delivered',
    );
    expect(replayed.attempt_count).toBe(1);
    const attempts = await runtime.pool.query(
      'SELECT count(*)::int AS count FROM delivery_attempts WHERE delivery_id = $1',
      [deliveryId],
    );
    expect(attempts.rows[0]?.count).toBe(9);
  });

  it('deactivates an endpoint after ten consecutive failures', async () => {
    const key = 'circuit-breaker-key';
    await createTenant(key);
    await createEndpoint(key, 'always-fail');
    await postEvent(key, 'breaker-event');
    const deliveryId = (
      await runtime.pool.query<{ id: string }>('SELECT id FROM deliveries')
    ).rows[0]?.id;
    if (!deliveryId) throw new Error('Expected a delivery');
    await waitForDelivery(deliveryId, (result) => result.status === 'dead');

    const replay = await fetch(`${apiUrl}/v1/deliveries/${deliveryId}/replay`, {
      method: 'POST',
      headers: { authorization: `Bearer ${key}` },
    });
    expect(replay.status).toBe(202);
    const deadline = Date.now() + 15_000;
    let active = true;
    while (Date.now() < deadline && active) {
      const endpoint = await runtime.pool.query<{ active: boolean }>(
        'SELECT active FROM endpoints',
      );
      active = endpoint.rows[0]?.active ?? false;
      if (active) await new Promise((resolve) => setTimeout(resolve, 25));
    }
    expect(active).toBe(false);
    await waitForDelivery(deliveryId, (result) => result.status === 'dead');
    const endpoint = await runtime.pool.query<{
      active: boolean;
      consecutive_failures: number;
    }>('SELECT active, consecutive_failures FROM endpoints');
    expect(endpoint.rows[0]?.consecutive_failures).toBe(10);
  });

  it('marks a permanent 4xx response dead without retrying', async () => {
    const key = 'permanent-key';
    await createTenant(key);
    await createEndpoint(key, 'permanent');
    await postEvent(key, 'permanent-event');
    const deliveryId = (
      await runtime.pool.query<{ id: string }>('SELECT id FROM deliveries')
    ).rows[0]?.id;
    if (!deliveryId) throw new Error('Expected a delivery');
    const delivery = await waitForDelivery(
      deliveryId,
      (item) => item.status === 'dead',
    );
    expect(delivery.attempt_count).toBe(1);
    expect(receiverCounts.get('/permanent')).toBe(1);
  });

  it('sends an HMAC signature the receiver can verify', async () => {
    const key = 'hmac-key';
    await createTenant(key);
    await createEndpoint(key, 'signature');
    await postEvent(key, 'signature-event');
    const deliveryId = (
      await runtime.pool.query<{ id: string }>('SELECT id FROM deliveries')
    ).rows[0]?.id;
    if (!deliveryId) throw new Error('Expected a delivery');
    await waitForDelivery(
      deliveryId,
      (delivery) => delivery.status === 'delivered',
    );
    expect(receiverSignatureResults.get('/signature')).toBe(true);
  });

  it('returns 429 when the tenant bucket is empty', async () => {
    const key = 'limited-key';
    await createTenant(key, 1);
    const first = await postEvent(key, 'limit-event-1');
    const second = await postEvent(key, 'limit-event-2');
    expect(first.statusCode).toBe(202);
    expect(second.statusCode).toBe(429);
  });

  it('does not allow a tenant to read another tenant event', async () => {
    const ownerKey = 'owner-key';
    const otherKey = 'other-key';
    await createTenant(ownerKey);
    await createTenant(otherKey);
    const created = await postEvent(ownerKey, 'private-event');
    if (!created.body) throw new Error('Expected event response body');
    const response = await fetch(`${apiUrl}/v1/events/${created.body.id}`, {
      method: 'GET',
      headers: { authorization: `Bearer ${otherKey}` },
    });
    expect(response.status).toBe(404);
  });
});
