import '../src/loadEnv.js';
import { createServer, type IncomingMessage } from 'node:http';
import { randomUUID } from 'node:crypto';
import type { AddressInfo } from 'node:net';
import { Redis } from 'ioredis';
import pg from 'pg';
import { z } from 'zod';
import { config } from '../src/config.js';
import { applyPendingMigrations } from '../src/lib/migrations.js';
import { verify } from '../src/lib/signing.js';
import { createTenantWithKey } from './tenant.js';

const pool = new pg.Pool({ connectionString: config.DATABASE_URL });
const redis = new Redis(config.REDIS_URL, { lazyConnect: true });
let failed = false;

function report(name: string, passed: boolean, detail?: string): void {
  console.info(
    `${passed ? 'PASS' : 'FAIL'} ${name}${detail ? `: ${detail}` : ''}`,
  );
  if (!passed) failed = true;
}

async function readRawBody(request: IncomingMessage): Promise<string> {
  const chunks: Buffer[] = [];
  for await (const chunk of request) {
    chunks.push(Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk));
  }
  return Buffer.concat(chunks).toString('utf8');
}

async function main(): Promise<void> {
  let receiver: ReturnType<typeof createServer> | undefined;
  try {
    let healthResponse: Response;
    try {
      healthResponse = await fetch('http://127.0.0.1:3000/healthz', {
        signal: AbortSignal.timeout(3_000),
      });
      report('API health', healthResponse.ok);
      if (!healthResponse.ok) {
        throw new Error(`API health returned HTTP ${healthResponse.status}`);
      }
    } catch (error) {
      report(
        'API health',
        false,
        'API is not running. Start it with "npm run dev" in another terminal.',
      );
      throw error;
    }

    await redis.connect();
    const workerReady = await redis.get('webhook:worker:ready');
    if (!workerReady) {
      report(
        'Worker readiness',
        false,
        'Worker is not running. Start it with "npm run start:worker" in another terminal.',
      );
      return;
    }
    report('Worker readiness', true);

    await applyPendingMigrations(pool);
    const tenant = await createTenantWithKey(
      pool,
      `smoke-${randomUUID()}`,
      600,
    );
    report('Smoke tenant creation', true);

    let requestCount = 0;
    let receivedSignatureValid = false;
    let signingSecret = '';
    receiver = createServer((request, response) => {
      void readRawBody(request)
        .then((rawBody) => {
          requestCount += 1;
          const timestamp = request.headers['webhook-timestamp'];
          const signature = request.headers['webhook-signature'];
          receivedSignatureValid =
            typeof timestamp === 'string' &&
            typeof signature === 'string' &&
            verify(signingSecret, timestamp, rawBody, signature);
          response.writeHead(receivedSignatureValid ? 200 : 401);
          response.end();
        })
        .catch((error: unknown) => {
          console.error('Smoke receiver error:', error);
          response.writeHead(500).end();
        });
    });
    await new Promise<void>((resolve, reject) => {
      receiver?.once('error', reject);
      receiver?.listen(0, '127.0.0.1', resolve);
    });
    const boundAddress = receiver.address();
    if (!boundAddress || typeof boundAddress === 'string') {
      throw new Error('Smoke receiver failed to bind a port');
    }
    const address: AddressInfo = boundAddress;

    const endpointResponse = await fetch('http://127.0.0.1:3000/v1/endpoints', {
      method: 'POST',
      headers: {
        authorization: `Bearer ${tenant.apiKey}`,
        'content-type': 'application/json',
      },
      body: JSON.stringify({ url: `http://127.0.0.1:${address.port}/webhook` }),
      signal: AbortSignal.timeout(5_000),
    });
    const endpointBody = z
      .object({ id: z.string().uuid(), secret: z.string().min(1) })
      .safeParse(await endpointResponse.json());
    if (!endpointResponse.ok || !endpointBody.success) {
      report('Endpoint creation', false, `HTTP ${endpointResponse.status}`);
      return;
    }
    signingSecret = endpointBody.data.secret;
    report('Endpoint creation', true);

    const idempotencyKey = `smoke-${randomUUID()}`;
    const postEvent = (): Promise<Response> =>
      fetch('http://127.0.0.1:3000/v1/events', {
        method: 'POST',
        headers: {
          authorization: `Bearer ${tenant.apiKey}`,
          'content-type': 'application/json',
          'idempotency-key': idempotencyKey,
        },
        body: JSON.stringify({
          type: 'smoke.test',
          payload: { smoke: true },
        }),
        signal: AbortSignal.timeout(5_000),
      });

    const firstResponse = await postEvent();
    const firstBody = z
      .object({ id: z.string().uuid(), created: z.boolean() })
      .safeParse(await firstResponse.json());
    const secondResponse = await postEvent();
    const secondBody = z
      .object({ id: z.string().uuid(), created: z.boolean() })
      .safeParse(await secondResponse.json());
    const idempotent =
      firstResponse.status === 202 &&
      firstBody.success &&
      firstBody.data.created &&
      secondResponse.status === 200 &&
      secondBody.success &&
      !secondBody.data.created &&
      firstBody.data.id === secondBody.data.id;
    report('Idempotent event ingestion', idempotent);
    if (!firstBody.success) return;

    const deliveryDeadline = Date.now() + 20_000;
    let status: string | undefined;
    while (Date.now() < deliveryDeadline) {
      const delivery = await pool.query<{ status: string }>(
        `SELECT status FROM deliveries
         WHERE event_id = $1 AND endpoint_id = $2`,
        [firstBody.data.id, endpointBody.data.id],
      );
      status = delivery.rows[0]?.status;
      if (status === 'delivered' || status === 'dead') break;
      await new Promise((resolve) => setTimeout(resolve, 100));
    }
    report('Delivery reached delivered', status === 'delivered');
    report('Receiver HMAC signature', receivedSignatureValid);
    report(
      'Receiver request count',
      requestCount === 1,
      `received ${requestCount}`,
    );

    const deliveryCount = await pool.query<{ count: number }>(
      'SELECT count(*)::int AS count FROM deliveries WHERE event_id = $1',
      [firstBody.data.id],
    );
    report(
      'No duplicate delivery rows',
      deliveryCount.rows[0]?.count === 1,
      `found ${deliveryCount.rows[0]?.count ?? 0}`,
    );
  } finally {
    if (receiver?.listening) {
      await new Promise<void>((resolve, reject) => {
        receiver?.close((error) => (error ? reject(error) : resolve()));
      });
    }
    if (redis.status === 'ready') await redis.quit();
    await pool.end();
  }
}

main()
  .catch((error: unknown) => {
    if (!failed) console.error('Smoke test failed:', error);
    failed = true;
  })
  .finally(() => {
    if (failed) process.exitCode = 1;
  });
