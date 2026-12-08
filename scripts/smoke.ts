import '../src/loadEnv.js';
import { createServer } from 'node:http';
import pg from 'pg';
import { z } from 'zod';
import { randomUUID } from 'node:crypto';
import { config } from '../src/config.js';
import { applyPendingMigrations } from '../src/lib/migrations.js';
import { verify } from '../src/lib/signing.js';

const pool = new pg.Pool({ connectionString: config.DATABASE_URL });

async function main(): Promise<void> {
  await applyPendingMigrations(pool);

  const health = await fetch('http://127.0.0.1:3000/healthz', {
    signal: AbortSignal.timeout(5_000),
  });
  if (!health.ok) throw new Error('API health check failed');

  let secret = '';
  let received = false;
  let count = 0;
  const receiver = createServer((request, response) => {
    const chunks: Buffer[] = [];
    request.on('data', (chunk: Buffer | string) => {
      chunks.push(Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk));
    });
    request.on('end', () => {
      count += 1;
      const timestamp = request.headers['webhook-timestamp'];
      const signature = request.headers['webhook-signature'];
      const rawBody = Buffer.concat(chunks).toString('utf8');
      received =
        typeof timestamp === 'string' &&
        typeof signature === 'string' &&
        verify(secret, timestamp, rawBody, signature);
      response.writeHead(received ? 200 : 401).end();
    });
  });
  await new Promise<void>((resolve) => receiver.listen(0, '127.0.0.1', resolve));
  const address = receiver.address();
  if (!address || typeof address === 'string') throw new Error('Receiver did not bind');

  const email = `smoke-${randomUUID()}@example.com`;
  const registered = await fetch('http://127.0.0.1:3000/v1/auth/register', {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({
      email,
      password: 'password123',
      organizationName: 'Smoke Org',
    }),
  });
  if (!registered.ok) throw new Error(`Registration failed: HTTP ${registered.status}`);
  z.object({ token: z.string(), tenant: z.object({ id: z.string().uuid() }) })
    .parse(await registered.json());

  const loginResponse = await fetch('http://127.0.0.1:3000/v1/auth/login', {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({ email, password: 'password123' }),
  });
  if (!loginResponse.ok) throw new Error(`Login failed: HTTP ${loginResponse.status}`);
  const login = z.object({ token: z.string() }).parse(await loginResponse.json());

  const endpoint = await fetch('http://127.0.0.1:3000/v1/endpoints', {
    method: 'POST',
    headers: {
      authorization: `Bearer ${login.token}`,
      'content-type': 'application/json',
    },
    body: JSON.stringify({
      url: `http://127.0.0.1:${address.port}/webhook`,
      eventTypes: ['smoke.test'],
    }),
  });
  const endpointBody = z
    .object({ id: z.string().uuid(), secret: z.string().min(1) })
    .parse(await endpoint.json());
  secret = endpointBody.secret;

  const idempotencyKey = `smoke-${randomUUID()}`;
  const eventResponse = await fetch('http://127.0.0.1:3000/v1/events', {
    method: 'POST',
    headers: {
      authorization: `Bearer ${login.token}`,
      'content-type': 'application/json',
      'idempotency-key': idempotencyKey,
    },
    body: JSON.stringify({ type: 'smoke.test', payload: { smoke: true } }),
  });
  const event = z
    .object({ id: z.string().uuid(), created: z.boolean() })
    .parse(await eventResponse.json());

  const deadline = Date.now() + 20_000;
  let deliveryId: string | undefined;
  while (Date.now() < deadline) {
    const delivery = await pool.query<{ id: string; status: string }>(
      'SELECT id, status FROM deliveries WHERE event_id = $1',
      [event.id],
    );
    if (delivery.rows[0]?.status === 'delivered') {
      deliveryId = delivery.rows[0].id;
      break;
    }
    await new Promise((resolve) => setTimeout(resolve, 100));
  }

  if (!deliveryId || !received || count !== 1) {
    throw new Error(
      `Smoke delivery failed: deliveryId=${deliveryId ?? 'missing'}, received=${received}, count=${count}`,
    );
  }
  const attempts = await pool.query(
    'SELECT status_code FROM delivery_attempts WHERE delivery_id = $1',
    [deliveryId],
  );
  if (attempts.rowCount !== 1 || attempts.rows[0]?.status_code !== 200) {
    throw new Error(`Smoke attempt history failed: found ${attempts.rowCount} attempts`);
  }
  console.info('PASS smoke flow: register, login, delivered, 1 HTTP 200 attempt');

  await new Promise<void>((resolve, reject) =>
    receiver.close((error) => (error ? reject(error) : resolve())),
  );
  await pool.end();
}

main().catch((error: unknown) => {
  console.error(error);
  process.exitCode = 1;
});
