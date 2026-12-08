import { createHash, randomBytes } from 'node:crypto';
import { createRequire } from 'node:module';
import Fastify, {
  type FastifyInstance,
  type FastifyReply,
  type FastifyRequest,
} from 'fastify';
import { z } from 'zod';
import { config } from '../config.js';
import { pool } from '../lib/db.js';
import { consumeTenantToken } from '../lib/rateLimit.js';
import { deliveriesQueue, enqueueDelivery, redis } from '../lib/redis.js';

interface Tenant {
  id: string;
  name: string;
  rate_limit_per_min: number;
}

interface StoredEvent {
  id: string;
  type: string;
  payload: unknown;
  idempotency_key: string;
  created_at: Date;
}

declare module 'fastify' {
  interface FastifyRequest {
    tenant: Tenant | null;
  }
}

const endpointBodySchema = z.object({
  url: z
    .string()
    .url()
    .refine((value) => {
      const protocol = new URL(value).protocol;
      return protocol === 'http:' || protocol === 'https:';
    }, 'Endpoint URL must use HTTP or HTTPS'),
});

const eventBodySchema = z
  .object({
    type: z.string().min(1).max(200),
    payload: z.unknown(),
  })
  .refine((value) => value.payload !== undefined, 'payload is required');

const paramsSchema = z.object({ id: z.string().uuid() });
const packageMetadata = z
  .object({ name: z.string(), version: z.string() })
  .parse(createRequire(import.meta.url)('../../package.json'));

function unauthorized(reply: FastifyReply): void {
  void reply.code(401).send({ error: 'Unauthorized' });
}

async function authenticate(
  request: FastifyRequest,
  reply: FastifyReply,
): Promise<void> {
  if (!request.url.startsWith('/v1/')) return;

  const authorization = request.headers.authorization;
  const match = authorization?.match(/^Bearer\s+(.+)$/i);
  if (!match?.[1]) {
    unauthorized(reply);
    return;
  }

  const apiKeyHash = createHash('sha256').update(match[1]).digest('hex');
  const result = await pool.query<Tenant>(
    'SELECT id, name, rate_limit_per_min FROM tenants WHERE api_key_hash = $1',
    [apiKeyHash],
  );
  const tenant = result.rows[0];
  if (!tenant) {
    unauthorized(reply);
    return;
  }
  request.tenant = tenant;
  const rate = await consumeTenantToken(
    redis,
    tenant.id,
    tenant.rate_limit_per_min,
  );
  reply.header('X-RateLimit-Limit', rate.limit);
  reply.header('X-RateLimit-Remaining', rate.remaining);
  reply.header('X-RateLimit-Reset', rate.resetAtSeconds);
  if (!rate.allowed) {
    reply.header('Retry-After', rate.retryAfterSeconds);
    await reply.code(429).send({ error: 'Rate limit exceeded' });
  }
}

function requireTenant(request: FastifyRequest): Tenant {
  if (!request.tenant) throw new Error('Authenticated tenant is unavailable');
  return request.tenant;
}

function validationError(reply: FastifyReply, error: z.ZodError): void {
  void reply
    .code(400)
    .send({ error: 'Invalid request', details: error.issues });
}

export function createApp(): FastifyInstance {
  const app = Fastify({
    logger: {
      level: config.LOG_LEVEL,
      redact: {
        paths: ['req.headers.authorization', 'req.headers.cookie'],
        censor: '[REDACTED]',
      },
    },
  });

  app.decorateRequest('tenant', null);
  app.addHook('preHandler', authenticate);

  app.get('/', async () => ({
    service: packageMetadata.name,
    version: packageMetadata.version,
    links: {
      health: '/healthz',
      metrics: '/metrics',
      endpoints: '/v1/endpoints',
      events: '/v1/events',
      event: '/v1/events/:id',
      delivery: '/v1/deliveries/:id',
      replay: '/v1/deliveries/:id/replay',
    },
  }));

  app.get('/healthz', async (_request, reply) => {
    try {
      await pool.query('SELECT 1');
      await redis.ping();
      return { status: 'ok' };
    } catch (error) {
      app.log.error({ err: error }, 'Health check failed');
      return reply.code(503).send({ status: 'unavailable' });
    }
  });

  app.post('/v1/endpoints', async (request, reply) => {
    const parsed = endpointBodySchema.safeParse(request.body);
    if (!parsed.success) return validationError(reply, parsed.error);
    const tenant = requireTenant(request);
    const secret = randomBytes(32).toString('hex');
    const result = await pool.query<{
      id: string;
      url: string;
      active: boolean;
      created_at: Date;
    }>(
      `INSERT INTO endpoints (tenant_id, url, secret)
       VALUES ($1, $2, $3)
       RETURNING id, url, active, created_at`,
      [tenant.id, parsed.data.url, secret],
    );
    return reply.code(201).send({ ...result.rows[0], secret });
  });

  app.get('/v1/endpoints', async (request) => {
    const tenant = requireTenant(request);
    const result = await pool.query(
      `SELECT id, url, active, consecutive_failures, created_at
       FROM endpoints WHERE tenant_id = $1 ORDER BY created_at DESC`,
      [tenant.id],
    );
    return { endpoints: result.rows };
  });

  app.patch('/v1/endpoints/:id', async (request, reply) => {
    const parsedParams = paramsSchema.safeParse(request.params);
    if (!parsedParams.success)
      return validationError(reply, parsedParams.error);
    const tenant = requireTenant(request);
    const result = await pool.query(
      `UPDATE endpoints SET active = false
       WHERE id = $1 AND tenant_id = $2
       RETURNING id, url, active, created_at`,
      [parsedParams.data.id, tenant.id],
    );
    if (!result.rowCount) return reply.code(404).send({ error: 'Not found' });
    return result.rows[0];
  });

  app.post('/v1/events', async (request, reply) => {
    const keyHeader = request.headers['idempotency-key'];
    const idempotencyKey = Array.isArray(keyHeader) ? keyHeader[0] : keyHeader;
    if (!idempotencyKey || idempotencyKey.length > 255) {
      return reply
        .code(400)
        .send({ error: 'A valid Idempotency-Key is required' });
    }
    const parsed = eventBodySchema.safeParse(request.body);
    if (!parsed.success) return validationError(reply, parsed.error);

    const tenant = requireTenant(request);
    const client = await pool.connect();
    let event: StoredEvent;
    let created = true;
    let deliveryIds: string[] = [];
    try {
      await client.query('BEGIN');
      const inserted = await client.query<StoredEvent>(
        `INSERT INTO events (tenant_id, type, payload, idempotency_key)
         VALUES ($1, $2, $3, $4)
         ON CONFLICT (tenant_id, idempotency_key) DO NOTHING
         RETURNING id, type, payload, idempotency_key, created_at`,
        [tenant.id, parsed.data.type, parsed.data.payload, idempotencyKey],
      );
      if (!inserted.rowCount) {
        const existing = await client.query<StoredEvent>(
          `SELECT id, type, payload, idempotency_key, created_at
           FROM events WHERE tenant_id = $1 AND idempotency_key = $2`,
          [tenant.id, idempotencyKey],
        );
        const row = existing.rows[0];
        if (!row) throw new Error('Conflicting event could not be loaded');
        event = row;
        created = false;
      } else {
        const row = inserted.rows[0];
        if (!row) throw new Error('Inserted event id is missing');
        event = row;
        const deliveries = await client.query<{ id: string }>(
          `INSERT INTO deliveries (event_id, endpoint_id)
           SELECT $1, id FROM endpoints
           WHERE tenant_id = $2 AND active = true
           RETURNING id`,
          [event.id, tenant.id],
        );
        deliveryIds = deliveries.rows.map((delivery) => delivery.id);
      }
      await client.query('COMMIT');
    } catch (error) {
      await client.query('ROLLBACK');
      throw error;
    } finally {
      client.release();
    }

    if (created) {
      try {
        await Promise.all(deliveryIds.map((id) => enqueueDelivery(id)));
      } catch (error) {
        request.log.error(
          { err: error, eventId: event.id },
          'Failed to enqueue deliveries',
        );
        return reply.code(503).send({
          error: 'Event accepted but delivery scheduling is delayed',
          event_id: event.id,
        });
      }
    }
    return reply.code(created ? 202 : 200).send({ ...event, created });
  });

  app.get('/v1/events/:id', async (request, reply) => {
    const parsedParams = paramsSchema.safeParse(request.params);
    if (!parsedParams.success)
      return validationError(reply, parsedParams.error);
    const tenant = requireTenant(request);
    const result = await pool.query(
      `SELECT id, type, payload, idempotency_key, created_at
       FROM events WHERE id = $1 AND tenant_id = $2`,
      [parsedParams.data.id, tenant.id],
    );
    if (!result.rowCount) return reply.code(404).send({ error: 'Not found' });
    return result.rows[0];
  });

  app.get('/v1/deliveries/:id', async (request, reply) => {
    const parsedParams = paramsSchema.safeParse(request.params);
    if (!parsedParams.success)
      return validationError(reply, parsedParams.error);
    const tenant = requireTenant(request);
    const delivery = await pool.query(
      `SELECT d.id, d.event_id, d.endpoint_id, d.status, d.attempt_count,
              d.next_attempt_at, d.last_status_code, d.last_error
       FROM deliveries d JOIN events e ON e.id = d.event_id
       WHERE d.id = $1 AND e.tenant_id = $2`,
      [parsedParams.data.id, tenant.id],
    );
    if (!delivery.rowCount) return reply.code(404).send({ error: 'Not found' });
    const attempts = await pool.query(
      `SELECT id, attempted_at, status_code, latency_ms, error
       FROM delivery_attempts WHERE delivery_id = $1 ORDER BY attempted_at`,
      [parsedParams.data.id],
    );
    return { ...delivery.rows[0], attempts: attempts.rows };
  });

  app.post('/v1/deliveries/:id/replay', async (request, reply) => {
    const parsedParams = paramsSchema.safeParse(request.params);
    if (!parsedParams.success)
      return validationError(reply, parsedParams.error);
    const tenant = requireTenant(request);
    const revived = await pool.query<{ id: string }>(
      `UPDATE deliveries d SET status = 'pending', attempt_count = 0,
              next_attempt_at = NULL, last_status_code = NULL, last_error = NULL
       FROM events e
       WHERE d.id = $1 AND d.event_id = e.id AND e.tenant_id = $2
         AND d.status = 'dead'
       RETURNING d.id`,
      [parsedParams.data.id, tenant.id],
    );
    const delivery = revived.rows[0];
    if (!delivery)
      return reply.code(409).send({ error: 'Delivery is not replayable' });
    await enqueueDelivery(delivery.id);
    return reply.code(202).send({ id: delivery.id, status: 'pending' });
  });

  app.get('/metrics', async (_request, reply) => {
    const [events, statuses, counts] = await Promise.all([
      pool.query<{ count: string }>(
        'SELECT count(*)::text AS count FROM events',
      ),
      pool.query<{ status: string; count: string }>(
        'SELECT status, count(*)::text AS count FROM deliveries GROUP BY status',
      ),
      deliveriesQueue.getJobCounts('waiting', 'active', 'delayed'),
    ]);
    const lines = [
      '# HELP events_ingested Total events ingested',
      '# TYPE events_ingested counter',
      `events_ingested ${events.rows[0]?.count ?? '0'}`,
      '# HELP deliveries_by_status Deliveries grouped by status',
      '# TYPE deliveries_by_status gauge',
      ...['pending', 'delivered', 'dead'].map((status) => {
        const count =
          statuses.rows.find((row) => row.status === status)?.count ?? '0';
        return `deliveries_by_status{status="${status}"} ${count}`;
      }),
      '# HELP delivery_queue_depth BullMQ delivery jobs waiting, active, or delayed',
      '# TYPE delivery_queue_depth gauge',
      `delivery_queue_depth ${(counts.waiting ?? 0) + (counts.active ?? 0) + (counts.delayed ?? 0)}`,
    ];
    return reply
      .type('text/plain; version=0.0.4; charset=utf-8')
      .send(`${lines.join('\n')}\n`);
  });

  return app;
}
