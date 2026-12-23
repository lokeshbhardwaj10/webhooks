import { randomBytes } from 'node:crypto';
import Fastify, {
  type FastifyInstance,
  type FastifyReply,
  type FastifyRequest,
} from 'fastify';
import swagger from '@fastify/swagger';
import swaggerUi from '@fastify/swagger-ui';
import bcrypt from 'bcrypt';
import jwt from 'jsonwebtoken';
import { z } from 'zod';
import { config } from '../config.js';
import { pool } from '../lib/db.js';
import { enqueueDelivery, deliveriesQueue, redis } from '../lib/redis.js';

interface Tenant {
  id: string;
  name: string;
}

interface AuthPayload {
  sub: string;
  tenantId: string;
  email: string;
}

interface StoredEvent {
  id: string;
  tenant_id: string;
  type: string;
  payload: unknown;
  idempotency_key: string;
  status: 'pending' | 'processing' | 'delivered' | 'failed';
  created_at: Date;
}

declare module 'fastify' {
  interface FastifyRequest {
    tenant: Tenant | null;
    auth: AuthPayload | null;
  }
}

const registerSchema = z.object({
  email: z.string().email().max(320),
  password: z.string().min(8).max(128),
  organizationName: z.string().trim().min(1).max(200),
});

const loginSchema = z.object({
  email: z.string().email().max(320),
  password: z.string().min(1).max(128),
  organizationId: z.string().uuid().optional(),
});

function isHttpUrl(value: string): boolean {
  try {
    return ['http:', 'https:'].includes(new URL(value).protocol);
  } catch {
    return false;
  }
}

const endpointBodySchema = z.object({
  url: z.string().url().refine(isHttpUrl),
  eventTypes: z
    .array(z.string().trim().min(1).max(200))
    .min(1)
    .default(['*']),
  active: z.boolean().optional(),
});

const endpointUpdateSchema = z
  .object({
    url: z.string().url().refine(isHttpUrl).optional(),
    eventTypes: z.array(z.string().trim().min(1).max(200)).min(1).optional(),
    active: z.boolean().optional(),
  })
  .refine((value) => Object.keys(value).length > 0);

const eventBodySchema = z
  .object({
    type: z.string().trim().min(1).max(200),
    payload: z.unknown(),
  })
  .refine((value) => value.payload !== undefined, 'payload is required');

const paramsSchema = z.object({ id: z.string().uuid() });
const paginationQuerySchema = z.object({
  limit: z.coerce.number().int().min(1).max(200).default(50),
  offset: z.coerce.number().int().min(0).default(0),
});
const eventListQuerySchema = paginationQuerySchema.extend({
  status: z.enum(['pending', 'processing', 'delivered', 'failed']).optional(),
});
const deliveryListQuerySchema = paginationQuerySchema.extend({
  status: z
    .enum(['pending', 'processing', 'delivered', 'failed', 'dead'])
    .optional(),
  event_id: z.string().uuid().optional(),
  endpoint_id: z.string().uuid().optional(),
});

const errorResponseSchema = {
  type: 'object',
  properties: {
    error: { type: 'string' },
  },
  required: ['error'],
};

const idParamsSchema = {
  type: 'object',
  properties: {
    id: { type: 'string', format: 'uuid' },
  },
  required: ['id'],
};

const registerBodySchema = {
  type: 'object',
  required: ['email', 'password', 'organizationName'],
  properties: {
    email: { type: 'string', format: 'email', maxLength: 320 },
    password: { type: 'string', minLength: 8, maxLength: 128 },
    organizationName: { type: 'string', minLength: 1, maxLength: 200 },
  },
};

const loginBodySchema = {
  type: 'object',
  required: ['email', 'password'],
  properties: {
    email: { type: 'string', format: 'email', maxLength: 320 },
    password: { type: 'string', minLength: 1, maxLength: 128 },
    organizationId: { type: 'string', format: 'uuid' },
  },
};

const endpointBodyOpenApiSchema = {
  type: 'object',
  required: ['url', 'eventTypes'],
  properties: {
    url: { type: 'string', format: 'uri' },
    eventTypes: {
      type: 'array',
      minItems: 1,
      items: { type: 'string', minLength: 1, maxLength: 200 },
    },
    active: { type: 'boolean' },
  },
};

const endpointUpdateOpenApiSchema = {
  type: 'object',
  minProperties: 1,
  properties: {
    url: { type: 'string', format: 'uri' },
    eventTypes: {
      type: 'array',
      minItems: 1,
      items: { type: 'string', minLength: 1, maxLength: 200 },
    },
    active: { type: 'boolean' },
  },
};

const eventBodyOpenApiSchema = {
  type: 'object',
  required: ['type', 'payload'],
  properties: {
    type: { type: 'string', minLength: 1, maxLength: 200 },
    payload: {},
  },
};

function unauthorized(reply: FastifyReply, message = 'Unauthorized'): void {
  void reply.code(401).send({ error: message });
}

function validationError(reply: FastifyReply, error: z.ZodError): void {
  void reply.code(400).send({ error: 'Invalid request', details: error.issues });
}

function requireTenant(request: FastifyRequest): Tenant {
  if (!request.tenant) throw new Error('Authenticated tenant is unavailable');
  return request.tenant;
}

function signToken(payload: AuthPayload): string {
  return jwt.sign(payload, config.JWT_SECRET, {
    expiresIn: config.JWT_EXPIRES_IN,
  } as jwt.SignOptions);
}

export async function createApp(): Promise<FastifyInstance> {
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
  app.decorateRequest('auth', null);

  await app.register(swagger, {
    openapi: {
      info: {
        title: 'Webhook Delivery Service',
        description: 'Multi-tenant webhook ingestion and delivery API',
        version: '1.0.0',
      },
      components: {
        securitySchemes: {
          bearerAuth: {
            type: 'http',
            scheme: 'bearer',
            bearerFormat: 'JWT',
          },
        },
      },
      security: [{ bearerAuth: [] }],
    },
  });
  await app.register(swaggerUi, {
    routePrefix: '/docs',
    uiConfig: {
      docExpansion: 'list',
      deepLinking: true,
    },
  });

  app.addHook('preHandler', async (request, reply) => {
    if (
      (!request.url.startsWith('/v1/') && request.url !== '/metrics') ||
      request.url.startsWith('/v1/auth/')
    ) return;
    const match = request.headers.authorization?.match(/^Bearer\s+(.+)$/i);
    if (!match?.[1]) {
      unauthorized(reply);
      return;
    }
    try {
      const payload = jwt.verify(match[1], config.JWT_SECRET) as jwt.JwtPayload &
        AuthPayload;
      const tenantId = payload.tenantId;
      if (!payload.sub || !tenantId) throw new Error('Invalid token');

      const membership = await pool.query<{ tenant_id: string }>(
        `SELECT tenant_id FROM tenant_memberships
         WHERE user_id = $1 AND tenant_id = $2`,
        [payload.sub, tenantId],
      );
      if (!membership.rowCount) {
        unauthorized(reply);
        return;
      }
      const tenant = await pool.query<Tenant>(
        'SELECT id, name FROM tenants WHERE id = $1',
        [tenantId],
      );
      if (!tenant.rowCount || !tenant.rows[0]) {
        unauthorized(reply);
        return;
      }
      request.auth = {
        sub: payload.sub,
        tenantId,
        email: payload.email,
      };
      request.tenant = tenant.rows[0];
    } catch {
      unauthorized(reply);
    }
  });

  app.get('/', {
    schema: {
      summary: 'Service metadata',
      security: [],
      tags: ['system'],
      response: {
        200: {
          type: 'object',
          properties: {
            service: { type: 'string' },
            version: { type: 'string' },
            links: { type: 'object', additionalProperties: { type: 'string' } },
          },
        },
      },
    },
  }, async () => ({
    service: 'webhook-delivery-service',
    version: '1.0.0',
    links: {
      docs: '/docs',
      health: '/healthz',
      register: '/v1/auth/register',
      login: '/v1/auth/login',
      endpoints: '/v1/endpoints',
      events: '/v1/events',
      stats: '/v1/stats',
    },
  }));

  app.get('/healthz', {
    schema: {
      summary: 'Health check',
      security: [],
      tags: ['system'],
      response: {
        200: { type: 'object', properties: { status: { type: 'string' } } },
        503: { type: 'object', properties: { status: { type: 'string' } } },
      },
    },
  }, async (_request, reply) => {
    try {
      await pool.query('SELECT 1');
      await redis.ping();
      return { status: 'ok' };
    } catch (error) {
      app.log.error({ err: error }, 'Health check failed');
      return reply.code(503).send({ status: 'unavailable' });
    }
  });

  app.post('/v1/auth/register', {
    schema: {
      summary: 'Register user and organization',
      security: [],
      tags: ['authentication'],
      body: registerBodySchema,
      response: {
        201: {
          type: 'object',
          required: ['token', 'tenant', 'user'],
          properties: {
            token: { type: 'string' },
            tenant: {
              type: 'object',
              properties: { id: { type: 'string', format: 'uuid' }, name: { type: 'string' } },
            },
            user: {
              type: 'object',
              properties: { id: { type: 'string', format: 'uuid' }, email: { type: 'string', format: 'email' } },
            },
          },
        },
        400: errorResponseSchema,
        409: errorResponseSchema,
      },
    },
  }, async (request, reply) => {
    const parsed = registerSchema.safeParse(request.body);
    if (!parsed.success) return validationError(reply, parsed.error);

    const existing = await pool.query(
      'SELECT id FROM users WHERE email = $1',
      [parsed.data.email.toLowerCase()],
    );
    if (existing.rowCount) return reply.code(409).send({ error: 'Email already registered' });

    const passwordHash = await bcrypt.hash(parsed.data.password, 12);
    const apiKeyHash = randomBytes(32).toString('hex');
    const client = await pool.connect();
    try {
      await client.query('BEGIN');
      const user = await client.query<{ id: string }>(
        `INSERT INTO users (email, password_hash)
         VALUES ($1, $2) RETURNING id`,
        [parsed.data.email.toLowerCase(), passwordHash],
      );
      const tenant = await client.query<{ id: string; name: string }>(
        `INSERT INTO tenants (name, api_key_hash)
         VALUES ($1, $2) RETURNING id, name`,
        [parsed.data.organizationName, apiKeyHash],
      );
      if (!user.rows[0] || !tenant.rows[0]) throw new Error('Registration insert failed');
      await client.query(
        `INSERT INTO tenant_memberships (user_id, tenant_id, role)
         VALUES ($1, $2, 'owner')`,
        [user.rows[0].id, tenant.rows[0].id],
      );
      await client.query('COMMIT');
      const payload: AuthPayload = {
        sub: user.rows[0].id,
        tenantId: tenant.rows[0].id,
        email: parsed.data.email.toLowerCase(),
      };
      return reply.code(201).send({
        token: signToken(payload),
        tenant: tenant.rows[0],
        user: { id: user.rows[0].id, email: payload.email },
      });
    } catch (error) {
      await client.query('ROLLBACK');
      throw error;
    } finally {
      client.release();
    }
  });

  app.post('/v1/auth/login', {
    schema: {
      summary: 'Login and receive JWT',
      security: [],
      tags: ['authentication'],
      body: loginBodySchema,
      response: {
        200: {
          type: 'object',
          properties: {
            token: { type: 'string' },
            tenant: {
              type: 'object',
              properties: { id: { type: 'string', format: 'uuid' }, name: { type: 'string' } },
            },
          },
        },
        400: errorResponseSchema,
        401: errorResponseSchema,
        403: errorResponseSchema,
      },
    },
  }, async (request, reply) => {
    const parsed = loginSchema.safeParse(request.body);
    if (!parsed.success) return validationError(reply, parsed.error);

    const user = await pool.query<{ id: string; email: string; password_hash: string }>(
      `SELECT id, email, password_hash FROM users WHERE email = $1`,
      [parsed.data.email.toLowerCase()],
    );
    if (!user.rows[0] || !(await bcrypt.compare(parsed.data.password, user.rows[0].password_hash))) {
      return reply.code(401).send({ error: 'Invalid email or password' });
    }

    const membership = await pool.query<{ tenant_id: string; name: string }>(
      `SELECT tm.tenant_id, t.name
       FROM tenant_memberships tm
       JOIN tenants t ON t.id = tm.tenant_id
       WHERE tm.user_id = $1
       ORDER BY tm.tenant_id
       LIMIT 1`,
      [user.rows[0].id],
    );
    let organization = membership.rows[0];
    if (parsed.data.organizationId) {
      const selected = await pool.query<{ tenant_id: string; name: string }>(
        `SELECT tm.tenant_id, t.name
         FROM tenant_memberships tm
         JOIN tenants t ON t.id = tm.tenant_id
         WHERE tm.user_id = $1 AND tm.tenant_id = $2`,
        [user.rows[0].id, parsed.data.organizationId],
      );
      organization = selected.rows[0];
    }
    if (!organization) return reply.code(403).send({ error: 'No organization membership' });

    const payload: AuthPayload = {
      sub: user.rows[0].id,
      tenantId: organization.tenant_id,
      email: user.rows[0].email,
    };
    return {
      token: signToken(payload),
      tenant: { id: organization.tenant_id, name: organization.name },
    };
  });

  app.get('/v1/organizations', {
    schema: {
      summary: 'List organizations',
      tags: ['organizations'],
      response: {
        200: {
          type: 'object',
          properties: {
            organizations: {
              type: 'array',
              items: { type: 'object', properties: { id: { type: 'string', format: 'uuid' }, name: { type: 'string' } } },
            },
          },
        },
      },
    },
  }, async (request) => {
    const auth = request.auth;
    if (!auth) throw new Error('Authenticated user is unavailable');
    const result = await pool.query(
      `SELECT t.id, t.name
       FROM tenant_memberships tm
       JOIN tenants t ON t.id = tm.tenant_id
       WHERE tm.user_id = $1
       ORDER BY t.name`,
      [auth.sub],
    );
    return { organizations: result.rows };
  });

  app.post('/v1/endpoints', {
    schema: {
      summary: 'Create endpoint',
      tags: ['endpoints'],
      body: endpointBodyOpenApiSchema,
      response: {
        201: {
          type: 'object',
          properties: {
            id: { type: 'string', format: 'uuid' },
            url: { type: 'string', format: 'uri' },
            active: { type: 'boolean' },
            event_types: { type: 'array', items: { type: 'string' } },
            secret: { type: 'string' },
            created_at: { type: 'string', format: 'date-time' },
          },
        },
        400: errorResponseSchema,
        401: errorResponseSchema,
      },
    },
  }, async (request, reply) => {
    const parsed = endpointBodySchema.safeParse(request.body);
    if (!parsed.success) return validationError(reply, parsed.error);
    const tenant = requireTenant(request);
    const secret = randomBytes(32).toString('hex');
    const result = await pool.query(
      `INSERT INTO endpoints (tenant_id, url, secret, active, event_types)
       VALUES ($1, $2, $3, $4, $5)
       RETURNING id, url, active, event_types, created_at`,
      [tenant.id, parsed.data.url, secret, parsed.data.active ?? true, parsed.data.eventTypes],
    );
    return reply.code(201).send({ ...result.rows[0], secret });
  });

  app.get('/v1/endpoints', {
    schema: {
      summary: 'List endpoints',
      tags: ['endpoints'],
      response: {
        200: {
          type: 'object',
          properties: {
            endpoints: { type: 'array', items: { type: 'object', additionalProperties: true } },
          },
        },
      },
    },
  }, async (request) => {
    const tenant = requireTenant(request);
    const result = await pool.query(
      `SELECT id, url, active, event_types, created_at
       FROM endpoints WHERE tenant_id = $1 ORDER BY created_at DESC`,
      [tenant.id],
    );
    return { endpoints: result.rows };
  });

  app.get('/v1/endpoints/:id', {
    schema: { summary: 'Get endpoint', tags: ['endpoints'], params: idParamsSchema, response: { 200: { type: 'object', additionalProperties: true }, 404: errorResponseSchema } },
  }, async (request, reply) => {
    const parsed = paramsSchema.safeParse(request.params);
    if (!parsed.success) return validationError(reply, parsed.error);
    const tenant = requireTenant(request);
    const result = await pool.query(
      `SELECT id, url, active, event_types, created_at
       FROM endpoints WHERE id = $1 AND tenant_id = $2`,
      [parsed.data.id, tenant.id],
    );
    if (!result.rowCount) return reply.code(404).send({ error: 'Not found' });
    return result.rows[0];
  });

  app.patch('/v1/endpoints/:id', {
    schema: {
      summary: 'Update endpoint',
      tags: ['endpoints'],
      params: idParamsSchema,
      body: endpointUpdateOpenApiSchema,
      response: {
        200: {
          type: 'object',
          properties: {
            id: { type: 'string', format: 'uuid' },
            url: { type: 'string', format: 'uri' },
            active: { type: 'boolean' },
            event_types: { type: 'array', items: { type: 'string' } },
            created_at: { type: 'string', format: 'date-time' },
          },
        },
        400: errorResponseSchema,
        404: errorResponseSchema,
      },
    },
  }, async (request, reply) => {
    const parsedParams = paramsSchema.safeParse(request.params);
    if (!parsedParams.success) return validationError(reply, parsedParams.error);
    const parsed = endpointUpdateSchema.safeParse(request.body);
    if (!parsed.success) return validationError(reply, parsed.error);
    const tenant = requireTenant(request);

    const result = await pool.query(
      `UPDATE endpoints
       SET url = COALESCE($3, url),
           event_types = COALESCE($4, event_types),
           active = COALESCE($5, active)
       WHERE id = $1 AND tenant_id = $2
       RETURNING id, url, active, event_types, created_at`,
      [
        parsedParams.data.id,
        tenant.id,
        parsed.data.url ?? null,
        parsed.data.eventTypes ?? null,
        parsed.data.active ?? null,
      ],
    );
    if (!result.rowCount) return reply.code(404).send({ error: 'Not found' });
    return result.rows[0];
  });

  app.delete('/v1/endpoints/:id', {
    schema: { summary: 'Delete endpoint', tags: ['endpoints'], params: idParamsSchema, response: { 204: { type: 'null' }, 404: errorResponseSchema } },
  }, async (request, reply) => {
    const parsed = paramsSchema.safeParse(request.params);
    if (!parsed.success) return validationError(reply, parsed.error);
    const tenant = requireTenant(request);
    const result = await pool.query(
      'DELETE FROM endpoints WHERE id = $1 AND tenant_id = $2',
      [parsed.data.id, tenant.id],
    );
    if (!result.rowCount) return reply.code(404).send({ error: 'Not found' });
    return reply.code(204).send();
  });

  app.post('/v1/events', {
    schema: {
      summary: 'Ingest event',
      tags: ['events'],
      headers: {
        type: 'object',
        required: ['idempotency-key'],
        properties: {
          'idempotency-key': { type: 'string', maxLength: 255 },
        },
      },
      body: eventBodyOpenApiSchema,
      response: {
        200: {
          type: 'object',
          properties: {
            id: { type: 'string', format: 'uuid' },
            type: { type: 'string' },
            payload: {},
            created: { type: 'boolean' },
          },
        },
        202: {
          type: 'object',
          properties: {
            id: { type: 'string', format: 'uuid' },
            type: { type: 'string' },
            payload: {},
            created: { type: 'boolean' },
          },
        },
        400: errorResponseSchema,
        503: {
          type: 'object',
          properties: {
            error: { type: 'string' },
            event_id: { type: 'string', format: 'uuid' },
          },
        },
      },
    },
  }, async (request, reply) => {
    const idempotencyKey = request.headers['idempotency-key'];
    const key = Array.isArray(idempotencyKey) ? idempotencyKey[0] : idempotencyKey;
    if (!key || key.length > 255) {
      return reply.code(400).send({ error: 'A valid Idempotency-Key is required' });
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
        `INSERT INTO events (tenant_id, type, payload, idempotency_key, status)
         VALUES ($1, $2, $3, $4, 'pending')
         ON CONFLICT (tenant_id, idempotency_key) DO NOTHING
         RETURNING id, tenant_id, type, payload, idempotency_key, status, created_at`,
        [tenant.id, parsed.data.type, parsed.data.payload, key],
      );
      if (!inserted.rowCount) {
        const existing = await client.query<StoredEvent>(
          `SELECT id, tenant_id, type, payload, idempotency_key, status, created_at
           FROM events WHERE tenant_id = $1 AND idempotency_key = $2`,
          [tenant.id, key],
        );
        event = existing.rows[0]!;
        created = false;
      } else {
        event = inserted.rows[0]!;
        const deliveries = await client.query<{ id: string }>(
          `INSERT INTO deliveries (event_id, endpoint_id)
           SELECT $1, id FROM endpoints
           WHERE tenant_id = $2 AND active = true
             AND ('*' = ANY(event_types) OR $3 = ANY(event_types))
           RETURNING id`,
          [event.id, tenant.id, event.type],
        );
        deliveryIds = deliveries.rows.map((row) => row.id);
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
        request.log.error({ err: error, eventId: event.id }, 'Failed to enqueue deliveries');
        return reply.code(503).send({
          error: 'Event accepted, but delivery scheduling failed and retry is pending',
          event_id: event.id,
        });
      }
    }
    return reply.code(created ? 202 : 200).send({ ...event, created });
  });

  app.get('/v1/events', {
    schema: {
      summary: 'List events',
      tags: ['events'],
      querystring: {
        type: 'object',
        properties: {
          status: { type: 'string', enum: ['pending', 'processing', 'delivered', 'failed'] },
          limit: { type: 'integer', minimum: 1, maximum: 200, default: 50 },
          offset: { type: 'integer', minimum: 0, default: 0 },
        },
      },
      response: {
        200: {
          type: 'object',
          properties: {
            events: { type: 'array', items: { type: 'object', additionalProperties: true } },
            total: { type: 'integer' },
            limit: { type: 'integer' },
            offset: { type: 'integer' },
          },
        },
      },
    },
  }, async (request, reply) => {
    const parsedQuery = eventListQuerySchema.safeParse(request.query);
    if (!parsedQuery.success) return validationError(reply, parsedQuery.error);
    const tenant = requireTenant(request);
    const values: unknown[] = [tenant.id];
    const conditions = ['tenant_id = $1'];
    if (parsedQuery.data.status) {
      values.push(parsedQuery.data.status);
      conditions.push(`status = $${values.length}`);
    }
    const whereClause = conditions.join(' AND ');
    const [count, result] = await Promise.all([
      pool.query<{ total: string }>(
        `SELECT count(*)::text AS total FROM events WHERE ${whereClause}`,
        values,
      ),
      pool.query(
        `SELECT id, type, payload, idempotency_key, status, created_at
         FROM events WHERE ${whereClause}
         ORDER BY created_at DESC
         LIMIT $${values.length + 1} OFFSET $${values.length + 2}`,
        [...values, parsedQuery.data.limit, parsedQuery.data.offset],
      ),
    ]);
    return {
      events: result.rows,
      total: Number(count.rows[0]?.total ?? 0),
      limit: parsedQuery.data.limit,
      offset: parsedQuery.data.offset,
    };
  });

  app.get('/v1/events/:id', {
    schema: { summary: 'Get event', tags: ['events'], params: idParamsSchema, response: { 200: { type: 'object', additionalProperties: true }, 404: errorResponseSchema } },
  }, async (request, reply) => {
    const parsed = paramsSchema.safeParse(request.params);
    if (!parsed.success) return validationError(reply, parsed.error);
    const tenant = requireTenant(request);
    const result = await pool.query(
      `SELECT id, type, payload, idempotency_key, status, created_at
       FROM events WHERE id = $1 AND tenant_id = $2`,
      [parsed.data.id, tenant.id],
    );
    if (!result.rowCount) return reply.code(404).send({ error: 'Not found' });
    return result.rows[0];
  });

  app.get('/v1/deliveries', {
    schema: {
      summary: 'List deliveries',
      tags: ['deliveries'],
      querystring: {
        type: 'object',
        properties: {
          status: { type: 'string', enum: ['pending', 'processing', 'delivered', 'failed', 'dead'] },
          event_id: { type: 'string', format: 'uuid' },
          endpoint_id: { type: 'string', format: 'uuid' },
          limit: { type: 'integer', minimum: 1, maximum: 200, default: 50 },
          offset: { type: 'integer', minimum: 0, default: 0 },
        },
      },
      response: {
        200: {
          type: 'object',
          properties: {
            deliveries: { type: 'array', items: { type: 'object', additionalProperties: true } },
            total: { type: 'integer' },
            limit: { type: 'integer' },
            offset: { type: 'integer' },
          },
        },
      },
    },
  }, async (request, reply) => {
    const parsedQuery = deliveryListQuerySchema.safeParse(request.query);
    if (!parsedQuery.success) return validationError(reply, parsedQuery.error);
    const tenant = requireTenant(request);
    const values: unknown[] = [tenant.id];
    const conditions = ['e.tenant_id = $1'];
    if (parsedQuery.data.status) {
      values.push(parsedQuery.data.status);
      conditions.push(`d.status = $${values.length}`);
    }
    if (parsedQuery.data.event_id) {
      values.push(parsedQuery.data.event_id);
      conditions.push(`d.event_id = $${values.length}`);
    }
    if (parsedQuery.data.endpoint_id) {
      values.push(parsedQuery.data.endpoint_id);
      conditions.push(`d.endpoint_id = $${values.length}`);
    }
    const whereClause = conditions.join(' AND ');
    const [count, result] = await Promise.all([
      pool.query<{ total: string }>(
        `SELECT count(*)::text AS total
         FROM deliveries d
         JOIN events e ON e.id = d.event_id
         WHERE ${whereClause}`,
        values,
      ),
      pool.query(
        `SELECT d.id, d.event_id, d.endpoint_id, d.status, d.attempt_count,
                d.next_attempt_at, d.last_status_code, d.last_error
         FROM deliveries d
         JOIN events e ON e.id = d.event_id
         WHERE ${whereClause}
         ORDER BY d.created_at DESC, d.id
         LIMIT $${values.length + 1} OFFSET $${values.length + 2}`,
        [...values, parsedQuery.data.limit, parsedQuery.data.offset],
      ),
    ]);
    return {
      deliveries: result.rows,
      total: Number(count.rows[0]?.total ?? 0),
      limit: parsedQuery.data.limit,
      offset: parsedQuery.data.offset,
    };
  });

  app.get('/v1/deliveries/:id', {
    schema: { summary: 'Get delivery and attempts', tags: ['deliveries'], params: idParamsSchema, response: { 200: { type: 'object', additionalProperties: true }, 404: errorResponseSchema } },
  }, async (request, reply) => {
    const parsed = paramsSchema.safeParse(request.params);
    if (!parsed.success) return validationError(reply, parsed.error);
    const tenant = requireTenant(request);
    const delivery = await pool.query(
      `SELECT d.id, d.event_id, d.endpoint_id, d.status, d.attempt_count,
              d.next_attempt_at, d.last_status_code, d.last_error
       FROM deliveries d
       JOIN events e ON e.id = d.event_id
       WHERE d.id = $1 AND e.tenant_id = $2`,
      [parsed.data.id, tenant.id],
    );
    if (!delivery.rowCount) return reply.code(404).send({ error: 'Not found' });
    const attempts = await pool.query(
      `SELECT id, attempted_at, status_code, latency_ms, error
       FROM delivery_attempts
       WHERE delivery_id = $1
       ORDER BY attempted_at`,
      [parsed.data.id],
    );
    return { ...delivery.rows[0], attempts: attempts.rows };
  });

  app.get('/v1/stats', {
    schema: {
      summary: 'Tenant event statistics',
      tags: ['monitoring'],
      response: {
        200: {
          type: 'object',
          properties: {
            totalEvents: { type: 'integer' },
            successful: { type: 'integer' },
            failed: { type: 'integer' },
            pending: { type: 'integer' },
          },
        },
      },
    },
  }, async (request) => {
    const tenant = requireTenant(request);
    const result = await pool.query<{ total: string; successful: string; failed: string; pending: string }>(
      `WITH tenant_events AS (
         SELECT id, status FROM events WHERE tenant_id = $1
       )
       SELECT
         count(*)::text AS total,
         count(*) FILTER (WHERE status = 'delivered')::text AS successful,
         count(*) FILTER (WHERE status = 'failed')::text AS failed,
         count(*) FILTER (WHERE status IN ('pending', 'processing'))::text AS pending
       FROM tenant_events`,
      [tenant.id],
    );
    const row = result.rows[0];
    return {
      totalEvents: Number(row?.total ?? 0),
      successful: Number(row?.successful ?? 0),
      failed: Number(row?.failed ?? 0),
      pending: Number(row?.pending ?? 0),
    };
  });

  app.get('/metrics', {
    schema: {
      summary: 'Tenant Prometheus metrics',
      tags: ['monitoring'],
      produces: ['text/plain'],
      response: {
        200: { type: 'string' },
        401: errorResponseSchema,
      },
    },
  }, async (request, reply) => {
    const tenant = requireTenant(request);
    const [events, statuses, counts] = await Promise.all([
      pool.query<{ count: string }>('SELECT count(*)::text AS count FROM events WHERE tenant_id = $1', [tenant.id]),
      pool.query<{ status: string; count: string }>(
        `SELECT d.status, count(*)::text AS count
         FROM deliveries d JOIN events e ON e.id = d.event_id
         WHERE e.tenant_id = $1 GROUP BY d.status`,
        [tenant.id],
      ),
      deliveriesQueue.getJobCounts('waiting', 'active', 'delayed'),
    ]);
    const lines = [
      '# HELP events_ingested Total events ingested',
      '# TYPE events_ingested counter',
      `events_ingested ${events.rows[0]?.count ?? '0'}`,
      '# HELP deliveries_by_status Deliveries grouped by status',
      '# TYPE deliveries_by_status gauge',
      ...['pending', 'processing', 'delivered', 'failed', 'dead'].map((status) => {
        const count = statuses.rows.find((row) => row.status === status)?.count ?? '0';
        return `deliveries_by_status{status="${status}"} ${count}`;
      }),
      '# HELP delivery_queue_depth BullMQ delivery jobs waiting, active, or delayed',
      '# TYPE delivery_queue_depth gauge',
      `delivery_queue_depth ${(counts.waiting ?? 0) + (counts.active ?? 0) + (counts.delayed ?? 0)}`,
    ];
    return reply.type('text/plain; version=0.0.4; charset=UTF-8').send(`${lines.join('\n')}\n`);
  });

  return app;
}
