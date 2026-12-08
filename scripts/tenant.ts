import { createHash, randomBytes } from 'node:crypto';
import type { Pool } from 'pg';

export interface CreatedTenant {
  id: string;
  name: string;
  apiKey: string;
}

function generateApiKey(): string {
  return `whk_${randomBytes(32).toString('base64url')}`;
}

function hashApiKey(apiKey: string): string {
  return createHash('sha256').update(apiKey).digest('hex');
}

export async function createTenantWithKey(
  database: Pool,
  name: string,
  rateLimitPerMinute = 600,
): Promise<CreatedTenant> {
  const apiKey = generateApiKey();
  const result = await database.query<{ id: string }>(
    `INSERT INTO tenants (name, api_key_hash, rate_limit_per_min)
     VALUES ($1, $2, $3)
     RETURNING id`,
    [name, hashApiKey(apiKey), rateLimitPerMinute],
  );
  const tenant = result.rows[0];
  if (!tenant) throw new Error('Tenant insert did not return an id');
  return { id: tenant.id, name, apiKey };
}

export async function ensureDemoTenant(
  database: Pool,
  rotate: boolean,
): Promise<{
  tenant: CreatedTenant | null;
  existed: boolean;
  rotated: boolean;
}> {
  const client = await database.connect();
  try {
    await client.query('BEGIN');
    await client.query('SELECT pg_advisory_xact_lock(hashtext($1))', ['demo']);
    const existing = await client.query<{ id: string }>(
      `SELECT id FROM tenants WHERE name = 'demo'
       ORDER BY id LIMIT 1`,
    );
    const row = existing.rows[0];
    if (row && !rotate) {
      await client.query('COMMIT');
      return { tenant: null, existed: true, rotated: false };
    }

    const apiKey = generateApiKey();
    if (row) {
      await client.query('UPDATE tenants SET api_key_hash = $2 WHERE id = $1', [
        row.id,
        hashApiKey(apiKey),
      ]);
      await client.query('COMMIT');
      return {
        tenant: { id: row.id, name: 'demo', apiKey },
        existed: true,
        rotated: true,
      };
    }

    const inserted = await client.query<{ id: string }>(
      `INSERT INTO tenants (name, api_key_hash, rate_limit_per_min)
       VALUES ('demo', $1, 600)
       RETURNING id`,
      [hashApiKey(apiKey)],
    );
    const tenant = inserted.rows[0];
    if (!tenant) throw new Error('Demo tenant insert did not return an id');
    await client.query('COMMIT');
    return {
      tenant: { id: tenant.id, name: 'demo', apiKey },
      existed: false,
      rotated: false,
    };
  } catch (error) {
    await client.query('ROLLBACK');
    throw error;
  } finally {
    client.release();
  }
}
