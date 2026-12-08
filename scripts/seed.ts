import '../src/loadEnv.js';
import { mkdir, writeFile } from 'node:fs/promises';
import path from 'node:path';
import { randomUUID } from 'node:crypto';
import { fileURLToPath } from 'node:url';
import pg from 'pg';
import { z } from 'zod';
import { config } from '../src/config.js';
import { applyPendingMigrations } from '../src/lib/migrations.js';
import {
  createTenantWithKey,
  ensureDemoTenant,
  type CreatedTenant,
} from './tenant.js';

const tenantsFilePath = fileURLToPath(
  new URL('../loadtest/tenants.json', import.meta.url),
);
const tenantsCountSchema = z.coerce.number().int().min(1).max(100);

function printKeyOnce(tenant: CreatedTenant, action: string): void {
  console.info(`${action} tenant "${tenant.name}" (${tenant.id}).`);
  console.info(`API key (shown once): ${tenant.apiKey}`);
  console.info(
    'Store this key securely; only its SHA-256 hash is in the database.',
  );
}

async function seedLoadtestTenants(
  database: pg.Pool,
  count: number,
): Promise<void> {
  const batchId = randomBatchId();
  const tenants: CreatedTenant[] = [];
  for (let index = 1; index <= count; index += 1) {
    tenants.push(
      await createTenantWithKey(database, `loadtest-${batchId}-${index}`, 600),
    );
  }

  await mkdir(path.dirname(tenantsFilePath), { recursive: true });
  await writeFile(
    tenantsFilePath,
    `${JSON.stringify({ tenants }, null, 2)}\n`,
    { encoding: 'utf8', mode: 0o600 },
  );
  console.info(`Created ${count} load-test tenants.`);
  console.info(`Plaintext API keys were saved to ${tenantsFilePath}.`);
  console.info('The file is gitignored; handle it as a local secret.');
}

function randomBatchId(): string {
  return randomUUID().replaceAll('-', '').slice(0, 12);
}

async function main(): Promise<void> {
  const args = process.argv.slice(2);
  const tenantsFlagIndex = args.indexOf('--tenants');
  const rotate = args.includes('--rotate');
  if (args.some((arg) => arg !== '--rotate') && tenantsFlagIndex === -1) {
    throw new Error('Usage: npm run seed [-- --rotate | --tenants N]');
  }
  if (args.filter((arg) => arg === '--rotate').length > 1) {
    throw new Error('--rotate may only be specified once');
  }
  if (tenantsFlagIndex !== -1) {
    if (rotate) throw new Error('--rotate cannot be combined with --tenants');
    const value = args[tenantsFlagIndex + 1];
    if (!value || args.length !== 2) {
      throw new Error('Usage: npm run seed -- --tenants N');
    }
    const count = tenantsCountSchema.parse(value);
    const database = new pg.Pool({ connectionString: config.DATABASE_URL });
    try {
      await applyPendingMigrations(database);
      await seedLoadtestTenants(database, count);
    } finally {
      await database.end();
    }
    return;
  }
  if (args.length > (rotate ? 1 : 0)) {
    throw new Error('Usage: npm run seed [-- --rotate | --tenants N]');
  }

  const database = new pg.Pool({ connectionString: config.DATABASE_URL });
  try {
    await applyPendingMigrations(database);
    const result = await ensureDemoTenant(database, rotate);
    if (!result.tenant) {
      console.info('Tenant "demo" already exists; no API key was changed.');
      console.info('To issue a new key, run: npm run seed -- --rotate');
      return;
    }
    printKeyOnce(result.tenant, result.rotated ? 'Rotated' : 'Created');
  } finally {
    await database.end();
  }
}

main().catch((error: unknown) => {
  console.error('Tenant seeding failed:', error);
  process.exitCode = 1;
});
