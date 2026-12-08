import './loadEnv.js';
import pg from 'pg';
import { config } from './config.js';
import { applyPendingMigrations } from './lib/migrations.js';

const { Pool } = pg;
const pool = new Pool({ connectionString: config.DATABASE_URL });

try {
  await applyPendingMigrations(pool);
} finally {
  await pool.end();
}
