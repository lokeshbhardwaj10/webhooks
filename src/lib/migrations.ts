import { readdir, readFile } from 'node:fs/promises';
import { fileURLToPath } from 'node:url';
import path from 'node:path';
import type { Pool } from 'pg';

const migrationsDirectory = fileURLToPath(
  new URL('../../migrations/', import.meta.url),
);
const migrationLockId = 817203100;

export async function applyPendingMigrations(database: Pool): Promise<void> {
  const client = await database.connect();
  let locked = false;
  try {
    await client.query('SELECT pg_advisory_lock($1)', [migrationLockId]);
    locked = true;
    await client.query(`
      CREATE TABLE IF NOT EXISTS schema_migrations (
      name text PRIMARY KEY,
      applied_at timestamptz NOT NULL DEFAULT now()
      )
    `);
    const files = (await readdir(migrationsDirectory))
      .filter((name) => name.endsWith('.sql'))
      .sort();

    for (const name of files) {
      const alreadyApplied = await client.query(
      'SELECT 1 FROM schema_migrations WHERE name = $1',
      [name],
      );
      if (alreadyApplied.rowCount) continue;

      const sql = await readFile(path.join(migrationsDirectory, name), 'utf8');
      try {
      await client.query('BEGIN');
      await client.query(sql);
      await client.query('INSERT INTO schema_migrations (name) VALUES ($1)', [
        name,
      ]);
      await client.query('COMMIT');
      console.info(`Applied migration ${name}`);
      } catch (error) {
      await client.query('ROLLBACK');
      throw error;
      }
    }
  } finally {
    try {
      if (locked) await client.query('SELECT pg_advisory_unlock($1)', [migrationLockId]);
    } finally {
      client.release();
    }
  }
}
