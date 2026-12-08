import dotenv from 'dotenv';
import { readFile } from 'node:fs/promises';
import pg from 'pg';

dotenv.config({ quiet: true });

const pool = new pg.Pool({
  connectionString:
    process.env.DATABASE_URL ??
    'postgres://webhooks:webhooks@localhost:5432/webhooks',
});

try {
  const query = await readFile(
    new URL('../loadtest/report.sql', import.meta.url),
    'utf8',
  );
  const result = await pool.query(query);
  console.log(JSON.stringify(result.rows[0] ?? {}, null, 2));
} catch (error) {
  console.error('Failed to generate load-test report', error);
  process.exitCode = 1;
} finally {
  await pool.end();
}
