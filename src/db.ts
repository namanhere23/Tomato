import { readFile } from 'node:fs/promises';
import pg from 'pg';
import type { Pool, PoolClient } from 'pg';

export function openDb(url: string, options: pg.PoolConfig = {}): Pool {
  const max = options.max ?? Number(process.env.DB_POOL_MAX ?? 8);
  if (!Number.isInteger(max) || max<1 || max>64) throw new Error('DB_POOL_MAX must be an integer from 1 to 64');
  return new pg.Pool({ connectionString:url, connectionTimeoutMillis:5000, idleTimeoutMillis:30000, ...options,max });
}

export async function transaction<T>(db: Pool, operation: (client: PoolClient) => Promise<T>): Promise<T> {
  const client = await db.connect();
  try {
    await client.query('BEGIN');
    const result = await operation(client);
    await client.query('COMMIT');
    return result;
  } catch (error) {
    await client.query('ROLLBACK').catch(() => undefined);
    throw error;
  } finally {
    client.release();
  }
}

export async function migrate(db: Pool) {
  await transaction(db, async client => {
    await client.query('SELECT pg_advisory_xact_lock(834771329)');
    await client.query('CREATE EXTENSION IF NOT EXISTS postgis WITH SCHEMA public');
    await client.query('CREATE TABLE IF NOT EXISTS schema_migrations (version integer PRIMARY KEY)');
    const migrations = ['001_initial.sql', '002_order_event_history.sql', '003_operations.sql'];
    for (const [index,file] of migrations.entries()) {
      const version = index + 1;
      const applied = await client.query('SELECT 1 FROM schema_migrations WHERE version=$1', [version]);
      if (applied.rowCount) continue;
      const sql = await readFile(new URL(`../../migrations/${file}`, import.meta.url), 'utf8');
      await client.query(sql);
      await client.query('INSERT INTO schema_migrations VALUES ($1)', [version]);
    }
  });
}
