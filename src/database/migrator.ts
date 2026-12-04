import { readdir, readFile } from 'node:fs/promises';
import path from 'node:path';
import type pg from 'pg';
import type { Logger } from 'pino';
import { loadDatabaseConfig } from '../config/configuration.js';
import { createPool } from './database.service.js';

const MIGRATIONS_ROOT = path.resolve(import.meta.dirname, '../../db/migrations');
const MIGRATION_LOCK_ID = 727_001;

// List the .sql migration files in a folder, in order
async function listMigrationFiles(directory: string): Promise<string[]> {
  const files = await readdir(directory);
  return files.filter((file) => file.endsWith('.sql')).sort();
}

// Run the not-yet-applied migrations on one database
export async function migrateDatabase(
  pool: pg.Pool,
  directory: string,
  target: string,
  logger: Logger,
): Promise<void> {
  const client = await pool.connect();

  try {
    await client.query('SELECT pg_advisory_lock($1)', [MIGRATION_LOCK_ID]);
    await client.query(`
      CREATE TABLE IF NOT EXISTS schema_migrations (
        name        TEXT        PRIMARY KEY,
        applied_at  TIMESTAMPTZ NOT NULL DEFAULT now()
      )
    `);

    const { rows } = await client.query<{ name: string }>('SELECT name FROM schema_migrations');
    const applied = new Set(rows.map((row) => row.name));
    const pending = (await listMigrationFiles(directory)).filter((file) => !applied.has(file));

    for (const file of pending) {
      const sql = await readFile(path.join(directory, file), 'utf8');
      await client.query('BEGIN');
      try {
        await client.query(sql);
        await client.query('INSERT INTO schema_migrations (name) VALUES ($1)', [file]);
        await client.query('COMMIT');
      } catch (error) {
        await client.query('ROLLBACK');
        throw new Error(`Migration ${file} failed on ${target}: ${(error as Error).message}`, {
          cause: error,
        });
      }
      logger.info({ target, migration: file }, 'Migration applied');
    }

    if (pending.length === 0) {
      logger.info({ target }, 'Schema is up to date');
    }
  } finally {
    await client.query('SELECT pg_advisory_unlock($1)', [MIGRATION_LOCK_ID]).catch(() => undefined);
    client.release();
  }
}

// Run migrations on the meta DB and on every shard
export async function runAllMigrations(logger: Logger): Promise<void> {
  const { metaUrl, shardUrls } = loadDatabaseConfig();
  const metaPool = createPool({ connectionString: metaUrl, max: 1, name: 'migrate-meta' });
  const shardPools = shardUrls.map((connectionString, index) =>
    createPool({ connectionString, max: 1, name: `migrate-shard-${index}` }),
  );

  try {
    await migrateDatabase(metaPool, path.join(MIGRATIONS_ROOT, 'meta'), 'meta', logger);
    for (const [index, pool] of shardPools.entries()) {
      await migrateDatabase(pool, path.join(MIGRATIONS_ROOT, 'shard'), `shard-${index}`, logger);
    }
  } finally {
    await Promise.all([metaPool.end(), ...shardPools.map((pool) => pool.end())]);
  }
}
