import { readFileSync } from 'node:fs';
import { readdir, readFile } from 'node:fs/promises';
import { fileURLToPath } from 'node:url';
import path from 'node:path';
import pg from 'pg';
import { log } from './log.js';

const migrationsDir = fileURLToPath(new URL('../db/migrations', import.meta.url));

/** Keep sslmode out of the URL: databaseSsl controls TLS. */
export function createPool({ databaseUrl, databaseSsl = 'off', databaseCaCert }) {
  const options = { connectionString: databaseUrl, max: 5, connectionTimeoutMillis: 10_000 };
  if (databaseSsl === 'require') {
    options.ssl = { rejectUnauthorized: false }; // encrypted, server not verified
  } else if (databaseSsl === 'verify') {
    if (!databaseCaCert) throw new Error('DATABASE_SSL=verify needs DATABASE_CA_CERT (path to the server CA)');
    options.ssl = { rejectUnauthorized: true, ca: readFileSync(databaseCaCert, 'utf8') };
  } else if (databaseSsl !== 'off') {
    throw new Error(`DATABASE_SSL must be off, require or verify (got "${databaseSsl}")`);
  }
  const pool = new pg.Pool(options);
  // An idle connection dropped by the server must not crash the process.
  pool.on('error', (err) => log.warn('idle database connection failed', { error: err.message }));
  return pool;
}

/** Run fn(client) inside a transaction; rolls back on any thrown error. */
export async function withTransaction(pool, fn) {
  const client = await pool.connect();
  let broken;
  try {
    await client.query('begin');
    const result = await fn(client);
    await client.query('commit');
    return result;
  } catch (err) {
    await client.query('rollback').catch((e) => { broken = e; });
    throw err;
  } finally {
    client.release(broken); // drop the connection if even the rollback failed
  }
}

/** Applies db/migrations/*.sql in filename order, once each. */
export async function migrate(pool) {
  await pool.query(`create table if not exists schema_migrations (
    name text primary key,
    applied_at timestamptz not null default now()
  )`);
  await pool.query('alter table schema_migrations enable row level security');
  const { rows } = await pool.query('select name from schema_migrations');
  const applied = new Set(rows.map((r) => r.name));
  const files = (await readdir(migrationsDir)).filter((f) => f.endsWith('.sql')).sort();
  for (const file of files.filter((f) => !applied.has(f))) {
    const sql = await readFile(path.join(migrationsDir, file), 'utf8');
    await withTransaction(pool, async (client) => {
      await client.query(sql);
      await client.query('insert into schema_migrations (name) values ($1)', [file]);
    });
    log.info('migration applied', { file });
  }
}
