import { randomBytes } from 'node:crypto';
import { createPool, migrate } from '../../src/db.js';

const base = process.env.TEST_DATABASE_URL || 'postgres://sync:sync@localhost:5434/sync';

/** A fresh, migrated database per test file, dropped at the end. */
export async function createTestDatabase() {
  const name = `test_${randomBytes(6).toString('hex')}`;
  const admin = createPool({ databaseUrl: base });
  await admin.query(`create database ${name}`);
  const url = new URL(base);
  url.pathname = `/${name}`;
  const pool = createPool({ databaseUrl: url.href });
  await migrate(pool);
  return {
    pool,
    async drop() {
      await pool.end();
      await admin.query(`drop database ${name} with (force)`);
      await admin.end();
    },
  };
}

export async function until(check, what = 'condition', ms = 5000) {
  const end = Date.now() + ms;
  for (;;) {
    const value = await check();
    if (value) return value;
    if (Date.now() > end) throw new Error(`timed out waiting for ${what}`);
    await new Promise((r) => setTimeout(r, 15));
  }
}
