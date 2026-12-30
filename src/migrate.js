import { config } from './config.js';
import { createPool, migrate } from './db.js';

const pool = createPool(config);
try {
  await migrate(pool);
  console.log('migrations up to date');
} finally {
  await pool.end();
}
