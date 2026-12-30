import { config } from './config.js';
import { createPool, migrate } from './db.js';
import { log } from './log.js';
import { createAuth } from './salesforce/auth.js';
import { createPubSubClient } from './salesforce/pubsub.js';
import { createRestClient } from './salesforce/rest.js';
import { createServer } from './server.js';
import { createStore } from './store.js';
import { createSync } from './sync.js';
import { createWriteback } from './writeback.js';

const HOUR = 3_600_000;
// Events must outlive Salesforce's 3-day replay window, or a redelivered one would look new.
if (config.retentionDays < 4) throw new Error('EVENT_RETENTION_DAYS must be at least 4');

const pool = createPool(config);
await migrate(pool);

const auth = createAuth(config.salesforce);
const pubsub = createPubSubClient({ endpoint: config.pubsubEndpoint, auth });
const rest = createRestClient({ auth, apiVersion: config.salesforce.apiVersion });
const store = createStore(pool);
const writeback = createWriteback({ pool, rest, objects: config.objects });

let broadcast = () => {};
const sync = createSync({
  topic: config.topic, objects: config.objects, batchSize: config.batchSize,
  auth, pubsub, rest, store, onChange: (message) => broadcast(message),
});
const server = createServer({
  store, sync, writeback, topic: config.topic, objects: config.objects, writeToken: config.writeToken,
});
broadcast = server.broadcast;
await server.app.listen({ port: config.port, host: config.host });
log.info('dashboard ready', { port: config.port });

const every = (ms, name, job) => {
  const run = () => job().catch((err) => log.warn(`${name} failed`, { error: err.message }));
  run();
  return setInterval(run, ms);
};
const timers = [
  every(5000, 'write-back', writeback.drain),
  every(HOUR, 'pruning', async () => {
    const deleted = await store.prune(config.retentionDays);
    if (deleted) log.info('old events deleted', { deleted });
  }),
];

const stop = new AbortController();
for (const signal of ['SIGTERM', 'SIGINT']) {
  process.once(signal, () => {
    log.info('stopping', { signal });
    stop.abort();
  });
}

await sync.run(stop.signal); // returns after the batch in progress is stored
timers.forEach(clearInterval);
await server.app.close();
pubsub.close();
await pool.end();
