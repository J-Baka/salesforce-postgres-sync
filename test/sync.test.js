import assert from 'node:assert/strict';
import { after, before, beforeEach, afterEach, test } from 'node:test';
import grpc from '@grpc/grpc-js';
import { createPubSubClient } from '../src/salesforce/pubsub.js';
import { createStore, PositionConflictError } from '../src/store.js';
import { createSync } from '../src/sync.js';
import { accountEvent, replayId, startFakePubSub } from './helpers/fake-salesforce.js';
import { createTestDatabase, until } from './helpers/db.js';

const ID = '001000000000001AAA';
const TOPIC = '/data/Test__chn';
let db, fake, store, records, logins, worker;

before(async () => { db = await createTestDatabase(); });
after(() => db.drop());
beforeEach(async () => {
  await db.pool.query('truncate change_events, sf_records, sync_state, sync_objects, dead_letters, outbox');
  fake = await startFakePubSub();
  store = createStore(db.pool);
  records = new Map(); // what Salesforce would return over REST
  logins = 0;
});
afterEach(async () => { await worker?.stop(); worker = null; fake.stop(); });

function start(overrides = {}) {
  const auth = {
    getSession: async () => ({ accessToken: 't', instanceUrl: 'https://example.test', orgId: '00D' }),
    invalidate: () => { logins += 1; },
  };
  const pubsub = createPubSubClient({ endpoint: fake.endpoint, auth, credentials: grpc.credentials.createInsecure() });
  const rest = {
    async *queryAll() { yield [...records.values()]; },
    getRecord: async (entity, id) => records.get(id) ?? null,
  };
  const stop = new AbortController();
  const changes = [];
  const sync = createSync({
    topic: TOPIC, objects: ['Account'], batchSize: 3, auth, pubsub, rest, store,
    onChange: (m) => { if (m.type === 'change') changes.push(m.change); },
    backoff: { base: 1, max: 5 }, ...overrides,
  });
  const done = sync.run(stop.signal);
  worker = { sync, changes, async stop() { stop.abort(); await done; pubsub.close(); } };
  return worker;
}

const events = async () => (await db.pool.query('select count(*)::int as n from change_events')).rows[0].n;
const record = async (id = ID) => (await db.pool.query('select * from sf_records where record_id = $1', [id])).rows[0];
const position = async () => (await db.pool.query('select replay_id from sync_state')).rows[0]?.replay_id;

test('applies creates, updates, deletes and undeletes in order', async () => {
  start();
  fake.publish(
    accountEvent({ n: 1, changeType: 'CREATE', values: { Name: 'Acme', Phone: '1', Industry: 'Media' } }),
    accountEvent({ n: 2, values: { Phone: null, Name: 'Acme 2' } }));
  await until(async () => (await events()) === 2);
  assert.deepEqual((await record()).data, { Name: 'Acme 2', Phone: null, Industry: 'Media' });
  fake.publish(accountEvent({ n: 3, changeType: 'DELETE' }));
  await until(async () => (await record()).is_deleted);
  fake.publish(accountEvent({ n: 4, changeType: 'UNDELETE', values: { Name: 'Back' } }));
  await until(async () => !(await record()).is_deleted);
  assert.deepEqual((await record()).data, { Name: 'Back' });
});

test('asks for more events as it goes, past the first batch', async () => {
  start();
  fake.publish(...Array.from({ length: 20 }, (_, i) => accountEvent({ n: i + 1, changeType: 'CREATE', id: `0010000000000${String(i).padStart(2, '0')}AAA`, values: { Name: `A${i}` } })));
  await until(async () => (await events()) === 20);
  assert.deepEqual(await position(), replayId(20));
});

test('a dropped connection resumes after the last stored event, missing and repeating nothing', async () => {
  const w = start();
  fake.publish(accountEvent({ n: 1, changeType: 'CREATE', values: { Name: 'Acme' } }));
  await until(async () => (await events()) === 1);
  fake.dropConnections();
  fake.publish(accountEvent({ n: 2, values: { Name: 'While away' } }));
  await until(async () => (await events()) === 2);
  assert.equal(fake.subscriptions.at(-1).replay_preset, 'CUSTOM');
  assert.deepEqual(fake.subscriptions.at(-1).replay_id, replayId(1));
  assert.equal((await record()).data.Name, 'While away');
  assert.equal(w.changes.length, 2);
});

test('a restarted worker resumes from the database', async () => {
  await start().sync && fake.publish(accountEvent({ n: 1, changeType: 'CREATE', values: { Name: 'Acme' } }));
  await until(async () => (await events()) === 1);
  await worker.stop();
  fake.publish(accountEvent({ n: 2, values: { Name: 'After restart' } }));
  start();
  await until(async () => (await events()) === 2);
  assert.deepEqual(fake.subscriptions.at(-1).replay_id, replayId(1));
});

test('a redelivered event is ignored', async () => {
  const w = start();
  const first = accountEvent({ n: 1, changeType: 'CREATE', values: { Name: 'Old' } });
  fake.publish(first, accountEvent({ n: 2, values: { Name: 'New' } }));
  await until(async () => (await events()) === 2);
  fake.push([{ ...first, replay_id: replayId(3) }]);
  await until(async () => (await position()).equals(replayId(3)));
  assert.equal(await events(), 2);
  assert.equal((await record()).data.Name, 'New');
  assert.equal(w.changes.length, 2);
});

test('events and position are saved together: a failed batch leaves neither', async () => {
  await store.getPosition(TOPIC);
  const { decodeEvent, parseSchema } = await import('../src/salesforce/decode.js');
  const { schemaJson } = await import('./helpers/fake-salesforce.js');
  const event = decodeEvent(accountEvent({ n: 1, changeType: 'CREATE', values: { Name: 'Acme' } }), parseSchema(schemaJson('Account')));
  // "from" doesn't match what's stored, as if a second worker had moved on.
  await assert.rejects(store.applyBatch({ topic: TOPIC, from: replayId(9), to: replayId(1), events: [event] }), PositionConflictError);
  assert.equal(await events(), 0);
  assert.equal(await record(), undefined);
});

test('an expired position triggers a full copy, then replays from the earliest event', async () => {
  records.set(ID, { recordId: ID, data: { Name: 'Current' }, modifiedAt: new Date('2026-06-01T00:00:00Z') });
  await store.getPosition(TOPIC);
  await store.registerObjects(['Account']);
  await db.pool.query("update sync_state set replay_id = $1", [replayId(5)]);
  await db.pool.query('update sync_objects set snapshot_needed = false');
  await db.pool.query("insert into sf_records (entity, record_id, data) values ('Account', '001000000000009AAA', '{}')");
  fake.failNext({ code: grpc.status.INVALID_ARGUMENT, errorCode: 'sfdc.platform.eventbus.grpc.subscription.fetch.replayid.validation.failed' });
  start();
  await until(() => fake.subscriptions.length === 2);
  assert.equal(fake.subscriptions[1].replay_preset, 'EARLIEST');
  assert.equal((await record()).data.Name, 'Current');
  assert.equal((await record('001000000000009AAA')).is_deleted, true, 'a record deleted while we were away');
});

test('replayed events older than the full copy do not undo it', async () => {
  records.set(ID, { recordId: ID, data: { Name: 'Current' }, modifiedAt: new Date('2026-06-01T00:00:00Z') });
  start();
  await until(() => fake.connected());
  fake.publish(
    accountEvent({ n: 1, values: { Name: 'Older' }, at: Date.parse('2026-05-01T00:00:00Z') }),
    accountEvent({ n: 2, values: { Phone: '2' }, at: Date.parse('2026-06-02T00:00:00Z') }));
  await until(async () => (await events()) === 2);
  assert.deepEqual((await record()).data, { Name: 'Current', Phone: '2' });
});

test('an expired login gets a new one', async () => {
  fake.failNext({ code: grpc.status.UNAUTHENTICATED, errorCode: 'sfdc.platform.eventbus.grpc.service.auth.error' });
  start();
  await until(() => fake.connected());
  assert.equal(logins, 1);
});

test('gap events and partial updates are completed over REST', async () => {
  start();
  await until(() => fake.connected());
  records.set(ID, { recordId: ID, data: { Name: 'Full', Phone: '9' }, modifiedAt: new Date('2026-06-01T00:00:00Z') });
  fake.publish(accountEvent({ n: 1, changeType: 'GAP_UPDATE' }));
  await until(async () => (await record())?.data.Phone === '9');
  assert.equal((await record()).needs_refetch, false);
  // An update for a record we never had, which is already gone from Salesforce.
  fake.publish(accountEvent({ n: 2, id: '001000000000002AAA', values: { Phone: '3' } }));
  await until(async () => (await record('001000000000002AAA'))?.is_deleted);
});

test('an overflow event copies the whole object again', async () => {
  start();
  await until(() => fake.connected());
  records.set(ID, { recordId: ID, data: { Name: 'Bulk' }, modifiedAt: new Date('2026-06-01T00:00:00Z') });
  fake.publish(accountEvent({ n: 1, id: '001000000000000AAA', changeType: 'GAP_OVERFLOW' }));
  await until(async () => (await record())?.data.Name === 'Bulk');
});

test('an unreadable event is set aside and the stream moves on', async () => {
  start();
  await until(() => fake.connected());
  const bad = accountEvent({ n: 1 });
  bad.event.payload = Buffer.from('nope');
  fake.publish(bad, accountEvent({ n: 2, changeType: 'CREATE', values: { Name: 'Fine' } }));
  await until(async () => (await events()) === 1);
  const { rows } = await db.pool.query('select event_id, payload from dead_letters');
  assert.equal(rows[0].event_id, bad.event.id);
  assert.deepEqual(await position(), replayId(2));
});

test('a keepalive moves the position on', async () => {
  start();
  await until(() => fake.connected());
  fake.keepalive(42);
  await until(async () => (await position())?.equals(replayId(42)));
});

test('a silent connection is dropped and replaced', async () => {
  start({ idleTimeoutMs: 60 });
  await until(() => fake.subscriptions.length >= 2);
});
