import assert from 'node:assert/strict';
import { after, before, beforeEach, test } from 'node:test';
import { parseSchema, decodeEvent } from '../src/salesforce/decode.js';
import { SalesforceError } from '../src/salesforce/rest.js';
import { createStore } from '../src/store.js';
import { createWriteback, EditError } from '../src/writeback.js';
import { createServer } from '../src/server.js';
import { accountEvent, replayId, schemaJson } from './helpers/fake-salesforce.js';
import { createTestDatabase } from './helpers/db.js';

const ID = '001000000000001AAA';
const schema = parseSchema(schemaJson('Account'));
let db, store, writeback, sent, respond;

before(async () => { db = await createTestDatabase(); });
after(() => db.drop());
beforeEach(async () => {
  await db.pool.query('truncate change_events, sf_records, sync_state, outbox');
  await db.pool.query(`insert into sf_records (entity, record_id, data) values ('Account', $1, '{"Phone": "1", "Name": "Acme"}')`, [ID]);
  sent = [];
  respond = async () => {};
  store = createStore(db.pool);
  const rest = { updateRecord: async (...args) => { sent.push(args); return respond(); } };
  writeback = createWriteback({ pool: db.pool, rest, objects: ['Account'] });
});

const edit = (changes) => writeback.queueEdit({ entity: 'Account', recordId: ID, changes });
const row = async (id) => (await db.pool.query('select * from outbox where id = $1', [id])).rows[0];
async function receive(n, values, changeOrigin) {
  await store.getPosition('t');
  const { rows } = await db.pool.query("select replay_id from sync_state where topic = 't'");
  await store.applyBatch({ topic: 't', from: rows[0].replay_id, to: replayId(n), events: [decodeEvent(accountEvent({ n, values, header: { changeOrigin } }), schema)] });
}
const OWN = 'com/salesforce/api/rest/68.0;client=PostgresSync';

test('an edit is sent once, then confirmed by its own change event without looping', async () => {
  const id = await edit({ Phone: '2' });
  await writeback.drain();
  assert.deepEqual(sent, [['Account', ID, { Phone: '2' }]]);
  assert.equal((await row(id)).status, 'sent');
  await receive(1, { Phone: '2' }, OWN);
  await writeback.drain();
  assert.equal((await row(id)).status, 'confirmed');
  assert.equal(sent.length, 1);
});

test("someone else's change does not confirm our edit", async () => {
  const id = await edit({ Phone: '2' });
  await writeback.drain();
  await receive(1, { Phone: '2' }, 'com/salesforce/api/soap/68.0;client=Other');
  await receive(2, { Name: 'x' }, OWN);
  assert.equal((await row(id)).status, 'sent');
});

test('an edit made against an outdated value is a conflict, not an overwrite', async () => {
  const id = await edit({ Phone: '2' });
  await receive(1, { Phone: '555' }, '');
  await writeback.drain();
  assert.equal((await row(id)).status, 'conflict');
  assert.equal(sent.length, 0);
});

test('a temporary failure is retried later; a rejection is not', async () => {
  respond = async () => { throw new SalesforceError('busy', { status: 503 }); };
  const retry = await edit({ Phone: '2' });
  await writeback.sendNext();
  assert.equal((await row(retry)).status, 'pending');
  assert.equal((await row(retry)).attempts, 1);
  respond = async () => { throw new SalesforceError('invalid phone', { status: 400, code: 'FIELD_INTEGRITY_EXCEPTION' }); };
  await db.pool.query('update outbox set next_attempt_at = now()');
  await writeback.sendNext();
  assert.equal((await row(retry)).status, 'failed');
});

test('bad edits are refused before they are queued', async () => {
  await assert.rejects(edit({}), EditError);
  await assert.rejects(edit({ Id: 'x' }), EditError);
  await assert.rejects(edit({ 'a b': 'x' }), EditError);
  await assert.rejects(writeback.queueEdit({ entity: 'User', recordId: ID, changes: { Phone: '1' } }), EditError);
});

test('the page and its font are served', async () => {
  const { app } = createServer({ store, sync: { status: { state: 'live' } }, writeback, topic: 't', objects: ['Account'], writeToken: '' });
  const page = await app.inject('/');
  assert.equal(page.statusCode, 200);
  assert.match(page.headers['content-security-policy'], /font-src 'self'/);
  const font = await app.inject('/archivo.woff2');
  assert.equal(font.headers['content-type'], 'font/woff2');
  assert.equal(font.rawPayload.subarray(0, 4).toString(), 'wOF2');
  await app.close();
});

test('the edit endpoint needs the token, and is off without one', async () => {
  const sync = { status: { state: 'live' } };
  const post = async (writeToken, auth) => {
    const { app } = createServer({ store, sync, writeback, topic: 't', objects: ['Account'], writeToken });
    const res = await app.inject({ method: 'POST', url: '/api/edits', headers: auth ? { authorization: `Bearer ${auth}` } : {},
      payload: { entity: 'Account', recordId: ID, changes: { Phone: '2' } } });
    await app.close();
    return res.statusCode;
  };
  assert.equal(await post(''), 404);
  assert.equal(await post('secret'), 401);
  assert.equal(await post('secret', 'nope'), 401);
  assert.equal(sent.length, 0);
  assert.equal(await post('secret', 'secret'), 202);
  await writeback.drain();
});
