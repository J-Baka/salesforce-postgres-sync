import assert from 'node:assert/strict';
import { test } from 'node:test';
import { createRestClient, isOwnChange } from '../src/salesforce/rest.js';

function client(responses, options = {}) {
  const calls = [];
  let logins = 0;
  const rest = createRestClient({
    apiVersion: '68.0', retries: 0, ...options,
    auth: { getSession: async () => ({ accessToken: 'a', instanceUrl: 'https://x.test' }), invalidate: () => { logins += 1; } },
    fetch: async (url, init) => { calls.push({ url, ...init }); const [status, body] = responses.shift(); return new Response(body === undefined ? null : JSON.stringify(body), { status }); },
  });
  return { rest, calls, logins: () => logins };
}

const describe = [200, { fields: [
  { name: 'Id', type: 'id' }, { name: 'SystemModstamp', type: 'datetime' }, { name: 'Name', type: 'string' },
  { name: 'FirstName', type: 'string', compoundFieldName: 'Name' }, { name: 'Score__c', type: 'double', calculated: true },
  { name: 'MailingAddress', type: 'address' }, { name: 'MailingCity', type: 'string', compoundFieldName: 'MailingAddress' },
  { name: 'CreatedDate', type: 'datetime' },
] }];

test('a full copy keeps only what change events also cover, and follows pages', async () => {
  const row = (Id) => ({ attributes: {}, Id, SystemModstamp: '2026-01-02T03:04:05.000+0000', FirstName: 'A', MailingCity: null, CreatedDate: '2026-01-01T00:00:00.000+0000' });
  const { rest, calls } = client([describe,
    [200, { done: false, nextRecordsUrl: '/services/data/v68.0/query/n', records: [row('1')] }],
    [200, { done: true, records: [row('2')] }]]);
  const pages = await Array.fromAsync(rest.queryAll('Contact'));
  assert.deepEqual(pages.flat().map((r) => r.recordId), ['1', '2']);
  assert.deepEqual(pages[0][0].data, { FirstName: 'A', CreatedDate: '2026-01-01T00:00:00.000Z' });
  assert.equal(pages[0][0].modifiedAt.toISOString(), '2026-01-02T03:04:05.000Z');
  assert.match(decodeURIComponent(calls[1].url), /SELECT Id, SystemModstamp, FirstName, MailingCity, CreatedDate FROM Contact/);
});

test('an expired token is replaced once', async () => {
  const c = client([[401, [{ message: 'expired', errorCode: 'INVALID_SESSION_ID' }]], [204]]);
  await c.rest.updateRecord('Account', '1', { Phone: '2' });
  assert.equal(c.logins(), 1);
  assert.match(c.calls[1].headers['sforce-call-options'], /client=PostgresSync/);
});

test('a missing record is null, and other rejections carry the Salesforce message', async () => {
  assert.equal(await client([describe, [404, [{ message: 'gone', errorCode: 'NOT_FOUND' }]]]).rest.getRecord('Contact', '1'), null);
  await assert.rejects(client([[400, [{ message: 'bad phone', errorCode: 'X' }]]]).rest.updateRecord('Account', '1', {}), /bad phone/);
});

test('our own changes are recognised by client name', () => {
  assert.equal(isOwnChange('com/salesforce/api/rest/68.0;client=PostgresSync'), true);
  assert.equal(isOwnChange('com/salesforce/api/rest/68.0;client=sfdx toolbelt:'), false);
  assert.equal(isOwnChange(''), false);
});
