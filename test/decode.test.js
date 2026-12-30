import assert from 'node:assert/strict';
import { test } from 'node:test';
import { decodeBitmap, decodeEvent, flatName, parseSchema } from '../src/salesforce/decode.js';
import { accountEvent, bitmap, schemaJson } from './helpers/fake-salesforce.js';

const account = parseSchema(schemaJson('Account'));
const contact = parseSchema(schemaJson('Contact'));
const indexOf = (schema, name) => schema.type.fields.findIndex((f) => f.name === name);

test('bitmaps map bits to schema positions, lowest bit first', () => {
  assert.deepEqual(decodeBitmap(['0x06'], account.type), ['Name', 'Type']);
  assert.deepEqual(decodeBitmap([bitmap('Account', ['Phone', 'SLAExpirationDate__c'])], account.type), ['Phone', 'SLAExpirationDate__c']);
});

test('nested bitmaps name the parts of a compound field', () => {
  assert.deepEqual(decodeBitmap([`${indexOf(account, 'BillingAddress')}-0x03`], account.type), ['BillingStreet', 'BillingCity']);
  assert.deepEqual(decodeBitmap([`${indexOf(contact, 'Name')}-0x06`], contact.type), ['FirstName', 'LastName']);
});

test('a bitmap that does not fit the schema is an error, not a wrong field name', () => {
  assert.throws(() => decodeBitmap([`0x${'f'.repeat(40)}`], account.type), /more bits/);
  assert.throws(() => decodeBitmap(['1-0x01'], account.type), /isn't compound/);
});

test('compound names match the ones REST uses', () => {
  assert.equal(flatName('Address', 'City'), 'City'); // Lead
  assert.equal(flatName('ShippingAddress', 'PostalCode'), 'ShippingPostalCode');
  assert.equal(flatName('Site__c', 'Latitude'), 'Site__Latitude__s');
});

test('an update keeps only changed fields, including cleared ones', () => {
  const event = decodeEvent(accountEvent({ n: 1, values: { Name: 'Acme', Phone: null, SLAExpirationDate__c: Date.UTC(2027, 0, 5) } }), account);
  assert.deepEqual(event.data, { Name: 'Acme', Phone: null, SLAExpirationDate__c: '2027-01-05' });
  assert.equal(event.hasDiff, false);
});

test('a create leaves empty fields out and converts dates', () => {
  const event = decodeEvent(accountEvent({ n: 1, changeType: 'CREATE', values: { Name: 'Acme', CreatedDate: Date.UTC(2026, 11, 30) } }), account);
  assert.deepEqual(event.data, { Name: 'Acme', CreatedDate: '2026-12-30T00:00:00.000Z' });
});

test('a large text diff is flagged and its value left out', () => {
  const event = decodeEvent(accountEvent({ n: 1, values: { Description: '--- diff' }, header: { diffFields: [bitmap('Account', ['Description'])] } }), account);
  assert.equal(event.hasDiff, true);
  assert.deepEqual(event.data, {});
  assert.deepEqual(event.changedFields, ['Description']);
});

test('state codes lose the country prefix events add', () => {
  const at = account.type.fields.findIndex((f) => f.name === 'BillingAddress');
  const BillingAddress = { Street: null, City: null, State: 'California', PostalCode: null, Country: null, StateCode: 'US_CA', CountryCode: 'US', Latitude: null, Longitude: null, GeocodeAccuracy: null };
  const event = decodeEvent(accountEvent({ n: 1, values: { BillingAddress }, changed: [], header: { changedFields: [`${at}-0x64`] } }), account);
  assert.deepEqual(event.data, { BillingState: 'California', BillingStateCode: 'CA', BillingCountryCode: 'US' });
});
