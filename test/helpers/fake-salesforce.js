import avro from 'avsc';
import { readFileSync } from 'node:fs';
import { randomUUID } from 'node:crypto';
import grpc from '@grpc/grpc-js';
import { loadPubSubService } from '../../src/salesforce/pubsub.js';

export const schemaJson = (entity) => readFileSync(new URL(`../fixtures/${entity}ChangeEvent.json`, import.meta.url), 'utf8');

const types = Object.fromEntries(['Account', 'Contact'].map((e) => [e, avro.Type.forSchema(JSON.parse(schemaJson(e)))]));

export const replayId = (n) => { const b = Buffer.alloc(8); b.writeBigInt64BE(BigInt(n)); return b; };

/** Bitmap for top-level field names, the way Salesforce sends it. */
export function bitmap(entity, names) {
  const fields = JSON.parse(schemaJson(entity)).fields.map((f) => f.name);
  const bits = names.reduce((acc, n) => acc | (1n << BigInt(fields.indexOf(n))), 0n);
  const hex = bits.toString(16);
  return `0x${hex.padStart(hex.length + (hex.length % 2), '0')}`;
}

let clock = Date.parse('2026-01-01T00:00:00Z');

export function accountEvent({ n, id = '001000000000001AAA', changeType = 'UPDATE', values = {}, changed = Object.keys(values), header = {}, eventId = randomUUID(), at }) {
  clock += 1000;
  const isUpdate = changeType === 'UPDATE';
  const payload = types.Account.toBuffer(types.Account.clone({
    ChangeEventHeader: {
      entityName: 'Account', recordIds: [id], changeType, changeOrigin: 'com/salesforce/api/rest/68.0', transactionKey: randomUUID(),
      sequenceNumber: 1, commitTimestamp: at ?? clock, commitNumber: 1, commitUser: '005000000000001AAA',
      nulledFields: [], diffFields: [], changedFields: isUpdate && changed.length ? [bitmap('Account', changed)] : [], ...header,
    },
    ...values,
  }, { fieldHook: undefined, wrapUnions: true }));
  return { event: { id: eventId, schema_id: 'Account', payload }, replay_id: replayId(n) };
}

/** An in-process Pub/Sub API: real gRPC, with the event log and failures controlled by the test. */
export async function startFakePubSub() {
  const log = []; // retained events
  const subscriptions = []; // the first request of every Subscribe call
  const streams = new Set();
  let failNext = [];

  const server = new grpc.Server();
  const fail = (code, errorCode) => {
    const metadata = new grpc.Metadata();
    metadata.set('error-code', errorCode);
    return Object.assign(new Error(errorCode), { code, metadata });
  };
  server.addService(loadPubSubService().service, {
    GetTopic: (call, cb) => cb(null, { topic_name: call.request.topic_name, can_subscribe: true }),
    GetSchema: (call, cb) => cb(null, { schema_id: call.request.schema_id, schema_json: schemaJson(call.request.schema_id) }),
    Publish: (call, cb) => cb(fail(grpc.status.UNIMPLEMENTED, '')),
    PublishStream: (call) => call.end(),
    ManagedSubscribe: (call) => call.end(),
    Subscribe(call) {
      const stream = { call, position: 0, credit: 0, requests: [] };
      call.on('error', () => {});
      call.on('close', () => streams.delete(stream));
      call.on('cancelled', () => streams.delete(stream));
      call.on('end', () => { streams.delete(stream); call.end(); });
      call.on('data', (req) => {
        if (stream.requests.push(req) === 1) {
          subscriptions.push(req);
          const failure = failNext.shift();
          if (failure) return call.emit('error', fail(failure.code, failure.errorCode));
          stream.position = req.replay_preset === 'CUSTOM' ? Number(req.replay_id.readBigInt64BE()) : 0;
          streams.add(stream);
        }
        stream.credit += req.num_requested;
        deliver(stream);
      });
    },
  });

  function deliver(stream) {
    const due = log.filter((e) => Number(e.replay_id.readBigInt64BE()) > stream.position).slice(0, stream.credit);
    if (!due.length) return;
    stream.credit -= due.length;
    stream.position = Number(due.at(-1).replay_id.readBigInt64BE());
    stream.call.write({ events: due, latest_replay_id: due.at(-1).replay_id, pending_num_requested: stream.credit });
  }

  const port = await new Promise((resolve, reject) =>
    server.bindAsync('127.0.0.1:0', grpc.ServerCredentials.createInsecure(), (err, p) => (err ? reject(err) : resolve(p))));
  return {
    endpoint: `127.0.0.1:${port}`,
    subscriptions,
    publish(...events) { log.push(...events); for (const s of streams) deliver(s); },
    /** Send events outside the log, e.g. to redeliver one. */
    push(events) { for (const s of streams) s.call.write({ events, latest_replay_id: events.at(-1).replay_id, pending_num_requested: 1 }); },
    keepalive(n) { for (const s of streams) s.call.write({ events: [], latest_replay_id: replayId(n), pending_num_requested: s.credit }); },
    dropConnections() { for (const s of streams) s.call.emit('error', fail(grpc.status.UNAVAILABLE, 'server going away')); streams.clear(); },
    failNext(...failures) { failNext = failures; },
    connected: () => streams.size,
    stop: () => server.forceShutdown(),
  };
}
