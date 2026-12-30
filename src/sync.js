import { createSchemaCache, decodeEvent } from './salesforce/decode.js';
import { isAuthError, isReplayIdError, salesforceErrorCode } from './salesforce/pubsub.js';
import { backoffMs, sleep } from './retry.js';
import { log } from './log.js';

/**
 * Keeps Postgres in step with Salesforce until the signal aborts.
 * Everything that writes records runs one step at a time in this loop, so writes never race.
 */
export function createSync({ topic, objects, batchSize, auth, pubsub, rest, store, onChange = () => {}, backoff = {}, idleTimeoutMs }) {
  const getSchema = createSchemaCache(pubsub.getSchema);
  const status = { state: 'starting', connectedAt: null, lastMessageAt: null, reconnects: 0, lastError: null };
  const setState = (state) => {
    if (status.state === state) return;
    status.state = state;
    onChange({ type: 'status', status: { ...status } });
  };

  async function catchUp() {
    for (const entity of await store.snapshotsNeeded(objects)) {
      setState('copying');
      const rows = await store.applySnapshot(entity, rest.queryAll(entity));
      log.info('full copy done', { entity, rows });
    }
    for (;;) {
      const flagged = await store.recordsToRefetch(objects);
      if (flagged.length === 0) return;
      for (const { entity, recordId } of flagged) {
        await store.applyRefetch(entity, recordId, await rest.getRecord(entity, recordId));
      }
      log.info('records read over REST', { count: flagged.length });
    }
  }

  async function decodeAll(consumerEvents) {
    const events = [];
    const deadLetters = [];
    for (const item of consumerEvents) {
      // A failed schema download is a network problem: let it throw, so the batch is retried.
      const schemaId = item.event.schema_id;
      let schema;
      try {
        schema = await getSchema(schemaId);
      } catch (err) {
        throw new Error(`could not load schema ${schemaId}: ${err.message}`, { cause: err });
      }
      try {
        events.push(decodeEvent(item, schema));
      } catch (err) {
        // A retry would fail the same way, so set the event aside and move on.
        log.error('event could not be decoded', { eventId: item.event.id, error: err.message });
        deadLetters.push({ eventId: item.event.id, replayId: item.replay_id, schemaId, payload: item.event.payload, error: err.message });
      }
    }
    return { events, deadLetters };
  }

  async function streamOnce(signal, onHealthy) {
    await catchUp();
    let position = await store.getPosition(topic);
    setState('connecting');
    // Subscribe can take 10 seconds to reject a bad login. This call settles that first.
    const info = await pubsub.getTopic(topic);
    if (!info.can_subscribe) throw new Error(`this user can't subscribe to ${topic}`);
    await pubsub.subscribe({
      topic, batchSize, signal, idleTimeoutMs, replayId: position,
      onOpen: () => {
        status.connectedAt = new Date();
        setState('live');
        log.info('connected', { topic, resumed: position !== null });
      },
      async onResponse(response) {
        status.lastMessageAt = new Date();
        const { events, deadLetters } = await decodeAll(response.events);
        // An empty keepalive also moves the position on, so a quiet week doesn't let it expire.
        const next = response.events.at(-1)?.replay_id ?? response.latest_replay_id;
        if (next?.length && !(position && next.equals(position))) {
          const applied = await store.applyBatch({ topic, from: position, to: next, events, deadLetters, entities: objects });
          position = next;
          if (response.events.length) {
            log.info('batch stored', { received: response.events.length, applied: applied.length });
          }
          for (const change of applied) onChange({ type: 'change', change });
          await catchUp();
          setState('live');
        }
        status.lastError = null;
        onHealthy();
      },
    });
  }

  return {
    status,
    async run(signal) {
      await store.registerObjects(objects);
      let failures = 0;
      while (!signal.aborted) {
        try {
          await streamOnce(signal, () => { failures = 0; });
          if (!signal.aborted) log.warn('stream ended by Salesforce');
        } catch (err) {
          if (signal.aborted) break;
          const code = salesforceErrorCode(err) || undefined;
          status.lastError = err.message;
          log.warn('stream failed', { error: err.message, code });
          if (isReplayIdError(err)) {
            log.warn('resume position expired: copying everything again');
            await store.resetPosition(topic, objects).catch((e) => log.error('reset failed', { error: e.message }));
          }
          if (isAuthError(err)) auth.invalidate();
        }
        if (signal.aborted) break;
        setState('reconnecting');
        status.reconnects += 1;
        const delay = backoffMs(failures++, backoff);
        log.info('reconnecting', { delayMs: delay });
        await sleep(delay, signal);
      }
      setState('stopped');
    },
  };
}
