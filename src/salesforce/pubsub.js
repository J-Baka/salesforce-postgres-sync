import { fileURLToPath } from 'node:url';
import grpc from '@grpc/grpc-js';
import protoLoader from '@grpc/proto-loader';

const protoPath = fileURLToPath(new URL('../../proto/pubsub_api.proto', import.meta.url));

export function loadPubSubService() {
  const definition = protoLoader.loadSync(protoPath, { keepCase: true, longs: String, enums: String, defaults: true });
  return grpc.loadPackageDefinition(definition).eventbus.v1.PubSub;
}

/** Thin wrapper over the three Pub/Sub API calls the worker needs. */
export function createPubSubClient({ endpoint, auth, credentials = grpc.credentials.createSsl() }) {
  const PubSub = loadPubSubService();
  const client = new PubSub(endpoint, credentials);

  async function metadata() {
    const session = await auth.getSession();
    const md = new grpc.Metadata();
    md.set('accesstoken', session.accessToken);
    md.set('instanceurl', session.instanceUrl);
    md.set('tenantid', session.orgId);
    return md;
  }

  async function unary(method, request) {
    const md = await metadata();
    return new Promise((resolve, reject) => {
      client[method](request, md, { deadline: Date.now() + 20_000 }, (err, res) => (err ? reject(err) : resolve(res)));
    });
  }

  return {
    getTopic: (topic) => unary('GetTopic', { topic_name: topic }),
    getSchema: (schemaId) => unary('GetSchema', { schema_id: schemaId }),
    close: () => client.close(),

    /**
     * Pull events until the stream ends or fails, handing each response to onResponse.
     *
     * Flow control: Salesforce sends at most as many events as we asked for. We ask for the next
     * batch only once the current one is safely stored, so a slow database slows the stream down
     * instead of piling events up in memory.
     *
     * An idle stream still gets an empty keepalive response within 270 seconds. If nothing at all
     * arrives for idleTimeoutMs, the connection is dead even if TCP hasn't noticed: cancel it.
     */
    async subscribe({ topic, replayId, batchSize, onResponse, onOpen, signal, idleTimeoutMs = 330_000, openAfterMs = 5000 }) {
      const stream = client.Subscribe(await metadata());
      let timedOut = false;
      let idleTimer;
      let opened = false;
      const open = () => {
        if (opened) return;
        opened = true;
        clearTimeout(openTimer);
        onOpen?.();
      };
      // Salesforce sends nothing, not even headers, until the first event or keepalive. The caller has
      // already checked the login with getTopic, and a bad position is rejected at once, so a short
      // silence means we're subscribed.
      const openTimer = setTimeout(open, openAfterMs);
      const watch = () => {
        clearTimeout(idleTimer);
        idleTimer = setTimeout(() => {
          timedOut = true;
          stream.cancel();
        }, idleTimeoutMs);
      };
      const abort = () => stream.cancel();
      signal?.addEventListener('abort', abort, { once: true });
      if (signal?.aborted) stream.cancel();

      try {
        watch();
        stream.write({
          topic_name: topic,
          num_requested: batchSize,
          // No stored position: start from the oldest event Salesforce still has (up to 3 days).
          ...(replayId ? { replay_preset: 'CUSTOM', replay_id: replayId } : { replay_preset: 'EARLIEST' }),
        });
        // for-await reads one response at a time, and waits for onResponse before reading the next.
        for await (const response of stream) {
          open();
          clearTimeout(idleTimer); // time spent in our own database doesn't count as silence
          await onResponse(response);
          if (response.pending_num_requested === 0) {
            stream.write({ topic_name: topic, num_requested: batchSize });
          }
          watch();
        }
      } catch (err) {
        if (signal?.aborted) return;
        if (timedOut) throw new Error(`no message from Salesforce for ${idleTimeoutMs / 1000}s`);
        throw err;
      } finally {
        clearTimeout(openTimer);
        clearTimeout(idleTimer);
        signal?.removeEventListener('abort', abort);
        stream.cancel();
      }
    },
  };
}

/** Salesforce puts its own error code in the "error-code" trailer, next to the generic gRPC status. */
export function salesforceErrorCode(err) {
  return String(err?.metadata?.get?.('error-code')?.[0] ?? '');
}

/** The stored replay ID is older than the 3-day retention window, or otherwise unusable. */
export const isReplayIdError = (err) => /replayid/i.test(salesforceErrorCode(err));

export const isAuthError = (err) =>
  err?.code === grpc.status.UNAUTHENTICATED || /\.authentication\./i.test(salesforceErrorCode(err));
