import { readFile } from 'node:fs/promises';
import { timingSafeEqual, createHash } from 'node:crypto';
import Fastify from 'fastify';
import { EditError } from './writeback.js';

const MAX_VIEWERS = 50;
const page = await readFile(new URL('../public/index.html', import.meta.url), 'utf8');
const font = await readFile(new URL('../public/archivo.woff2', import.meta.url));

const sha = (s) => createHash('sha256').update(s).digest();
const sameToken = (given, expected) => timingSafeEqual(sha(given), sha(expected));

export function createServer({ store, sync, writeback, topic, objects, writeToken }) {
  const app = Fastify({ logger: false, forceCloseConnections: true });
  const viewers = new Set();

  app.setErrorHandler((err, req, reply) => {
    if (err instanceof EditError) return reply.code(400).send({ error: err.message });
    if (err.statusCode < 500) return reply.code(err.statusCode).send({ error: err.message });
    console.error(err);
    return reply.code(500).send({ error: 'internal error' });
  });

  app.get('/', (req, reply) => reply
    .header('content-security-policy', "default-src 'none'; style-src 'unsafe-inline'; script-src 'unsafe-inline'; connect-src 'self'; img-src data:; font-src 'self'; base-uri 'none'; frame-ancestors 'none'")
    .type('text/html').send(page));

  app.get('/archivo.woff2', (req, reply) => reply
    .header('cache-control', 'public, max-age=31536000, immutable').type('font/woff2').send(font));

  // Healthy means the process is up. Salesforce being unreachable is reported, not failed:
  // restarting the machine wouldn't fix it, and the worker already retries.
  app.get('/health', () => ({ ok: true, sync: sync.status.state }));

  app.get('/api/status', async () => ({
    sync: sync.status,
    objects,
    canEdit: Boolean(writeToken),
    ...(await store.summary(topic)),
  }));

  app.get('/api/records/:entity', async (req, reply) => {
    if (!objects.includes(req.params.entity)) return reply.code(404).send({ error: 'object is not synced' });
    return store.records(req.params.entity);
  });

  // Server-sent events. A browser that reconnects sends the last ID it saw and gets what it missed:
  // the same resume idea the worker uses with Salesforce's replay IDs.
  app.get('/api/stream', async (req, reply) => {
    if (viewers.size >= MAX_VIEWERS) return reply.code(503).send({ error: 'too many viewers' });
    const last = Number(req.headers['last-event-id']);
    const missed = await store.recentEvents(Number.isSafeInteger(last) && last > 0 ? { afterId: last } : {});
    reply.hijack();
    const res = reply.raw;
    res.writeHead(200, { 'content-type': 'text/event-stream', 'cache-control': 'no-cache', 'x-accel-buffering': 'no' });
    res.write('retry: 3000\n\n');
    for (const change of missed.reverse()) send(res, { type: 'change', change, replayed: true });
    send(res, { type: 'status', status: sync.status });
    viewers.add(res);
    req.raw.on('close', () => viewers.delete(res));
  });

  const ping = setInterval(() => { for (const res of viewers) res.write(': ping\n\n'); }, 25_000);
  ping.unref();
  app.addHook('onClose', () => clearInterval(ping));

  app.post('/api/edits', { bodyLimit: 16_384 }, async (req, reply) => {
    if (!writeToken) return reply.code(404).send({ error: 'editing is turned off' });
    const given = /^Bearer (.+)$/.exec(req.headers.authorization ?? '')?.[1] ?? '';
    if (!sameToken(given, writeToken)) return reply.code(401).send({ error: 'wrong edit token' });
    const { entity, recordId, changes } = req.body ?? {};
    const id = await writeback.queueEdit({ entity, recordId, changes });
    writeback.drain().catch(() => {}); // the timer in index.js tries again
    return reply.code(202).send({ id });
  });

  app.get('/api/edits/:id', async (req, reply) => {
    const edit = /^\d{1,15}$/.test(req.params.id) ? await store.edit(req.params.id) : null;
    return edit ?? reply.code(404).send({ error: 'not found' });
  });

  function send(res, message) {
    // A viewer that stopped reading would make us buffer without limit, so drop it.
    if (res.writableLength > 1_000_000) return res.destroy();
    const id = message.change ? `id: ${message.change.id}\n` : '';
    res.write(`${id}event: ${message.type}\ndata: ${JSON.stringify(message)}\n\n`);
  }

  return { app, broadcast: (message) => { for (const res of viewers) send(res, message); } };
}
