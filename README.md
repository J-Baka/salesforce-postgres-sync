# Salesforce to Postgres sync

Copies Salesforce record changes into Postgres about a second after they happen, shows them on a live
dashboard, and can send edits back.

Live dashboard: https://jbaka-salesforce-sync.fly.dev

```
Salesforce ── change events (gRPC, Avro) ──> Node worker ── one transaction ──> Postgres
     ^                                          │   └── server-sent events ──> dashboard
     └───────────── edits (REST) ── outbox <────┘
```

## Run it locally

You need Node 22, Docker, and the `sf` CLI signed in to the org.

```powershell
npm install
Copy-Item .env.example .env
docker compose up -d --wait
npm run dev
```

Open http://localhost:8080 and edit an account or contact in Salesforce. To allow edits from the
dashboard, set `WRITE_TOKEN` in `.env`. `npm test` needs only the local Postgres.

`SF_CLI_ORG` must name the org. The worker never falls back to the CLI's default org.

## How it works

**Change Data Capture.** Salesforce publishes an event for every create, update, delete and undelete. The
`PostgresSync__chn` channel in `salesforce/` picks which objects this app hears about, separately from
any other subscriber in the org.

**gRPC streaming with flow control** (`src/salesforce/pubsub.js`). The worker asks for 50 events, and asks
for more only once those are stored. If Postgres slows down, the stream slows down with it instead of
filling memory.

**Avro decoding** (`src/salesforce/decode.js`). Events are compact binary, readable only with their schema,
which is downloaded once per schema ID. The list of changed fields is a bitmap: bit 3 set means the
schema's field 3 changed. That is how "cleared" is told apart from "not mentioned", since both are null.

**Resuming.** Each event has a replay ID, a bookmark in the stream. The bookmark is saved in the same
transaction as the events before it, so a crash leaves both or neither. After a disconnect the worker asks
for everything after the bookmark.

**Duplicates.** Delivery is at least once. Every event has a unique ID with a unique constraint in
`change_events`, so a repeat is skipped and the result is as if each event arrived exactly once.

**Retries.** Reconnects wait longer after each failure, with random jitter so many clients don't all return
at the same moment. A connection silent for 5.5 minutes is treated as dead, because Salesforce sends a
keepalive at least every 4.5.

**When events are lost.** Salesforce keeps events for 3 days. If the bookmark is older, the worker copies
every record over REST, marks missing ones deleted, then replays from the oldest event available. Replayed
events older than the copy are skipped. Gap events (Salesforce saying "this changed, but I can't tell you
how") and large text changes, which arrive as diffs, are filled in by reading the record over REST.

**Unreadable events** go to `dead_letters` with their raw bytes, and a full copy covers for them. One bad
event can't block the ones behind it.

**Writing back** (`src/writeback.js`). An edit goes into an `outbox` table, then to Salesforce, and reaches
`sf_records` only when it returns as a change event. Salesforce stays the source of truth. The worker names
itself on its API calls and Salesforce repeats that name in the event, which confirms the edit and prevents
a loop. If the field changed in Salesforce after the edit was made, the edit stops as a conflict.

**One writer.** Saving the bookmark also checks it hasn't moved. If a second worker ever ran, its
transaction would fail instead of mixing with the first one's.

## Known limits

- Formula fields aren't synced, because change events don't include them.
- Currency values in events are rounded to the field's decimal places, so they can differ slightly from REST.
- Records are stored as JSON. The `accounts` and `contacts` views give typed columns for the common fields.

## Add an object

1. Add a file for it in `salesforce/force-app/main/default/platformEventChannelMembers/` and deploy that folder.
2. Add its name to `SF_OBJECTS`.
3. Restart. The worker copies the existing records first.

## Deploy

One 256 MB Fly Machine runs everything, always on. Change events are deleted after 7 days
(`EVENT_RETENTION_DAYS`) to keep the database small.

1. In Salesforce, create an External Client App with the `api` scope and the client credentials flow, and
   choose a Run As user who can see all the synced records. A record that user can't see looks deleted.
2. Create the Fly app: `fly apps create jbaka-salesforce-sync`
3. Set the secrets listed in `fly.toml` with `fly secrets set`. For Supabase, use the direct or session
   pooler connection string.
4. `fly deploy --ha=false`. Without that flag Fly starts two Machines.
