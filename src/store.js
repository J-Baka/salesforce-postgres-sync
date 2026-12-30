import { withTransaction } from './db.js';
import { isOwnChange } from './salesforce/rest.js';

/** Another worker moved the resume position. Two writers would corrupt each other's progress. */
export class PositionConflictError extends Error {
  constructor(topic) {
    super(`resume position for ${topic} was moved by another worker`);
  }
}

export function createStore(pool) {
  async function applyToRecord(client, event, recordId) {
    const key = [event.entity, recordId];
    const at = event.committedAt;

    if (event.changeType.startsWith('GAP_')) {
      // Salesforce knows the record changed but couldn't build the event. Flag it in this
      // transaction, so a crash before the REST read can't lose it.
      await client.query(
        `insert into sf_records (entity, record_id, needs_refetch) values ($1, $2, true)
         on conflict (entity, record_id) do update set needs_refetch = true`, key);
      return;
    }

    if (event.changeType === 'DELETE') {
      await client.query(
        `insert into sf_records (entity, record_id, is_deleted, committed_at) values ($1, $2, true, $3)
         on conflict (entity, record_id) do update
           set is_deleted = true, needs_refetch = false, committed_at = excluded.committed_at, updated_at = now()
         where sf_records.committed_at is null or sf_records.committed_at <= excluded.committed_at`, [...key, at]);
      return;
    }

    // UPDATE merges the changed fields. CREATE and UNDELETE carry the whole record, so they replace it.
    // The "where" skips events older than the copy we already have: after a full copy, the stream
    // replays up to 3 days of events the copy already includes.
    const isUpdate = event.changeType === 'UPDATE';
    await client.query(
      `insert into sf_records (entity, record_id, data, committed_at, needs_refetch) values ($1, $2, $3, $4, $5)
       on conflict (entity, record_id) do update set
         data = case when $6 then sf_records.data || excluded.data else excluded.data end,
         is_deleted = false,
         committed_at = excluded.committed_at,
         needs_refetch = sf_records.needs_refetch or $7,
         updated_at = now()
       where sf_records.committed_at is null or sf_records.committed_at <= excluded.committed_at`,
      // An update to a record we've never seen is only part of it, so fetch the rest.
      [...key, JSON.stringify(event.data), at, isUpdate || event.hasDiff, isUpdate, event.hasDiff]);

    if (isUpdate && isOwnChange(event.changeOrigin)) {
      // "pending" too: the request may have timed out after Salesforce saved it, and this stops the
      // retry. The values must match, so one edit's event can't confirm another edit.
      await client.query(
        `update outbox set status = 'confirmed', confirmed_at = now(), error = null
         where id = (select id from outbox where entity = $1 and record_id = $2 and status in ('pending', 'sent')
                     and $3::jsonb @> changes order by id limit 1)`, [...key, JSON.stringify(event.data)]);
    }
  }

  async function applyEvent(client, topic, event) {
    const { rows } = await client.query(
      `insert into change_events (event_id, replay_id, entity, record_ids, change_type, change_origin, commit_user,
         transaction_key, sequence_number, committed_at, changed_fields, data)
       values ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)
       on conflict (event_id) do nothing
       returning id, received_at`,
      [event.eventId, event.replayId, event.entity, event.recordIds, event.changeType, event.changeOrigin, event.commitUser,
        event.transactionKey, event.sequenceNumber, event.committedAt, event.changedFields, JSON.stringify(event.data)]);
    if (rows.length === 0) return null; // already handled

    if (event.changeType === 'GAP_OVERFLOW') {
      // Too many changes in one transaction to list. Only a full copy can catch up.
      await requestSnapshots(client, [event.entity]);
    } else {
      for (const recordId of event.recordIds) await applyToRecord(client, event, recordId);
    }
    return toFeedItem({ id: rows[0].id, received_at: rows[0].received_at, entity: event.entity, record_ids: event.recordIds,
      change_type: event.changeType, change_origin: event.changeOrigin, committed_at: event.committedAt,
      changed_fields: event.changedFields, data: event.data });
  }

  const requestSnapshots = (client, entities) => client.query(
    `insert into sync_objects (entity) select unnest($1::text[])
     on conflict (entity) do update set snapshot_needed = true`, [entities]);

  return {
    /**
     * Store a batch and the position after it in one transaction. After a crash we either have
     * both or neither, so nothing is skipped; anything redelivered is dropped by event_id.
     */
    async applyBatch({ topic, from, to, events, deadLetters = [], entities = [] }) {
      return withTransaction(pool, async (client) => {
        const applied = [];
        for (const event of events) {
          const item = await applyEvent(client, topic, event);
          if (item) applied.push(item);
        }
        for (const d of deadLetters) {
          await client.query(
            `insert into dead_letters (event_id, replay_id, schema_id, payload, error) values ($1, $2, $3, $4, $5)
             on conflict (event_id) do nothing`, [d.eventId, d.replayId, d.schemaId, d.payload, d.error]);
        }
        // We can't tell which record an unreadable event was about, so copy everything again.
        if (deadLetters.length) await requestSnapshots(client, entities);

        const moved = await client.query(
          `update sync_state set replay_id = $3, updated_at = now() where topic = $1 and replay_id is not distinct from $2`,
          [topic, from, to]);
        if (moved.rowCount === 0) throw new PositionConflictError(topic);
        return applied;
      });
    },

    async getPosition(topic) {
      await pool.query('insert into sync_state (topic) values ($1) on conflict do nothing', [topic]);
      const { rows } = await pool.query('select replay_id from sync_state where topic = $1', [topic]);
      return rows[0].replay_id;
    },

    /** The stored position expired: start from the oldest available event, after a fresh full copy. */
    async resetPosition(topic, entities) {
      await withTransaction(pool, async (client) => {
        await client.query('update sync_state set replay_id = null, updated_at = now() where topic = $1', [topic]);
        await requestSnapshots(client, entities);
      });
    },

    async registerObjects(entities) {
      await pool.query('insert into sync_objects (entity) select unnest($1::text[]) on conflict do nothing', [entities]);
    },

    async snapshotsNeeded(entities) {
      const { rows } = await pool.query(
        'select entity from sync_objects where snapshot_needed and entity = any($1) order by entity', [entities]);
      return rows.map((r) => r.entity);
    },

    /**
     * Replace our copy of an object. pages is an async iterable of record arrays.
     * No events are applied while this runs, so what REST returns is never older than what we hold.
     */
    async applySnapshot(entity, pages) {
      const startedAt = (await pool.query('select clock_timestamp() as now')).rows[0].now;
      let count = 0;
      for await (const records of pages) {
        await saveRecords(pool, entity, records);
        count += records.length;
      }
      await withTransaction(pool, async (client) => {
        // Anything the copy didn't touch no longer exists in Salesforce.
        await client.query(
          `update sf_records set is_deleted = true, needs_refetch = false, updated_at = now()
           where entity = $1 and not is_deleted and updated_at < $2`, [entity, startedAt]);
        await client.query(
          'update sync_objects set snapshot_needed = false, snapshot_at = now(), snapshot_rows = $2 where entity = $1',
          [entity, count]);
      });
      return count;
    },

    async recordsToRefetch(entities, limit = 200) {
      const { rows } = await pool.query(
        'select entity, record_id from sf_records where needs_refetch and entity = any($1) limit $2', [entities, limit]);
      return rows.map((r) => ({ entity: r.entity, recordId: r.record_id }));
    },

    async applyRefetch(entity, recordId, record) {
      if (record) return saveRecords(pool, entity, [record]);
      await pool.query(
        `update sf_records set is_deleted = true, needs_refetch = false, updated_at = now()
         where entity = $1 and record_id = $2`, [entity, recordId]);
    },

    /** Deletes old events in small steps, so a big backlog can't hold a long lock. */
    async prune(days) {
      let total = 0;
      for (;;) {
        const { rowCount } = await pool.query(
          `delete from change_events where id in (
             select id from change_events where received_at < now() - make_interval(days => $1) order by id limit 5000)`, [days]);
        total += rowCount;
        if (rowCount < 5000) break;
      }
      await pool.query(
        `delete from outbox where status not in ('pending') and created_at < now() - make_interval(days => $1)`, [days]);
      return total;
    },

    async recentEvents({ afterId = null, limit = 50 } = {}) {
      const { rows } = afterId === null
        ? await pool.query('select * from change_events order by id desc limit $1', [limit])
        : await pool.query('select * from (select * from change_events where id > $1 order by id desc limit $2) e order by id desc', [afterId, limit]);
      return rows.map(toFeedItem);
    },

    async records(entity, limit = 100) {
      const { rows } = await pool.query(
        `select record_id as id, data, committed_at as "committedAt" from sf_records
         where entity = $1 and not is_deleted order by committed_at desc nulls last limit $2`, [entity, limit]);
      return rows;
    },

    async edit(id) {
      const { rows } = await pool.query('select id::int, status, error from outbox where id = $1', [id]);
      return rows[0] ?? null;
    },

    async summary(topic) {
      const { rows } = await pool.query(
        `select
           (select count(*)::int from change_events) as events,
           (select count(*)::int from change_events where received_at > now() - interval '1 hour') as "eventsLastHour",
           (select max(committed_at) from change_events) as "lastChangeAt",
           (select updated_at from sync_state where topic = $1) as "positionSavedAt",
           (select count(*)::int from dead_letters) as "deadLetters",
           (select count(*)::int from outbox where status = 'pending') as "pendingWrites",
           pg_database_size(current_database())::float8 as "databaseBytes",
           (select coalesce(json_object_agg(entity, n), '{}') from
             (select entity, count(*)::int as n from sf_records where not is_deleted group by entity) t) as records`, [topic]);
      return rows[0];
    },
  };
}

async function saveRecords(db, entity, records) {
  if (records.length === 0) return;
  await db.query(
    `insert into sf_records (entity, record_id, data, committed_at, updated_at)
     select $1, r.id, r.data, r.modified_at, clock_timestamp()
     from jsonb_to_recordset($2::jsonb) as r(id text, data jsonb, modified_at timestamptz)
     on conflict (entity, record_id) do update set
       data = excluded.data, is_deleted = false, needs_refetch = false,
       committed_at = excluded.committed_at, updated_at = clock_timestamp()`,
    [entity, JSON.stringify(records.map((r) => ({ id: r.recordId, data: r.data, modified_at: r.modifiedAt })))]);
}

function toFeedItem(row) {
  return {
    id: Number(row.id),
    entity: row.entity,
    recordIds: row.record_ids,
    changeType: row.change_type,
    ownChange: isOwnChange(row.change_origin),
    changedFields: row.changed_fields,
    data: row.data,
    committedAt: row.committed_at,
    receivedAt: row.received_at,
  };
}
