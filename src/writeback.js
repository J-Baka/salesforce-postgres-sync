import { withTransaction } from './db.js';
import { backoffMs } from './retry.js';
import { log } from './log.js';

const MAX_ATTEMPTS = 8;
const NEVER_EDITABLE = /^(Id|IsDeleted|SystemModstamp|(Created|LastModified)(Date|ById)|LastViewedDate|LastReferencedDate)$/;

export class EditError extends Error {}

/**
 * Sends edits made here back to Salesforce through an outbox table.
 *
 * sf_records is never changed directly. The edit goes to Salesforce, comes back as a change event,
 * and is applied like any other change, so Salesforce stays the source of truth. The event carries
 * our client name, which marks the edit confirmed. Nothing in the event path writes to the outbox,
 * so a change can't loop.
 */
export function createWriteback({ pool, rest, objects }) {
  async function queueEdit({ entity, recordId, changes }) {
    if (!objects.includes(entity)) throw new EditError(`${entity} is not synced`);
    const names = Object.keys(changes ?? {});
    if (names.length === 0) throw new EditError('no changes given');
    const bad = names.find((n) => !/^\w{1,80}$/.test(n) || NEVER_EDITABLE.test(n) || (changes[n] !== null && typeof changes[n] === 'object'));
    if (bad) throw new EditError(`${bad} can't be edited`);

    const { rows } = await pool.query(
      'select data from sf_records where entity = $1 and record_id = $2 and not is_deleted', [entity, recordId]);
    if (!rows[0]) throw new EditError('record not found');
    const previous = Object.fromEntries(names.map((n) => [n, rows[0].data[n] ?? null]));
    const inserted = await pool.query(
      'insert into outbox (entity, record_id, changes, previous) values ($1, $2, $3, $4) returning id',
      [entity, recordId, JSON.stringify(changes), JSON.stringify(previous)]);
    return Number(inserted.rows[0].id);
  }

  /** Sends the next due edit. Returns false when there is nothing to do. */
  async function sendNext() {
    return withTransaction(pool, async (client) => {
      const { rows } = await client.query(
        `select o.*, r.data as current from outbox o
         left join sf_records r on r.entity = o.entity and r.record_id = o.record_id and not r.is_deleted
         where o.status = 'pending' and o.next_attempt_at <= now()
         order by o.id limit 1 for update of o skip locked`);
      const edit = rows[0];
      if (!edit) return false;

      const finish = (status, error = null) =>
        client.query('update outbox set status = $2, error = $3, attempts = attempts + 1, sent_at = now() where id = $1',
          [edit.id, status, error]);

      // Someone changed the same field in Salesforce since this edit was made: don't overwrite them.
      const conflicts = Object.keys(edit.previous).filter((n) => (edit.current?.[n] ?? null) !== edit.previous[n]);
      if (conflicts.length) {
        await finish('conflict', `changed in Salesforce first: ${conflicts.join(', ')}`);
        return true;
      }
      try {
        await rest.updateRecord(edit.entity, edit.record_id, edit.changes);
        await finish('sent');
        log.info('edit sent to Salesforce', { id: Number(edit.id), entity: edit.entity });
      } catch (err) {
        // Network failures have no status. Anything Salesforce rejected outright won't pass next time either.
        const retryable = err.status === undefined || err.retryable;
        if (retryable && edit.attempts + 1 < MAX_ATTEMPTS) {
          await client.query(
            `update outbox set attempts = attempts + 1, error = $2,
               next_attempt_at = now() + make_interval(secs => $3) where id = $1`,
            [edit.id, err.message, backoffMs(edit.attempts, { base: 2000 }) / 1000]);
        } else {
          await finish('failed', err.message);
        }
        log.warn('edit failed', { id: Number(edit.id), error: err.message, retryable });
      }
      return true;
    });
  }

  let draining = null;
  let again = false;
  /** Sends everything due. Calls made while it runs share the same pass, plus one more after it. */
  function drain() {
    again = true;
    draining ??= (async () => {
      try {
        while (again) {
          again = false;
          while (await sendNext());
        }
      } finally {
        draining = null;
      }
    })();
    return draining;
  }

  return { queueEdit, sendNext, drain };
}
