import { backoffMs, sleep } from '../retry.js';

export class SalesforceError extends Error {
  constructor(message, { status, code }) {
    super(message);
    this.status = status;
    this.code = code;
    this.retryable = status === 429 || status >= 500 || code === 'REQUEST_LIMIT_EXCEEDED' || code === 'UNABLE_TO_LOCK_ROW';
  }
}

// Shown back to us in the change event's changeOrigin, which is how we recognise our own writes.
export const CLIENT_NAME = 'PostgresSync';
export const isOwnChange = (changeOrigin) => changeOrigin.split(';').includes(`client=${CLIENT_NAME}`);

const DATE_TIME = /^\d{4}-\d\d-\d\dT[\d:.]+(\+0000|Z)$/;
const toIso = (value) => (typeof value === 'string' && DATE_TIME.test(value) ? new Date(value).toISOString() : value);

export function createRestClient({ auth, apiVersion, fetch = globalThis.fetch, retries = 4 }) {
  const fieldCache = new Map();

  async function request(path, options = {}, maxRetries = retries) {
    for (let attempt = 0, loggedInAgain = false; ; attempt++) {
      try {
        const session = await auth.getSession();
        const url = path.startsWith('/services') ? path : `/services/data/v${apiVersion}${path}`;
        const res = await fetch(session.instanceUrl + url, {
          ...options,
          headers: {
            authorization: `Bearer ${session.accessToken}`,
            'content-type': 'application/json',
            'sforce-call-options': `client=${CLIENT_NAME}`,
            ...options.headers,
          },
          signal: AbortSignal.timeout(30_000),
        });
        if (res.status === 401 && !loggedInAgain) {
          loggedInAgain = true;
          auth.invalidate();
          continue;
        }
        const text = await res.text();
        if (res.ok) return text ? JSON.parse(text) : null;
        let error;
        try { error = JSON.parse(text)[0]; } catch { /* not JSON: a proxy or maintenance page */ }
        throw new SalesforceError(error?.message ?? `HTTP ${res.status}`, { status: res.status, code: error?.errorCode });
      } catch (err) {
        const retryable = err instanceof SalesforceError ? err.retryable : true; // network failure or timeout
        if (!retryable || attempt >= maxRetries) throw err;
        await sleep(backoffMs(attempt));
      }
    }
  }

  /**
   * The fields change events also cover. Compound fields (addresses, a contact's Name) are skipped
   * because their parts are listed separately, and formulas because events never include them:
   * a copied value would go stale.
   */
  function fields(entity) {
    if (!fieldCache.has(entity)) {
      const promise = request(`/sobjects/${entity}/describe`).then((d) => {
        const compounds = new Set(d.fields.filter((f) => f.compoundFieldName !== f.name).map((f) => f.compoundFieldName));
        return d.fields
          .filter((f) => !compounds.has(f.name) && !f.calculated && !['address', 'location', 'base64'].includes(f.type))
          .map((f) => f.name);
      });
      promise.catch(() => fieldCache.delete(entity));
      fieldCache.set(entity, promise);
    }
    return fieldCache.get(entity);
  }

  function toRecord({ attributes, Id, IsDeleted, SystemModstamp, LastViewedDate, LastReferencedDate, ...values }) {
    const data = {};
    for (const [name, value] of Object.entries(values)) if (value !== null) data[name] = toIso(value);
    return { recordId: Id, data, modifiedAt: new Date(SystemModstamp) };
  }

  return {
    /** Yields the object's records a page at a time. */
    async *queryAll(entity) {
      const soql = `SELECT ${(await fields(entity)).join(', ')} FROM ${entity}`;
      let page = await request(`/query?q=${encodeURIComponent(soql)}`);
      for (;;) {
        yield page.records.map(toRecord);
        if (page.done) return;
        page = await request(page.nextRecordsUrl);
      }
    },

    /** One record, or null when it's gone. */
    async getRecord(entity, id) {
      try {
        return toRecord(await request(`/sobjects/${entity}/${id}?fields=${(await fields(entity)).join(',')}`));
      } catch (err) {
        if (err.status === 404) return null;
        throw err;
      }
    },

    /** Sets fields to absolute values, so sending it twice does no harm. The outbox does the retrying. */
    updateRecord: (entity, id, changes) =>
      request(`/sobjects/${entity}/${id}`, { method: 'PATCH', body: JSON.stringify(changes) }, 0),
  };
}
