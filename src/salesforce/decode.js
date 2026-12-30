import avro from 'avsc';

// Avro longs are 64-bit; avsc refuses ones above 2^53. Read them as BigInt, then narrow in toPlain().
const longType = avro.types.LongType.__with({
  fromBuffer: (buf) => buf.readBigInt64LE(),
  toBuffer: (n) => {
    const buf = Buffer.alloc(8);
    buf.writeBigInt64LE(BigInt(n));
    return buf;
  },
  fromJSON: BigInt,
  toJSON: String,
  isValid: (n) => typeof n === 'bigint' || Number.isInteger(n),
  compare: (a, b) => (a === b ? 0 : a < b ? -1 : 1),
});

export function parseSchema(schemaJson) {
  const schema = JSON.parse(schemaJson);
  return {
    type: avro.Type.forSchema(schema, { registry: { long: longType } }),
    // Salesforce describes each field's real type in "doc", e.g. "Data:DateOnly:00N..."
    docs: Object.fromEntries(schema.fields.map((f) => [f.name, f.doc ?? ''])),
  };
}

const toPlain = (value) => {
  if (typeof value !== 'bigint') return value;
  const n = Number(value);
  return Number.isSafeInteger(n) ? n : String(value);
};

/** Events prefix state codes with the country (US_CA); REST and SOQL don't (CA). */
const convertPart = (name, value) =>
  (name === 'StateCode' && typeof value === 'string' ? value.replace(/^[A-Z]{2}_/, '') : toPlain(value));

function convert(value, doc) {
  const plain = toPlain(value);
  if (plain === null || plain === undefined) return null;
  const kind = doc.split(':')[1];
  if (kind === 'DateTime') return new Date(plain).toISOString();
  if (kind === 'DateOnly') return new Date(plain).toISOString().slice(0, 10);
  if (kind === 'TimeOnly') return new Date(plain).toISOString().slice(11);
  return plain;
}

/** Events nest compound fields (BillingAddress.City); REST and SOQL use flat names (BillingCity). */
export function flatName(parent, child) {
  if (parent === 'Name') return child;
  if (parent.endsWith('__c')) return `${parent.slice(0, -3)}__${child}__s`;
  if (parent.endsWith('Address')) return parent.slice(0, -'Address'.length) + child;
  return `${parent}.${child}`;
}

/** The record type inside a union like ["null", {record}], or null for a plain field. */
function recordTypeOf(type) {
  if (type.typeName === 'record') return type;
  return type.types?.find((t) => t.typeName === 'record') ?? null;
}

/**
 * changedFields, nulledFields and diffFields arrive as bitmaps over the schema's field order.
 * "0x650004E0" covers top-level fields; "4-0x02" covers the children of field number 4.
 * Read as one big number, bit i set means field i.
 */
export function decodeBitmap(entries, recordType) {
  const names = [];
  for (const entry of entries) {
    const nested = /^(\d+)-(0x[0-9a-f]+)$/i.exec(entry);
    const parent = nested ? recordType.fields[Number(nested[1])] : null;
    const fields = nested ? recordTypeOf(parent.type)?.fields : recordType.fields;
    if (!fields) throw new Error(`bitmap ${entry} points at a field that isn't compound`);
    const bits = BigInt(nested ? nested[2] : entry);
    const known = fields.filter((_, i) => (bits >> BigInt(i)) & 1n);
    if (bits >> BigInt(fields.length)) throw new Error(`bitmap ${entry} has more bits than the schema has fields`);
    for (const field of known) {
      const children = nested ? null : recordTypeOf(field.type)?.fields;
      if (nested) names.push(flatName(parent.name, field.name));
      // A whole compound field was set or cleared at once.
      else if (children) names.push(...children.map((c) => flatName(field.name, c.name)));
      else names.push(field.name);
    }
  }
  return names;
}

/** Turn one Pub/Sub API event into the shape the store works with. */
export function decodeEvent({ event, replay_id: replayId }, { type, docs }) {
  const payload = type.fromBuffer(event.payload);
  const header = payload.ChangeEventHeader;

  const values = {};
  for (const field of type.fields) {
    if (field.name === 'ChangeEventHeader') continue;
    const value = payload[field.name];
    const compound = recordTypeOf(field.type);
    if (compound && (value === null || typeof value === 'object')) {
      for (const child of compound.fields) {
        values[flatName(field.name, child.name)] = convertPart(child.name, value?.[child.name] ?? null);
      }
    } else {
      values[field.name] = convert(value, docs[field.name]);
    }
  }

  const diffFields = decodeBitmap(header.diffFields, type);
  const changed = new Set([
    ...decodeBitmap(header.changedFields, type),
    ...decodeBitmap(header.nulledFields, type),
    ...diffFields,
  ]);
  // An update carries only what changed, so a null there means "cleared". Other events carry
  // every populated field, so a null just means "empty" and is left out.
  const isUpdate = header.changeType === 'UPDATE';
  const data = {};
  for (const [name, value] of Object.entries(values)) {
    if (isUpdate ? changed.has(name) && !diffFields.includes(name) : value !== null) data[name] = value;
  }

  return {
    eventId: event.id,
    replayId,
    entity: header.entityName,
    recordIds: header.recordIds,
    changeType: header.changeType,
    changeOrigin: header.changeOrigin,
    commitUser: header.commitUser,
    transactionKey: header.transactionKey,
    sequenceNumber: header.sequenceNumber,
    committedAt: new Date(toPlain(header.commitTimestamp)),
    changedFields: [...changed],
    // Large text changes arrive as a diff, not a value. Read those records over REST instead.
    hasDiff: diffFields.length > 0,
    data,
  };
}

/** Schemas never change for a given ID, so each is fetched once. */
export function createSchemaCache(getSchema) {
  const cache = new Map();
  return (schemaId) => {
    if (!cache.has(schemaId)) {
      const promise = getSchema(schemaId).then((res) => parseSchema(res.schema_json));
      promise.catch(() => cache.delete(schemaId));
      cache.set(schemaId, promise);
    }
    return cache.get(schemaId);
  };
}
