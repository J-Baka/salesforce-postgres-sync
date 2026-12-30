// All configuration comes from environment variables (12-factor style). See .env.example.
const num = (name, fallback) => {
  const value = Number(process.env[name] || fallback);
  if (!Number.isFinite(value)) throw new Error(`${name} must be a number`);
  return value;
};

export const config = {
  databaseUrl: process.env.DATABASE_URL || 'postgres://sync:sync@localhost:5434/sync',
  // off | require (encrypt only) | verify (encrypt + check the server certificate against DATABASE_CA_CERT)
  databaseSsl: process.env.DATABASE_SSL || 'off',
  databaseCaCert: process.env.DATABASE_CA_CERT || null,

  salesforce: {
    // cli: borrow the token of an org signed in to the sf CLI (local development only).
    // client-credentials: an External Client App (what runs on Fly).
    auth: process.env.SF_AUTH || 'cli',
    cliOrg: process.env.SF_CLI_ORG || '',
    myDomain: (process.env.SF_MY_DOMAIN || '').replace(/\/$/, ''),
    clientId: process.env.SF_CLIENT_ID || '',
    clientSecret: process.env.SF_CLIENT_SECRET || '',
    apiVersion: process.env.SF_API_VERSION || '68.0',
  },

  pubsubEndpoint: process.env.PUBSUB_ENDPOINT || 'api.pubsub.salesforce.com:7443',
  topic: process.env.SF_TOPIC || '/data/PostgresSync__chn',
  // Objects to copy in full on first start and after a gap. Keep in step with the channel's members.
  objects: (process.env.SF_OBJECTS || 'Account,Contact').split(',').map((s) => s.trim()).filter(Boolean),
  batchSize: num('BATCH_SIZE', 50), // events asked for at a time; the API's maximum is 100

  host: process.env.HOST || '127.0.0.1', // 0.0.0.0 when deployed
  port: num('PORT', 8080),
  retentionDays: num('EVENT_RETENTION_DAYS', 7),
  // Editing records from the dashboard is off unless a token is set.
  writeToken: process.env.WRITE_TOKEN || '',
};
