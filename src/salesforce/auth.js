import { execFile } from 'node:child_process';
import { promisify } from 'node:util';

const run = promisify(execFile);

/**
 * Session: { accessToken, instanceUrl, orgId }.
 * getSession() caches it; invalidate() is called after an auth error so the next call logs in again.
 */
export function createAuth(settings, { login = loginFor(settings) } = {}) {
  let pending = null;
  return {
    getSession() {
      pending ??= login().catch((err) => {
        pending = null; // don't cache a failed login
        throw err;
      });
      return pending;
    },
    invalidate() {
      pending = null;
    },
  };
}

function loginFor(settings) {
  if (settings.auth === 'cli') return () => cliLogin(settings);
  if (settings.auth === 'client-credentials') return () => clientCredentialsLogin(settings);
  throw new Error(`SF_AUTH must be cli or client-credentials (got "${settings.auth}")`);
}

async function sf(command, org) {
  // On Windows sf is a .cmd shim, which Node can only start through a shell, so check the org name first.
  if (!/^[\w .@+-]+$/.test(org)) throw new Error('SF_CLI_ORG must be an org alias or username');
  const quoted = process.platform === 'win32' ? `"${org}"` : org;
  const { stdout } = await run('sf', [...command, '--target-org', quoted, '--json'], {
    shell: process.platform === 'win32',
  });
  return JSON.parse(stdout).result;
}

async function cliLogin({ cliOrg }) {
  if (!cliOrg) throw new Error('SF_CLI_ORG is required when SF_AUTH=cli');
  // "org display" refreshes the session but hides the token; "show-access-token" prints it.
  const org = await sf(['org', 'display'], cliOrg);
  const token = await sf(['org', 'auth', 'show-access-token', '--no-prompt'], cliOrg);
  return { accessToken: token.accessToken, instanceUrl: org.instanceUrl, orgId: org.id };
}

async function clientCredentialsLogin({ myDomain, clientId, clientSecret }) {
  if (!myDomain || !clientId || !clientSecret) {
    throw new Error('SF_MY_DOMAIN, SF_CLIENT_ID and SF_CLIENT_SECRET are required when SF_AUTH=client-credentials');
  }
  const res = await fetch(`${myDomain}/services/oauth2/token`, {
    method: 'POST',
    body: new URLSearchParams({
      grant_type: 'client_credentials',
      client_id: clientId,
      client_secret: clientSecret,
    }),
    signal: AbortSignal.timeout(20_000),
  });
  const body = await res.json().catch(() => ({}));
  if (!res.ok) throw new Error(`Salesforce login failed (${res.status}): ${body.error_description ?? body.error ?? ''}`);
  // The identity URL is https://login.salesforce.com/id/<orgId>/<userId>
  const orgId = new URL(body.id).pathname.split('/')[2];
  return { accessToken: body.access_token, instanceUrl: body.instance_url, orgId };
}
