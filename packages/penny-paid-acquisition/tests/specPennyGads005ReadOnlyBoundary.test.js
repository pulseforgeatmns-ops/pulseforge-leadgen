'use strict';

/**
 * SPEC-PENNY-GADS-005 — PR #1237 acceptance:
 *  (1) strict read-only execution of the workspace load path (default loaders,
 *      default Google Ads account resolution), with a negative control proving
 *      the recorder catches the legacy schema-ensure write;
 *  (2) Living Workspace integration boundary: stable ids, renderer-independent
 *      serializable data, no layout state in the payload, structured access.
 */

const { describe, it } = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');

const {
  OBJECT_IDS,
  OBJECT_CONTRACT,
  loadPennyAcquisitionWorkspace,
  selectPennyAcquisitionObjects,
} = require('../acquisitionWorkspace');
const {
  resolveAdAccountsForClient,
  resolveAdAccountsForClientReadOnly,
} = require('../accountResolution');
const F = require('./fixtures/milanFirstPartyFixture');

const ROOT = path.join(__dirname, '..', '..', '..');
const MUTATION = /\b(INSERT|UPDATE|DELETE|UPSERT|MERGE|CREATE|ALTER|DROP|TRUNCATE|GRANT|REVOKE|COPY|VACUUM|REINDEX|CLUSTER|COMMENT|LOCK|NEXTVAL|SETVAL|PG_ADVISORY_LOCK)\b/i;

/**
 * A pg-shaped pool that records every statement, on pool.query and on every
 * connected client, and tracks whether each client is inside a READ ONLY
 * transaction when it runs a statement.
 */
function recordingPool({ adAccountRows = [] } = {}) {
  const log = [];
  const respond = (sql) => {
    if (/to_regclass\('public\.ad_accounts'\)/.test(sql)) return { rows: [{ has_table: true, has_client_id: true }] };
    if (/to_regclass/.test(sql)) return { rows: [{ receipts: true, stageEvents: true }] };
    if (/FROM ad_accounts/.test(sql)) return { rows: adAccountRows };
    if (/table_name = 'clients' AND column_name = 'timezone'/.test(sql)) return { rows: [{ present: 1 }] };
    if (/FROM clients WHERE id = \$1/.test(sql)) return { rows: [{ timezone: 'America/New_York' }] };
    return { rows: [] };
  };
  let nextClient = 0;
  return {
    log,
    async query(sql) {
      log.push({ via: 'pool', client: null, sql: String(sql), readOnlyTx: false });
      return respond(String(sql));
    },
    async connect() {
      const id = ++nextClient;
      let readOnlyTx = false;
      return {
        async query(sql) {
          const text = String(sql).trim();
          if (/^BEGIN\b/i.test(text)) readOnlyTx = /READ ONLY/i.test(text);
          log.push({ via: 'client', client: id, sql: text, readOnlyTx });
          if (/^(COMMIT|ROLLBACK)\b/i.test(text)) readOnlyTx = false;
          return respond(text);
        },
        release() {},
      };
    },
  };
}

const GOOGLE_ACCOUNT = {
  id: 'acct-1', company_id: null, client_id: F.TENANT, platform: 'google_ads',
  account_id: '4171164743', access_token: null, refresh_token: 'stub-refresh', token_expiry: null, is_active: true,
};

function assertNoMutation(log) {
  const writes = log.filter((e) => MUTATION.test(e.sql));
  assert.deepEqual(writes.map((e) => e.sql.slice(0, 80)), [], 'workspace load executed a mutating statement');
}

function assertAllReadOnly(log) {
  for (const entry of log) {
    assert.notEqual(entry.via, 'pool', `statement ran outside a dedicated READ ONLY transaction: ${entry.sql.slice(0, 80)}`);
    if (/^(BEGIN|COMMIT|ROLLBACK)\b/i.test(entry.sql)) {
      if (/^BEGIN\b/i.test(entry.sql)) assert.match(entry.sql, /READ ONLY/i);
      continue;
    }
    assert.equal(entry.readOnlyTx, true, `statement outside READ ONLY transaction: ${entry.sql.slice(0, 80)}`);
  }
}

describe('SPEC-PENNY-GADS-005 — strict read-only workspace load', () => {
  it('default load path (first-party bundle + Google Ads account resolution) executes no DB mutation', async () => {
    const pool = recordingPool({ adAccountRows: [GOOGLE_ACCOUNT] });
    const http = { post: async () => { throw new Error('network disabled in test'); }, get: async () => { throw new Error('network disabled in test'); } };
    const ws = await loadPennyAcquisitionWorkspace({ pool, tenantId: F.TENANT, window: F.WINDOW, now: F.NOW, http });

    assert.equal(ws.readOnly, true);
    // Account resolution really ran through the DB (not short-circuited).
    assert.ok(pool.log.some((e) => /FROM ad_accounts/.test(e.sql)), 'ad_accounts was not read');
    assert.ok(pool.log.some((e) => /FROM ad_accounts[\s\S]*client_id = \$1/.test(e.sql)), 'account read is tenant-scoped');
    assertNoMutation(pool.log);
    assertAllReadOnly(pool.log);
    // Three dedicated READ ONLY transactions: tenant reporting time zone
    // (PENNY-GADS-008), first-party bundle, account lookup.
    assert.equal(pool.log.filter((e) => /^BEGIN TRANSACTION READ ONLY$/i.test(e.sql)).length, 3);
    assert.ok(pool.log.some((e) => /FROM clients WHERE id = \$1/.test(e.sql)), 'tenant time zone read is keyed by the tenant id');
  });

  it('read-only resolver treats an absent ad_accounts table as no linked account (no CREATE)', async () => {
    const pool = recordingPool();
    const base = pool.connect.bind(pool);
    pool.connect = async () => {
      const c = await base();
      const q = c.query;
      c.query = async (sql) => (/to_regclass\('public\.ad_accounts'\)/.test(String(sql))
        ? (await q(sql), { rows: [{ has_table: false, has_client_id: false }] })
        : q(sql));
      return c;
    };
    const rows = await resolveAdAccountsForClientReadOnly({ clientId: F.TENANT, platform: 'google_ads', pool });
    assert.deepEqual(rows, []);
    assert.ok(!pool.log.some((e) => /FROM ad_accounts a/.test(e.sql)));
    assertNoMutation(pool.log);
    assertAllReadOnly(pool.log);
  });

  it('negative control: the recorder catches the legacy resolver schema-ensure write', async () => {
    const pool = recordingPool({ adAccountRows: [GOOGLE_ACCOUNT] });
    await resolveAdAccountsForClient({ clientId: F.TENANT, platform: 'google_ads', pool });
    assert.ok(pool.log.some((e) => /CREATE TABLE IF NOT EXISTS ad_accounts/.test(e.sql)));
    assert.ok(pool.log.some((e) => /ALTER TABLE ad_accounts/.test(e.sql)));
    assert.throws(() => assertNoMutation(pool.log));
  });

  it('read-only resolver keeps the legacy row shape and never returns a foreign tenant', async () => {
    const pool = recordingPool({ adAccountRows: [GOOGLE_ACCOUNT] });
    const [row] = await resolveAdAccountsForClientReadOnly({ clientId: F.TENANT, platform: 'google_ads', pool });
    assert.deepEqual(Object.keys(row).sort(), [
      'access_token', 'account_id', 'client_id', 'company_id', 'company_name', 'id', 'is_active', 'platform', 'refresh_token', 'token_expiry',
    ]);
    assert.deepEqual(await resolveAdAccountsForClientReadOnly({ clientId: 0, pool }), []);
    assert.deepEqual(await resolveAdAccountsForClientReadOnly({ clientId: 'x', pool }), []);
  });

  it('the workspace module does not use the ensuring resolver', () => {
    const src = fs.readFileSync(path.join(ROOT, 'packages/penny-paid-acquisition/acquisitionWorkspace.js'), 'utf8');
    assert.doesNotMatch(src, /resolveAdAccountsForClient\(/);
    assert.doesNotMatch(src, /ensureAdAccountsSchema/);
  });
});

const LAYOUT_KEYS = new Set(['order', 'pinned', 'pin', 'collapsed', 'size', 'width', 'height', 'x', 'y', 'position', 'theme', 'layout', 'zIndex', 'gridColumn']);

function findLayoutKeys(value, trail = '$', hits = []) {
  if (Array.isArray(value)) value.forEach((v, i) => findLayoutKeys(v, `${trail}[${i}]`, hits));
  else if (value && typeof value === 'object') {
    for (const [k, v] of Object.entries(value)) {
      if (LAYOUT_KEYS.has(k)) hits.push(`${trail}.${k}`);
      findLayoutKeys(v, `${trail}.${k}`, hits);
    }
  }
  return hits;
}

function workspaceFor(bundle) {
  return loadPennyAcquisitionWorkspace({
    tenantId: F.TENANT, window: F.WINDOW, now: F.NOW,
    loadBundle: async () => ({ bundle, availability: {} }),
    loadPlatform: async () => F.anchorPlatform(),
  });
}

const EMPTY_BUNDLE = { walkthroughs: [], opportunities: [], jobs: [], payments: [], outcomes: [], stageEvents: [], receipts: [], customers: [], prospects: [] };

describe('SPEC-PENNY-GADS-005 — Living Workspace integration boundary', () => {
  it('objects have stable ids and a versioned contract, independent of data and renderer', async () => {
    const milan = await workspaceFor(F.milanBundle());
    const empty = await workspaceFor(EMPTY_BUNDLE);
    const expected = [
      'penny-acq-strip', 'penny-acq-funnel', 'penny-acq-spend-value',
      'penny-acq-campaigns', 'penny-acq-ledger', 'penny-acq-observations',
    ];
    assert.deepEqual(Object.values(OBJECT_IDS), expected);
    assert.deepEqual(milan.objects.map((o) => o.id), expected);
    assert.deepEqual(empty.objects.map((o) => o.id), expected);
    for (const o of milan.objects) {
      assert.equal(o.contract, OBJECT_CONTRACT);
      assert.deepEqual(Object.keys(o).sort(), ['contract', 'data', 'id', 'title', 'type']);
    }
  });

  it('served payload carries no layout state and round-trips as plain JSON', async () => {
    const ws = await workspaceFor(F.milanBundle());
    assert.deepEqual(findLayoutKeys(ws.objects), []);
    assert.equal(ws.composition.layoutState.served, false);
    assert.equal(ws.composition.layoutState.canonical, false);
    assert.equal(ws.composition.layoutState.ephemeral, true);
    assert.deepEqual(JSON.parse(JSON.stringify(ws.objects)), ws.objects);
  });

  it('Max/canonical views get objects by id or type without the UI', async () => {
    const ws = await workspaceFor(F.milanBundle());
    const [ledger] = selectPennyAcquisitionObjects(ws, { ids: [OBJECT_IDS.OUTCOME_LEDGER] });
    assert.equal(ledger.type, 'outcome_ledger');
    assert.ok(JSON.stringify(ledger.data).includes('c4d34d78-c8a8-4b52-87dc-d08c802d6c15'));
    ledger.data = null; // a copy: the composed workspace is untouched
    assert.notEqual(ws.objects.find((o) => o.id === OBJECT_IDS.OUTCOME_LEDGER).data, null);
    assert.equal(selectPennyAcquisitionObjects(ws, { types: ['acquisition_funnel'] }).length, 1);
    assert.equal(selectPennyAcquisitionObjects(ws, { ids: ['nope'] }).length, 0);
  });

  it('browser layout stays local to the renderer and is never sent to the server', () => {
    const src = fs.readFileSync(path.join(ROOT, 'public/penny-acquisition/workspace.js'), 'utf8');
    assert.match(src, /penny-acq-layout:/);
    assert.doesNotMatch(src, /method\s*:\s*['"](POST|PUT|PATCH|DELETE)/i);
    assert.doesNotMatch(src, /sendBeacon/);
  });
});
