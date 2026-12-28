'use strict';
const { test } = require('node:test');
const assert = require('node:assert/strict');
const { Pool } = require('pg');
const { startDisposablePostgres } = require('./helpers/disposablePostgres');
const { prepare } = require('../scripts/prepareRuntimeSchema005d');
const { TABLE } = require('../scripts/lib/runtimePreparationReceipts005k');
const { ensureUsersTable } = require('../middleware/auth');
const { createPortalSchema } = require('../utils/anchorPortalSchema');
const { refreshUsersRoleConstraintOnClient } = require('../utils/usersRoleConstraint');

test('005U portal owner recovery preserves synthetic visit and immutable role boundary',
  { timeout: 30000 }, async t => {
    const pg = await startDisposablePostgres('005u-portal-');
    assert.equal(pg.serverMajor, 18);
    const owner = new Pool({ connectionString: pg.connectionString });
    owner.on('error', () => {});
    t.after(async () => { await owner.end(); await pg.stop(); });
    const keys = ['PF_SCHEMA_PREPARATION_APPROVED', 'PF_PREPARED_RUNTIME_SCHEMA',
      'PF_SCHEMA_PREPARATION_EXPECTED_ROLE'];
    const before = keys.map(key => process.env[key]);
    process.env.PF_SCHEMA_PREPARATION_APPROVED = '1';
    process.env.PF_PREPARED_RUNTIME_SCHEMA = '0';
    process.env.PF_SCHEMA_PREPARATION_EXPECTED_ROLE = 'postgres';
    t.after(() => keys.forEach((key, i) => {
      if (before[i] === undefined) delete process.env[key];
      else process.env[key] = before[i];
    }));
    await ensureUsersTable(owner);
    const action = async db => {
      const portal = createPortalSchema(db);
      await refreshUsersRoleConstraintOnClient(db);
      await portal.ensureAnchorPortalTables(db);
      await portal.verifyAnchorPortalUpgrade(db);
    };
    const args = { pool: owner, receiptRevision: 'b'.repeat(40),
      ensureUsersTable: async () => {}, ensureClientArchitecture: async () => {} };
    const run = fn => prepare({ ...args,
      steps: [['anchor_portal', fn, { transactional: true }]] });
    await assert.rejects(run(async db => {
      await action(db);
      throw new Error('synthetic_post_ddl_failure');
    }), /synthetic_post_ddl_failure/);
    for (const table of ['anchor_portal_locations', 'anchor_portal_scope_sections',
      'anchor_portal_scope_items', 'anchor_portal_user_locations', 'anchor_portal_visits',
      'anchor_portal_visit_items', 'anchor_portal_issues', 'anchor_portal_evidence']) {
      assert.equal((await owner.query('SELECT to_regclass($1) AS value',
        [`public.${table}`])).rows[0].value, null);
    }
    const failed = (await owner.query(`SELECT receipt_id,outcome,committed_at FROM ${TABLE}
      WHERE component='anchor_portal' ORDER BY started_at DESC LIMIT 1`)).rows[0];
    assert.equal(failed.outcome, 'failed');
    assert.equal(failed.committed_at, null);
    await run(action);
    const committed = (await owner.query(`SELECT outcome,committed_at,retry_of FROM ${TABLE}
      WHERE component='anchor_portal' ORDER BY started_at DESC LIMIT 1`)).rows[0];
    assert.equal(committed.outcome, 'committed');
    assert.ok(committed.committed_at);
    assert.equal(committed.retry_of, failed.receipt_id);
    await owner.query(`INSERT INTO anchor_portal_locations(name,slug)
      VALUES('Synthetic','synthetic')`);
    await run(action);
    assert.equal((await owner.query(`SELECT count(*)::int AS n FROM anchor_portal_locations`))
      .rows[0].n, 1);
    await owner.query(`CREATE ROLE lw_005u_portal LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT;
      REVOKE CREATE ON SCHEMA public FROM PUBLIC;
      GRANT CONNECT ON DATABASE postgres TO lw_005u_portal;
      GRANT USAGE ON SCHEMA public TO lw_005u_portal`);
    const runtime = new Pool({ connectionString: pg.connectionString.replace(
      'postgres@', 'lw_005u_portal@') });
    runtime.on('error', () => {});
    t.after(async () => runtime.end());
    process.env.PF_PREPARED_RUNTIME_SCHEMA = '1';
    await createPortalSchema(runtime).ensureAnchorPortalSchema();
    assert.equal((await runtime.query(`SELECT has_schema_privilege(
      current_user,'public','CREATE') AS allowed`)).rows[0].allowed, false);
  });
