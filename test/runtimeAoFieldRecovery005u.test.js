'use strict';
const { test } = require('node:test');
const assert = require('node:assert/strict');
const { Pool } = require('pg');
const { startDisposablePostgres } = require('./helpers/disposablePostgres');
const { prepare } = require('../scripts/prepareRuntimeSchema005d');
const { TABLE } = require('../scripts/lib/runtimePreparationReceipts005k');
const { ensureUsersTable } = require('../middleware/auth');
const { ensureAoFieldSchema } = require('../utils/aoFieldSchema');

test('005U AO field owner recovery preserves synthetic leads and roster',
  { timeout: 30000 }, async t => {
    const pg = await startDisposablePostgres('005u-ao-field-');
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
    await owner.query(`CREATE TABLE clients(id INTEGER PRIMARY KEY);
      CREATE TABLE prospects(id UUID PRIMARY KEY,client_id INTEGER,assigned_ao_id INTEGER);
      INSERT INTO clients VALUES(901);
      INSERT INTO users(name,email,password_hash,role,client_id)
      VALUES('Synthetic','synthetic@example.invalid','synthetic-hash','ao',901);
      INSERT INTO prospects VALUES('90100000-0000-4000-8000-000000000001',901,1)`);
    const args = { pool: owner, receiptRevision: 'c'.repeat(40),
      ensureUsersTable: async () => {}, ensureClientArchitecture: async () => {} };
    const action = db => ensureAoFieldSchema(db, { ownerPreparation: true });
    const run = fn => prepare({ ...args,
      steps: [['ao_field', fn, { transactional: true }]] });
    await assert.rejects(run(async db => {
      await action(db);
      throw new Error('synthetic_post_ddl_failure');
    }), /synthetic_post_ddl_failure/);
    for (const table of ['ao_leads', 'ao_contacts', 'ao_follow_up_tasks',
      'ao_escalations', 'ao_max_sessions', 'ao_routes', 'ao_route_stops',
      'ao_max_conversation_reports', 'ao_routing_issue_flags',
      'ao_prospect_updates']) assert.equal((await owner.query(
      'SELECT to_regclass($1) AS value', [`public.${table}`])).rows[0].value,
    null, table);
    const failed = (await owner.query(`SELECT receipt_id,outcome,committed_at FROM ${TABLE}
      WHERE component='ao_field' ORDER BY started_at DESC LIMIT 1`)).rows[0];
    assert.equal(failed.outcome, 'failed');
    assert.equal(failed.committed_at, null);
    await run(action);
    const committed = (await owner.query(`SELECT outcome,committed_at,retry_of FROM ${TABLE}
      WHERE component='ao_field' ORDER BY started_at DESC LIMIT 1`)).rows[0];
    assert.equal(committed.outcome, 'committed');
    assert.ok(committed.committed_at);
    assert.equal(committed.retry_of, failed.receipt_id);
    await owner.query(`INSERT INTO ao_leads(client_id,business_name,ao_owner_id)
      VALUES(901,'Synthetic',1)`);
    await run(action);
    assert.equal((await owner.query(`SELECT count(*)::int AS n FROM ao_leads`))
      .rows[0].n, 1);
    assert.equal((await owner.query(`SELECT ao_operational_status FROM users
      WHERE id=1`)).rows[0].ao_operational_status, 'active');
    await assert.rejects(owner.query(`INSERT INTO ao_leads
      (client_id,business_name,ao_owner_id,status)
      VALUES(901,'Invalid',1,'invalid')`), { code: '23514' });
    await owner.query(`CREATE ROLE lw_005u_ao LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT;
      REVOKE CREATE ON SCHEMA public FROM PUBLIC;
      GRANT CONNECT ON DATABASE postgres TO lw_005u_ao;
      GRANT USAGE ON SCHEMA public TO lw_005u_ao`);
    const runtime = new Pool({ connectionString: pg.connectionString.replace(
      'postgres@', 'lw_005u_ao@') });
    runtime.on('error', () => {});
    t.after(async () => runtime.end());
    process.env.PF_PREPARED_RUNTIME_SCHEMA = '1';
    await ensureAoFieldSchema(runtime);
    assert.equal((await runtime.query(`SELECT has_schema_privilege(
      current_user,'public','CREATE') AS allowed`)).rows[0].allowed, false);
  });
