'use strict';
const { test } = require('node:test');
const assert = require('node:assert/strict');
const { Pool } = require('pg');
const { startDisposablePostgres } = require('./helpers/disposablePostgres');
const { prepare } = require('../scripts/prepareRuntimeSchema005d');
const { TABLE } = require('../scripts/lib/runtimePreparationReceipts005k');
const { ensureUsersTable } = require('../middleware/auth');
const { ensureAoFieldSchema } = require('../utils/aoFieldSchema');
const routing = require('../utils/aoProspectRoutingSchema');
const crm = require('../utils/aoCrmSchema');

test('005U AO routing and CRM migrations recover individually',
  { timeout: 45000 }, async t => {
    const pg = await startDisposablePostgres('005u-ao-crm-');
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
      CREATE TABLE prospects(id UUID PRIMARY KEY,client_id INTEGER,
        assigned_ao_id INTEGER,do_not_contact BOOLEAN NOT NULL DEFAULT false);
      INSERT INTO clients VALUES(901);
      INSERT INTO users(name,email,password_hash,role,client_id)
      VALUES('Synthetic','synthetic@example.invalid','synthetic-hash','ao',901);
      INSERT INTO prospects VALUES('90100000-0000-4000-8000-000000000001',901,1,false)`);
    await ensureAoFieldSchema(owner, { ownerPreparation: true });
    const args = { pool: owner, receiptRevision: 'd'.repeat(40),
      ensureUsersTable: async () => {}, ensureClientArchitecture: async () => {} };
    const phases = [
      { name: 'ao_prospect_routing',
        action: db => routing.ensureAoProspectRoutingSchema(db,
          { ownerPreparation: true }),
        prepared: db => routing.ensureAoProspectRoutingSchema(db),
        objects: ['ao_prospect_tasks', 'ao_advisory_debriefs',
          'prospects_client_id_id_ao_routing_uidx',
          'ao_prospect_tasks_one_active_per_prospect'],
        table: 'ao_prospect_tasks' },
      { name: 'ao_crm', action: db => crm.ensureAoCrmSchema(db,
        { ownerPreparation: true }), prepared: db => crm.ensureAoCrmSchema(db),
        objects: ['ao_prospect_activity', 'ao_followup_drafts', 'ao_account_flags',
          'ao_flag_notifications', 'max_spreadsheet_proposals',
          'max_spreadsheet_contacts', 'max_spreadsheet_relationships',
          'max_spreadsheet_suppressions', 'max_spreadsheet_commit_requests',
          'max_spreadsheet_effects', 'idx_prospects_ao_crm_owner'],
        table: 'ao_account_flags' },
    ];
    for (const phase of phases) await t.test(phase.name, async () => {
      const run = action => prepare({ ...args,
        steps: [[phase.name, action, { transactional: true }]] });
      await assert.rejects(run(async db => {
        await phase.action(db);
        throw new Error('synthetic_post_ddl_failure');
      }), /synthetic_post_ddl_failure/);
      for (const object of phase.objects) assert.equal((await owner.query(
        'SELECT to_regclass($1) AS value', [`public.${object}`])).rows[0].value,
      null, object);
      const failed = (await owner.query(`SELECT receipt_id,outcome,committed_at FROM ${TABLE}
        WHERE component=$1 ORDER BY started_at DESC LIMIT 1`,
      [phase.name])).rows[0];
      assert.equal(failed.outcome, 'failed');
      assert.equal(failed.committed_at, null);
      await run(phase.action);
      const committed = (await owner.query(`SELECT outcome,committed_at,retry_of
        FROM ${TABLE} WHERE component=$1 ORDER BY started_at DESC LIMIT 1`,
      [phase.name])).rows[0];
      assert.equal(committed.outcome, 'committed');
      assert.ok(committed.committed_at);
      assert.equal(committed.retry_of, failed.receipt_id);
      for (const object of phase.objects) assert.equal((await owner.query(
        'SELECT to_regclass($1) AS value', [`public.${object}`])).rows[0].value,
      object, object);
      const count = (await owner.query(`SELECT count(*)::int AS n FROM ${phase.table}`))
        .rows[0].n;
      await run(phase.action);
      assert.equal((await owner.query(`SELECT count(*)::int AS n FROM ${phase.table}`))
        .rows[0].n, count);
    });
    assert.equal((await owner.query(`SELECT count(*)::int AS n FROM prospects`))
      .rows[0].n, 1);
    await owner.query(`CREATE ROLE lw_005u_ao_crm LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT;
      REVOKE CREATE ON SCHEMA public FROM PUBLIC;
      GRANT CONNECT ON DATABASE postgres TO lw_005u_ao_crm;
      GRANT USAGE ON SCHEMA public TO lw_005u_ao_crm`);
    const runtime = new Pool({ connectionString: pg.connectionString.replace(
      'postgres@', 'lw_005u_ao_crm@') });
    runtime.on('error', () => {});
    t.after(async () => runtime.end());
    process.env.PF_PREPARED_RUNTIME_SCHEMA = '1';
    for (const phase of phases) await phase.prepared(runtime);
    assert.equal((await runtime.query(`SELECT has_schema_privilege(
      current_user,'public','CREATE') AS allowed`)).rows[0].allowed, false);
  });
