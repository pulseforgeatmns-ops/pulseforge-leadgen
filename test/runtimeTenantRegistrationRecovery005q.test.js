'use strict';
const { test } = require('node:test');
const assert = require('node:assert/strict');
const { Pool } = require('pg');
const { startDisposablePostgres } = require('./helpers/disposablePostgres');
const { prepare } = require('../scripts/prepareRuntimeSchema005d');
const { TABLE } = require('../scripts/lib/runtimePreparationReceipts005k');

const steps = [
  { name: 'tenant_workspace', action: db => require('../services/tenantWorkspace').ensureTenantWorkspaceSchema(db),
    table: 'tenant_workspaces',
    columns: [['clients','primary_contact'],['clients','industry'],['clients','country'],
      ['clients','timezone'],['clients','logo_url'],['clients','notes'],['clients','team_size'],
      ['tenant_workspaces','origin'],['tenant_workspaces','lifecycle'],
      ['tenant_workspaces','campaign_namespace'],['tenant_workspaces','memory_namespace']] },
  { name: 'registration', action: db => require('../services/registration').ensureRegistrationSchema(db),
    table: 'account_verification_tokens',
    columns: [['users','phone'],['users','email_verified'],['users','email_verified_at']] },
];

test('005Q tenant workspace and registration recovery preserve clients and user verification',
  { timeout: 30000 }, async t => {
    const pg = await startDisposablePostgres('005q-tenant-');
    assert.equal(pg.serverMajor, 18);
    const owner = new Pool({ connectionString: pg.connectionString });
    owner.on('error', () => {});
    t.after(async () => { await owner.end(); await pg.stop(); });
    const keys = ['PF_SCHEMA_PREPARATION_APPROVED','PF_PREPARED_RUNTIME_SCHEMA','PF_SCHEMA_PREPARATION_EXPECTED_ROLE'];
    const prior = keys.map(key => process.env[key]);
    process.env.PF_SCHEMA_PREPARATION_APPROVED = '1';
    process.env.PF_PREPARED_RUNTIME_SCHEMA = '0';
    process.env.PF_SCHEMA_PREPARATION_EXPECTED_ROLE = 'postgres';
    t.after(() => keys.forEach((key, i) => { if (prior[i] === undefined) delete process.env[key]; else process.env[key] = prior[i]; }));
    await owner.query(`CREATE TABLE clients(id INTEGER PRIMARY KEY,name TEXT,vertical TEXT);
      CREATE TABLE users(id INTEGER PRIMARY KEY,email TEXT);
      INSERT INTO clients VALUES(901,'Synthetic tenant',NULL);
      INSERT INTO users VALUES(501,'synthetic@example.invalid')`);
    const args = { pool: owner, receiptRevision: 'd'.repeat(40),
      ensureUsersTable: async () => {}, ensureClientArchitecture: async () => {} };
    for (const step of steps) await t.test(step.name, async () => {
      const run = action => prepare({ ...args,
        steps: [[step.name, action, { transactional: true }]] });
      await assert.rejects(run(async db => { await step.action(db); throw new Error('synthetic_post_ddl_failure'); }),
        /synthetic_post_ddl_failure/);
      assert.equal((await owner.query('SELECT to_regclass($1) AS value', [`public.${step.table}`])).rows[0].value,null);
      for (const [table,column] of step.columns.filter(([table]) => table !== step.table)) {
        assert.equal((await owner.query(`SELECT count(*)::int AS n FROM information_schema.columns
          WHERE table_schema='public' AND table_name=$1 AND column_name=$2`,[table,column])).rows[0].n,0);
      }
      const failed = (await owner.query(`SELECT receipt_id,outcome,committed_at FROM ${TABLE}
        WHERE component=$1 ORDER BY started_at DESC LIMIT 1`,[step.name])).rows[0];
      assert.equal(failed.outcome,'failed');
      assert.equal(failed.committed_at,null);
      await run(step.action);
      const committed = (await owner.query(`SELECT outcome,committed_at,retry_of FROM ${TABLE}
        WHERE component=$1 ORDER BY started_at DESC LIMIT 1`,[step.name])).rows[0];
      assert.equal(committed.outcome,'committed');
      assert.ok(committed.committed_at);
      assert.equal(committed.retry_of,failed.receipt_id);
      for (const [table,column] of step.columns) assert.equal((await owner.query(`SELECT count(*)::int AS n
        FROM information_schema.columns WHERE table_schema='public' AND table_name=$1
          AND column_name=$2`,[table,column])).rows[0].n,1);
      if (step.name === 'tenant_workspace') {
        assert.equal((await owner.query(`SELECT count(*)::int AS n FROM pg_constraint
          WHERE conrelid='clients'::regclass AND conname='clients_vertical_canonical_chk'`)).rows[0].n,1);
        await assert.rejects(owner.query(`UPDATE clients SET vertical='invalid' WHERE id=901`),
          { code: '23514' });
        await owner.query(`INSERT INTO tenant_workspaces
          (client_id,tenant_key,knowledge_namespace,mission_namespace,prospect_namespace,
            outcome_namespace,aim_namespace)
          VALUES(901,'tenant-901','knowledge:901','mission:901','prospect:901',
            'outcome:901','aim:901')`);
      } else {
        assert.equal((await owner.query('SELECT email_verified FROM users WHERE id=501')).rows[0].email_verified,true);
        await owner.query(`INSERT INTO account_verification_tokens(user_id,token_hash,expires_at)
          VALUES(501,'synthetic-token',now()+interval '1 day')`);
      }
      await run(step.action);
      assert.equal((await owner.query(`SELECT count(*)::int AS n FROM ${step.table}`)).rows[0].n,1);
    });
    assert.equal((await owner.query('SELECT count(*)::int AS n FROM clients')).rows[0].n,1);
    assert.equal((await owner.query('SELECT count(*)::int AS n FROM users')).rows[0].n,1);
    assert.equal((await owner.query('SELECT id FROM account_verification_tokens')).rows[0].id,1);
    assert.equal((await owner.query(`INSERT INTO account_verification_tokens(user_id,token_hash,expires_at)
      VALUES(501,'next-token',now()+interval '1 day') RETURNING id`)).rows[0].id,2);
    await owner.query(`CREATE ROLE lw_005q_tenant_runtime LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT;
      REVOKE CREATE ON SCHEMA public FROM PUBLIC;
      GRANT CONNECT ON DATABASE postgres TO lw_005q_tenant_runtime;
      GRANT USAGE ON SCHEMA public TO lw_005q_tenant_runtime;
      GRANT SELECT(email_verified),UPDATE(email_verified) ON users TO lw_005q_tenant_runtime`);
    const runtime = new Pool({ connectionString: pg.connectionString.replace('postgres@','lw_005q_tenant_runtime@') });
    runtime.on('error', () => {});
    t.after(async () => runtime.end());
    process.env.PF_PREPARED_RUNTIME_SCHEMA = '1';
    for (const step of steps) await step.action(runtime);
    assert.equal((await runtime.query(`SELECT has_schema_privilege(current_user,'public','CREATE') AS allowed`)).rows[0].allowed,false);
  });
