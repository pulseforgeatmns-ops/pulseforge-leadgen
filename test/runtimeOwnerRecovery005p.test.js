'use strict';
const { test } = require('node:test');
const assert = require('node:assert/strict');
const { Pool } = require('pg');
const { startDisposablePostgres } = require('./helpers/disposablePostgres');
const { prepare } = require('../scripts/prepareRuntimeSchema005d');
const { TABLE } = require('../scripts/lib/runtimePreparationReceipts005k');

const phases = [
  { name: 'health', action: db => require('../utils/healthSchema').ensureHealthSchema(db),
    objects: ['daily_health_log', 'daily_health_log_log_date_idx'],
    insert: `INSERT INTO daily_health_log(log_date,ran_at) VALUES('2026-01-01',now())` ,
    table: 'daily_health_log' },
  { name: 'operator_scorecards', action: db => require('../services/operatorScorecardPersistence').ensureOperatorScorecardSchema(db),
    objects: ['operator_scorecards','operator_scorecard_learning'],
    insert: `INSERT INTO operator_scorecards(id,tenant_id,status) VALUES('synthetic','901','draft')`,
    table: 'operator_scorecards' },
  { name: 'emmett_outbound', action: db => require('../services/emmettOutboundPersistence').ensureEmmettOutboundSchema(db),
    objects: ['emmett_send_plans','emmett_governor_acks','emmett_outbound_outcomes','emmett_outbound_learning'],
    insert: `INSERT INTO emmett_send_plans(id,tenant_id,local_date,status) VALUES('synthetic','901','2026-01-01','draft')`,
    table: 'emmett_send_plans' },
  { name: 'social_content', action: db => require('../packages/capabilities/contentGeneration/SocialContentStore').ensureSocialContentArtifactsTable(db),
    objects: ['paige_social_content_artifacts','paige_social_content_artifacts_tenant_client_idx'],
    insert: `INSERT INTO paige_social_content_artifacts(id,tenant_id,client_id,platform,label,body)
      VALUES('90100000-0000-4000-8000-000000000001','901',901,'synthetic','Synthetic','Preserved body')`,
    table: 'paige_social_content_artifacts' },
];

test('005P four individual owner phases recover atomically with durable receipts', { timeout: 40000 }, async t => {
  const pg = await startDisposablePostgres('005p-owner-');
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
  const args = { pool: owner, receiptRevision: 'b'.repeat(40),
    ensureUsersTable: async () => {}, ensureClientArchitecture: async () => {} };
  for (const phase of phases) {
    const run = action => prepare({ ...args, steps: [[phase.name, action, { transactional: true }]] });
    await assert.rejects(run(async db => { await phase.action(db); throw new Error('synthetic_post_ddl_failure'); }),
      /synthetic_post_ddl_failure/);
    for (const object of phase.objects) {
      assert.equal((await owner.query('SELECT to_regclass($1) AS value', [`public.${object}`])).rows[0].value,
        null, `${phase.name}: ${object} rolled back`);
    }
    let receipts = (await owner.query(`SELECT outcome,committed_at,retry_of FROM ${TABLE}
      WHERE component=$1 ORDER BY started_at,receipt_id`, [phase.name])).rows;
    assert.equal(receipts.length, 1);
    assert.equal(receipts[0].outcome, 'failed');
    assert.equal(receipts[0].committed_at, null);
    await run(phase.action);
    receipts = (await owner.query(`SELECT outcome,committed_at,retry_of FROM ${TABLE}
      WHERE component=$1 ORDER BY started_at,receipt_id`, [phase.name])).rows;
    assert.equal(receipts.length, 2);
    assert.equal(receipts[1].outcome, 'committed');
    assert.ok(receipts[1].committed_at && receipts[1].retry_of);
    for (const object of phase.objects) {
      assert.equal((await owner.query('SELECT to_regclass($1) AS value', [`public.${object}`])).rows[0].value,
        object, `${phase.name}: ${object} committed`);
    }
    await owner.query(phase.insert);
    if (phase.name === 'social_content') {
      await owner.query(`INSERT INTO paige_social_content_artifacts
        (id,tenant_id,client_id,platform,label,body,approval_state)
        VALUES('90100000-0000-4000-8000-000000000002','901',901,
          'synthetic','Historical','Historical body','PUBLISHED')`);
    }
    await run(phase.action);
    assert.equal((await owner.query(`SELECT count(*)::int AS n FROM ${phase.table}`)).rows[0].n,
      phase.name === 'social_content' ? 2 : 1);
    if (phase.name === 'social_content') {
      const row = (await owner.query(`SELECT body,approval_state,publish_state
        FROM paige_social_content_artifacts WHERE label='Synthetic'`)).rows[0];
      assert.equal(row.body, 'Preserved body');
      assert.equal(row.approval_state, 'PENDING_APPROVAL');
      assert.equal(row.publish_state, 'NOT_PUBLISHED');
      const historical = (await owner.query(`SELECT body,approval_state,publish_state,published_at
        FROM paige_social_content_artifacts WHERE label='Historical'`)).rows[0];
      assert.equal(historical.body, 'Historical body');
      assert.equal(historical.approval_state, 'APPROVED');
      assert.equal(historical.publish_state, 'PUBLISHED');
      assert.ok(historical.published_at);
    }
  }
  await owner.query(`CREATE ROLE lw_005p_runtime LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT;
    REVOKE CREATE ON SCHEMA public FROM PUBLIC;
    GRANT CONNECT ON DATABASE postgres TO lw_005p_runtime;
    GRANT USAGE ON SCHEMA public TO lw_005p_runtime`);
  const runtime = new Pool({ connectionString: pg.connectionString.replace('postgres@','lw_005p_runtime@') });
  runtime.on('error', () => {});
  t.after(async () => runtime.end());
  process.env.PF_PREPARED_RUNTIME_SCHEMA = '1';
  for (const phase of phases) await phase.action(runtime);
  assert.equal((await runtime.query(`SELECT has_schema_privilege(current_user,'public','CREATE') AS allowed`)).rows[0].allowed,false);
});
