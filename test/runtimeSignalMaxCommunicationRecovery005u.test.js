'use strict';
const { test } = require('node:test');
const assert = require('node:assert/strict');
const { Pool } = require('pg');
const { startDisposablePostgres } = require('./helpers/disposablePostgres');
const { prepare } = require('../scripts/prepareRuntimeSchema005d');
const { TABLE } = require('../scripts/lib/runtimePreparationReceipts005k');
const { ensureSignalSchema } = require('../packages/signal-v1');
const communication = require('../utils/aoCommunicationIdentitySchema');
const ingestion = require('../utils/maxStateIngestionSchema');
const decision = require('../utils/maxDecisionExecutionSchema');
const attention = require('../utils/maxAttentionSchema');

test('005U Signal, AO identity and Max owner phases recover atomically', { timeout: 45000 }, async t => {
  const pg = await startDisposablePostgres('005u-schema-');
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
  await owner.query(`CREATE TABLE clients(id INTEGER PRIMARY KEY);
    CREATE TABLE users(id INTEGER PRIMARY KEY, client_id INTEGER, role TEXT,
      active BOOLEAN, name TEXT);
    CREATE TABLE tenant_mailbox_integrations(id TEXT PRIMARY KEY);
    INSERT INTO clients VALUES(901);
    INSERT INTO users VALUES(901,901,'ao',true,'Synthetic Operator')`);
  const args = { pool: owner, receiptRevision: '7'.repeat(40),
    ensureUsersTable: async () => {}, ensureClientArchitecture: async () => {} };
  const phases = [
    { name: 'signal_v1', action: ensureSignalSchema,
      objects: ['signal_tokens', 'signal_source_clusters', 'signal_events',
        'signal_research_observations', 'signal_prospective_internal_alerts',
        'idx_signal_events_token_occurred'],
      insert: `INSERT INTO signal_tokens(token_address) VALUES('synthetic-token')`,
      table: 'signal_tokens' },
    { name: 'ao_communication_identity',
      action: db => communication.ensureAoCommunicationIdentitySchema(db,
        { ownerPreparation: true }),
      prepared: db => communication.ensureAoCommunicationIdentitySchema(db),
      objects: ['ao_communication_identities',
        'ao_communication_identities_tenant_email_idx',
        'ao_communication_identities_tenant_idx'],
      insert: `INSERT INTO ao_communication_identities
        (ao_id,tenant_id,email_address,reply_to_address)
        VALUES(901,901,'synthetic@example.invalid','synthetic@example.invalid')`,
      table: 'ao_communication_identities' },
    { name: 'max_state_ingestion',
      action: db => ingestion.ensureMaxStateIngestionSchema(db,
        { ownerPreparation: true }),
      prepared: db => ingestion.ensureMaxStateIngestionSchema(db),
      objects: ['max_operational_ingestions', 'max_evidence_artifacts',
        'max_ingestion_claims', 'max_applied_claims', 'max_ingestion_mutations',
        'max_open_expectations', 'max_ingestion_conflicts',
        'max_ingestion_evidence_links',
        'idx_max_operational_ingestions_client_received'],
      insert: `INSERT INTO max_operational_ingestions(id,client_id,source_type)
        VALUES('synthetic-ingestion',901,'SYSTEM_OBSERVED')`,
      table: 'max_operational_ingestions' },
    { name: 'max_decision_execution',
      action: db => decision.ensureMaxDecisionExecutionSchema(db,
        { ownerPreparation: true }),
      prepared: db => decision.ensureMaxDecisionExecutionSchema(db),
      objects: ['max_operational_decisions', 'max_operational_action_intents',
        'max_ao_follow_up_tasks', 'idx_max_operational_decisions_client_created'],
      table: 'max_operational_decisions' },
    { name: 'max_attention',
      action: db => attention.ensureMaxAttentionSchema(db,
        { ownerPreparation: true }),
      prepared: db => attention.ensureMaxAttentionSchema(db),
      objects: ['max_attention_items', 'max_attention_scheduler_runs',
        'max_attention_heartbeats', 'idx_max_attention_items_due'],
      table: 'max_attention_heartbeats' },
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
    const failed = (await owner.query(`SELECT receipt_id,outcome,committed_at
      FROM ${TABLE} WHERE component=$1 ORDER BY started_at DESC LIMIT 1`,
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
    if (phase.insert) await owner.query(phase.insert);
    const count = (await owner.query(`SELECT count(*)::int AS n FROM ${phase.table}`)).rows[0].n;
    await run(phase.action);
    assert.equal((await owner.query(`SELECT count(*)::int AS n FROM ${phase.table}`)).rows[0].n,
      count);
  });
  await owner.query(`CREATE ROLE lw_005u_runtime LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT;
    REVOKE CREATE ON SCHEMA public FROM PUBLIC;
    GRANT CONNECT ON DATABASE postgres TO lw_005u_runtime;
    GRANT USAGE ON SCHEMA public TO lw_005u_runtime`);
  const runtime = new Pool({ connectionString: pg.connectionString.replace(
    'postgres@', 'lw_005u_runtime@') });
  runtime.on('error', () => {});
  t.after(async () => runtime.end());
  process.env.PF_PREPARED_RUNTIME_SCHEMA = '1';
  for (const phase of phases) await (phase.prepared || phase.action)(runtime);
  assert.equal((await runtime.query(`SELECT has_schema_privilege(
    current_user,'public','CREATE') AS allowed`)).rows[0].allowed, false);
  assert.equal((await owner.query(`SELECT sender_enabled FROM ao_communication_identities
    WHERE ao_id=901`)).rows[0].sender_enabled, false);
});
