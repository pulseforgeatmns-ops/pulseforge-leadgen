'use strict';
const { test } = require('node:test');
const assert = require('node:assert/strict');
const { Pool } = require('pg');
const { startDisposablePostgres } = require('./helpers/disposablePostgres');
const { prepare } = require('../scripts/prepareRuntimeSchema005d');
const { TABLE } = require('../scripts/lib/runtimePreparationReceipts005k');

const phases = [
  { name: 'tenant_mailbox', action: db => require('../services/tenantMailbox').ensureTenantMailboxSchema(db),
    objects: ['tenant_mailbox_integrations','tenant_sending_identities','tenant_outreach_threads',
      'tenant_outreach_messages','tenant_outreach_events','tenant_outreach_suppressions',
      'tenant_mailbox_poll_state','tenant_mailbox_integrations_mailbox_idx',
      'tenant_sending_identities_sender_idx','tenant_outreach_threads_binding_idx',
      'tenant_outreach_messages_provider_idx','tenant_outreach_messages_rfc_idx',
      'tenant_outreach_messages_thread_idx','tenant_outreach_events_thread_idx',
      'tenant_outreach_suppressions_active_email_idx'],
    insert: `INSERT INTO tenant_mailbox_integrations(id,tenant_id,provider_type,mailbox_address)
      VALUES('synthetic','901','synthetic','synthetic@example.invalid')`,
    count: 'tenant_mailbox_integrations' },
  { name: 'agent_observability', action: db => require('../utils/agentObservability').ensureAgentObservabilitySchema(db),
    objects: ['agent_run_health','agent_alert_dispatches',
      'idx_agent_run_health_agent_client_created','idx_agent_alert_dispatches_cooldown'],
    insert: `INSERT INTO agent_run_health(agent,client_id,run_id,state)
      VALUES('synthetic',901,'run-synthetic','working') RETURNING id`,
    count: 'agent_run_health', sequence: true },
  { name: 'organic_social', action: db => require('../packages/capabilities/paigeOrganicSocial/store').ensureOrganicSocialSchema(db),
    objects: ['paige_media_assets','paige_content_backlog','paige_social_platform_history',
      'paige_content_backlog_client_state_idx'],
    insert: `INSERT INTO paige_media_assets(id,client_id,drive_file_id,filename)
      VALUES('90100000-0000-4000-8000-000000000001',901,'synthetic','synthetic.png')`,
    count: 'paige_media_assets' },
  { name: 'tenant_outreach_scheduler', action: db => require('../services/tenantOutreachScheduler').ensureSchedulerSchema(db.query.bind(db)),
    objects: ['tenant_outreach_scheduled_sends','tenant_outreach_scheduled_sends_idempotency_idx',
      'tenant_outreach_scheduled_sends_due_idx','tenant_outreach_scheduled_sends_tenant_idx'],
    insert: `INSERT INTO tenant_outreach_scheduled_sends
      (id,tenant_id,prospect_id,outreach_asset_id,sending_identity_id,recipient_email,
        scheduled_for,authorization_source,authorized_by,authorized_at,idempotency_key)
      VALUES('synthetic','901','prospect-synthetic','asset-synthetic','identity-synthetic',
        'synthetic@example.invalid',now(),'synthetic','operator-synthetic',now(),'synthetic')`,
    count: 'tenant_outreach_scheduled_sends' },
  { name: 'linkedin_scout', action: db => require('../utils/linkedinScoutSchema').ensureLinkedInScoutSchema(db),
    objects: ['prospects_linkedin_url_client_uniq'],
    columns: ['linkedin_headline','linkedin_location','linkedin_source_query'],
    insert: `UPDATE prospects SET linkedin_headline='Synthetic'
      WHERE id='90100000-0000-4000-8000-000000000002'`,
    count: 'prospects', originalCount: 1 },
];

test('005Q five owner phases fail atomically, retry, and preserve populated rows', { timeout: 45000 }, async t => {
  const pg = await startDisposablePostgres('005q-owner-');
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
  await owner.query(`CREATE TABLE prospects(id UUID PRIMARY KEY, client_id INTEGER, linkedin_url TEXT);
    INSERT INTO prospects VALUES('90100000-0000-4000-8000-000000000002',901,
      'https://example.invalid/synthetic')`);
  const args = { pool: owner, receiptRevision: 'c'.repeat(40),
    ensureUsersTable: async () => {}, ensureClientArchitecture: async () => {} };
  for (const phase of phases) {
    const run = action => prepare({ ...args, steps: [[phase.name, action, { transactional: true }]] });
    await t.test(phase.name, async () => {
      await assert.rejects(run(async db => { await phase.action(db); throw new Error('synthetic_post_ddl_failure'); }),
        /synthetic_post_ddl_failure/);
      for (const object of phase.objects) assert.equal((await owner.query(
        'SELECT to_regclass($1) AS value', [`public.${object}`])).rows[0].value, null, object);
      for (const column of phase.columns || []) assert.equal((await owner.query(`SELECT count(*)::int AS n
        FROM information_schema.columns WHERE table_schema='public' AND table_name='prospects'
        AND column_name=$1`, [column])).rows[0].n, 0);
      let receipts = (await owner.query(`SELECT receipt_id,outcome,committed_at,retry_of
        FROM ${TABLE} WHERE component=$1 ORDER BY started_at,receipt_id`, [phase.name])).rows;
      assert.equal(receipts.length, 1);
      assert.equal(receipts[0].outcome, 'failed');
      assert.equal(receipts[0].committed_at, null);
      await run(phase.action);
      receipts = (await owner.query(`SELECT receipt_id,outcome,committed_at,retry_of
        FROM ${TABLE} WHERE component=$1 ORDER BY started_at,receipt_id`, [phase.name])).rows;
      assert.equal(receipts.length, 2);
      assert.equal(receipts[1].outcome, 'committed');
      assert.ok(receipts[1].committed_at);
      assert.equal(receipts[1].retry_of, receipts[0].receipt_id);
      for (const object of phase.objects) assert.equal((await owner.query(
        'SELECT to_regclass($1) AS value', [`public.${object}`])).rows[0].value, object);
      await owner.query(phase.insert);
      await run(phase.action);
      assert.equal((await owner.query(`SELECT count(*)::int AS n FROM ${phase.count}`)).rows[0].n,
        phase.originalCount || 1);
      if (phase.name === 'linkedin_scout') assert.equal((await owner.query(
        'SELECT linkedin_headline FROM prospects')).rows[0].linkedin_headline, 'Synthetic');
      if (phase.sequence) assert.equal((await owner.query(`INSERT INTO agent_run_health
        (agent,client_id,run_id,state) VALUES('synthetic',901,'next','working') RETURNING id`)).rows[0].id,'2');
      if (phase.name === 'tenant_mailbox') await assert.rejects(owner.query(`INSERT INTO
        tenant_mailbox_integrations(id,tenant_id,provider_type,mailbox_address)
        VALUES('duplicate','901','synthetic','SYNTHETIC@example.invalid')`), { code: '23505' });
      if (phase.name === 'tenant_outreach_scheduler') await assert.rejects(owner.query(`INSERT INTO
        tenant_outreach_scheduled_sends
        (id,tenant_id,prospect_id,outreach_asset_id,sending_identity_id,recipient_email,
          scheduled_for,authorization_source,authorized_by,authorized_at,idempotency_key)
        VALUES('duplicate','901','prospect-synthetic','asset-synthetic','identity-synthetic',
          'synthetic@example.invalid',now(),'synthetic','operator-synthetic',now(),'synthetic')`),
      { code: '23505' });
      if (phase.name === 'agent_observability') await assert.rejects(owner.query(`INSERT INTO
        agent_run_health(agent,client_id,run_id,state)
        VALUES('synthetic',901,'invalid','invalid')`), { code: '23514' });
    });
  }
  await owner.query(`CREATE ROLE lw_005q_runtime LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT;
    REVOKE CREATE ON SCHEMA public FROM PUBLIC;
    GRANT CONNECT ON DATABASE postgres TO lw_005q_runtime;
    GRANT USAGE ON SCHEMA public TO lw_005q_runtime`);
  const runtime = new Pool({ connectionString: pg.connectionString.replace('postgres@','lw_005q_runtime@') });
  runtime.on('error', () => {});
  t.after(async () => runtime.end());
  process.env.PF_PREPARED_RUNTIME_SCHEMA = '1';
  for (const phase of phases) await phase.action(runtime);
  assert.equal((await runtime.query(`SELECT has_schema_privilege(current_user,'public','CREATE') AS allowed`)).rows[0].allowed,false);
});
