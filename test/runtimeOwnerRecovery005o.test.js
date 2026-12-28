'use strict';

const { test } = require('node:test');
const assert = require('node:assert/strict');
const { Pool } = require('pg');
const { startDisposablePostgres } = require('./helpers/disposablePostgres');
const { prepare } = require('../scripts/prepareRuntimeSchema005d');
const { TABLE } = require('../scripts/lib/runtimePreparationReceipts005k');

test('005O eight owner phases roll back, retry, preserve rows, and record committed receipts',
  { timeout: 40000 }, async t => {
    const pg = await startDisposablePostgres('005o-owner-');
    assert.equal(pg.serverMajor, 18);
    const owner = new Pool({ connectionString: pg.connectionString });
    owner.on('error', () => {});
    let runtime;
    t.after(async () => { if (runtime) await runtime.end(); await owner.end(); await pg.stop(); });
    const prior = {
      approval: process.env.PF_SCHEMA_PREPARATION_APPROVED,
      mode: process.env.PF_PREPARED_RUNTIME_SCHEMA,
      role: process.env.PF_SCHEMA_PREPARATION_EXPECTED_ROLE,
    };
    process.env.PF_SCHEMA_PREPARATION_APPROVED = '1';
    process.env.PF_PREPARED_RUNTIME_SCHEMA = '0';
    process.env.PF_SCHEMA_PREPARATION_EXPECTED_ROLE = 'postgres';
    t.after(() => {
      for (const [key, variable] of Object.entries({
        approval: 'PF_SCHEMA_PREPARATION_APPROVED',
        mode: 'PF_PREPARED_RUNTIME_SCHEMA',
        role: 'PF_SCHEMA_PREPARATION_EXPECTED_ROLE',
      })) {
        if (prior[key] === undefined) delete process.env[variable];
        else process.env[variable] = prior[key];
      }
    });
    await owner.query(`CREATE TABLE clients(id INTEGER PRIMARY KEY);
      CREATE TABLE companies(id UUID PRIMARY KEY,client_id INTEGER);
      CREATE TABLE prospects(id UUID PRIMARY KEY,client_id INTEGER);
      INSERT INTO clients VALUES(901);
      INSERT INTO companies VALUES('90100000-0000-4000-8000-000000000001',901);
      INSERT INTO prospects VALUES('90100000-0000-4000-8000-000000000002',901)`);
    const phases = [
      { name: 'scout_skip_log', table: 'scout_skip_log',
        otherTables: ['scout_skip_summary_7d'],
        action: db => require('../utils/scoutSkipLog').ensureScoutSkipLogTable(db),
        insert: `INSERT INTO scout_skip_log(run_id,client_id,skip_reason)
          VALUES('synthetic',901,'duplicate') RETURNING id`,
        indexes: ['idx_scout_skip_log_client_reason_created',
          'idx_scout_skip_log_run'] },
      { name: 'prospeo_usage', table: 'api_usage',
        action: db => require('../utils/prospeoBreaker').ensureUsageTable(db),
        insert: `INSERT INTO api_usage(api,day,count)
          VALUES('prospeo',CURRENT_DATE,2) RETURNING count`, indexes: [] },
      { name: 'discovery_profiles', table: 'discovery_profiles',
        action: db => require('../packages/capabilities/discovery/PostgresDiscoveryProfileStore')
          .ensureDiscoveryProfileSchema(db),
        insert: `INSERT INTO discovery_profiles(id,version,name)
          VALUES('synthetic','1','Synthetic') RETURNING id`,
        indexes: ['discovery_profiles_name_idx',
          'discovery_profiles_status_idx','discovery_profiles_tenant_idx'] },
      { name: 'penny_ad_accounts', table: 'ad_accounts',
        action: db => require('../packages/penny-paid-acquisition/accountResolution')
          .ensureAdAccountsSchema(db),
        insert: `INSERT INTO ad_accounts(client_id,platform,account_id)
          VALUES(901,'synthetic','synthetic-account') RETURNING id`, indexes: [] },
      { name: 'website_opportunities', table: 'website_opportunity_assessments',
        otherTables: ['website_opportunity_events'],
        action: db => require('../services/websiteOpportunityPersistence')
          .ensureWebsiteOpportunitySchema(db),
        insert: `INSERT INTO website_opportunity_assessments
          (client_id,business_name,domain)
          VALUES(901,'Synthetic','synthetic.invalid') RETURNING id`,
        indexes: ['website_opportunity_assessments_client_idx',
          'website_opportunity_assessments_domain_idx',
          'website_opportunity_assessments_cohort_idx',
          'website_opportunity_events_type_idx'] },
      { name: 'aic', table: 'aic_workspaces', otherTables: ['aim_models'],
        action: db => require('../services/aicPersistence')
          .ensureAicPersistenceSchema(db),
        insert: `INSERT INTO aic_workspaces(id,client_key,status)
          VALUES('synthetic','tenant-901','draft') RETURNING id`, indexes: [] },
      { name: 'cog', table: 'cog_runs', otherTables: ['cog_domain_results'],
        action: db => require('../utils/cogSchema').ensureCogSchema(db),
        insert: `INSERT INTO cog_runs(id,suite_id,suite_version,cog_version,
          status,started_at) VALUES('90100000-0000-4000-8000-000000000003',
          'synthetic','1','1','completed',NOW()) RETURNING id`,
        indexes: ['idx_cog_runs_suite_started','idx_cog_domain_results_run',
          'idx_cog_domain_results_domain'] },
      { name: 'prepared_cadence',
        table: 'acquisition_mission_prepared_cadence_annotations',
        action: db => require('../services/preparedCadenceAnnotationPersistence')
          .ensurePreparedCadenceAnnotationSchema(db),
        insert: `INSERT INTO acquisition_mission_prepared_cadence_annotations
          (id,mission_id,tenant_id,prepared_artifact_revision,
           outreach_sequence,source,backfilled_at)
          VALUES('synthetic','mission-synthetic','901','revision-synthetic',
          '[]'::jsonb,'{}'::jsonb,NOW()) RETURNING id`,
        indexes: ['acquisition_mission_prepared_cadence_ann_exec_uidx',
          'acquisition_mission_prepared_cadence_ann_mission_idx'] },
    ];
    const args = { pool: owner, receiptRevision: 'a'.repeat(40),
      ensureUsersTable: async () => {}, ensureClientArchitecture: async () => {} };
    for (const phase of phases) {
      const step = action => [[phase.name, action, { transactional: true }]];
      await assert.rejects(prepare({ ...args, steps: step(async db => {
        await phase.action(db);
        throw new Error('synthetic_post_ddl_failure');
      }) }), /synthetic_post_ddl_failure/);
      assert.equal((await owner.query('SELECT to_regclass($1) AS value',
        [`public.${phase.table}`])).rows[0].value, null, phase.name);
      for (const table of phase.otherTables || []) {
        assert.equal((await owner.query('SELECT to_regclass($1) AS value',
          [`public.${table}`])).rows[0].value, null, phase.name);
      }
      const failed = (await owner.query(`SELECT outcome,committed_at
        FROM ${TABLE} WHERE component=$1 ORDER BY started_at DESC LIMIT 1`,
      [phase.name])).rows[0];
      assert.equal(failed.outcome, 'failed');
      assert.equal(failed.committed_at, null);
      await prepare({ ...args, steps: step(phase.action) });
      const succeeded = (await owner.query(`SELECT outcome,committed_at,retry_of
        FROM ${TABLE} WHERE component=$1 ORDER BY started_at DESC LIMIT 1`,
      [phase.name])).rows[0];
      assert.equal(succeeded.outcome, 'committed');
      assert.ok(succeeded.committed_at && succeeded.retry_of);
      assert.equal((await owner.query('SELECT to_regclass($1) AS value',
        [`public.${phase.table}`])).rows[0].value, phase.table);
      for (const table of phase.otherTables || []) {
        assert.equal((await owner.query('SELECT to_regclass($1) AS value',
          [`public.${table}`])).rows[0].value, table, phase.name);
      }
      for (const index of phase.indexes) {
        assert.equal((await owner.query('SELECT to_regclass($1) AS value',
          [`public.${index}`])).rows[0].value, index);
      }
      const inserted = (await owner.query(phase.insert)).rows[0];
      assert.ok(inserted);
      await prepare({ ...args, steps: step(phase.action) });
      assert.equal((await owner.query(`SELECT count(*)::int AS n FROM ${phase.table}`)).rows[0].n,
        1, phase.name);
    }
    assert.equal((await owner.query(`SELECT count(*)::int AS n FROM clients`)).rows[0].n, 1);
    assert.equal((await owner.query(`SELECT count(*)::int AS n FROM prospects`)).rows[0].n, 1);
    assert.equal((await owner.query(`SELECT count(*)::int AS n FROM companies`)).rows[0].n, 1);
    assert.equal((await owner.query(`SELECT id FROM scout_skip_log`)).rows[0].id, '1');
    assert.equal((await owner.query(`SELECT id FROM website_opportunity_assessments`)).rows[0].id,
      '1');
    assert.equal((await owner.query(`INSERT INTO website_opportunity_assessments
      (client_id,business_name,domain)
      VALUES(901,'Next','next.invalid') RETURNING id`)).rows[0].id, '2');
    await owner.query(`CREATE ROLE lw_005o_runtime LOGIN NOSUPERUSER
      NOCREATEDB NOCREATEROLE NOINHERIT;
      REVOKE CREATE ON SCHEMA public FROM PUBLIC;
      GRANT CONNECT ON DATABASE postgres TO lw_005o_runtime;
      GRANT USAGE ON SCHEMA public TO lw_005o_runtime`);
    runtime = new Pool({ connectionString: pg.connectionString.replace(
      'postgres@', 'lw_005o_runtime@') });
    runtime.on('error', () => {});
    process.env.PF_PREPARED_RUNTIME_SCHEMA = '1';
    for (const phase of phases) {
      if (phase.name === 'discovery_profiles') {
        await new (require('../packages/capabilities/discovery/PostgresDiscoveryProfileStore')
          .PostgresDiscoveryProfileStore)(runtime).ensureSchema();
      } else await phase.action(runtime);
    }
    assert.equal((await runtime.query(`SELECT has_schema_privilege(current_user,
      'public','CREATE') AS allowed`)).rows[0].allowed, false);
  });
