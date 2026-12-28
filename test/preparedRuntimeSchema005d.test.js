'use strict';

const { test } = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const http = require('node:http');
const net = require('node:net');
const { spawn, execFileSync } = require('node:child_process');
const { Pool } = require('pg');
const { startDisposablePostgres } = require('./helpers/disposablePostgres');
const { requireColumns } = require('../utils/preparedRuntimeSchema');
const { prepare } = require('../scripts/prepareRuntimeSchema005d');

const root = path.join(__dirname, '..');
const sleep = ms => new Promise(resolve => setTimeout(resolve, ms));
async function freePort() {
  const server = net.createServer();
  await new Promise(resolve => server.listen(0, '127.0.0.1', resolve));
  const port = server.address().port;
  await new Promise(resolve => server.close(resolve));
  return port;
}
function request(port, route, method = 'GET', body = '', cookie = '') {
  return new Promise((resolve, reject) => {
    const req = http.request({ hostname: '127.0.0.1', port, path: route, method,
      timeout: 3000, headers: {
        ...(body ? { 'content-type': 'application/x-www-form-urlencoded',
          'content-length': Buffer.byteLength(body) } : {}),
        ...(cookie ? { cookie } : {}),
      } }, res => {
      let response = '';
      res.on('data', chunk => { response += chunk; });
      res.on('end', () => resolve({ status: res.statusCode,
        cookie: res.headers['set-cookie']?.[0]?.split(';')[0], body: response }));
    });
    req.on('error', reject);
    req.on('timeout', () => req.destroy(new Error('request_timeout')));
    req.end(body);
  });
}

async function publicSchemaShape(db) {
  return (await db.query(`SELECT
    (SELECT count(*)::int FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
      WHERE n.nspname='public') AS relations,
    (SELECT count(*)::int FROM pg_attribute a JOIN pg_class c ON c.oid=a.attrelid
      JOIN pg_namespace n ON n.oid=c.relnamespace
      WHERE n.nspname='public' AND a.attnum>0 AND NOT a.attisdropped) AS columns,
    (SELECT count(*)::int FROM pg_constraint c JOIN pg_namespace n ON n.oid=c.connamespace
      WHERE n.nspname='public') AS constraints`)).rows[0];
}

test('005J prepared Express, authorized cron, grant denial and backfill recovery',
  { timeout: 45000 }, async t => {
    assert.equal(fs.existsSync(path.join(root, '.env')), false);
    const pg = await startDisposablePostgres('005d-prepared-');
    const owner = new Pool({ connectionString: pg.connectionString });
    owner.on('error', () => {});
    let runtime;
    let child;
    t.after(async () => {
      if (child && child.exitCode === null) {
        child.kill('SIGTERM');
        await Promise.race([new Promise(resolve => child.once('exit', resolve)), sleep(2500)]);
        if (child.exitCode === null) child.kill('SIGKILL');
      }
      if (runtime) await runtime.end();
      if (require.cache[require.resolve('../db')]) {
        const shared = require('../db');
        shared.on('error', () => {});
        await shared.end();
      }
      await owner.end();
      await pg.stop();
    });
    await owner.query(fs.readFileSync(path.join(root, 'test/fixtures/revenueBaseSchema.sql'), 'utf8'));
    await owner.query(fs.readFileSync(path.join(root,
      'migrations/2026-08-06-client-intelligence-engine.sql'), 'utf8'));
    await owner.query(fs.readFileSync(path.join(root,
      'migrations/2026-08-13-operator-objectives.sql'), 'utf8'));
    // The revenue fixture intentionally has older key/type shapes. Supply
    // the current client shape and the unrelated scoped tables synthetically.
    await owner.query(`
      ALTER TABLE clients DROP COLUMN enabled_agents;
      CREATE SEQUENCE clients_id_seq OWNED BY clients.id;
      ALTER TABLE clients ALTER COLUMN id SET DEFAULT nextval('clients_id_seq');
      ALTER TABLE prospects ADD COLUMN status text;
      ALTER TABLE prospects ADD COLUMN source text;
      ALTER TABLE prospects ADD COLUMN vertical text;
      ALTER TABLE prospects ADD COLUMN icp_score integer;
      ALTER TABLE prospects ADD COLUMN assigned_ao_id integer;
      ALTER TABLE prospects ADD COLUMN do_not_contact boolean DEFAULT false;
      ALTER TABLE prospects ADD COLUMN linkedin_url text;
      CREATE TABLE pending_comments(id serial PRIMARY KEY);
      CREATE TABLE post_analytics (
        id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
        pending_id INTEGER, company_id UUID, channel TEXT,
        published_at TIMESTAMPTZ DEFAULT NOW(),
        client_id INTEGER, buffer_metrics_updated_at TIMESTAMPTZ,
        reach INTEGER DEFAULT 0, impressions INTEGER DEFAULT 0,
        metrics_fetched_at TIMESTAMPTZ, content_type TEXT,
        platform_post_id TEXT,
        likes INTEGER DEFAULT 0, comments INTEGER DEFAULT 0,
        shares INTEGER DEFAULT 0, clicks INTEGER DEFAULT 0,
        engagement_rate NUMERIC(6,4), post_day_of_week SMALLINT,
        post_hour SMALLINT
      );
      INSERT INTO pending_comments(id) VALUES (901);
      INSERT INTO post_analytics(id,company_id,client_id,channel,content_type)
        VALUES ('90100000-0000-4000-8000-000000000003',
          '90100000-0000-4000-8000-000000000001',901,'google_business','post');
      CREATE TABLE activity_log (
        id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
        lead_id UUID REFERENCES prospects(id) ON DELETE CASCADE,
        action_type TEXT NOT NULL, notes TEXT, setter_id TEXT,
        client_id INTEGER NOT NULL, created_at TIMESTAMPTZ DEFAULT NOW()
      );
      CREATE TABLE session(sid varchar PRIMARY KEY,sess json NOT NULL,expire timestamp NOT NULL);
      CREATE TABLE email_events (
        id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
        client_id INTEGER, prospect_id UUID, event_at TIMESTAMPTZ,
        event_type TEXT, brevo_message_id TEXT
      );
      ALTER TABLE agent_log ADD COLUMN action TEXT;
      ALTER TABLE agent_log ADD COLUMN payload JSONB;
      INSERT INTO clients(id,name) VALUES (901,'Synthetic existing tenant');
      INSERT INTO companies(id,client_id,name) VALUES
        ('90100000-0000-4000-8000-000000000001',901,'Synthetic existing company');
      INSERT INTO prospects(id,client_id,company_id,first_name,email,status,source)
        VALUES ('90100000-0000-4000-8000-000000000002',901,
          '90100000-0000-4000-8000-000000000001','Existing',
          'existing@synthetic.invalid','cold','synthetic');
    `);
    const ownerEnv = { PATH: process.env.PATH, LD_LIBRARY_PATH: process.env.LD_LIBRARY_PATH,
      DATABASE_URL: pg.connectionString, DATABASE_SSL: 'false', NODE_ENV: 'test',
      PF_SCHEMA_PREPARATION_APPROVED: '1',
      PF_SCHEMA_PREPARATION_EXPECTED_ROLE: 'postgres',
      PF_SCHEMA_PREPARATION_SOURCE_REVISION: 'b'.repeat(40) };
    assert.throws(() => execFileSync(process.execPath,
      [path.join(root, 'scripts/prepareRuntimeSchema005d.js')],
      { cwd: root, env: { ...ownerEnv, PF_SCHEMA_PREPARATION_EXPECTED_ROLE: 'wrong_owner' },
        encoding: 'utf8', stdio: 'pipe' }), /schema_preparation_role_mismatch/);
    assert.throws(() => execFileSync(process.execPath,
      [path.join(root, 'scripts/prepareRuntimeSchema005d.js')],
      { cwd: root, env: { ...ownerEnv, PF_SCHEMA_PREPARATION_SOURCE_REVISION: 'invalid' },
        encoding: 'utf8', stdio: 'pipe' }), /schema_preparation_source_revision_required/);
    assert.equal((await owner.query(`SELECT to_regclass(
      'public.runtime_schema_preparation_receipts') AS name`)).rows[0].name, null);
    const preparationOutput = execFileSync(process.execPath,
      [path.join(root, 'scripts/prepareRuntimeSchema005d.js')],
      { cwd: root, env: ownerEnv, encoding: 'utf8' });
    const prepared = JSON.parse(preparationOutput.trim().split('\n').at(-1));
    const receipts = preparationOutput.split('\n').filter(line => line.startsWith('{'))
      .map(line => JSON.parse(line)).filter(row => row.schemaPreparationStep)
      .map(row => row.schemaPreparationStep);
    for (const name of ['agent_actions', 'monitor_state',
      'call_disposition', 'acquisition_targets', 'business_name_short',
      'scout_personalization', 'client_playbooks',
      'scout_skip_log', 'prospeo_usage', 'discovery_profiles',
      'penny_ad_accounts', 'website_opportunities',
      'aic', 'cog', 'prepared_cadence',
      'email_verification', 'scout_unenriched', 'scout_lock',
      'scout_agent_queue', 'max_cal_queue', 'paige_pending_comments']) {
      assert.equal(receipts.find(row => row.component === name)?.committed, true, name);
    }
    assert.equal(prepared.outcome, 'prepared');
    assert.match(prepared.receiptRunId, /^[0-9a-f-]{36}$/);
    const durable = (await owner.query(`SELECT component,outcome,committed_at,
      migration_owner,source_revision,retry_of,evidence_ref,receipt_id
      FROM runtime_schema_preparation_receipts ORDER BY started_at`)).rows;
    assert.equal(durable.length, prepared.components.length);
    assert.equal(durable.filter(row => row.outcome === 'committed').length,
      receipts.filter(row => row.committed).length);
    for (const row of durable) {
      assert.equal(row.migration_owner, 'postgres');
      assert.equal(row.source_revision.trim(), 'b'.repeat(40));
      assert.equal(row.evidence_ref, row.receipt_id);
      assert.equal(Boolean(row.committed_at), row.outcome === 'committed');
    }
    assert.equal((await owner.query(`SELECT count(*)::int AS n FROM prospects p
      JOIN companies c ON c.id=p.company_id AND c.client_id=p.client_id
      WHERE p.client_id=901 AND p.email='existing@synthetic.invalid'`)).rows[0].n, 1);
    assert.equal((await owner.query(`SELECT vertical FROM prospects
      WHERE id='90100000-0000-4000-8000-000000000002'`)).rows[0].vertical,
    'unknown');
    assert.equal((await owner.query(`SELECT count(*)::int AS n FROM pending_comments
      WHERE id=901`)).rows[0].n, 1);
    assert.equal((await owner.query(`SELECT count(*)::int AS n FROM post_analytics
      WHERE id='90100000-0000-4000-8000-000000000003'`)).rows[0].n, 1);
    assert.deepEqual(prepared.components, [
      'users', 'agent_actions', 'client_architecture', 'call_disposition', 'closer', 'email_verification',
      'scout_unenriched', 'scout_lock', 'icp_score_history', 'lifecycle',
      'scout_expansion', 'places_attribution', 'signal_v1', 'mira',
      'emmett_autosend', 'ao_field', 'ao_prospect_routing', 'ao_crm',
      'tenant_mailbox', 'ao_communication_identity',
      'anchor_portal', 'tenant_workspace', 'registration', 'setter_visibility',
      'setter',
      'tiered_enrichment',
      'business_name_short', 'api_routes', 'api_usage',
      'mission_engine', 'acquisition_mission', 'acquisition_knowledge',
      'acquisition_execution_audit', 'acquisition_outbound_persistence',
      'max_state_ingestion', 'max_decision_execution', 'max_attention',
      'acquisition_prospect_operationalization', 'health', 'linkedin_scout',
      'agent_lessons',
      'monitor_state',
      'operator_scorecards', 'emmett_outbound', 'command_deck_priority',
      'mission_bound_crm', 'open_signal', 'scout_memory',
      'aic', 'cog', 'prepared_cadence', 'acquisition_targets',
      'scout_skip_log', 'agent_observability', 'scout_personalization',
      'prospeo_usage', 'email_event_identity',
      'client_playbooks', 'discovery_profiles', 'social_content',
      'organic_social', 'acquisition_intelligence', 'penny_ad_accounts',
      'website_opportunities', 'studio_substral', 'tenant_mailbox_capacity',
      'tenant_outreach_scheduler',
      'pending_comment_publish',
      'scout_agent_queue', 'max_cal_queue', 'paige_pending_comments',
      'analytics_agent', 'vera_last_review', 'setter_handoff',
    ]);
    const unchangedShape = await publicSchemaShape(owner);
    const repeated = JSON.parse(execFileSync(process.execPath,
      [path.join(root, 'scripts/prepareRuntimeSchema005d.js')],
      { cwd: root, env: ownerEnv, encoding: 'utf8' }).trim().split('\n').at(-1));
    assert.deepEqual(repeated.components, prepared.components);
    assert.deepEqual(await publicSchemaShape(owner), unchangedShape);
    assert.equal((await owner.query(`SELECT count(*)::int AS n
      FROM runtime_schema_preparation_receipts WHERE retry_of IS NOT NULL`)).rows[0].n,
    prepared.components.length);
    await owner.query(`UPDATE prospects SET vertical='home services'
      WHERE id='90100000-0000-4000-8000-000000000002'`);
    const oldRole = process.env.PF_SCHEMA_PREPARATION_EXPECTED_ROLE;
    process.env.PF_SCHEMA_PREPARATION_EXPECTED_ROLE = 'postgres';
    try {
      const opts = { pool: owner, ensureUsersTable: async () => {},
        ensureClientArchitecture: async () => {} };
      await assert.rejects(prepare({ ...opts, steps: [[
        'scout_backfill_interrupted', async db => {
          await require('../leadgen').prepareRuntimeSchema(db);
          throw new Error('synthetic_backfill_interruption');
        }, { transactional: true },
      ]] }), /synthetic_backfill_interruption/);
      assert.equal((await owner.query(`SELECT vertical FROM prospects
        WHERE id='90100000-0000-4000-8000-000000000002'`)).rows[0].vertical,
      'home services');
      await prepare({ ...opts, steps: [[
        'scout_backfill_recovered', db => require('../leadgen').prepareRuntimeSchema(db),
        { transactional: true },
      ]] });
      assert.equal((await owner.query(`SELECT vertical FROM prospects
        WHERE id='90100000-0000-4000-8000-000000000002'`)).rows[0].vertical,
      'home_services');
    } finally {
      if (oldRole === undefined) delete process.env.PF_SCHEMA_PREPARATION_EXPECTED_ROLE;
      else process.env.PF_SCHEMA_PREPARATION_EXPECTED_ROLE = oldRole;
    }
    // Apply the authoritative Max signal definition as an owner migration,
    // before restricted runtime credentials are introduced.
    await owner.query(fs.readFileSync(path.join(root,
      'migrations/2026-07-15-max-prospect-orchestration-v1.sql'), 'utf8'));
    // Install the accepted protected schema in this same disposable database.
    // The ordinary API role is created only after the gateway grants are set.
    const migration = name => fs.readFileSync(path.join(root, 'migrations', name), 'utf8');
    await owner.query(migration('2026-12-14-living-workspace-governed-drafts.sql'));
    await owner.query(`CREATE ROLE lw_migration_owner NOLOGIN;
      CREATE ROLE lw_gateway_runtime LOGIN;
      CREATE ROLE lw_app_runtime LOGIN;
      CREATE ROLE lw_gateway_key_admin LOGIN;
      CREATE ROLE lw_challenge_runtime LOGIN;
      GRANT lw_migration_owner TO postgres;
      GRANT CREATE ON SCHEMA public TO lw_migration_owner;
      GRANT SELECT ON clients,users,companies,prospects,acquisition_missions
        TO lw_migration_owner WITH GRANT OPTION;
      GRANT UPDATE ON companies,prospects,"session" TO lw_migration_owner;
      GRANT SELECT ON "session" TO lw_migration_owner;
      ALTER TABLE living_workspace_email_drafts OWNER TO lw_migration_owner;
      ALTER TABLE living_workspace_email_revisions OWNER TO lw_migration_owner;
      ALTER TABLE living_workspace_email_content_reviews OWNER TO lw_migration_owner;
      ALTER TABLE living_workspace_email_audit OWNER TO lw_migration_owner;`);
    for (const name of ['2026-12-15-living-workspace-gateway-authority.sql',
      '2026-12-16-living-workspace-gateway-session-snapshot.sql',
      '2026-12-17-living-workspace-review-challenges.sql']) {
      const client = await owner.connect();
      try {
        await client.query('SET ROLE lw_migration_owner');
        await client.query(migration(name));
        await client.query('RESET ROLE');
      } finally { client.release(); }
    }
    await owner.query('ALTER TABLE users DROP COLUMN phone');
    await assert.rejects(requireColumns(owner, 'users', ['phone']),
      /prepared_schema_missing: users.phone/);
    await owner.query('ALTER TABLE users ADD COLUMN phone text');
    await owner.query(fs.readFileSync(path.join(root,
      'test/fixtures/runtimePrivileges005g.sql'), 'utf8'));
    const runtimeUrl = pg.connectionString.replace('postgres@', 'lw_005g_runtime@');
    runtime = new Pool({ connectionString: runtimeUrl });
    runtime.on('error', () => {});
    assert.equal((await runtime.query("SELECT has_schema_privilege(current_user,'public','CREATE') AS allowed")).rows[0].allowed, false);
    const runtimeIdentity = (await runtime.query(`SELECT r.rolsuper, r.rolcreatedb,
      r.rolcreaterole, r.rolinherit FROM pg_roles r WHERE r.rolname=current_user`)).rows[0];
    assert.equal(runtimeIdentity.rolsuper, false);
    assert.equal(runtimeIdentity.rolcreatedb, false);
    assert.equal(runtimeIdentity.rolcreaterole, false);
    assert.equal(runtimeIdentity.rolinherit, false);
    const boundary = (await runtime.query(`SELECT
      has_database_privilege(current_user,current_database(),'CONNECT') AS can_connect,
      has_schema_privilege(current_user,'public','USAGE') AS can_use_schema,
      has_schema_privilege(current_user,'public','CREATE') AS can_create_schema,
      has_function_privilege(current_user,
        'pg_catalog.pg_advisory_xact_lock(integer,integer)','EXECUTE') AS can_lock`)).rows[0];
    assert.deepEqual(boundary, { can_connect: true, can_use_schema: true,
      can_create_schema: false, can_lock: true });
    const protectedTables = (await runtime.query(`SELECT c.relname,
      has_table_privilege(current_user,c.oid,'SELECT') AS can_select,
      has_table_privilege(current_user,c.oid,'INSERT') AS can_insert,
      has_table_privilege(current_user,c.oid,'UPDATE') AS can_update,
      has_table_privilege(current_user,c.oid,'DELETE') AS can_delete
      FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
      WHERE n.nspname='public' AND c.relkind IN ('r','p')
        AND c.relname LIKE 'living_workspace_%'`)).rows;
    assert.ok(protectedTables.length >= 4);
    for (const table of protectedTables) {
      assert.deepEqual([table.can_select, table.can_insert,
        table.can_update, table.can_delete], [false, false, false, false], table.relname);
    }
    const protectedFunctions = (await runtime.query(`SELECT p.proname,
      has_function_privilege(current_user,p.oid,'EXECUTE') AS can_execute
      FROM pg_proc p JOIN pg_namespace n ON n.oid=p.pronamespace
      WHERE n.nspname='public' AND p.proname LIKE 'living_workspace_gateway_%'`)).rows;
    assert.ok(protectedFunctions.length > 0);
    for (const fn of protectedFunctions) assert.equal(fn.can_execute, false, fn.proname);
    await assert.rejects(runtime.query('CREATE TABLE forbidden_005d(id int)'), { code: '42501' });
    await assert.rejects(runtime.query('ALTER TABLE users ADD COLUMN forbidden_005d text'), { code: '42501' });
    for (const statement of [
      'SELECT * FROM living_workspace_email_drafts',
      'INSERT INTO living_workspace_email_revisions (tenant_id) VALUES (1)',
      'INSERT INTO living_workspace_email_content_reviews (tenant_id) VALUES (1)',
      'UPDATE living_workspace_email_revisions SET content_digest=NULL',
      'DELETE FROM living_workspace_email_content_reviews',
      'SELECT * FROM living_workspace_gateway_claims',
      'SELECT * FROM living_workspace_gateway_public_keys',
      'SELECT * FROM runtime_schema_preparation_receipts',
      'ALTER TABLE living_workspace_email_revisions ADD COLUMN forbidden_005f text',
      'SET ROLE lw_migration_owner',
      'SET ROLE lw_gateway_runtime',
      'SET ROLE lw_challenge_runtime',
      'SET ROLE lw_gateway_key_admin',
    ]) {
      await assert.rejects(runtime.query(statement), { code: '42501' }, statement);
    }
    await owner.query(`INSERT INTO api_spend_policies
      (provider,daily_request_limit,monthly_request_limit,paused,updated_by)
      VALUES('hunter',4,4,false,'operator')`);
    const priorHunterPreparedMode = process.env.PF_PREPARED_RUNTIME_SCHEMA;
    process.env.PF_PREPARED_RUNTIME_SCHEMA = '1';
    try {
      const spendControl = require('../utils/apiSpendControl');
      const { meteredHunterDomainSearch } = require('../utils/hunterSpend');
      let syntheticTransportCalls = 0;
      const transport = { get: async (url) => {
        assert.equal(url, 'https://api.hunter.io/v2/domain-search');
        syntheticTransportCalls += 1;
        return { status: 200, data: { data: { emails: [] } } };
      } };
      const spend = {
        reserveApiCall: meta => spendControl.reserveApiCall(meta, { db: runtime }),
        settleApiCall: (id, outcome) => spendControl.settleApiCall(id, outcome,
          { db: runtime }),
      };
      const callHunter = () => meteredHunterDomainSearch({
        params: { domain: 'synthetic.invalid' }, tenantId: 901,
        agentName: 'scout_enrichment', axiosImpl: transport, spend,
      });
      await owner.query(`REVOKE INSERT (id, provider, agent_name, tenant_id,
        mission_id, operation, requested_model, model, status, reserved_usd,
        pricing_basis, usage) ON api_usage_events FROM lw_005g_runtime`);
      await owner.query(`REVOKE UPDATE (status, estimated_usd, usage, http_status,
        model, finished_at) ON api_usage_events FROM lw_005g_runtime`);
      await assert.rejects(callHunter(), { code: '42501' });
      assert.equal(syntheticTransportCalls, 0,
        'reservation privilege denial must precede synthetic provider transport');
      await owner.query(`GRANT INSERT (id, provider, agent_name, tenant_id,
        mission_id, operation, requested_model, model, status, reserved_usd,
        pricing_basis, usage) ON api_usage_events TO lw_005g_runtime`);
      await callHunter();
      assert.equal(syntheticTransportCalls, 1);
      const reserved = (await runtime.query(`SELECT id,status FROM api_usage_events
        WHERE provider='hunter' ORDER BY created_at LIMIT 1`)).rows[0];
      assert.equal(reserved.status, 'reserved',
        'transport result cannot hide denied settlement UPDATE');
      await assert.rejects(spendControl.settleApiCall(reserved.id, { status: 'ok' },
        { db: runtime }), { code: '42501' });
      await owner.query(`GRANT UPDATE (status, estimated_usd, usage, http_status,
        model, finished_at) ON api_usage_events TO lw_005g_runtime`);
      assert.equal(await spendControl.settleApiCall(reserved.id, { status: 'ok',
        httpStatus: 200 }, { db: runtime }), true);
      await callHunter();
      assert.equal(syntheticTransportCalls, 2);
      assert.equal((await runtime.query(`SELECT count(*)::int AS n
        FROM api_usage_events WHERE provider='hunter' AND status='ok'`)).rows[0].n,
      2);
      await assert.rejects(runtime.query(`UPDATE api_usage_events
        SET operation='forbidden' WHERE provider='hunter'`), { code: '42501' });
      await owner.query(`UPDATE api_spend_policies SET paused=true
        WHERE provider='hunter'`);
      await assert.rejects(callHunter(), /api_provider_paused/);
      assert.equal(syntheticTransportCalls, 2,
        'paused provider must refuse before synthetic transport');
      await owner.query(`UPDATE api_spend_policies SET paused=false
        WHERE provider='hunter'`);
    } finally {
      if (priorHunterPreparedMode === undefined) delete process.env.PF_PREPARED_RUNTIME_SCHEMA;
      else process.env.PF_PREPARED_RUNTIME_SCHEMA = priorHunterPreparedMode;
    }
    await owner.query(`ALTER TABLE prospects
      ADD COLUMN IF NOT EXISTS created_at TIMESTAMPTZ DEFAULT NOW();
      ALTER TABLE prospects
        ADD COLUMN IF NOT EXISTS updated_at TIMESTAMPTZ DEFAULT NOW();
      INSERT INTO companies
      (id,client_id,name,domain)
      VALUES('10000000-0000-4000-8000-000000000001',1,
        'Synthetic Hunter company','synthetic.invalid');
      INSERT INTO prospects
      (id,client_id,company_id,first_name,status,source,vertical,created_at)
      VALUES('10000000-0000-4000-8000-000000000002',1,
        '10000000-0000-4000-8000-000000000001','Synthetic','cold',
        'synthetic','unknown',NOW());`);
    await owner.query(`REVOKE SELECT (id, ran_at) ON agent_log
      FROM lw_005g_runtime`);
    await assert.rejects(runtime.query(`INSERT INTO agent_log
      (agent_name,action,status,client_id)
      VALUES('enrich_prospects','enrichment_attempt','synthetic',1)
      RETURNING id,ran_at`), { code: '42501' });
    await owner.query(`GRANT SELECT (id, ran_at) ON agent_log
      TO lw_005g_runtime`);
    await assert.rejects(runtime.query('SELECT * FROM agent_log LIMIT 1'),
      { code: '42501' });
    const hunterAgent = `
      const axios = require('axios');
      let calls = 0;
      axios.get = async url => {
        if (url !== 'https://api.hunter.io/v2/domain-search')
          throw new Error('unexpected_external_request');
        calls++;
        return { status: 200, data: { data: { emails: [{
          value: 'person@synthetic.invalid', type: 'personal', confidence: 99,
        }] } } };
      };
      const db = require('./db');
      require('./enrichProspects').run({ client_id: 1 }).then(async result => {
        if (result.attempted !== 1 || result.updated !== 1 || calls !== 1)
          throw new Error('synthetic_enrichment_not_completed:' + JSON.stringify({ result, calls }));
        await db.end();
      }).catch(async error => {
        process.stderr.write(error.stack || error.message);
        await db.end(); process.exitCode = 1;
      });`;
    assert.doesNotThrow(() => execFileSync(process.execPath,
      ['--require', './test/helpers/denyWebsiteEvidenceNetwork.cjs',
        '-e', hunterAgent],
      { cwd: root, env: { ...ownerEnv, DATABASE_URL: runtimeUrl,
        PF_SCHEMA_PREPARATION_APPROVED: '0', PF_PREPARED_RUNTIME_SCHEMA: '1',
        HUNTER_API_KEY: 'synthetic-hunter-key',
        ANCHOR_RESEARCH_PROVIDERS_PAUSED: 'false' },
      encoding: 'utf8', stdio: 'pipe' }));
    const hunterRow = (await owner.query(`SELECT email FROM prospects
      WHERE id='10000000-0000-4000-8000-000000000002'`)).rows[0];
    assert.equal(hunterRow.email, 'person@synthetic.invalid');
    assert.equal((await owner.query(`SELECT count(*)::int AS n FROM agent_log
      WHERE agent_name='enrich_prospects' AND action='enrichment_attempt'
        AND client_id=1`)).rows[0].n, 1);
    assert.equal((await owner.query(`SELECT count(*)::int AS n FROM api_usage_events
      WHERE provider='hunter' AND status='ok'`)).rows[0].n, 3);
    assert.equal((await owner.query(`SELECT count(*)::int AS n
      FROM prospect_signal_events WHERE client_id=1
        AND prospect_id='10000000-0000-4000-8000-000000000002'
        AND source='enrichment'`)).rows[0].n, 1);
    const agentSchemaCheck = `
      const db = require('./db');
      (async () => {
        await require('./leadgen').prepareRuntimeSchema(db);
        await require('./maxAgent').ensureCalQueueTable();
        await require('./paigeAgent').ensurePendingCommentsLinkedInColumns();
        await require('./analyticsAgent').ensureSchema();
        await require('./analyticsAgent').ensureBufferMetricsSchema();
        await require('./veraAgent').ensureSchema();
        await require('./setterHandoffAgent').ensureSetterQueueColumns();
        await require('./packages/signal-v1').ensureSignalSchema(db);
        await require('./utils/placesCostAttribution').ensurePlacesAttributionSchema(db);
        await require('./services/tenantOutreachScheduler')
          .ensureSchedulerSchema(db.query.bind(db));
        const schedules = await new (require('./services/tenantOutreachScheduler')
          .PostgresScheduleStore)(db).listSchedules('901');
        if (schedules.length !== 0) throw new Error('unexpected_synthetic_schedule');
        await require('./services/emmettTenantMailboxCapacity').ensureCapacitySchema(db);
        await require('./services/tenantMailbox').ensureTenantMailboxSchema(db);
      })().then(() => db.end()).catch(async error => {
        process.stderr.write(error.message);
        await db.end(); process.exitCode = 1;
      });`;
    const agentEnv = { ...ownerEnv, DATABASE_URL: runtimeUrl,
      PF_SCHEMA_PREPARATION_APPROVED: '0', PF_PREPARED_RUNTIME_SCHEMA: '1' };
    await owner.query(`INSERT INTO scout_queue
      (client_id, industry, vertical, location)
      VALUES (901,'synthetic','synthetic','Synthetic City')`);
    await owner.query('DROP INDEX cal_queue_pending_idx');
    assert.throws(() => execFileSync(process.execPath, ['-e', agentSchemaCheck],
      { cwd: root, env: agentEnv, encoding: 'utf8', stdio: 'pipe' }),
    /prepared_schema_missing: cal_queue.cal_queue_pending_idx/);
    await owner.query(`CREATE INDEX cal_queue_pending_idx
      ON cal_queue (client_id, status, priority, created_at)`);
    await owner.query('DROP INDEX scout_queue_client_vertical_location_idx');
    await owner.query(`CREATE INDEX scout_queue_client_vertical_location_idx
      ON scout_queue (client_id, vertical, location)`);
    assert.throws(() => execFileSync(process.execPath, ['-e', agentSchemaCheck],
      { cwd: root, env: agentEnv, encoding: 'utf8', stdio: 'pipe' }),
    /prepared_schema_missing: scout_queue.scout_queue_client_vertical_location_idx.unique_columns/);
    await owner.query('DROP INDEX scout_queue_client_vertical_location_idx');
    await owner.query(`CREATE UNIQUE INDEX scout_queue_client_vertical_location_idx
      ON scout_queue (client_id, vertical, location)`);
    const beforeSchema = await publicSchemaShape(owner);
    assert.doesNotThrow(() => execFileSync(process.execPath, ['-e', agentSchemaCheck],
      { cwd: root, env: agentEnv,
      encoding: 'utf8', stdio: 'pipe' }));
    assert.doesNotThrow(() => execFileSync(process.execPath,
      ['-e', `const db=require('./db');
        (async()=>{
          const scout=require('./leadgen')._test;
          const row={clientId:901,industry:'synthetic',vertical:'synthetic',
            location:'Another Synthetic City',count:0,threshold:40,saturated:false};
          await scout.upsertQueueItem(row);
          await scout.upsertQueueItem({...row,count:1});
          await scout.refreshQueueCounts(901);
        })()
          .then(()=>db.end()).catch(async e=>{process.stderr.write(e.message);
            await db.end();process.exitCode=1;});`],
      { cwd: root, env: agentEnv, encoding: 'utf8', stdio: 'pipe' }));
    assert.equal((await owner.query(`SELECT count(*)::int AS n FROM scout_queue
      WHERE client_id=901 AND vertical='synthetic'
        AND location='Another Synthetic City' AND threshold=40`)).rows[0].n, 1);
    const agentRun = `const db=require('./db');
      (async()=>{
        const setter=await require('./setterHandoffAgent').run({client_id:901});
        if(setter.evaluated<1) throw new Error('setter_not_evaluated');
        const analytics=await require('./analyticsAgent').run();
        if(analytics.failed) throw new Error('analytics_failed');
        const repeatedAnalytics=await require('./analyticsAgent').run();
        if(repeatedAnalytics.failed) throw new Error('analytics_retry_failed');
        await require('./veraAgent').run();
      })().then(()=>db.end()).catch(async e=>{process.stderr.write(e.stack||e.message);
        await db.end();process.exitCode=1;});`;
    assert.doesNotThrow(() => execFileSync(process.execPath, ['-e', agentRun],
      { cwd: root, env: { ...agentEnv, ACTIVE_CLIENT_ID: '901' },
        encoding: 'utf8', stdio: 'pipe' }));
    await owner.query(`UPDATE post_analytics
      SET channel='linkedin_page', platform_post_id='synthetic-buffer-post',
        metrics_fetched_at=NULL
      WHERE id='90100000-0000-4000-8000-000000000003'`);
    const stubbedBuffer = `const db=require('./db');
      const axios=require('axios');
      axios.post=async url=>{
        if(url!=='https://api.buffer.com') throw new Error('unexpected_provider_url');
        return {data:{data:{post:{id:'synthetic-buffer-post',
          metricsUpdatedAt:'2026-12-16T00:00:00Z',metrics:[
            {type:'impressions',value:10},{type:'reach',value:8},
            {type:'reactions',value:2},{type:'comments',value:1}]}}}};
      };
      (async()=>{
        const result=await require('./analyticsAgent').fetchBufferMetrics({
          postAnalyticsId:'90100000-0000-4000-8000-000000000003'});
        if(result.successes!==1) throw new Error('stubbed_buffer_update_failed');
      })().then(()=>db.end()).catch(async e=>{process.stderr.write(e.stack||e.message);
        await db.end();process.exitCode=1;});`;
    assert.doesNotThrow(() => execFileSync(process.execPath, ['-e', stubbedBuffer],
      { cwd: root, env: { ...agentEnv, ACTIVE_CLIENT_ID: '901',
        BUFFER_ACCESS_TOKEN: 'synthetic-no-network' }, encoding: 'utf8', stdio: 'pipe' }));
    assert.equal((await owner.query(`SELECT impressions FROM post_analytics
      WHERE id='90100000-0000-4000-8000-000000000003'`)).rows[0].impressions, 10);
    const strandedReport = `const db=require('./db');
      (async()=>{
        const result=await require('./utils/agentObservability').reportAgentRun({
          agent:'analytics',clientId:901,runId:'synthetic-stranded-005i',
          attempts:1,successes:0,skipped:0,errorSample:'synthetic-only'});
        if(result.state!=='stranded'||result.alert.sent!==false)
          throw new Error('stranded_hold_not_recorded');
      })().then(()=>db.end()).catch(async e=>{process.stderr.write(e.stack||e.message);
        await db.end();process.exitCode=1;});`;
    await owner.query('REVOKE INSERT ON agent_alert_dispatches FROM lw_005g_runtime');
    assert.throws(() => execFileSync(process.execPath,
      ['-e', strandedReport.replaceAll('synthetic-stranded-005i', 'synthetic-denied-005j')],
      { cwd: root, env: { ...agentEnv, ACTIVE_CLIENT_ID: '901' },
        encoding: 'utf8', stdio: 'pipe' }), /permission denied for table agent_alert_dispatches/);
    await owner.query('GRANT INSERT ON agent_alert_dispatches TO lw_005g_runtime');
    assert.doesNotThrow(() => execFileSync(process.execPath, ['-e', strandedReport],
      { cwd: root, env: { ...agentEnv, ACTIVE_CLIENT_ID: '901' },
        encoding: 'utf8', stdio: 'pipe' }));
    assert.equal((await owner.query(`SELECT count(*)::int AS n
      FROM agent_alert_dispatches WHERE run_id='synthetic-stranded-005i'
        AND sent=false`)).rows[0].n, 1);
    await owner.query(`UPDATE clients SET enabled_agents=ARRAY['analytics']::text[]
      WHERE id=901`);
    assert.deepEqual(await publicSchemaShape(owner), beforeSchema);
    const port = await freePort();
    const serverEnv = { ...ownerEnv, DATABASE_URL: runtimeUrl,
      PF_SCHEMA_PREPARATION_APPROVED: '0', PF_PREPARED_RUNTIME_SCHEMA: '1',
      PORT: String(port), PF_DISABLE_BACKGROUND_WORKERS: '1',
      SCOUT_LEVI_RESEARCH_ONLY_ENABLED: '0',
      MAX_RESEARCH_OBJECTIVE_WORKER_ENABLED: '0',
      SESSION_SECRET: 'synthetic-005d-session',
      ADMIN_EMAIL: 'admin@synthetic.invalid',
      ADMIN_PASSWORD: 'Synthetic-Pass-005d!',
      CRON_SECRET: 'synthetic-cron-005j',
      STRIPE_WEBHOOK_SECRET: 'whsec_synthetic_005d',
      STRIPE_SECRET_KEY: 'sk_test_synthetic005d' };
    child = spawn(process.execPath, [path.join(root, 'server.js')], { cwd: root,
      env: serverEnv, stdio: ['ignore', 'pipe', 'pipe'] });
    let output = '';
    for (const stream of [child.stdout, child.stderr]) {
      stream.on('data', chunk => { output = (output + chunk.toString()).slice(-16000); });
    }
    for (let i = 0; i < 40; i++) {
      try { if ((await request(port, '/healthz')).status === 200) break; } catch { /* starting */ }
      await sleep(250);
    }
    assert.equal((await request(port, '/healthz')).status, 200);
    assert.equal((await request(port, '/cron/analytics')).status, 401,
    'legacy cron must refuse a missing secret before agent execution');
    const priorAnalytics = (await owner.query(`SELECT count(*)::int AS n FROM agent_log
      WHERE agent_name='analytics' AND action='fetch_metrics' AND client_id=901`)).rows[0].n;
    const cronAnalytics = await request(port,
      '/cron/analytics?client_id=901&secret=synthetic-cron-005j');
    assert.equal(cronAnalytics.status, 200);
    assert.equal(JSON.parse(cronAnalytics.body).success, true,
    'authorized synthetic cron must pass tenant dispatch');
    let cronCompleted = false;
    for (let attempt = 0; attempt < 40; attempt++) {
      const count = (await owner.query(`SELECT count(*)::int AS n FROM agent_log
        WHERE agent_name='analytics' AND action='fetch_metrics' AND client_id=901`)).rows[0].n;
      if (count > priorAnalytics) { cronCompleted = true; break; }
      await sleep(100);
    }
    assert.equal(cronCompleted, true,
      'cron success response alone must not be treated as agent completion');
    assert.equal((await request(port, '/login')).status, 200);
    const login = await request(port, '/login', 'POST',
      'email=admin%40synthetic.invalid&password=Synthetic-Pass-005d%21');
    if (process.env.PF_005E_TEST_DIAGNOSTICS === '1' && !login.cookie) {
      console.log({ loginStatus: login.status, loginBody: login.body.slice(0, 300), startup: output.slice(-3000) });
    }
    assert.equal(login.status, 302);
    assert.ok(login.cookie);
    assert.equal((await owner.query('SELECT count(*)::int AS n FROM session')).rows[0].n, 1);
    assert.equal((await request(port, '/command-deck', 'GET', '', login.cookie)).status, 200);
    const listed = await request(port, '/api/clients', 'GET', '', login.cookie);
    assert.equal(listed.status, 200, listed.body.slice(0, 300));
    const clients = JSON.parse(listed.body).clients;
    assert.ok(clients.length >= 2, 'synthetic preparation must provide two switchable tenants');
    const nextTenant = clients.find(row => Number(row.id) !== Number(JSON.parse(listed.body).active_client_id));
    const switched = await request(port, '/api/clients/active', 'POST',
      `client_id=${nextTenant.id}`, login.cookie);
    assert.equal(switched.status, 200, switched.body.slice(0, 300));
    assert.equal(JSON.parse(switched.body).active_client_id, Number(nextTenant.id));
    const afterSwitch = await request(port, '/api/clients', 'GET', '', login.cookie);
    assert.equal(JSON.parse(afterSwitch.body).active_client_id, Number(nextTenant.id));
    const created = await request(port, '/api/users', 'POST',
      `name=Synthetic+Manager&email=manager%40synthetic.invalid&password=SyntheticPass123%21&role=manager&client_id=${nextTenant.id}`,
      login.cookie);
    assert.equal(created.status, 201, created.body.slice(0, 300));
    const managerId = JSON.parse(created.body).id;
    const updated = await request(port, `/api/users/${managerId}`, 'PATCH',
      'name=Updated+Manager', login.cookie);
    assert.equal(updated.status, 200, updated.body.slice(0, 300));
    const prospect = await runtime.query(`INSERT INTO prospects
      (client_id, first_name, email, source, status)
      VALUES ($1, 'Synthetic', 'prospect@synthetic.invalid', 'test', 'cold')
      RETURNING id, client_id`, [nextTenant.id]);
    assert.equal(prospect.rows[0].client_id, Number(nextTenant.id));
    assert.equal((await runtime.query('SELECT count(*)::int AS n FROM prospects WHERE client_id=$1',
      [nextTenant.id])).rows[0].n, 1);
    const priorPreparedMode = process.env.PF_PREPARED_RUNTIME_SCHEMA;
    process.env.PF_PREPARED_RUNTIME_SCHEMA = '1';
    try {
      const missionStore = require('../packages/mission-engine/PostgresMissionStore');
      const amo = require('../services/acquisitionMissionPersistence');
      const knowledge = require('../services/acquisitionKnowledgePersistence');
      const outbound = require('../services/acquisitionMissionOutboundPersistence');
      const store = missionStore.createPostgresMissionStore(runtime);
      await store.create({ id: 'synthetic-mission-005e', tenantId: String(nextTenant.id),
        clientId: Number(nextTenant.id), type: 'research', status: 'queued',
        objectiveText: 'Synthetic no-execution test' });
      assert.equal((await store.get('synthetic-mission-005e')).tenantId, String(nextTenant.id));
      await amo.ensureAcquisitionMissionSchema(runtime);
      await amo.ensureExecutionAuditSchema(runtime);
      await knowledge.ensureAcquisitionKnowledgeSchema(runtime);
      await outbound.ensureOutboundExecutionSchema(runtime);
      await runtime.query(`INSERT INTO acquisition_missions
        (id, tenant_id, client_id, stage, status, objective)
        VALUES ('synthetic-amo-005e',$1,$2,'plan','queued','Synthetic no-execution test')`,
        [String(nextTenant.id), Number(nextTenant.id)]);
      assert.equal((await runtime.query(`SELECT count(*)::int AS n FROM acquisition_missions
        WHERE tenant_id=$1`, [String(nextTenant.id)])).rows[0].n, 1);
      await amo.persistExecutionAudit({ id: 'synthetic-audit-005e',
        transactionId: 'synthetic-audit-005e', missionId: 'synthetic-amo-005e',
        tenantId: String(nextTenant.id), commitStatus: 'rolled_back' }, runtime);
      assert.equal((await runtime.query(`SELECT count(*)::int AS n
        FROM acquisition_mission_execution_audit WHERE id='synthetic-audit-005e'`)).rows[0].n, 1);
      const spend = require('../utils/apiSpendControl');
      await spend.updateApiPolicy('google_places', { paused: true },
        { db: runtime, actor: 'operator' });
      await assert.rejects(spend.reserveApiCall({ provider: 'google_places',
        agentName: 'synthetic-test', tenantId: nextTenant.id,
        operation: 'no-network', estimatedUsd: 0.01,
        pricingBasis: 'synthetic' }, { db: runtime }),
      { code: 'api_provider_paused' });
      const objectives = require('../services/operatorObjectives');
      const objective = await objectives.createOperatorObjective({
        tenantId: 'synthetic-005g', scope: 'operator',
        title: 'Synthetic review objective',
        objectiveText: 'Verify restricted persistence only',
        createdBy: 'synthetic-admin',
      }, { pool: runtime });
      const updatedObjective = await objectives.updateOperatorObjective(
        objective.id, { tenantId: 'synthetic-005g', status: 'paused' },
        { pool: runtime });
      assert.equal(updatedObjective.status, 'paused');
      const social = require('../packages/capabilities/contentGeneration/SocialContentStore')
        .createPostgresSocialContentStore(runtime);
      await social.ensureSchema();
      const [draft] = await social.insertBatch([{
        tenantId: String(nextTenant.id), clientId: Number(nextTenant.id),
        platform: 'linkedin', label: 'Synthetic draft',
        body: 'Synthetic internal review only',
      }]);
      assert.equal((await social.listByTenant(String(nextTenant.id),
        Number(nextTenant.id))).some(row => row.id === draft.id), true);
      const organic = require('../packages/capabilities/paigeOrganicSocial/store')
        .createPostgresOrganicSocialStore(runtime);
      await organic.ensureSchema();
      const asset = await organic.upsertMediaAsset({
        clientId: Number(nextTenant.id), driveFileId: 'synthetic-005g-file',
        filename: 'synthetic.png', mediaKind: 'image',
      });
      assert.equal(asset.driveFileId, 'synthetic-005g-file');
      assert.equal((await runtime.query('SELECT count(*)::int AS n FROM post_analytics')).rows[0].n, 1);
      assert.equal((await runtime.query('SELECT count(*)::int AS n FROM content_performance_summary')).rows[0].n, 2);
      await runtime.query(`UPDATE companies SET last_review_check=NOW()
        WHERE client_id=901 AND id='90100000-0000-4000-8000-000000000001'`);
      const setter = await require('../utils/setterVisibility').recomputeSetterVisibility(runtime,
        { clientId: 901, reason: 'handoff', preserveOverrides: true });
      assert.equal(setter.evaluated, 1);
    } finally {
      if (priorPreparedMode === undefined) delete process.env.PF_PREPARED_RUNTIME_SCHEMA;
      else process.env.PF_PREPARED_RUNTIME_SCHEMA = priorPreparedMode;
    }
    let portal;
    for (let i = 0; i < 30; i++) {
      portal = await request(port, '/portal/anchor', 'GET', '', login.cookie);
      if (portal.status !== 503) break;
      await sleep(100);
    }
    assert.notEqual(portal.status, 503);
    for (let i = 0; i < 100; i++) {
      if (/phase: 'complete'|outcome: 'failed'/.test(output)) break;
      await sleep(100);
    }
    assert.match(output, /phase: 'complete'/,
      'all clients startup phases must finish under the restricted role');
    assert.doesNotMatch(output, /\[callDisposition\] init error/);
    assert.doesNotMatch(output, /permission denied for schema public|must be owner|prepared_schema_missing|\[startup\].*error/,
      'full startup must not silently tolerate schema failures');
    assert.doesNotMatch(output, /prepared_schema_missing|\[clients\] startup.*ensureClientArchitecture.*failed/);
    assert.doesNotMatch(output, /\[(closer|emailVerification|scoutUnenriched|scoutLock|icpScoring|lifecycle|scoutExpansion|placesAttribution|mira)\] init error|\[signal-v1\] schema init error|\[anchorPortal\] startup blocked/);
    if (process.env.PF_005E_TEST_DIAGNOSTICS === '1') {
      console.log(output.split('\n').filter(line => /error|blocked|failed|denied|\[clients\] startup/i.test(line)).slice(0, 60));
      console.log((output.match(/\[clients\] startup \{[\s\S]*?\}/g) || []).slice(0, 8));
    }
    assert.ok((await owner.query("SELECT count(*)::int AS n FROM pg_tables WHERE tablename LIKE 'living_workspace_%'")).rows[0].n >= 4);
    const stopped = new Promise(resolve => child.once('exit', resolve));
    child.kill('SIGTERM');
    await stopped;
    child = spawn(process.execPath, [path.join(root, 'server.js')],
      { cwd: root, env: serverEnv, stdio: ['ignore', 'pipe', 'pipe'] });
    for (const stream of [child.stdout, child.stderr]) {
      stream.on('data', chunk => { output = (output + chunk.toString()).slice(-16000); });
    }
    for (let i = 0; i < 40; i++) {
      try { if ((await request(port, '/healthz')).status === 200) break; } catch { /* restarting */ }
      await sleep(250);
    }
    assert.equal((await request(port, '/healthz')).status, 200);
    const continued = await request(port, '/api/clients', 'GET', '', login.cookie);
    assert.equal(continued.status, 200, continued.body.slice(0, 200));
    assert.equal(JSON.parse(continued.body).active_client_id, Number(nextTenant.id));
    assert.deepEqual(await publicSchemaShape(owner), beforeSchema,
    'prepared runtime and restart must not create schema objects');
    for (const [table, sequence] of [
      ['users', 'users_id_seq'],
      ['scout_queue', 'scout_queue_id_seq'],
      ['agent_run_health', 'agent_run_health_id_seq'],
    ]) {
      const last = Number((await owner.query(`SELECT last_value FROM ${sequence}`)).rows[0].last_value);
      const max = Number((await owner.query(`SELECT coalesce(max(id),0) AS max_id FROM ${table}`)).rows[0].max_id);
      assert.ok(last >= max, `${sequence} must not lag ${table}`);
    }
  });
