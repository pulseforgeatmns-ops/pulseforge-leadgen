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

test('005F prepared application startup, populated CRM and protected draft denial with a non-owner role',
  { timeout: 45000 }, async t => {
    assert.equal(fs.existsSync(path.join(root, '.env')), false);
    const pg = await startDisposablePostgres('005d-prepared-');
    const owner = new Pool({ connectionString: pg.connectionString });
    let runtime;
    let child;
    t.after(async () => {
      if (child && child.exitCode === null) {
        child.kill('SIGTERM');
        await Promise.race([new Promise(resolve => child.once('exit', resolve)), sleep(2500)]);
        if (child.exitCode === null) child.kill('SIGKILL');
      }
      if (runtime) await runtime.end();
      if (require.cache[require.resolve('../db')]) await require('../db').end();
      await owner.end();
      await pg.stop();
    });
    await owner.query(fs.readFileSync(path.join(root, 'test/fixtures/revenueBaseSchema.sql'), 'utf8'));
    await owner.query(fs.readFileSync(path.join(root,
      'migrations/2026-08-06-client-intelligence-engine.sql'), 'utf8'));
    // The revenue fixture intentionally has older key/type shapes. Supply
    // the current client shape and the unrelated scoped tables synthetically.
    await owner.query(`
      ALTER TABLE clients DROP COLUMN enabled_agents;
      CREATE SEQUENCE clients_id_seq OWNED BY clients.id;
      ALTER TABLE clients ALTER COLUMN id SET DEFAULT nextval('clients_id_seq');
      ALTER TABLE prospects ADD COLUMN status text;
      ALTER TABLE prospects ADD COLUMN source text;
      ALTER TABLE prospects ADD COLUMN assigned_ao_id integer;
      ALTER TABLE prospects ADD COLUMN do_not_contact boolean DEFAULT false;
      ALTER TABLE prospects ADD COLUMN linkedin_url text;
      CREATE TABLE pending_comments(id serial PRIMARY KEY);
      CREATE TABLE post_analytics(id serial PRIMARY KEY);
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
      PF_SCHEMA_PREPARATION_EXPECTED_ROLE: 'postgres' };
    assert.throws(() => execFileSync(process.execPath,
      [path.join(root, 'scripts/prepareRuntimeSchema005d.js')],
      { cwd: root, env: { ...ownerEnv, PF_SCHEMA_PREPARATION_EXPECTED_ROLE: 'wrong_owner' },
        encoding: 'utf8', stdio: 'pipe' }), /schema_preparation_role_mismatch/);
    const prepared = JSON.parse(execFileSync(process.execPath,
      [path.join(root, 'scripts/prepareRuntimeSchema005d.js')],
      { cwd: root, env: ownerEnv, encoding: 'utf8' }).trim().split('\n').at(-1));
    assert.equal(prepared.outcome, 'prepared');
    assert.equal((await owner.query(`SELECT count(*)::int AS n FROM prospects p
      JOIN companies c ON c.id=p.company_id AND c.client_id=p.client_id
      WHERE p.client_id=901 AND p.email='existing@synthetic.invalid'`)).rows[0].n, 1);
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
    ]);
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
    await owner.query(`
      CREATE ROLE lw_005d_runtime LOGIN;
      REVOKE CREATE ON SCHEMA public FROM PUBLIC;
      GRANT USAGE ON SCHEMA public TO lw_005d_runtime;
      GRANT SELECT,INSERT,UPDATE,DELETE ON ALL TABLES IN SCHEMA public TO lw_005d_runtime;
      GRANT USAGE,SELECT,UPDATE ON ALL SEQUENCES IN SCHEMA public TO lw_005d_runtime;
    `);
    for (const { tablename } of (await owner.query(`SELECT tablename FROM pg_tables
      WHERE schemaname='public' AND tablename LIKE 'living_workspace_%'`)).rows) {
      await owner.query(`REVOKE ALL ON public."${tablename}" FROM lw_005d_runtime`);
    }
    const runtimeUrl = pg.connectionString.replace('postgres@', 'lw_005d_runtime@');
    runtime = new Pool({ connectionString: runtimeUrl });
    assert.equal((await runtime.query("SELECT has_schema_privilege(current_user,'public','CREATE') AS allowed")).rows[0].allowed, false);
    const runtimeIdentity = (await runtime.query(`SELECT r.rolsuper, r.rolcreatedb,
      r.rolcreaterole, r.rolinherit FROM pg_roles r WHERE r.rolname=current_user`)).rows[0];
    assert.equal(runtimeIdentity.rolsuper, false);
    assert.equal(runtimeIdentity.rolcreatedb, false);
    assert.equal(runtimeIdentity.rolcreaterole, false);
    await assert.rejects(runtime.query('CREATE TABLE forbidden_005d(id int)'), { code: '42501' });
    await assert.rejects(runtime.query('ALTER TABLE users ADD COLUMN forbidden_005d text'), { code: '42501' });
    for (const statement of [
      'SELECT * FROM living_workspace_email_drafts',
      'INSERT INTO living_workspace_email_revisions (tenant_id) VALUES (1)',
      'INSERT INTO living_workspace_email_content_reviews (tenant_id) VALUES (1)',
      'SELECT * FROM living_workspace_gateway_claims',
      'SELECT * FROM living_workspace_gateway_public_keys',
      'ALTER TABLE living_workspace_email_revisions ADD COLUMN forbidden_005f text',
      'SET ROLE lw_migration_owner',
      'SET ROLE lw_gateway_runtime',
    ]) {
      await assert.rejects(runtime.query(statement), { code: '42501' }, statement);
    }
    const port = await freePort();
    child = spawn(process.execPath, [path.join(root, 'server.js')], { cwd: root,
      env: { ...ownerEnv, DATABASE_URL: runtimeUrl, PF_SCHEMA_PREPARATION_APPROVED: '0',
        PF_PREPARED_RUNTIME_SCHEMA: '1', PORT: String(port), PF_DISABLE_BACKGROUND_WORKERS: '1',
        SCOUT_LEVI_RESEARCH_ONLY_ENABLED: '0', MAX_RESEARCH_OBJECTIVE_WORKER_ENABLED: '0',
        SESSION_SECRET: 'synthetic-005d-session', ADMIN_EMAIL: 'admin@synthetic.invalid',
        ADMIN_PASSWORD: 'Synthetic-Pass-005d!', STRIPE_WEBHOOK_SECRET: 'whsec_synthetic_005d',
        STRIPE_SECRET_KEY: 'sk_test_synthetic005d' }, stdio: ['ignore', 'pipe', 'pipe'] });
    let output = '';
    for (const stream of [child.stdout, child.stderr]) {
      stream.on('data', chunk => { output = (output + chunk.toString()).slice(-16000); });
    }
    for (let i = 0; i < 40; i++) {
      try { if ((await request(port, '/healthz')).status === 200) break; } catch { /* starting */ }
      await sleep(250);
    }
    assert.equal((await request(port, '/healthz')).status, 200);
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
  });
