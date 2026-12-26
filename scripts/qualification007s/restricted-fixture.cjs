'use strict';
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const net = require('node:net');
const Module = require('node:module');
const { spawn, spawnSync } = require('node:child_process');
const root = fs.realpathSync(process.env.PF_007S_TARGET || path.join(__dirname, '../..', '..'));
const requireTarget = Module.createRequire(path.join(root, 'package.json'));
const { Pool } = requireTarget('pg');
const { createTrackedPostgresPool, closePostgresPool } = requireTarget('./test/helpers/closePostgresPool');
const { startDisposablePostgres } = requireTarget('./test/helpers/disposablePostgres');
const policy = requireTarget('./scripts/database/runtime-policy.cjs');
const operations = requireTarget('./scripts/database/runtime-role.cjs');
const port = () => new Promise((resolve, reject) => {
  const server = net.createServer(); server.once('error', reject);
  server.listen(0, '127.0.0.1', () => { const value = server.address().port; server.close(() => resolve(value)); });
});
function sharedFixture() {
  const filename = path.join(root, 'test/databaseRuntimePostgres.test.js');
  const source = fs.readFileSync(filename, 'utf8');
  const boundary = "\ntest('PostgreSQL 18 restricted application startup, permissions and durable objective lifecycle'";
  const index = source.indexOf(boundary);
  assert(index > 0 && source.indexOf(boundary, index + 1) === -1);
  // Export only existing fixture declarations before test registration.
  const fixtureModule = new Module(filename, module.parent);
  fixtureModule.filename = filename; fixtureModule.paths = Module._nodeModulePaths(path.dirname(filename));
  fixtureModule._compile(source.slice(0, index) + '\nmodule.exports={seed,initialize};\n', filename);
  return fixtureModule.exports;
}
function ownerCommand(url, script, args = [], extra = {}) {
  const result = spawnSync(process.execPath, ['--require', './scripts/qualification007e/loopback.cjs', script, ...args], {
    cwd: root, env: { PATH: process.env.PATH, NODE_ENV: 'test', DATABASE_URL: url, DATABASE_SSL: 'false',
      PF_DISABLE_BACKGROUND_WORKERS: '1', SCOUT_P0_QUEUE_ENABLED: 'false', SCOUT_P0_AUTONOMOUS_ENABLED: 'false',
      SESSION_SECRET: 'synthetic-007s-only', STRIPE_SECRET_KEY: 'sk_test_007s', STRIPE_WEBHOOK_SECRET: 'whsec_007s',
      ...extra }, encoding: 'utf8', timeout: 60000,
  });
  assert.equal(result.status, 0, result.stdout + result.stderr);
  return result.stdout;
}
async function create(t) {
  assert.equal(fs.existsSync(path.join(root, '.env')), false);
  const pg = await startDisposablePostgres('workspace007s-');
  let db, runtime, child, config, protectedTables;
  let output = '';
  t.after(async () => {
    try {
      if (child && child.exitCode === null && child.signalCode === null) {
        const stopped = new Promise(resolve => child.once('exit', resolve)); child.kill('SIGTERM');
        await Promise.race([stopped, new Promise(resolve => setTimeout(resolve, 3000))]);
        if (child.exitCode === null && child.signalCode === null) { child.kill('SIGKILL'); await stopped; }
      }
      if (runtime && child) {
        await policy.verifyRuntime(runtime, config);
        for (const table of protectedTables) await assert.rejects(runtime.query('SELECT * FROM "' + table + '"'), { code: '42501' });
        const queries = fs.readFileSync(path.join(process.env.PF_007S_EVIDENCE, 'runtime-queries.jsonl'), 'utf8').trim().split('\n').map(line => JSON.parse(line));
        assert(queries.length > 0, 'runtime SQL observer must capture actual queries');
        assert.equal(queries.filter(entry => entry.ddl).length, 0, 'runtime issues no DDL');
        assert.doesNotMatch(output, /Unexpected external transport/);
        fs.writeFileSync(path.join(process.env.PF_007S_EVIDENCE, 'restricted-result.json'), JSON.stringify({
          runtimeRole: policy.ROLE, prepared: true, protectedDenialsBefore: protectedTables.length,
          protectedDenialsAfter: protectedTables.length, statements: queries.length, runtimeDdl: 0,
        }, null, 2));
      }
    } finally {
      try {
        if (runtime) await closePostgresPool(runtime);
        if (db) await closePostgresPool(db);
      } finally { await pg.stop(); }
      let active = false;
      try {
        const stat = fs.readFileSync(`/proc/${pg.postmasterPid}/stat`, 'utf8');
        const state = stat.slice(stat.lastIndexOf(') ') + 2, stat.lastIndexOf(') ') + 3);
        active = !['Z', 'X'].includes(state);
      } catch (error) { if (error.code !== 'ENOENT') throw error; }
      assert.equal(active, false, 'disposable PostgreSQL postmaster must be stopped');
      if (process.env.PF_007S_EVIDENCE) fs.writeFileSync(path.join(process.env.PF_007S_EVIDENCE, 'cleanup.json'), JSON.stringify({
        appStopped: !child || child.exitCode !== null || child.signalCode !== null,
        runtimePoolClosed: !runtime || runtime.ended, ownerPoolClosed: !db || db.ended, postgresActive: active,
      }, null, 2));
    }
  });
  const bootstrap = new Pool({ connectionString: pg.connectionString });
  try {
    await bootstrap.query('CREATE ROLE fixture_owner LOGIN NOSUPERUSER CREATEDB CREATEROLE');
    await bootstrap.query('CREATE DATABASE runtime_fixture OWNER fixture_owner');
  } finally { await bootstrap.end(); }
  const url = new URL(pg.connectionString); url.username = 'fixture_owner'; url.pathname = '/runtime_fixture';
  const ownerUrl = url.href;
  db = createTrackedPostgresPool({ connectionString: ownerUrl, max: 5 });
  const shared = sharedFixture();
  await shared.seed(db);
  await requireTarget('./test/helpers/runtimeCompatibility.cjs').prerequisites(db);
  shared.initialize(ownerUrl);
  const F = requireTarget('./test/helpers/maxObjectiveGraphFixtures');
  for (const name of ['state-ingestion', 'decision-execution']) {
    await db.query(F.MIG('2026-10-05-max-reliability-' + name + '.sql'));
  }
  // Additional columns from the same runtime test's populated fixture setup.
  await db.query(`ALTER TABLE agent_log ADD COLUMN IF NOT EXISTS error_msg text,
    ADD COLUMN IF NOT EXISTS prospect_id uuid, ADD COLUMN IF NOT EXISTS agent_name text,
    ADD COLUMN IF NOT EXISTS action text, ADD COLUMN IF NOT EXISTS payload jsonb,
    ADD COLUMN IF NOT EXISTS status text, ADD COLUMN IF NOT EXISTS ran_at timestamptz;
    ALTER TABLE prospects ADD COLUMN IF NOT EXISTS updated_at timestamptz,
      ADD COLUMN IF NOT EXISTS employee_count_estimate integer,
      ADD COLUMN IF NOT EXISTS vertical text, ADD COLUMN IF NOT EXISTS discovery_method text,
      ADD COLUMN IF NOT EXISTS website_url text, ADD COLUMN IF NOT EXISTS linkedin_url text;
    ALTER TABLE companies ADD COLUMN IF NOT EXISTS domain text,
      ADD COLUMN IF NOT EXISTS updated_at timestamptz, ADD COLUMN IF NOT EXISTS created_at timestamptz,
      ADD COLUMN IF NOT EXISTS industry text, ADD COLUMN IF NOT EXISTS location text,
      ADD COLUMN IF NOT EXISTS size text;
    -- Source-backed 005T open-signal prerequisite; empty, synthetic fixture only.
    CREATE TABLE email_events(id integer PRIMARY KEY,client_id integer,
      prospect_id uuid,event_at timestamptz,event_type text,brevo_message_id text);`);
  const preparation = ownerCommand(ownerUrl, 'scripts/prepareRuntimeSchema005d.js', [], {
    PF_SCHEMA_PREPARATION_APPROVED: '1', PF_SCHEMA_PREPARATION_EXPECTED_ROLE: 'fixture_owner',
    PF_SCHEMA_PREPARATION_SOURCE_REVISION: '14647b93246c087cde707082ebe0621ed077a1f2',
  });
  if (process.env.PF_007S_EVIDENCE) fs.writeFileSync(path.join(process.env.PF_007S_EVIDENCE, 'owner-preparation.jsonl'), preparation);
  await db.query(`ALTER TABLE companies ADD COLUMN IF NOT EXISTS client_id integer;
    ALTER TABLE prospects ADD COLUMN IF NOT EXISTS setter_visible boolean DEFAULT false;
    REVOKE EXECUTE ON FUNCTION max_p005_effective_task_id(text,uuid) FROM PUBLIC;
    INSERT INTO clients(id,name,slug) VALUES (1,'Synthetic Operator','synthetic-one'),(10,'Synthetic Tenant','synthetic-ten')
      ON CONFLICT(id) DO UPDATE SET name=EXCLUDED.name;
    UPDATE clients SET active=true,operator_switchable=true WHERE id IN (1,10);
    INSERT INTO companies(id,client_id,name) VALUES
      ('10000000-0000-4000-8000-000000000001',1,'Synthetic Company One'),
      ('10000000-0000-4000-8000-000000000010',10,'Synthetic Company Ten');
    INSERT INTO prospects(id,client_id,company_id,first_name,last_name,email,status,setter_status)
      VALUES ('20000000-0000-4000-8000-000000000001',1,'10000000-0000-4000-8000-000000000001','Ada','One','ada@synthetic.invalid','warm','follow_up'),
      ('20000000-0000-4000-8000-000000000010',10,'10000000-0000-4000-8000-000000000010','Ben','Ten','ben@synthetic.invalid','warm','follow_up');
    INSERT INTO acquisition_missions(id,tenant_id,client_id,stage,status,objective,title)
      VALUES ('synthetic-mission-1','1',1,'discover','running','Synthetic mission one','Synthetic mission one'),
      ('synthetic-mission-10','10',10,'discover','running','Synthetic mission ten','Synthetic mission ten');
    INSERT INTO operator_objectives(id,tenant_id,scope,client_id,title,objective_text,status)
      VALUES ('30000000-0000-4000-8000-000000000001','1','client',1,'Synthetic Objective One','Synthetic objective one','active'),
      ('30000000-0000-4000-8000-000000000010','10','client',10,'Synthetic Objective Ten','Synthetic objective ten','active');`);
  const password = await requireTarget('bcryptjs').hash('Synthetic-Pass-007r!', 4);
  await db.query(`INSERT INTO users(id,name,email,role,client_id,password_hash,active,email_verified)
    VALUES(73,'Synthetic Operator','admin@synthetic.invalid','admin',1,$1,true,true)
    ON CONFLICT(id) DO UPDATE SET email=EXCLUDED.email,password_hash=EXCLUDED.password_hash,client_id=1,active=true,email_verified=true`, [password]);
  // Established 004Y installation order and role boundaries, with no grant to
  // the ordinary pulseforge_runtime identity on any protected object.
  const migration = name => fs.readFileSync(path.join(root, 'migrations', name), 'utf8');
  await db.query(migration('2026-12-14-living-workspace-governed-drafts.sql'));
  await db.query(`CREATE ROLE lw_migration_owner NOLOGIN;
    CREATE ROLE lw_gateway_runtime LOGIN;
    CREATE ROLE lw_app_runtime NOLOGIN;
    CREATE ROLE lw_gateway_key_admin LOGIN;
    CREATE ROLE lw_challenge_runtime LOGIN;
    GRANT lw_migration_owner TO fixture_owner;
    GRANT USAGE,CREATE ON SCHEMA public TO lw_migration_owner;
    GRANT SELECT ON clients,users,companies,prospects,acquisition_missions TO lw_migration_owner WITH GRANT OPTION;
    GRANT UPDATE ON companies,prospects,"session" TO lw_migration_owner;
    GRANT SELECT ON "session" TO lw_migration_owner;
    ALTER TABLE living_workspace_email_drafts OWNER TO lw_migration_owner;
    ALTER TABLE living_workspace_email_revisions OWNER TO lw_migration_owner;
    ALTER TABLE living_workspace_email_content_reviews OWNER TO lw_migration_owner;
    ALTER TABLE living_workspace_email_audit OWNER TO lw_migration_owner;`);
  const migrationClient = await db.connect();
  try {
    await migrationClient.query('SET ROLE lw_migration_owner');
    for (const name of ['2026-12-15-living-workspace-gateway-authority.sql',
      '2026-12-16-living-workspace-gateway-session-snapshot.sql', '2026-12-17-living-workspace-review-challenges.sql']) {
      await migrationClient.query(migration(name));
    }
  } finally { await migrationClient.query('RESET ROLE'); migrationClient.release(); }
  const installer = await db.connect();
  try {
    await operations.provision(installer, 'runtime_fixture', true);
    await installer.query('ALTER ROLE pulseforge_runtime LOGIN');
    await operations.installEmmettMarker(installer, 'runtime_fixture');
  } finally { installer.release(); }
  url.username = policy.ROLE;
  runtime = createTrackedPostgresPool({ connectionString: url.href, max: 2 });
  const appPort = await port();
  config = { PATH: process.env.PATH, DATABASE_URL: url.href, DATABASE_SSL: 'false', NODE_ENV: 'test', PORT: String(appPort),
    PF_DB_RUNTIME_ROLE: policy.ROLE, PF_PREPARED_RUNTIME_SCHEMA: '1', PF_DISABLE_BACKGROUND_WORKERS: '1',
    SCOUT_P0_QUEUE_ENABLED: 'false', SCOUT_P0_AUTONOMOUS_ENABLED: 'false', SCOUT_LEVI_RESEARCH_ONLY_ENABLED: '0',
    MAX_RESEARCH_OBJECTIVE_WORKER_ENABLED: '0', SESSION_SECRET: 'synthetic-workspace-007s',
    STRIPE_SECRET_KEY: 'sk_test_007s', STRIPE_WEBHOOK_SECRET: 'whsec_007s' };
  await policy.verifyRuntime(runtime, config);
  const identity = (await runtime.query(`SELECT current_user AS role,session_user AS login,
    has_schema_privilege(current_user,'public','CREATE') AS can_create`)).rows[0];
  assert.deepEqual(identity, { role: policy.ROLE, login: policy.ROLE, can_create: false });
  protectedTables = (await db.query(`SELECT tablename FROM pg_tables WHERE schemaname='public'
    AND tablename LIKE 'living_workspace_%' ORDER BY tablename`)).rows.map(row => row.tablename);
  assert.equal(protectedTables.length, 10);
  for (const table of protectedTables) {
    await assert.rejects(runtime.query('SELECT * FROM "' + table + '"'), { code: '42501' });
  }
  if (process.env.PF_007S_EVIDENCE) {
    fs.writeFileSync(path.join(process.env.PF_007S_EVIDENCE, 'restricted-identity.json'), JSON.stringify({ identity, protectedTables }, null, 2));
    fs.writeFileSync(path.join(process.env.PF_007S_EVIDENCE, 'runtime-queries.jsonl'), '');
  }
  child = spawn(process.execPath, ['--require', './scripts/qualification007e/loopback.cjs',
    '--require', path.join(__dirname, 'observe-runtime.cjs'), 'scripts/database/start-runtime.cjs'], {
    cwd: root, env: { ...config, PF_007S_EVIDENCE: process.env.PF_007S_EVIDENCE }, stdio: ['ignore', 'pipe', 'pipe'],
  });
  for (const stream of [child.stdout, child.stderr]) stream.on('data', chunk => { output = (output + chunk).slice(-40000); });
  const origin = `http://127.0.0.1:${appPort}`;
  let ready = false;
  for (let attempt = 0; attempt < 150; attempt++) {
    if (child.exitCode !== null) throw new Error('restricted application exited: ' + output);
    try { if ((await fetch(origin + '/healthz')).status === 200) { ready = true; break; } } catch {}
    await new Promise(resolve => setTimeout(resolve, 100));
  }
  if (process.env.PF_007S_EVIDENCE) fs.writeFileSync(path.join(process.env.PF_007S_EVIDENCE, 'restricted-startup.log'), output);
  assert(ready, 'restricted/prepared six-phase startup: ' + output);
  const phases = [...output.matchAll(/phase: '([^']+)',\s*outcome: '([^']+)'/g)].map(match => [match[1], match[2]]);
  assert.deepEqual(phases, [...requireTarget('./utils/clientsStartup').PHASES, 'complete'].map(phase => [phase, 'succeeded']));
  return { db, runtime, origin, version: pg.serverVersion, output: () => output };
}
module.exports = { create };
