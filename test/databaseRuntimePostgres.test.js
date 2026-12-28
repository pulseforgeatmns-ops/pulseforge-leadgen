'use strict';

const assert = require('node:assert/strict');
const { test } = require('node:test');
const { Pool } = require('pg');
const { spawn, spawnSync } = require('node:child_process');
const { once } = require('node:events');
const { randomBytes } = require('node:crypto');
const path = require('node:path');
const F = require('./helpers/maxObjectiveGraphFixtures');
const { startDisposablePostgres } = require('./helpers/disposablePostgres');
const { ROLE, verifyRuntime } = require('../scripts/database/runtime-policy.cjs');
const { provision } = require('../scripts/database/runtime-role.cjs');
const root = path.resolve(__dirname, '..');
const compatibility = require('./helpers/runtimeCompatibility.cjs');
const fixturePassword = randomBytes(18).toString('hex');

async function seed(owner) {
  for (const name of [...F.BASE, F.C1, F.C2, F.D1]) await owner.query(F.MIG(name));
  await owner.query(`
    CREATE TABLE prospects(id uuid PRIMARY KEY DEFAULT gen_random_uuid(),client_id int,
      callback_at timestamptz,assigned_ao_id int,company_id uuid,email text,phone text,website text,source text,is_synthetic boolean DEFAULT false,
      icp_score numeric,status text,service_area_match text,do_not_contact boolean DEFAULT false,
      ao_outreach_review_required boolean DEFAULT false,created_at timestamptz DEFAULT now(),
      acquisition_metadata jsonb, UNIQUE(client_id,id));
    CREATE TABLE companies(id uuid PRIMARY KEY DEFAULT gen_random_uuid(),name text,website text);
    CREATE TABLE touchpoints(id serial PRIMARY KEY, action_type text,outcome text,external_ref text,created_at timestamptz DEFAULT now());
    CREATE TABLE agent_log(id serial PRIMARY KEY);
    CREATE TABLE pending_comments(id serial PRIMARY KEY);
    CREATE TABLE post_analytics(id serial PRIMARY KEY);
    CREATE TABLE activity_log(id serial PRIMARY KEY);
    CREATE TABLE session(sid varchar PRIMARY KEY, sess json NOT NULL, expire timestamp NOT NULL);
    CREATE TABLE cie_interview_sessions(id text PRIMARY KEY, client_id int, status text, interview_state jsonb);
    CREATE TABLE scout_research_only_cycles(grant_id text,cycle_number int,tenant_id text,cycle_id text UNIQUE,state text,PRIMARY KEY(grant_id,cycle_number));
    CREATE TABLE scout_research_google_spend(id serial PRIMARY KEY,tenant_id text,grant_id text,cycle_number int,reserved_usd_micros int,state text);
    CREATE TABLE anchor_email_recovery_control(singleton boolean PRIMARY KEY CHECK(singleton), maintenance_armed boolean, manifest jsonb);
    INSERT INTO anchor_email_recovery_control VALUES(true,true,NULL);
    CREATE FUNCTION anchor_recovery_immutable() RETURNS trigger LANGUAGE plpgsql AS $$
      BEGIN RAISE EXCEPTION 'anchor_recovery_permanent_record'; END $$;
    CREATE TABLE anchor_email_quarantines(id text, tenant_id text, decision_hash text);
    INSERT INTO anchor_email_quarantines(id,tenant_id) VALUES ('unknown-hold','10'), ('mailbox-hold','10');
    CREATE TABLE emmett_governor_acks(id text PRIMARY KEY, payload jsonb);
    CREATE TABLE admin_only(id serial PRIMARY KEY);
  `);
  for (const ddl of require('../services/anchorEmailRecoveryRetirement').DDL) await owner.query(ddl);
  const evidence = {version:1,tenantId:'10',approvalRef:'fixture',operatorId:'op',controlArmed:true,
    controlManifestNull:true,unresolvedBlocking:0};
  const hash = require('../packages/acquisition-mission/DailyOutboundPolicy').hash(evidence);
  await owner.query("INSERT INTO anchor_email_recovery_retirements(id,tenant_id,approval_ref,operator_id,evidence,decision_hash) VALUES($1,'10','fixture','op',$2,$3)", ['retirement_'+hash,evidence,hash]);
}

function env(url) {
  return {PATH:process.env.PATH, NODE_ENV:'test', DATABASE_URL:url, DATABASE_SSL:'false',
    PF_DISABLE_BACKGROUND_WORKERS:'1', SESSION_SECRET:fixturePassword, STRIPE_SECRET_KEY:'sk_test_synthetic', STRIPE_WEBHOOK_SECRET:'whsec_synthetic', DOTENV_CONFIG_QUIET:'true'};
}

function initialize(url) {
  const res = spawnSync(process.execPath,['-r','./test/helpers/denyExternalProviders.cjs',
    'scripts/database/runtime-role.cjs','--initialize','runtime_fixture'], {cwd:root,env:env(url),encoding:'utf8',timeout:40000});
  assert.equal(res.status,0, res.stderr + res.stdout);
}

async function start(config) {
  const child = spawn(process.execPath, ['-r','./test/helpers/runtimeServer.cjs','scripts/database/start-runtime.cjs'], {
    cwd: root, env: config, stdio: ['ignore','pipe','pipe','ipc'],
  });
  let logs = '';
  for (const stream of [child.stdout,child.stderr]) stream.on('data', b => { logs += b; });
  const exited = once(child,'exit');
  const result = await Promise.race([once(child,'message'), exited.then(() => null)]);
  assert.ok(result,logs);
  const [port] = result;
  return {
    request: (resource,headers = {},body) => new Promise((resolve,reject) => {
      const req = require('node:http').request({host:'127.0.0.1', port, path:resource,
        method:body ? 'POST':'GET',headers,agent:false}, res => {
        let text='';
        res.on('data',chunk => {text+=chunk;});
        res.on('end',()=>resolve({status:res.statusCode,headers:res.headers,text}));
      });
      req.on('error',reject);
      req.end(body);
    }),
    async stop() {
      child.kill('SIGTERM');
      await exited;
      assert.doesNotMatch(logs,/unexpected external|permission denied|startup blocked|init error|startup.*failed|setter schema error|worker started|correction error/i);
    }
  };
}

async function loginAcrossRestart(config) {
  let app=await start(config);
  let cookie;
  try {
    assert.equal((await app.request('/healthz')).status,200);
    const response = await app.request('/login',{'content-type':'application/x-www-form-urlencoded'},
      new URLSearchParams({email:'runtime@example.test',password:fixturePassword,remember:'on'}).toString());
    assert.equal(response.status,302,response.text);
    assert.equal(response.headers.location,'/command-deck');
    cookie=response.headers['set-cookie'][0].split(';')[0];
    assert.equal((await app.request('/dashboard',{cookie})).status,200);
  } finally { await app.stop(); }
  app=await start(config);
  try {
    const result = await app.request('/api/me',{cookie});
    assert.equal(result.status,200,result.text);
    assert.equal(JSON.parse(result.text).user.id,73);
  } finally { await app.stop(); }
}

async function objectiveChecks(pool, reader) {
  Object.assign(process.env, {MAX_AUTONOMOUS_OBJECTIVES:'true',MAX_DURABLE_TASKS:'true',
    MAX_OBJECTIVE_DRIVER:'true',MAX_OBJECTIVE_VERIFIERS:'true',MAX_OBJECTIVE_AUTHORITY_USER_IDS:'73'});
  const {createDurableExecutionOwnership} = require('../services/maxReliability/durableExecutionOwnership');
  const {createOperatorObjective} = require('../services/operatorObjectives');
  const C = require('../packages/max/objectiveOrchestration/ObjectiveContract');
  const A = require('../packages/max/objectiveOrchestration/ObjectiveTaskAdmission');
  const {createMaxObjectiveDriver} = require('../services/maxReliability/maxObjectiveDriver');
  const {scoutExecutors} = require('../services/maxReliability/scoutObjectiveExecutors');
  const {runObjectiveRecovery} = require('../services/maxReliability/objectiveRecovery');
  const tenantId='10';
  const tasks=createDurableExecutionOwnership(pool);
  async function admit(contract, title) {
    const objective=await createOperatorObjective({tenantId,scope:'operator',title,objectiveText:'Find durable leads.',
      context:{geography:['Manchester NH'],segments:['law_firm']}},{pool,
        operatorContextOpts:{store:require('../services/operatorContext').createMemoryStore(),
          listMissions:async()=>[],loadOutcomes:async()=>[],objectiveOpts:{pool},cieOpts:{pool}}});
    const {task} = await tasks.accept(C.rootTaskInput({tenantId,objective,contract}));
    const input={tenantId,rootTaskId:task.id,actor:{id:73,authorizedTenantId:'10'}};
    const result=await A.admitObjectiveTasks(input,{pool,env:process.env});
    assert.ok(result.admitted,JSON.stringify(result));
    return task.id;
  }
  const rootTaskId=await admit(F.contract(),'Runtime acceptance');
  let calls=0;
  const executors=scoutExecutors({discover:async()=>{
    calls++;
    const {rows} = await pool.query(`INSERT INTO prospects (client_id,email,phone,website,source,icp_score,status,service_area_match,do_not_contact)
      VALUES (10,'fixture@example.test','603-555-0100','fixture.test','places',84,'cold','manchester',false) RETURNING id`);
    return {prospectIds:rows.map(r=>r.id),provenance:'controlled_test_provider'};
  }});
  const driver=()=>createMaxObjectiveDriver({pool,verificationReaderPool:reader,executors,
    options:{tenantIds:[tenantId],maxTasksPerTick:1}});
  assert.equal((await driver().tick()).claimed,1);
  const second=driver();
  for(let i=0;i<5;i++) await second.tick();
  const plan=async id=>runObjectiveRecovery(reader,{tenantId,rootTaskId:id,mode:'plan'});
  const recovered=await plan(rootTaskId);
  assert.equal(recovered.status.achieved,true,JSON.stringify(recovered.status.steps));
  assert.equal(recovered.applied,false);
  assert.equal(calls,1);
  const {rows:steps}=await pool.query(`SELECT specialist,state,fence_epoch FROM max_durable_execution_tasks
    WHERE parent_task_id=$1 ORDER BY specialist`,[rootTaskId]);
  assert.deepEqual(steps.map(s=>s.specialist),['max_objective_verifier','scout','scout']);
  assert.ok(steps.every(s=>s.state==='completed' && +s.fence_epoch===1));
  assert.equal((await reader.query('SELECT count(*) FROM max_external_action_claims')).rows[0].count,'0');
  await assert.rejects(runObjectiveRecovery(reader,{tenantId:'11',rootTaskId}),F.code('recovery_objective_not_found'));

  const rc = require('../services/maxReliability/researchObjectiveContract').buildResearchObjectiveContract();
  const research=await admit(rc,'Accounting only');
  await pool.query("INSERT INTO scout_research_only_cycles VALUES ('fixture',1,'10',$1,'completed')",['obj:'+research+':1']);
  await pool.query(`INSERT INTO scout_research_google_spend(tenant_id,grant_id,cycle_number,reserved_usd_micros,state)
    SELECT '10','fixture',1,CASE WHEN i<=54 THEN 25000 ELSE 50000 END,
    CASE WHEN i=57 THEN 'reserved' WHEN i=56 THEN 'uncertain' ELSE 'ok' END FROM generate_series(1,57) i`);
  const budget=(await plan(research)).status.budget;
  assert.deepEqual([budget.usd.used,budget.usd.remaining,budget.calls.used,budget.calls.remaining],['1.5','8.5','57','343']);
  const claim=await tasks.claimTask({tenantId, taskId:(await plan(research)).status.stepStates.find(s=>s.stepId==='observe').taskId,ownerToken:'fixture-owner'});
  assert.ok(claim);
  await assert.rejects(tasks.heartbeat({tenantId,taskId:claim.id,ownershipToken:claim.ownershipToken,fenceEpoch:Number(claim.fenceEpoch)+1,leaseMs:1000}),F.code('durable_task_fenced'));
  await tasks.heartbeat({tenantId,taskId:claim.id,ownershipToken:claim.ownershipToken,fenceEpoch:claim.fenceEpoch,leaseMs:1000});
}

test('PostgreSQL 18 restricted application startup, permissions and durable objective lifecycle', {timeout:120000}, async t => {
  const pg = await startDisposablePostgres('pf-runtime-');
  let runtime, owner;
  t.after(async () => {
    try { await Promise.all([runtime?.end(), owner?.end()]); } finally { await pg.stop(); }
  });
  const bootstrap = new Pool({connectionString:pg.connectionString});
  try {
    await bootstrap.query('CREATE ROLE fixture_owner LOGIN NOSUPERUSER CREATEDB CREATEROLE');
    await bootstrap.query('CREATE DATABASE runtime_fixture OWNER fixture_owner');
  } finally { await bootstrap.end(); }
  const url = new URL(pg.connectionString);
  url.username = 'fixture_owner';
  url.pathname = '/runtime_fixture';
  const ownerUrl = url.href;
  owner = new Pool({connectionString:ownerUrl, max:1});
  url.username = ROLE;
  runtime = new Pool({connectionString:url.href});
  assert.equal(Number(pg.serverMajor),18);
  await seed(owner);
  await compatibility.prerequisites(owner);
  await t.test('offline plan keeps PUBLIC findings without a runtime role or initialized memory',()=>{
    const plan=spawnSync(process.execPath,['scripts/database/runtime-role.cjs','--plan','runtime_fixture'],
      {cwd:root,env:{...env(ownerUrl),PGOPTIONS:'-c default_transaction_read_only=on'},encoding:'utf8',timeout:15000});
    assert.equal(plan.status,2,plan.stderr);
    const summary=spawnSync(process.execPath,['scripts/database/runtime-summary.cjs'],
      {cwd:root,env:{PATH:process.env.PATH},input:plan.stdout,encoding:'utf8',timeout:10000});
    assert.equal(summary.status,0);
    assert.doesNotMatch(summary.stdout,/fixture_owner|admin_only|postgresql:|postgres:|example\.invalid/);
    const clean=JSON.parse(summary.stdout);
    assert.ok(clean.publicGrants['otherDatabase.CONNECT']>0);
    assert.ok(clean.missingRequired.includes('max_conversation_memory'));
    assert.equal(clean.planSha256.length,64);
    const report=JSON.parse(plan.stdout);
    assert.equal(report.applied,false);
    assert.equal(report.catalog.identity.read_only,'on');
    assert.equal(report.catalog.identity.role_exists,false);
    assert.ok(report.missingRequired.includes('max_conversation_memory'));
    assert.ok(report.catalog.access.some(a=>a.kind==='otherDatabase'&&a.rights.includes('CONNECT')));
    assert.ok(report.blockers.some(b=>b.includes('Verifier status')));
  });
  initialize(ownerUrl);
  for (const name of ['state-ingestion', 'decision-execution']) {
    await owner.query(F.MIG('2026-10-05-max-reliability-' + name + '.sql'));
  }
  const previousEnv = { ...process.env };
  t.after(() => { process.env = previousEnv; });
  process.env = { ...env(url.href), PROSPEO_ENABLED:'true', PROSPEO_API_KEY:'synthetic', HUNTER_API_KEY:'synthetic' };
  await require('../utils/prospeoBreaker').ensureUsageTable(owner);
  await require('../services/acquisitionMissionPersistence').ensureAcquisitionMissionSchema(owner);
  const events = F.MIG('2026-07-15-max-prospect-orchestration-v1.sql');
  await owner.query(events.slice(events.indexOf('ALTER TABLE clients'),events.indexOf('ALTER TABLE prospects')));
  await owner.query(events.slice(events.indexOf('CREATE TABLE IF NOT EXISTS prospect_signal_events'),events.indexOf('CREATE TABLE IF NOT EXISTS max_decisions')));
  await require('../utils/businessNameShort').ensureBusinessNameShortColumns(owner);
  await owner.query(`ALTER TABLE companies ADD COLUMN IF NOT EXISTS domain text,
      ADD COLUMN IF NOT EXISTS updated_at timestamptz, ADD COLUMN IF NOT EXISTS created_at timestamptz,
      ADD COLUMN IF NOT EXISTS industry text, ADD COLUMN IF NOT EXISTS location text, ADD COLUMN IF NOT EXISTS size text;
    ALTER TABLE prospects ADD COLUMN IF NOT EXISTS employee_count_estimate integer;
    ALTER TABLE prospects ADD COLUMN IF NOT EXISTS vertical text, ADD COLUMN IF NOT EXISTS discovery_method text, ADD COLUMN IF NOT EXISTS website_url text;
    CREATE UNIQUE INDEX fixture_email_key ON prospects(email);
    ALTER TABLE agent_log ADD COLUMN IF NOT EXISTS error_msg text;
    ALTER TABLE prospects ADD COLUMN IF NOT EXISTS updated_at timestamptz;
    ALTER TABLE agent_log ADD COLUMN IF NOT EXISTS prospect_id uuid, ADD COLUMN IF NOT EXISTS agent_name text,
      ADD COLUMN IF NOT EXISTS action text, ADD COLUMN IF NOT EXISTS payload jsonb,
      ADD COLUMN IF NOT EXISTS status text, ADD COLUMN IF NOT EXISTS ran_at timestamptz`);
  await require('../utils/tieredEnrichmentSchema').ensureTieredEnrichmentSchema(owner, {ownerPreparation:true});
  await owner.query('REVOKE EXECUTE ON FUNCTION max_p005_effective_task_id(text,uuid) FROM PUBLIC');
  const db = await owner.connect();
  try {
    await assert.rejects(provision(db,'wrong_target',true), /Wrong target/);
    await t.test('prospective role and PUBLIC privileges across catalogs',()=>compatibility.publicChecks(db));
    const plan=await provision(db,'runtime_fixture');
    assert.equal(plan.create,ROLE);
    assert.deepEqual(plan.blockers,[]);
    assert.ok(plan.changes.some(x=>x.type==='FUNCTION'));
    assert.equal((await db.query('SELECT FROM pg_roles WHERE rolname=$1',[ROLE])).rowCount,0);
    await provision(db,'runtime_fixture',true);
    assert.equal((await db.query('SELECT rolcanlogin FROM pg_roles WHERE rolname=$1',[ROLE])).rows[0].rolcanlogin,false);
    await db.query('ALTER ROLE pulseforge_runtime LOGIN');
    assert.deepEqual((await provision(db,'runtime_fixture',true)).changes,[]);
  } finally { db.release(); }
  const config = {...env(url.href), PF_DB_RUNTIME_ROLE:ROLE};
  process.env = { ...process.env, ...config };
  await verifyRuntime(runtime, config);
  await assert.rejects(verifyRuntime(owner,config));
  await assert.rejects(verifyRuntime(runtime,{...config,ADMIN_DATABASE_URL:'reject'}));
  await owner.query("INSERT INTO users (id,name,email,role,client_id,password_hash,active,email_verified) VALUES (73,'fixture','runtime@example.test','admin',10,$1,true,true)",[await require('bcryptjs').hash(fixturePassword,4)]);
  await t.test('runtime refuses membership, schema drift, broad grants and owner credentials', async()=>{
    await owner.query('ALTER TABLE anchor_email_recovery_retirements DISABLE TRIGGER anchor_retirement_permanent');
    await assert.rejects(verifyRuntime(runtime,config),/immutable row guards/);
    await owner.query('ALTER TABLE anchor_email_recovery_retirements ENABLE TRIGGER anchor_retirement_permanent');
    await owner.query('CREATE ROLE restricted_fixture_group; GRANT restricted_fixture_group TO pulseforge_runtime');
    await assert.rejects(verifyRuntime(runtime,config),/privileged/);
    const inspector=await owner.connect();
    try {
      const report=await provision(inspector,'runtime_fixture');
      assert.ok(report.catalog.memberships.some(m=>m.granted_role==='restricted_fixture_group'));
      assert.ok(report.blockers.some(x=>x.includes('privileged')));
    } finally { inspector.release(); }
    await owner.query('REVOKE restricted_fixture_group FROM pulseforge_runtime');
    await owner.query('GRANT TRUNCATE ON users TO pulseforge_runtime');
    await assert.rejects(verifyRuntime(runtime,config),/Unexpected existing privilege/);
    await owner.query('REVOKE TRUNCATE ON users FROM pulseforge_runtime');
    await owner.query('REVOKE INSERT ON session FROM pulseforge_runtime');
    await assert.rejects(verifyRuntime(runtime,config),/Unprovisioned/);
    await owner.query('GRANT INSERT ON session TO pulseforge_runtime');
    await assert.rejects(verifyRuntime(runtime,{...config,DATABASE_URL:pg.connectionString}));
    await verifyRuntime(runtime,config);
  });
  await t.test('standalone credential and post-cutover checks are read-only and reject control drift',()=>{
    const release='a'.repeat(40);
    const frozen={...config, RENDER_GIT_COMMIT:release, MAX_DURABLE_TASKS:'true', MAX_AUTONOMOUS_OBJECTIVES:'true',
      MAX_OBJECTIVE_DRIVER:'true', MAX_OBJECTIVE_VERIFIERS:'true', MAX_RESEARCH_OBJECTIVE_WORKER_ENABLED:'true',
      ANCHOR_EMAIL_RECOVERY_MAINTENANCE:'false',ANCHOR_GOVERNED_PREPARATION_ENABLED:'false',
      SCOUT_ANCHOR_DISCOVERY_MEMORY_ENABLED:'true', ANCHOR_MAX_OUTBOUND_CONTROL_ENABLED:'false',
      ANCHOR_RESEARCH_PROVIDERS_PAUSED:'true', SCOUT_RESEARCH_ONLY_GRANTS_ENABLED:'true',
      ANCHOR_GOVERNED_OUTBOUND_ENABLED:'false', ANCHOR_GOVERNED_OUTBOUND_SCHEDULER_ENABLED:'false',
      GOVERNED_OUTBOUND_EXECUTION_CLOCK_ENABLED:'false', SCOUT_LEVI_RESEARCH_ONLY_ENABLED:'true',
      MAX_OBJECTIVE_AUTHORITY_USER_IDS:'73'};
    const check = env => spawnSync(process.execPath,['-r','./test/helpers/denyExternalProviders.cjs',
      'scripts/database/check-runtime.cjs','runtime_fixture',release],{cwd:root,env,encoding:'utf8',timeout:15000});
    const good=check(frozen);
    assert.equal(good.status,0,good.stderr);
    const {read_only,retirementVerified,drift}=JSON.parse(good.stdout);
    assert.equal(read_only,'on');
    assert.equal(retirementVerified,true);
    assert.deepEqual(drift,[]);
    const bad=check({...frozen,MAX_DURABLE_TASKS:'false'});
    assert.equal(bad.status,1);
    assert.deepEqual(JSON.parse(bad.stdout).drift,['MAX_DURABLE_TASKS']);
  });
  await owner.query(`UPDATE users SET email_verified=NULL WHERE id=73;
    INSERT INTO users(id,name,email,role,client_id,password_hash,active,email_verified)
    VALUES (74,'unverified','unverified@example.invalid','ao',10,'fixture',false,false);
    UPDATE clients SET name='' WHERE id=1;
    INSERT INTO prospects(source,client_id,status,setter_updated_at,setter_status)
      VALUES('scout',10,'cold',NULL,NULL);
    INSERT INTO activity_log(client_id) VALUES(NULL)`);
  await t.test('real server login and restart',()=>loginAcrossRestart(config));
  await t.test('runtime startup keeps client, activity and account backfills',async()=>{
    assert.equal((await owner.query("SELECT setter_status FROM prospects WHERE source='scout'")).rows[0].setter_status,'new');
    assert.ok((await owner.query('SELECT name FROM clients WHERE id=1')).rows[0].name);
    assert.equal((await owner.query('SELECT client_id FROM activity_log ORDER BY id LIMIT 1')).rows[0].client_id,1);
    assert.deepEqual((await owner.query('SELECT email_verified FROM users WHERE id IN (73,74) ORDER BY id')).rows,
      [{email_verified:true},{email_verified:false}]);
  });
  await t.test('runtime writes and reads normal application rows without touching unrelated clients',async()=>{
    // Authorized policy upserts need INSERT even when the provider already exists.
    await runtime.query(`INSERT INTO api_spend_policies(provider, paused, updated_by) VALUES ('google_places',true,'operator')
      ON CONFLICT (provider) DO UPDATE SET paused=true RETURNING *`);
    const write=await runtime.query("INSERT INTO agent_actions(action_type,title,description,client_id) VALUES('fixture','local','local',10) RETURNING id");
    const id=write.rows[0].id;
    assert.equal((await runtime.query("UPDATE agent_actions SET status='pending' WHERE client_id=11 AND id=$1",[id])).rowCount,0);
    assert.equal((await runtime.query("UPDATE agent_actions SET status='pending' WHERE client_id=10 AND id=$1",[id])).rowCount,1);
    assert.equal((await runtime.query("SELECT client_id FROM agent_actions WHERE id=$1",[id])).rows[0].client_id,10);
  });
  await t.test('explicit conflict keys allow duplicate suppression without granting payload reads', async()=>{
    const insert = () => runtime.query(`INSERT INTO emmett_governor_acks VALUES('k','{}') ON CONFLICT (id) DO NOTHING`);
    assert.equal((await insert()).rowCount,1);
    assert.equal((await insert()).rowCount,0);
    await assert.rejects(runtime.query('SELECT payload FROM emmett_governor_acks'),{code:'42501'});
    await owner.query('GRANT SELECT (payload) ON emmett_governor_acks TO pulseforge_runtime');
    await assert.rejects(verifyRuntime(runtime,config),/Unexpected column privilege/);
    await owner.query('REVOKE SELECT (payload) ON emmett_governor_acks FROM pulseforge_runtime');
  });
  await t.test('restricted identity cannot administer, assume ownership, destroy evidence or read private tables',async()=>{
    for(const statement of ['CREATE DATABASE blocked','CREATE ROLE blocked','CREATE TABLE public.blocked(id int)',
      'SET ROLE postgres','SET ROLE fixture_owner','ALTER TABLE users ADD COLUMN blocked int','TRUNCATE max_durable_execution_task_events',
      'DELETE FROM max_durable_execution_task_events','UPDATE anchor_email_recovery_control SET maintenance_armed=false',
      'DELETE FROM anchor_email_quarantines','SELECT * FROM admin_only',"SELECT nextval('admin_only_id_seq')"]) {
      await assert.rejects(runtime.query(statement),{code:'42501'},statement);
    }
    await assert.rejects(runtime.query('UPDATE anchor_email_recovery_control SET manifest=NULL'),{code:'42501'});
    await assert.rejects(runtime.query('UPDATE anchor_email_recovery_control SET singleton=false'),{code:'23514'});
    await assert.rejects(runtime.query('UPDATE anchor_email_recovery_retirements SET tenant_id=tenant_id'),/anchor_recovery_permanent_record/);
    await assert.rejects(runtime.query('UPDATE anchor_email_recovery_retirements SET evidence=NULL'),{code:'42501'});
    const state=await require('../services/anchorEmailRecovery').loadRecoveryState(runtime,{lockControl:true,env:{ANCHOR_EMAIL_RECOVERY_MAINTENANCE:'false'}});
    assert.equal(state.retired,true);
    assert.equal((await runtime.query('SELECT count(*) FROM anchor_email_quarantines')).rows[0].count,'2');
  });
  const reader=new Pool({connectionString:url.href,max:2});
  try { await t.test('Max admission, routing, verification, accounting and fences',()=>objectiveChecks(runtime,reader)); }
  finally { await reader.end(); }
  await t.test('owner maintenance reentry preserves durable evidence and does not grant on new tables',async()=>{
    const state = async () => (await runtime.query(`SELECT
      (SELECT count(*) FROM max_durable_execution_task_events) events,
      (SELECT count(*) FROM max_durable_execution_tasks) tasks,
      (SELECT count(*) FROM scout_research_google_spend) debits,
      (SELECT count(*) FROM anchor_email_quarantines) holds,
      (SELECT count(*) FROM session WHERE sess->'remembered' IS NOT NULL) sessions`)).rows[0];
    const before=await state();
    assert.equal(before.debits,'57');
    assert.ok(Number(before.events)>0);
    assert.equal(before.holds,'2');
    assert.equal(before.sessions,'1');
    await owner.query('CREATE TABLE new_owner_only(id serial)');
    await assert.rejects(runtime.query('SELECT * FROM new_owner_only'),{code:'42501'});
    await assert.rejects(runtime.query('UPDATE max_durable_execution_task_dependencies SET task_id=task_id'),{code:'23514'});
    await owner.query(F.MIG('2026-11-25-max-p0-003-reliability-core.sql'));
    initialize(ownerUrl);
    await verifyRuntime(runtime,config);
    assert.deepEqual(await state(),before);
  });
  async function restrictedCompany(mode) {
    const { findOrCreateCompanyForClient } = require('../scripts/promoteUnenriched');
    const input = { name: 'Fixture ' + mode, domain: mode + '.example', clientId: 10 };
    const client = await runtime.connect();
    const statements = [];
    const query = client.query;
    client.query = function(sql, ...args) {
      statements.push(sql);
      return query.call(this, sql, ...args);
    };
    try {
      assert.equal((await client.query('SELECT current_user')).rows[0].current_user, ROLE);
      for (const ready of [true, false]) {
        if (!ready) await owner.query('ALTER TABLE companies RENAME business_name_short TO missing_short');
        try {
          await client.query('BEGIN');
          const create = () => findOrCreateCompanyForClient(input, client, true);
          if (ready) assert.ok(await create());
          else if (mode === 'prepared') await assert.rejects(create(), /prepared_schema_missing: companies.business_name_short/);
          else await assert.rejects(create(), {code:'42703'});
        } finally {
          await client.query('ROLLBACK');
          if (!ready) await owner.query('ALTER TABLE companies RENAME missing_short TO business_name_short');
        }
        assert.equal((await owner.query('SELECT id FROM companies WHERE domain=$1',[input.domain])).rowCount,0);
      }
      assert.equal(statements.some(sql => /\b(ALTER|CREATE|DROP|GRANT|SET ROLE)\b/i.test(sql)),false);
    } finally {
      client.query = query;
      client.release();
    }
    await verifyRuntime(runtime,config);
  }
  await t.test('prepared explicit promotion uses only restricted DML and catalog reads', async () => {
    const prior = process.env.PF_PREPARED_RUNTIME_SCHEMA;
    process.env.PF_PREPARED_RUNTIME_SCHEMA = '1';
    try { await restrictedCompany('prepared'); }
    finally {
      if (prior === undefined) delete process.env.PF_PREPARED_RUNTIME_SCHEMA;
      else process.env.PF_PREPARED_RUNTIME_SCHEMA = prior;
    }
  });
  await require('../utils/runtimeSchema').prepareRuntime(runtime);
  await t.test('verified managed promotion refuses incomplete columns without DDL', () => restrictedCompany('managed'));
  await t.test('lazy memory, queue and registration maintenance under restricted credentials',()=>compatibility.maintenance(owner,runtime));
  await t.test('scoped governed suppression and tenant boundary',()=>compatibility.suppression(owner,runtime));
  await t.test('spreadsheet permissions, concurrent replay, stale conflict and rollback',()=>compatibility.spreadsheet(owner,runtime));
  await t.test('claim reads, transactional evidence merge, tenant isolation and rollback',()=>compatibility.graph(owner,runtime));
  await t.test('005W release runtime remains isolated after four protected migrations', async () => {
    const admin = new URL(pg.connectionString);
    admin.pathname = '/runtime_fixture';
    const schema = new Pool({connectionString:admin.href});
    try {
      await schema.query(F.MIG('2026-12-14-living-workspace-governed-drafts.sql'));
      await schema.query(`CREATE ROLE lw_migration_owner NOLOGIN;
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
        const client = await schema.connect();
        try {
          await client.query('SET ROLE lw_migration_owner');
          await client.query(F.MIG(name));
          await client.query('RESET ROLE');
        } finally { client.release(); }
      }
      await verifyRuntime(runtime,config);
      const tables = await runtime.query(`SELECT relname FROM pg_class
        WHERE relnamespace='public'::regnamespace AND relkind='r' AND relname LIKE 'living_workspace_%'
          AND has_any_column_privilege(current_user,oid,'SELECT,INSERT,UPDATE,REFERENCES')`);
      assert.deepEqual(tables.rows,[]);
      for (const sql of [
        'SELECT * FROM living_workspace_email_drafts LIMIT 0',
        'UPDATE living_workspace_email_revisions SET id=id WHERE false',
        'INSERT INTO living_workspace_email_content_reviews DEFAULT VALUES',
        'SELECT * FROM living_workspace_gateway_claims LIMIT 0',
        'DELETE FROM living_workspace_gateway_public_keys WHERE false',
        'ALTER TABLE living_workspace_email_revisions DISABLE TRIGGER USER',
        'ALTER TABLE living_workspace_email_drafts OWNER TO pulseforge_runtime',
      ]) await assert.rejects(runtime.query(sql),{code:'42501'});
      for (const role of ['lw_gateway_runtime','lw_migration_owner','lw_challenge_runtime','lw_gateway_key_admin']) {
        assert.equal((await runtime.query("SELECT pg_has_role(current_user,$1,'MEMBER') AS member",[role])).rows[0].member,false);
      }
    } finally { await schema.end(); }
  });
  const checks = require('./helpers/runtimeAuthority005w');
  await t.test('005W restricted Max action and receipt', async () => {
    const app = await start(config);
    try { await checks.max(app, owner, fixturePassword); } finally { await app.stop(); }
  });
  await checks.providers(t, owner, runtime);
  await t.test('rollback disables new runtime connections after drain and preserves owner access', async()=>{
    const before=await owner.query('SELECT count(*) n FROM max_durable_execution_task_events');
    await runtime.end();
    runtime=null;
    await owner.query('ALTER ROLE pulseforge_runtime NOLOGIN');
    const rejected=new Pool({connectionString:url.href,max:1});
    try { await assert.rejects(rejected.query('SELECT 1'),{code:'28000'}); }
    finally { await rejected.end(); }
    assert.deepEqual((await owner.query('SELECT count(*) n FROM max_durable_execution_task_events')).rows,before.rows);
    assert.equal((await owner.query('SELECT count(*) n FROM anchor_email_quarantines')).rows[0].n,'2');
  });
});
