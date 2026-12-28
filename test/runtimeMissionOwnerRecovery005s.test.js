'use strict';
const { test } = require('node:test');
const assert = require('node:assert/strict');
const { Pool } = require('pg');
const { startDisposablePostgres } = require('./helpers/disposablePostgres');
const { prepare } = require('../scripts/prepareRuntimeSchema005d');
const { TABLE } = require('../scripts/lib/runtimePreparationReceipts005k');
const mission = require('../services/acquisitionMissionPersistence');
const knowledge = require('../services/acquisitionKnowledgePersistence');
const outbound = require('../services/acquisitionMissionOutboundPersistence');
const operational = require('../services/acquisitionProspectOperationalization');
const engine = require('../packages/mission-engine/PostgresMissionStore');
const phases = [
  { name:'mission_engine', action: db=>engine.ensureMissionSchema(db),
    objects:['missions','mission_audit_events','missions_tenant_created_idx',
      'missions_client_created_idx','missions_status_idx','mission_audit_mission_at_idx'],
    table:'missions', insert:`INSERT INTO missions(id,tenant_id,type,status,objective_text)
      VALUES('synthetic','901','synthetic','queued','Synthetic objective')` },
  { name:'acquisition_mission', action: db=>mission.ensureAcquisitionMissionSchema(db),
    objects:['acquisition_missions','acquisition_mission_events',
      'acquisition_mission_contributions','acquisition_mission_observations',
      'acquisition_mission_outcomes','acquisition_mission_learning',
      'acquisition_mission_observe_reactions','acquisition_mission_candidate_observe_state',
      'acquisition_mission_predictions','acquisition_mission_outcome_evaluations',
      'acquisition_mission_outcome_learnings',
      'acquisition_mission_observe_reactions_initial_uidx',
      'acquisition_mission_observe_reactions_reeval_uidx',
      'acquisition_mission_observe_reactions_mission_idx'],
    table:'acquisition_missions', insert:`INSERT INTO acquisition_missions
      (id,tenant_id,stage,status,objective) VALUES('synthetic','901','discover','queued','Synthetic')` },
  { name:'acquisition_knowledge', action: db=>knowledge.ensureAcquisitionKnowledgeSchema(db),
    objects:['acquisition_knowledge_objects','acquisition_knowledge_revisions',
      'acquisition_knowledge_decisions','acquisition_knowledge_objects_tenant_idx',
      'acquisition_knowledge_objects_mission_idx','acquisition_knowledge_objects_tags_idx'],
    table:'acquisition_knowledge_objects', insert:`INSERT INTO acquisition_knowledge_objects
      (id,tenant_id,scope,object_type,title,epistemic_kind,lifecycle_state,status)
      VALUES('synthetic','901','tenant','fact','Synthetic','observed_fact','CANONICAL','active')` },
  { name:'acquisition_execution_audit', action: db=>mission.ensureExecutionAuditSchema(db),
    objects:['acquisition_mission_execution_audit','acquisition_mission_execution_audit_txn_idx',
      'acquisition_mission_execution_audit_mission_idx'],
    table:'acquisition_mission_execution_audit', insert:`INSERT INTO acquisition_mission_execution_audit
      (id,transaction_id,mission_id,tenant_id,commit_status)
      VALUES('synthetic','transaction-synthetic','synthetic','901','committed')` },
  { name:'acquisition_outbound_persistence', action: db=>outbound.ensureOutboundExecutionSchema(db),
    objects:['acquisition_mission_outbound_executions','acquisition_mission_provider_events',
      'acquisition_mission_outbound_executions_identity_sent_idx',
      'acquisition_mission_outbound_executions_mission_idx',
      'acquisition_mission_outbound_executions_prospect_idx',
      'acquisition_mission_outbound_executions_provider_msg_idx',
      'acquisition_mission_provider_events_execution_idx',
      'acquisition_mission_provider_events_mission_idx'],
    table:'acquisition_mission_outbound_executions', insert:`INSERT INTO acquisition_mission_outbound_executions
      (id,mission_id,tenant_id,prospect_id,prepared_artifact_revision,status,execution_identity)
      VALUES('synthetic','synthetic','901','prospect-synthetic','revision-synthetic','failed',
        'identity-synthetic')` },
  { name:'acquisition_prospect_operationalization', action: db=>operational.ensureOperationalizationSchema(db),
    objects:['acquisition_prospect_projections','acquisition_prospect_projections_tenant_status_idx',
      'acquisition_prospect_projections_prospect_idx','prospects_ak_object_tenant_idx'],
    columns:[['prospects','acquisition_knowledge_object_id'],['prospects','acquisition_projection_id'],
      ['prospects','acquisition_source'],['prospects','acquisition_metadata'],
      ['companies','industry'],['companies','location'],['companies','website'],
      ['companies','acquisition_metadata']],
    table:'acquisition_prospect_projections', insert:`INSERT INTO acquisition_prospect_projections
      (id,tenant_id,client_id,acquisition_knowledge_object_id,prospect_id,
        epistemic_state,validation_state)
      VALUES('synthetic','901',901,'knowledge-synthetic',
        '90100000-0000-4000-8000-000000000002','OBSERVED','UNVALIDATED')` },
];

test('005S mission and knowledge owner phases recover individually', {timeout:45000},async t=>{
  const pg=await startDisposablePostgres('005s-mission-');assert.equal(pg.serverMajor,18);
  const owner=new Pool({connectionString:pg.connectionString});owner.on('error',()=>{});
  t.after(async()=>{await owner.end();await pg.stop();});
  const keys=['PF_SCHEMA_PREPARATION_APPROVED','PF_PREPARED_RUNTIME_SCHEMA','PF_SCHEMA_PREPARATION_EXPECTED_ROLE'];
  const prior=keys.map(key=>process.env[key]);
  process.env.PF_SCHEMA_PREPARATION_APPROVED='1';process.env.PF_PREPARED_RUNTIME_SCHEMA='0';
  process.env.PF_SCHEMA_PREPARATION_EXPECTED_ROLE='postgres';
  t.after(()=>keys.forEach((key,i)=>{if(prior[i]===undefined)delete process.env[key];else process.env[key]=prior[i];}));
  await owner.query(`CREATE TABLE clients(id INTEGER PRIMARY KEY);
    CREATE TABLE companies(id UUID PRIMARY KEY,client_id INTEGER);
    CREATE TABLE prospects(id UUID PRIMARY KEY,client_id INTEGER);
    INSERT INTO clients VALUES(901);
    INSERT INTO companies VALUES('90100000-0000-4000-8000-000000000001',901);
    INSERT INTO prospects VALUES('90100000-0000-4000-8000-000000000002',901)`);
  const args={pool:owner,receiptRevision:'2'.repeat(40),ensureUsersTable:async()=>{},
    ensureClientArchitecture:async()=>{}};
  for(const phase of phases) await t.test(phase.name,async()=>{
    const run=action=>prepare({...args,steps:[[phase.name,action,{transactional:true}]]});
    await assert.rejects(run(async db=>{await phase.action(db);throw new Error('synthetic_post_ddl_failure');}),
      /synthetic_post_ddl_failure/);
    for(const object of phase.objects)assert.equal((await owner.query('SELECT to_regclass($1) AS value',
      [`public.${object}`])).rows[0].value,null,object);
    for(const [table,column] of phase.columns||[])assert.equal((await owner.query(`SELECT count(*)::int AS n
      FROM information_schema.columns WHERE table_schema='public' AND table_name=$1 AND column_name=$2`,
      [table,column])).rows[0].n,0,column);
    const failed=(await owner.query(`SELECT receipt_id,outcome,committed_at FROM ${TABLE}
      WHERE component=$1 ORDER BY started_at DESC LIMIT 1`,[phase.name])).rows[0];
    assert.equal(failed.outcome,'failed');assert.equal(failed.committed_at,null);
    await run(phase.action);
    const committed=(await owner.query(`SELECT outcome,committed_at,retry_of FROM ${TABLE}
      WHERE component=$1 ORDER BY started_at DESC LIMIT 1`,[phase.name])).rows[0];
    assert.equal(committed.outcome,'committed');assert.ok(committed.committed_at);
    assert.equal(committed.retry_of,failed.receipt_id);
    for(const object of phase.objects)assert.equal((await owner.query('SELECT to_regclass($1) AS value',
      [`public.${object}`])).rows[0].value,object,object);
    for(const [table,column] of phase.columns||[])assert.equal((await owner.query(`SELECT count(*)::int AS n
      FROM information_schema.columns WHERE table_schema='public' AND table_name=$1 AND column_name=$2`,
      [table,column])).rows[0].n,1,column);
    await owner.query(phase.insert);
    await run(phase.action);
    assert.equal((await owner.query(`SELECT count(*)::int AS n FROM ${phase.table}`)).rows[0].n,1);
  });
  assert.equal((await owner.query('SELECT count(*)::int AS n FROM clients')).rows[0].n,1);
  assert.equal((await owner.query('SELECT count(*)::int AS n FROM prospects')).rows[0].n,1);
  assert.equal((await owner.query('SELECT count(*)::int AS n FROM companies')).rows[0].n,1);
  await owner.query(`ALTER TABLE acquisition_knowledge_objects
    ALTER COLUMN epistemic_state DROP NOT NULL,
    ALTER COLUMN validation_state DROP NOT NULL;
    UPDATE acquisition_knowledge_objects SET epistemic_state=NULL,validation_state=NULL,
      lifecycle_state='STAKEHOLDER_VALIDATED' WHERE id='synthetic'`);
  const replay=action=>prepare({...args,
    steps:[['acquisition_knowledge',action,{transactional:true}]]});
  await assert.rejects(replay(async db=>{
    await knowledge.ensureAcquisitionKnowledgeSchema(db);
    throw new Error('synthetic_backfill_failure');
  }),/synthetic_backfill_failure/);
  assert.equal((await owner.query(`SELECT epistemic_state,validation_state
    FROM acquisition_knowledge_objects WHERE id='synthetic'`)).rows[0].epistemic_state,null);
  await replay(db=>knowledge.ensureAcquisitionKnowledgeSchema(db));
  const restored=(await owner.query(`SELECT epistemic_state,validation_state
    FROM acquisition_knowledge_objects WHERE id='synthetic'`)).rows[0];
  assert.equal(restored.epistemic_state,'OBSERVED');
  assert.equal(restored.validation_state,'STAKEHOLDER_VALIDATED');
  assert.equal((await owner.query(`SELECT count(*)::int AS n FROM acquisition_knowledge_objects
    WHERE id='synthetic'`)).rows[0].n,1);
  await owner.query(`CREATE ROLE lw_005s_runtime LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT;
    REVOKE CREATE ON SCHEMA public FROM PUBLIC;
    GRANT CONNECT ON DATABASE postgres TO lw_005s_runtime;
    GRANT USAGE ON SCHEMA public TO lw_005s_runtime;
    GRANT SELECT(epistemic_state,epistemic_kind,validation_state,lifecycle_state),
      UPDATE(epistemic_state,validation_state) ON acquisition_knowledge_objects
      TO lw_005s_runtime`);
  const runtime=new Pool({connectionString:pg.connectionString.replace('postgres@','lw_005s_runtime@')});
  runtime.on('error',()=>{});t.after(async()=>runtime.end());
  process.env.PF_PREPARED_RUNTIME_SCHEMA='1';
  for(const phase of phases)await phase.action(runtime);
  assert.equal((await runtime.query(`SELECT has_schema_privilege(current_user,'public','CREATE') AS allowed`)).rows[0].allowed,false);
});
