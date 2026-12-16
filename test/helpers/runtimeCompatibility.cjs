'use strict';

const assert = require('node:assert/strict');
const { randomUUID } = require('node:crypto');
const { readFileSync } = require('node:fs');
const { join } = require('node:path');
const { provision } = require('../../scripts/database/runtime-role.cjs');
const { ROLE, verifyRuntime } = require('../../scripts/database/runtime-policy.cjs');
const { spreadsheetTables } = require('../../scripts/database/runtime-operations.cjs');

const denied = { code: '42501' };
const migration = name => readFileSync(join(__dirname,'../../migrations', name),'utf8');

async function prerequisites(owner) {
  await require('../../services/acquisitionKnowledgePersistence').ensureAcquisitionKnowledgeSchema(owner);
  await require('../../packages/capabilities/contentGeneration/SocialContentStore').ensureSocialContentArtifactsTable(owner);
  const schema = migration('2026-09-18-anchor-daily-outbound.sql');
  const fn = migration('2026-10-13-pulseforge-governed-outbound.sql');
  await owner.query(schema.slice(schema.indexOf('CREATE TABLE IF NOT EXISTS acquisition_outbound_lifecycle'),
    schema.indexOf(');',schema.indexOf('CREATE TABLE IF NOT EXISTS acquisition_outbound_events'))+2));
  await owner.query('CREATE TABLE acquisition_outbound_items(tenant_id text,status text,reason text,email text,company_id text)');
  await owner.query(fn.slice(fn.indexOf('CREATE OR REPLACE FUNCTION acquisition_outbound_suppress'),
    fn.indexOf('CREATE OR REPLACE FUNCTION acquisition_outbound_observe_row')));
  await owner.query(`CREATE TABLE verifier_call_log(id bigserial PRIMARY KEY,email text,vendor text,status text);
    INSERT INTO verifier_call_log(email,vendor) VALUES ('local@example.invalid','fixture');
    ALTER TABLE touchpoints ADD COLUMN prospect_id uuid, ADD COLUMN channel text, ADD COLUMN content_summary text;
    ALTER TABLE prospects ADD COLUMN first_name text, ADD COLUMN last_name text, ADD COLUMN job_title text`);
}

async function publicChecks(db) {
  const plan = () => provision(db,'runtime_fixture');
  await db.query(`GRANT CREATE ON DATABASE runtime_fixture TO PUBLIC;
    GRANT CREATE ON SCHEMA public TO PUBLIC;
    GRANT SELECT ON admin_only TO PUBLIC;
    GRANT UPDATE (id) ON admin_only TO PUBLIC;
    GRANT USAGE ON SEQUENCE admin_only_id_seq TO PUBLIC;
    CREATE FUNCTION public.acl_canary() RETURNS int LANGUAGE sql SECURITY DEFINER AS 'SELECT 1';
    ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT INSERT ON TABLES TO PUBLIC`);
  const result = await plan();
  assert.equal(result.catalog.identity.read_only,'on');
  assert.equal(result.catalog.identity.role_exists,false);
  const memory=result.catalog.objects.find(o=>o.relname==='max_conversation_memory');
  assert.ok(memory.columns.some(c=>c.name==='payload' && c.type==='jsonb'));
  assert.ok(memory.uniqueIndexes.some(i=>i.valid && !i.partial &&
    i.keys.join(',')==='client_id,conversation_id,record_fingerprint'));
  const seen = (kind, object, right) => assert.ok(result.catalog.access.some(a =>
    a.kind===kind && a.object.includes(object) && a.rights.includes(right)), kind+' '+object+' '+right);
  seen('database','runtime_fixture','CREATE');
  seen('otherDatabase','postgres','CONNECT');
  seen('schema','public','CREATE');
  seen('relation','admin_only','SELECT');
  seen('column','admin_only.id','UPDATE');
  seen('sequence','admin_only_id_seq','USAGE');
  seen('definer','acl_canary','EXECUTE');
  seen('default','public','INSERT');
  assert.ok(result.catalog.defaults.some(x=>x.kind==='routine' && x.public_rights.includes('EXECUTE')));
  assert.ok(result.blockers.some(msg=>msg.includes('admin_only')));
  assert.equal((await db.query('SELECT to_regrole($1) role',[ROLE])).rows[0].role,null);
  await assert.rejects(provision(db,'runtime_fixture',true),/PUBLIC access/);
  assert.equal((await db.query('SELECT to_regrole($1) role',[ROLE])).rows[0].role,null);
  await db.query(`REVOKE CREATE ON DATABASE runtime_fixture FROM PUBLIC;
    REVOKE CREATE ON SCHEMA public FROM PUBLIC;
    REVOKE SELECT ON admin_only FROM PUBLIC;
    REVOKE UPDATE (id) ON admin_only FROM PUBLIC;
    REVOKE USAGE ON SEQUENCE admin_only_id_seq FROM PUBLIC;
    REVOKE EXECUTE ON FUNCTION public.acl_canary() FROM PUBLIC;
    ALTER DEFAULT PRIVILEGES IN SCHEMA public REVOKE INSERT ON TABLES FROM PUBLIC`);
}

async function suppression(owner, db) {
  const call=()=>db.query("SELECT acquisition_outbound_suppress('10','local@example.invalid','p','c','k','dnc','{}')");
  await owner.query('REVOKE INSERT(tenant_id,email,prospect_id,company_id,state,next_action) ON acquisition_outbound_lifecycle FROM pulseforge_runtime');
  await assert.rejects(call(),denied);
  assert.equal((await owner.query('SELECT FROM acquisition_outbound_events')).rowCount,0);
  await owner.query('GRANT INSERT(tenant_id,email,prospect_id,company_id,state,next_action) ON acquisition_outbound_lifecycle TO pulseforge_runtime');
  await db.query("INSERT INTO acquisition_outbound_items VALUES ('10','pending',NULL,'local@example.invalid','c'),('11','pending',NULL,'local@example.invalid','c')");
  await call();
  await call();
  assert.deepEqual((await db.query('SELECT tenant_id,status FROM acquisition_outbound_items ORDER BY 1')).rows,
    [{tenant_id:'10',status:'suppressed'},{tenant_id:'11',status:'pending'}]);
  assert.deepEqual((await db.query('SELECT state,suppressed FROM acquisition_outbound_lifecycle')).rows,[{state:'dnc',suppressed:true}]);
  assert.equal((await db.query('SELECT FROM acquisition_outbound_events')).rowCount,1);
  await assert.rejects(db.query("INSERT INTO acquisition_outbound_lifecycle (suppressed) VALUES (false)"),denied);
}

async function spreadsheet(owner, db) {
  const { PostgresSpreadsheetProposalStore } = require('../../packages/max/stateIngestion/spreadsheetProposalStore');
  const id=randomUUID();
  await owner.query(`INSERT INTO users(id,name,email,role,client_id,password_hash,active,email_verified)
    VALUES(75,'AO','ao@example.invalid','ao',10,'fixture',true,true)`);
  await owner.query(`INSERT INTO prospects(id,client_id,assigned_ao_id,first_name,status) VALUES($1,10,75,'Fixture','cold')`,[id]);
  const store = new PostgresSpreadsheetProposalStore(db,{clientId:10,aoId:75,approverUserId:73});
  const scope={actorId:73,conversationId:'local',sourceHash:'a'.repeat(64)};
  const operation=(key,type,after,extra={})=>({id:key,type,target:{accountId:id},before:null,after,
    evidence:[{sheet:'One',row:2,cell:'A2',rawValue:'fixture'}],blocked:false,...extra});
  const suppress=operation('suppress','SUPPRESS_CALL',{channel:'call',reason:'requested'});
  const create=async operations=>store.createProposal({...scope,plan:{operations},baseline:await store.snapshotContext()});
  const commit=(p,overrides={})=>store.commitProposal({...scope,proposalId:p.id,expectedDigest:p.digest,
    approvedBy:73,selectedOperationIds:p.plan.operations.map(o=>o.id),idempotencyKey:randomUUID(),...overrides});
  await owner.query('REVOKE SELECT,INSERT ON max_spreadsheet_suppressions FROM pulseforge_runtime');
  await assert.rejects(store.snapshotContext(),denied);
  await assert.rejects(db.query('INSERT INTO max_spreadsheet_suppressions DEFAULT VALUES'),denied);
  await owner.query('GRANT SELECT,INSERT ON max_spreadsheet_suppressions TO pulseforge_runtime');
  const client=await db.connect();
  try {
    for (const table of ['ao_prospect_activity','prospect_notes','prospect_lifecycle_events',
      'max_spreadsheet_contacts','max_spreadsheet_suppressions','max_spreadsheet_relationships']) {
      await client.query('BEGIN');
      await assert.rejects(client.query('LOCK TABLE '+table+' IN SHARE ROW EXCLUSIVE MODE'),denied);
      await client.query('ROLLBACK');
      await assert.rejects(client.query('DELETE FROM '+table),denied);
      assert.equal((await client.query("SELECT has_any_column_privilege(current_user,$1,'UPDATE') writes",[table])).rows[0].writes,false);
      assert.equal((await client.query("SELECT has_table_privilege(current_user,$1,'UPDATE,TRUNCATE,MAINTAIN') broad",[table])).rows[0].broad,false);
    }
    await client.query('BEGIN');
    await client.query('SELECT public.pf_runtime_lock_spreadsheet()');
    const held=await client.query(`SELECT relation::regclass::text AS name FROM pg_locks WHERE pid=pg_backend_pid()
      AND granted AND mode='ShareRowExclusiveLock'`);
    assert.deepEqual(held.rows.map(r=>r.name).sort(),[...spreadsheetTables].sort());
    // A non-participating writer cannot change the snapshot.
    await owner.query('BEGIN');
    try {
      await owner.query("SET LOCAL lock_timeout='100ms'");
      await assert.rejects(owner.query('UPDATE prospects SET first_name=first_name WHERE id=$1',[id]),{code:'55P03'});
    } finally { await owner.query('ROLLBACK'); }
  } finally { await client.query('ROLLBACK'); client.release(); }
  const bad=await create([suppress,operation('bad','SET_ACCOUNT_FIELD','invalid',{field:'unimplemented'})]);
  await assert.rejects(commit(bad),/UNSUPPORTED_OR_CLEARING_FIELD/);
  assert.equal((await db.query('SELECT ao_call_suppressed FROM prospects WHERE id=$1',[id])).rows[0].ao_call_suppressed,false);
  assert.equal((await db.query('SELECT FROM max_spreadsheet_suppressions')).rowCount,0);
  const p=await create([suppress]);
  await assert.rejects(commit(p,{approvedBy:75}),/JAKE_APPROVAL_REQUIRED/);
  const key=randomUUID();
  const results=await Promise.all([commit(p,{idempotencyKey:key}),commit(p,{idempotencyKey:key})]);
  assert.equal(results.filter(r=>r.replayed).length,1);
  assert.equal((await db.query('SELECT ao_call_suppressed FROM prospects WHERE id=$1',[id])).rows[0].ao_call_suppressed,true);
  assert.equal((await db.query("SELECT FROM max_spreadsheet_suppressions WHERE client_id=10 AND prospect_id=$1 AND channel='call'",[id])).rowCount,1);
  const stale=await create([operation('note','ADD_NOTE',{text:'new note'})]);
  await owner.query("UPDATE prospects SET phone='external' WHERE id=$1",[id]);
  await assert.rejects(commit(stale),/STALE_PROPOSAL/);
  await assert.rejects(db.query("UPDATE max_spreadsheet_suppressions SET data='{}'"),denied);
}

async function graph(owner, db) {
  const { PersistentGraphRepository }=require('../../packages/knowledge/repositories/PersistentGraphRepository');
  const { EvidenceEngine }=require('../../packages/knowledge/evidence/EvidenceEngine');
  const repository=new PersistentGraphRepository(db);
  const engine=new EvidenceEngine(repository);
  await owner.query('REVOKE SELECT,INSERT ON knowledge_claims FROM pulseforge_runtime');
  await assert.rejects(repository.find('10'),denied);
  await assert.rejects(db.query('INSERT INTO knowledge_claims DEFAULT VALUES'),denied);
  await owner.query('GRANT SELECT,INSERT ON knowledge_claims TO pulseforge_runtime');
  for(const tenantId of ['10','11']){
    const claim={tenantId,id:'subject',type:'claim',description:'first'};
    await repository.createNode(claim);
    await repository.updateNode(tenantId,claim.id,{...claim,description:'updated'});
    for(const id of ['primary','secondary']) {
      await engine.createEvidence({tenantId,id,sourceType:'fixture',confidence:0.5,payload:{[id]:true}});
    }
    await engine.attachEvidence(tenantId,'secondary','subject');
  }
  await assert.rejects(db.query('DELETE FROM knowledge_evidence'),denied);
  await assert.rejects(db.query('DELETE FROM knowledge_claims'),denied);
  const unverified=await db.query("SELECT public.pf_runtime_finish_merge('10','primary','secondary') AS deleted");
  assert.equal(unverified.rows[0].deleted,false);
  await assert.rejects(engine.mergeEvidence('10','primary','primary'),/distinct/);
  await owner.query(`CREATE FUNCTION fail_cleanup() RETURNS trigger LANGUAGE plpgsql AS $$
    BEGIN RAISE EXCEPTION 'forced edge failure'; END $$;
    CREATE TRIGGER force_rollback BEFORE DELETE ON knowledge_edges FOR EACH ROW EXECUTE FUNCTION fail_cleanup()`);
  await assert.rejects(engine.mergeEvidence('10','primary','secondary'),/forced edge failure/);
  assert.equal((await repository.find('10',{id:'primary'}))[0].payload.mergedFrom,undefined);
  assert.equal((await repository.find('10',{id:'secondary'})).length,1);
  await owner.query('DROP TRIGGER force_rollback ON knowledge_edges');
  const saved=await engine.mergeEvidence('10','primary','secondary');
  assert.deepEqual(saved.payload,{primary:true,secondary:true,mergedFrom:['secondary']});
  assert.ok(saved.confidence>0.5);
  assert.equal((await repository.find('10',{id:'secondary'})).length,0);
  assert.equal((await repository.find('11',{id:'secondary'})).length,1);
  assert.equal((await repository.find('10',{id:'subject'}))[0].description,'updated');
  assert.equal((await db.query("SELECT FROM knowledge_edges WHERE tenant_id='10' AND (from_id='secondary' OR to_id='secondary')")).rowCount,0);
  assert.equal((await db.query("SELECT FROM knowledge_edges WHERE tenant_id='10' AND from_id='primary' AND to_id='subject'")).rowCount,1);
}

async function maintenance(owner, db) {
  const { PostgresConversationMemoryRepository }=require('../../packages/max/understanding/conversationMemoryRepository');
  const memory=new PostgresConversationMemoryRepository(db);
  await memory.init();
  const scope={tenantId:10,conversationId:'mem'};
  const record={...scope,semanticType:'ACTIVE_ENTITY',recordFingerprint:'fp',occurredAt:new Date().toISOString()};
  await memory.upsertRecords([record]);
  await memory.upsertRecords([{...record,payload:{updated:true}}]);
  const {records}=await memory.loadActive(scope);
  assert.equal(records.length,1);
  assert.equal(records[0].payload.updated,true);
  assert.equal((await memory.loadActive({...scope,tenantId:11})).records.length,0);
  await owner.query('ALTER TABLE max_conversation_memory RENAME TO missing_memory');
  try { await assert.rejects(verifyRuntime(db),/max_conversation_memory/); }
  finally { await owner.query('ALTER TABLE missing_memory RENAME TO max_conversation_memory'); }

  const { ensureScoutQueue }=require('../../utils/scoutQueueSchema');
  const {rows:ids}=await db.query(`INSERT INTO scout_queue(client_id,vertical,location)
    VALUES(1,'Auto','Test-city'), (1,'auto','Test city'), (10,'auto','Test city') RETURNING id`);
  await assert.rejects(db.query('DELETE FROM scout_queue'),denied);
  for(let i=0;i<2;i++) {
    await ensureScoutQueue(db,40);
    assert.deepEqual((await db.query('SELECT id,client_id,vertical,location,threshold FROM scout_queue ORDER BY id')).rows,
      [0,2].map(j=>({id:ids[j].id,client_id:j===0?1:10,vertical:'auto',location:'Test city',threshold:50})));
  }
  await owner.query('UPDATE users SET email_verified=NULL WHERE id=73');
  await require('../../services/registration').ensureRegistrationSchema(db);
  assert.deepEqual((await db.query('SELECT email_verified FROM users WHERE id IN (73,74) ORDER BY id')).rows,
    [{email_verified:true},{email_verified:false}]);
  assert.equal((await owner.query('SELECT status FROM verifier_call_log')).rows[0].status,'unknown');
  await db.query("INSERT INTO verifier_call_log(email,vendor,status) VALUES ('local@example.invalid','fixture','valid')");
  await assert.rejects(db.query("UPDATE verifier_call_log SET status='changed'"),denied);
  await assert.rejects(db.query("UPDATE activity_log SET client_id=10"),denied);
  await assert.rejects(db.query("INSERT INTO emmett_warmup_config(business_day_start,daily_cap) VALUES(100,100)"),denied);
  assert.equal((await db.query('SELECT FROM emmett_warmup_config')).rowCount,5);
  await owner.query(`INSERT INTO acquisition_knowledge_objects(id,tenant_id,scope,object_type,title,
    epistemic_state,validation_state,epistemic_kind,lifecycle_state,status)
    VALUES ('obj','10','fixture','local','local','','','observed_fact','CANONICAL','test');
    INSERT INTO paige_social_content_artifacts(id,tenant_id,client_id,platform,label,body,approval_state)
    VALUES(gen_random_uuid(),'10',10,'fixture','local','local','PUBLISHED')`);
  await require('../../services/acquisitionKnowledgePersistence').ensureAcquisitionKnowledgeSchema(db);
  await require('../../packages/capabilities/contentGeneration/SocialContentStore').ensureSocialContentArtifactsTable(db);
  assert.deepEqual((await db.query('SELECT epistemic_state,validation_state FROM acquisition_knowledge_objects')).rows,
    [{epistemic_state:'OBSERVED',validation_state:'MARKET_VALIDATED'}]);
  assert.deepEqual((await db.query('SELECT approval_state,publish_state FROM paige_social_content_artifacts')).rows,
    [{approval_state:'APPROVED',publish_state:'PUBLISHED'}]);
  await owner.query('GRANT EXECUTE ON FUNCTION pf_runtime_lock_spreadsheet() TO PUBLIC');
  try { await assert.rejects(verifyRuntime(db),/Untrusted runtime operation/); }
  finally { await owner.query('REVOKE EXECUTE ON FUNCTION pf_runtime_lock_spreadsheet() FROM PUBLIC'); }
  await verifyRuntime(db);
}

module.exports={ prerequisites, publicChecks, suppression, spreadsheet, graph, maintenance };
