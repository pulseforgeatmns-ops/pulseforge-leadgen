'use strict';
const {test}=require('node:test');
const assert=require('node:assert/strict');
const {Pool}=require('pg');
const {startDisposablePostgres}=require('./helpers/disposablePostgres');
const {prepare}=require('../scripts/prepareRuntimeSchema005d');
const {TABLE}=require('../scripts/lib/runtimePreparationReceipts005k');
const mira=require('../utils/miraSchema');
const tiered=require('../utils/tieredEnrichmentSchema');
const phases=[
 {name:'mira',action:db=>mira.ensureMiraSchema(db),
  objects:['capture_inbox','client_notes','ideas','content_seeds','blockers','refs',
    'reminders','daily_anchors','mira_corrections','mira_warm_capture_log',
    'idx_capture_inbox_status','idx_capture_inbox_received_at',
    'idx_client_notes_client_id','idx_client_notes_created_at'],
  columns:[['prospects','mira_archived'],['prospects','mira_archived_at'],
    ['prospects','mira_archive_reason']],table:'capture_inbox',
  insert:`INSERT INTO capture_inbox(content_type,raw_text) VALUES('text','Synthetic') RETURNING id`},
 {name:'tiered_enrichment',action:db=>tiered.ensureTieredEnrichmentSchema(db,{ownerPreparation:true}),
  prepared:db=>tiered.ensureTieredEnrichmentSchema(db),
  objects:['enrichment_manual_queue','enrichment_manual_queue_client_status_idx'],
  columns:[['prospects','practice_area'],['prospects','firm_size'],
    ['prospects','enrichment_status'],['prospects','enrichment_resolved_tier'],
    ['prospects','enrichment_provenance'],['prospects','enrichment_checked_at'],
    ['companies','practice_area'],['companies','firm_size'],['companies','enrichment_provenance']],
  table:'enrichment_manual_queue',
  insert:`INSERT INTO enrichment_manual_queue(client_id,prospect_id,company_name)
    VALUES(901,'90100000-0000-4000-8000-000000000001','Synthetic') RETURNING id`},
];

test('005T Mira and tiered enrichment owner recovery', {timeout:30000},async t=>{
 const pg=await startDisposablePostgres('005t-mira-');assert.equal(pg.serverMajor,18);
 const owner=new Pool({connectionString:pg.connectionString});owner.on('error',()=>{});
 t.after(async()=>{await owner.end();await pg.stop();});
 const keys=['PF_SCHEMA_PREPARATION_APPROVED','PF_PREPARED_RUNTIME_SCHEMA','PF_SCHEMA_PREPARATION_EXPECTED_ROLE'];
 const prior=keys.map(key=>process.env[key]);
 process.env.PF_SCHEMA_PREPARATION_APPROVED='1';process.env.PF_PREPARED_RUNTIME_SCHEMA='0';
 process.env.PF_SCHEMA_PREPARATION_EXPECTED_ROLE='postgres';
 t.after(()=>keys.forEach((key,i)=>{if(prior[i]===undefined)delete process.env[key];else process.env[key]=prior[i];}));
 await owner.query(`CREATE TABLE clients(id INTEGER PRIMARY KEY);
   CREATE TABLE prospects(id UUID PRIMARY KEY,client_id INTEGER);
   CREATE TABLE companies(id UUID PRIMARY KEY,client_id INTEGER);
   INSERT INTO clients VALUES(901);
   INSERT INTO prospects VALUES('90100000-0000-4000-8000-000000000001',901);
   INSERT INTO companies VALUES('90100000-0000-4000-8000-000000000002',901)`);
 const args={pool:owner,receiptRevision:'6'.repeat(40),
   ensureUsersTable:async()=>{},ensureClientArchitecture:async()=>{}};
 for(const phase of phases)await t.test(phase.name,async()=>{
   const run=action=>prepare({...args,steps:[[phase.name,action,{transactional:true}]]});
   await assert.rejects(run(async db=>{await phase.action(db);throw new Error('synthetic_post_ddl_failure');}),
     /synthetic_post_ddl_failure/);
   for(const object of phase.objects)assert.equal((await owner.query('SELECT to_regclass($1) AS value',
     [`public.${object}`])).rows[0].value,null,object);
   for(const [table,column] of phase.columns)assert.equal((await owner.query(`SELECT count(*)::int AS n
     FROM information_schema.columns WHERE table_schema='public' AND table_name=$1
     AND column_name=$2`,[table,column])).rows[0].n,0,column);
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
   await owner.query(phase.insert);
   await run(phase.action);
   assert.equal((await owner.query(`SELECT count(*)::int AS n FROM ${phase.table}`)).rows[0].n,1);
   if(phase.name==='mira'){
     await owner.query(`INSERT INTO daily_anchors(client_id,anchor_date)
       VALUES(901,'2026-12-16')`);
     assert.equal((await owner.query(`SELECT id FROM capture_inbox`)).rows[0].id,'1');
     assert.equal((await owner.query(`INSERT INTO capture_inbox(content_type,raw_text)
       VALUES('text','Next') RETURNING id`)).rows[0].id,'2');
     await assert.rejects(owner.query(`INSERT INTO daily_anchors(client_id,anchor_date)
       VALUES(901,'2026-12-16')`),{code:'23505'});
   } else {
     assert.equal((await owner.query(`SELECT id FROM enrichment_manual_queue`)).rows[0].id,'1');
     await assert.rejects(owner.query(`INSERT INTO enrichment_manual_queue
       (client_id,prospect_id,company_name) VALUES(901,
       '90100000-0000-4000-8000-000000000001','Duplicate')`),{code:'23505'});
   }
 });
 await owner.query(`ALTER TABLE daily_anchors ALTER COLUMN client_id DROP NOT NULL;
   UPDATE daily_anchors SET client_id=NULL WHERE anchor_date='2026-12-16'`);
 const replay=action=>prepare({...args,steps:[['mira',action,{transactional:true}]]});
 await assert.rejects(replay(async db=>{await mira.ensureMiraSchema(db);
   throw new Error('synthetic_backfill_failure');}),/synthetic_backfill_failure/);
 assert.equal((await owner.query(`SELECT client_id FROM daily_anchors
   WHERE anchor_date='2026-12-16'`)).rows[0].client_id,null);
 await replay(db=>mira.ensureMiraSchema(db));
 assert.equal((await owner.query(`SELECT client_id FROM daily_anchors
   WHERE anchor_date='2026-12-16'`)).rows[0].client_id,1);
 await owner.query(`CREATE ROLE lw_005t_mira_runtime LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT;
   REVOKE CREATE ON SCHEMA public FROM PUBLIC;
   GRANT CONNECT ON DATABASE postgres TO lw_005t_mira_runtime;
   GRANT USAGE ON SCHEMA public TO lw_005t_mira_runtime`);
 const runtime=new Pool({connectionString:pg.connectionString.replace('postgres@','lw_005t_mira_runtime@')});
 runtime.on('error',()=>{});t.after(async()=>runtime.end());
 process.env.PF_PREPARED_RUNTIME_SCHEMA='1';
 await mira.ensureMiraSchema(runtime);
 await phases[1].prepared(runtime);
 assert.equal((await runtime.query(`SELECT has_schema_privilege(current_user,'public','CREATE') AS allowed`)).rows[0].allowed,false);
});
