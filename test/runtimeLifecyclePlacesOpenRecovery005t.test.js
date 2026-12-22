'use strict';
const {test}=require('node:test');
const assert=require('node:assert/strict');
const {Pool}=require('pg');
const {startDisposablePostgres}=require('./helpers/disposablePostgres');
const {prepare}=require('../scripts/prepareRuntimeSchema005d');
const {TABLE}=require('../scripts/lib/runtimePreparationReceipts005k');
const lifecycle=require('../utils/lifecycleSchema');
const places=require('../utils/placesCostAttribution');
const open=require('../utils/openSignalGate');
const phases=[
 {name:'lifecycle',action:db=>lifecycle.ensureLifecycleSchema(db,{ownerPreparation:true}),
  prepared:db=>lifecycle.ensureLifecycleSchema(db),
  objects:['prospect_lifecycle_events','prospect_notes',
    'prospect_lifecycle_events_idempotency_idx','prospect_lifecycle_events_prospect_idx',
    'prospect_notes_prospect_idx'],columns:[['clients','setter_qualification_threshold']],
  table:'prospect_lifecycle_events',insert:`INSERT INTO prospect_lifecycle_events
    (client_id,prospect_id,to_stage,source,idempotency_key,lifecycle_reason)
    VALUES(901,'90100000-0000-4000-8000-000000000001','synthetic','synthetic',
      'synthetic-key','nurture')`},
 {name:'places_attribution',action:db=>places.ensurePlacesAttributionSchema(db,{ownerPreparation:true}),
  prepared:db=>places.ensurePlacesAttributionSchema(db),
  objects:['places_api_requests','places_api_requests_created_at_idx',
    'places_api_requests_feature_idx','places_api_requests_endpoint_idx',
    'places_api_requests_mission_id_idx','places_api_requests_normalized_query_idx',
    'places_api_requests_hypothesis_id_idx'],table:'places_api_requests',
  insert:`INSERT INTO places_api_requests(caller,feature,endpoint,cost_class)
    VALUES('synthetic','synthetic','synthetic','synthetic')`,sequence:true},
 {name:'open_signal',action:db=>open.ensureOpenSignalSchema(db,{ownerPreparation:true}),
  prepared:db=>open.ensureOpenSignalSchema(db),
  objects:['email_events_open_source_idx','email_events_message_event_idx'],
  columns:[['email_events','open_source'],['email_events','open_source_reason'],
    ['email_events','open_source_classified_at'],['email_events','user_agent'],
    ['email_events','ip_address']],table:'email_events',count:1,
  insert:`UPDATE email_events SET open_source='human',open_source_reason='synthetic'
    WHERE id=1`},
];

test('005T lifecycle, Places and open-signal owner recovery', {timeout:30000},async t=>{
 const pg=await startDisposablePostgres('005t-three-');assert.equal(pg.serverMajor,18);
 const owner=new Pool({connectionString:pg.connectionString});owner.on('error',()=>{});
 t.after(async()=>{await owner.end();await pg.stop();});
 const keys=['PF_SCHEMA_PREPARATION_APPROVED','PF_PREPARED_RUNTIME_SCHEMA','PF_SCHEMA_PREPARATION_EXPECTED_ROLE'];
 const prior=keys.map(key=>process.env[key]);
 process.env.PF_SCHEMA_PREPARATION_APPROVED='1';process.env.PF_PREPARED_RUNTIME_SCHEMA='0';
 process.env.PF_SCHEMA_PREPARATION_EXPECTED_ROLE='postgres';
 t.after(()=>keys.forEach((key,i)=>{if(prior[i]===undefined)delete process.env[key];else process.env[key]=prior[i];}));
 await owner.query(`CREATE TABLE clients(id INTEGER PRIMARY KEY);
   CREATE TABLE prospects(id UUID PRIMARY KEY,client_id INTEGER);
   CREATE TABLE email_events(id INTEGER PRIMARY KEY,client_id INTEGER,
     prospect_id UUID,event_at TIMESTAMPTZ,event_type TEXT,brevo_message_id TEXT);
   INSERT INTO clients VALUES(901);
   INSERT INTO prospects VALUES('90100000-0000-4000-8000-000000000001',901);
   INSERT INTO email_events VALUES(1,901,'90100000-0000-4000-8000-000000000001',
     now(),'opened','message-synthetic')`);
 const args={pool:owner,receiptRevision:'5'.repeat(40),
   ensureUsersTable:async()=>{},ensureClientArchitecture:async()=>{}};
 for(const phase of phases)await t.test(phase.name,async()=>{
   const run=action=>prepare({...args,steps:[[phase.name,action,{transactional:true}]]});
   await assert.rejects(run(async db=>{await phase.action(db);throw new Error('synthetic_post_ddl_failure');}),
     /synthetic_post_ddl_failure/);
   for(const object of phase.objects)assert.equal((await owner.query('SELECT to_regclass($1) AS value',
     [`public.${object}`])).rows[0].value,null,object);
   for(const [table,column] of phase.columns||[])assert.equal((await owner.query(`SELECT count(*)::int AS n
     FROM information_schema.columns WHERE table_schema='public' AND table_name=$1
     AND column_name=$2`,[table,column])).rows[0].n,0,column);
   if(phase.name==='open_signal')assert.equal((await owner.query(`SELECT count(*)::int AS n
     FROM pg_type WHERE typname='open_source'`)).rows[0].n,0);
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
     FROM information_schema.columns WHERE table_schema='public' AND table_name=$1
     AND column_name=$2`,[table,column])).rows[0].n,1,column);
   await owner.query(phase.insert);
   await run(phase.action);
   assert.equal((await owner.query(`SELECT count(*)::int AS n FROM ${phase.table}`)).rows[0].n,1);
   if(phase.name==='lifecycle'){
     await assert.rejects(owner.query(`INSERT INTO prospect_lifecycle_events
       (client_id,prospect_id,to_stage,source,idempotency_key,lifecycle_reason)
       VALUES(901,'90100000-0000-4000-8000-000000000001','synthetic','synthetic',
         'synthetic-key','nurture')`),{code:'23505'});
     assert.equal((await owner.query('SELECT count(*)::int AS n FROM prospects')).rows[0].n,1);
   }
   if(phase.sequence)assert.equal((await owner.query(`INSERT INTO places_api_requests
     (caller,feature,endpoint,cost_class) VALUES('next','synthetic','synthetic','synthetic')
     RETURNING id`)).rows[0].id,'2');
   if(phase.name==='open_signal'){
     assert.equal((await owner.query('SELECT open_source::text AS value FROM email_events')).rows[0].value,'human');
     assert.equal((await owner.query(`SELECT count(*)::int AS n FROM pg_type
       WHERE typname='open_source'`)).rows[0].n,1);
   }
 });
 await owner.query(`CREATE ROLE lw_005t_runtime LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT;
   REVOKE CREATE ON SCHEMA public FROM PUBLIC;
   GRANT CONNECT ON DATABASE postgres TO lw_005t_runtime;
   GRANT USAGE ON SCHEMA public TO lw_005t_runtime`);
 const runtime=new Pool({connectionString:pg.connectionString.replace('postgres@','lw_005t_runtime@')});
 runtime.on('error',()=>{});t.after(async()=>runtime.end());
 process.env.PF_PREPARED_RUNTIME_SCHEMA='1';
 for(const phase of phases)await phase.prepared(runtime);
 assert.equal((await runtime.query(`SELECT has_schema_privilege(current_user,'public','CREATE') AS allowed`)).rows[0].allowed,false);
});
