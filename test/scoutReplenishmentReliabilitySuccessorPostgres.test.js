'use strict';
require('./helpers/denyExternalProviders.cjs');
const test = require('node:test'), assert = require('node:assert/strict');
const {startDisposablePostgres} = require('./helpers/disposablePostgres');
const {createTrackedPostgresPool,closePostgresFixture} = require('./helpers/closePostgresPool');
const {hash} = require('../services/scoutBoundedAcquisitionBudget');
const {hash:ledger} = require('../packages/acquisition-mission/DailyOutboundPolicy');
const budget = require('../services/anchorTriggerEventResearchBudget');
const config = require('../config/scoutQueueSuccessor');
const {actor,predecessor,retired,targetingHash} = config;
const limits = {contactEnrichment:{hunter:1,prospeo:0,bouncer:1},cycleUsd:0.4,
  google_places:{text_search:0,place_details:0},serpQueries:0,procurementSerpQueries:0};
const spec = (sourceHash,policyHash)=>({predecessor,sourceHash,policyHash,targetingHash,limits,deferContactEnrichment:true});

test('reviewed mission and targeting pin',()=>{
  assert.equal(hash(spec('92b4ee97efd336185b9a8c4b457fc4ea7074d27cbd4707c6d3800e6bc55fe4f4',
    '85194d2066dd31d7efaf23b425ecf8e39b6086ff510e8708b80273c0ccf7d732')),config.digest);
  assert.equal('mission_anchor_scout_queue_'+config.digest.slice(0,20),'mission_anchor_scout_queue_55f15a20605fa158d2c8');
});

test('one atomic shadow replacement and no inherited execution authority',{timeout:90000},async t=>{
  const pg = await startDisposablePostgres('scout-continuity-');
  assert.equal(new URL(pg.connectionString).hostname,'127.0.0.1');
  const pool = createTrackedPostgresPool({connectionString:pg.connectionString});
  t.after(()=>closePostgresFixture(pool,pg));
  const q=async(s,v)=>(await pool.query(s,v)).rows;
  const P=require('../services/scoutQueueRecoveryPolicy');
  const prior={id:predecessor,objective:'Example',target_segment:'managed_facilities',status:'active',
    payload:{id:predecessor,tenantId:'10',stage:'ready',priority:'normal',structuredMission:{
      immutable:true,market:{segment:'managed_facilities'},
      targetingStrategy:require('../services/anchorTriggerEventMissionRevision').buildTargetingStrategy(),
      triggerEventResearchBudget:{authorized:true,targetingHash,deferContactEnrichment:true}}}};
  const policy={exactCanary:{binding:'fixture'}};
  const digest=hash(spec(hash(prior),ledger(policy)));
  // Pin the synthetic parent once in this isolated test process. No runtime overrides.
  const file=require.resolve('../config/scoutQueueSuccessor');
  require.cache[file].exports=Object.freeze({...config,digest});
  t.after(()=>{require.cache[file].exports=config});
  const S=require('../services/scoutQueueSuccessor');
  const canary=require('../services/emmettExactCanary');
  const cli=require('../scripts/scoutQueueSuccessor.cjs');
  const release='a'.repeat(40);
  const before={...process.env};
  t.after(()=>{for(const k in process.env) if(!(k in before)) delete process.env[k];Object.assign(process.env,before)});
  Object.assign(process.env,P.controls,{RENDER_GIT_COMMIT:release,RENDER_SERVICE_ID:'srv-dbtgtp3bc2fs73f5ukr0',
    MAX_OBJECTIVE_AUTHORITY_USER_IDS:actor,SCOUT_P0_QUEUE_ENABLED:'false'});
  delete process.env.SCOUT_P0_QUEUE_AUTHORITY;
  const migration=require('node:fs').readFileSync(require.resolve('../migrations/2026-08-19-acquisition-mission-orchestration.sql'),'utf8');
  await q(migration.slice(0,migration.indexOf('CREATE TABLE IF NOT EXISTS acquisition_mission_events')));
  await q(`CREATE TABLE users(id int primary key,role text,active boolean,client_id int);
    INSERT INTO users VALUES (33,'manager',true,10);
    CREATE TABLE clients(id int,active boolean,service_area text);
    INSERT INTO clients VALUES (10,true,'Manchester, NH');
    CREATE TABLE acquisition_outbound_programs(id text PRIMARY KEY,tenant_id text,source_mission_id text,
      policy jsonb,policy_hash text,scope_hash text,authorized_by text,authorized_at timestamptz DEFAULT now(),mode text DEFAULT 'shadow');
    CREATE UNIQUE INDEX one_open ON acquisition_outbound_programs(tenant_id) WHERE mode<>'revoked';
    CREATE TABLE acquisition_outbound_items(id text,envelope_id text,status text);
    CREATE TABLE acquisition_outbound_envelopes(id text,program_id text);
    CREATE TABLE acquisition_outbound_events(id text PRIMARY KEY,tenant_id text,program_id text,event_type text,
      envelope_id text,item_id text,payload jsonb);
    CREATE TABLE anchor_trigger_event_records(id text PRIMARY KEY,tenant_id text,mission_id text,targeting_hash text,
      invalidated_at timestamptz,record_kind text,cycle_id text,organization_key text,provenance jsonb,evidence jsonb,created_at timestamptz DEFAULT now())`);
  await q(`INSERT INTO acquisition_missions(id,tenant_id,client_id,stage,status,objective,target_segment,payload)
    VALUES($1,'10',10,'ready','active','Example','managed_facilities',$2)`,[predecessor,prior.payload]);
  await q(`INSERT INTO acquisition_outbound_programs(id,tenant_id,source_mission_id,policy,policy_hash,scope_hash,mode)
    VALUES($1,'10',$2,$3,$4,'00ebf5464f27476e5514fdea5db23bb9a9fcf3b792544fa30ff55920d036fa97','paused')`,
  [retired,predecessor,policy,ledger(policy)]);
  const record=ledger(['duplicate',predecessor,'org','cycle']);
  const control=ledger(['max_outbound_control',['old','cycle']]);
  const old={programId:'old',sourceMissionId:predecessor,cycleId:'cycle',cycleCompletedAt:'2026-12-07T12:00:00Z'};
  const run=()=>cli.main(pool,['apply',release,digest]);
  t.mock.method(canary,'containment',async()=>new Date());
  let corrupt=false;
  t.mock.method(canary,'receipt',async store=>{
    const {mode}=await store.one('SELECT mode FROM acquisition_outbound_programs WHERE id=$1',[retired]);
    return {programMode:mode,retryAllowed:false,revision:'revision',approvalId:'approval',brevoMessageId:'<fixture>',executionId:'amo_send_2c89d45b-755a-4212-b359-45ee4365b67e',authority:'consumed',
      attempts:1,canonicalSends:1,accepted:true,events:{delivered:mode==='revoked'&&corrupt?0:1}};
  });
  await assert.rejects(run(),{code:'scout_queue_cycle_evidence'});
  await q(`INSERT INTO anchor_trigger_event_records VALUES($1,'10',$2,$3,null,'duplicate','cycle','org',
    '{"cycleId":"cycle"}','{"observation":true}')`,[record,predecessor,targetingHash]);
  await assert.rejects(run(),{code:'scout_queue_cycle_evidence'});
  await q("INSERT INTO acquisition_outbound_events(id,tenant_id,program_id,event_type,payload) VALUES($1,'10','old','max_outbound_control',$2)",[control,old]);
  await require('./helpers/delivery006n.cjs')(pool,predecessor,cli,release,digest);
  const plan=await cli.main(pool,['plan',release]);
  assert.equal(plan.applied,false);
  assert.equal((await q('SELECT id FROM acquisition_missions')).length,1);
  await assert.rejects(cli.main(pool,['apply',release,config.digest]),{code:'scout_queue_controls'});
  corrupt=true;
  await assert.rejects(run(),{code:'scout_queue_canary'});
  assert.deepEqual(await q('SELECT mode FROM acquisition_outbound_programs'),[{mode:'paused'}]);
  assert.equal((await q('SELECT * FROM acquisition_outbound_events')).length,1);
  corrupt=false;
  const results=await Promise.allSettled([run(),run()]);
  assert.equal(results.filter(x=>x.value?.applied).length,1);
  await assert.rejects(run(),{code:'scout_queue_canary'});
  const ctx=await P.binding(pool);
  assert.equal(ctx.predecessorCycle,true);
  assert.equal(ctx.program.mode,'shadow');
  assert.equal(ctx.program.policy.dailyCap,0);
  assert.equal(ctx.mission.deferContactEnrichment,true);
  assert.deepEqual(ctx.mission.limits,limits);
  assert.equal(await budget.shouldDeferContactEnrichment(pool,ctx.mission),true,'general research still defers');
  assert.deepEqual(await q('SELECT id,mission_id FROM anchor_trigger_event_records'),[{id:record,mission_id:predecessor}]);
  assert.deepEqual((await q('SELECT payload FROM acquisition_outbound_events WHERE id=$1',[control]))[0].payload,old);
  await assert.rejects(ctx.store.mode(ctx.program,'active',actor),{code:'scout_queue_only'});
  await assert.rejects(ctx.store.migrateProgramPolicy(ctx.program,{},actor),{code:'scout_queue_only'});
  const invalid=async sql=>{
    const c=await pool.connect();
    try {
      await c.query('BEGIN');await c.query(sql);
      await assert.rejects(P.binding(c),{code:/^scout_queue_/});
    } finally {await c.query('ROLLBACK');c.release()}
  };
  for(const sql of [
    "UPDATE anchor_trigger_event_records SET tenant_id='11'",
    "UPDATE anchor_trigger_event_records SET targeting_hash='other'",
    "UPDATE anchor_trigger_event_records SET provenance=provenance||'{\"researchOnly\":true}'",
    "UPDATE anchor_trigger_event_records SET invalidated_at=now()",
    "UPDATE anchor_trigger_event_records SET id='forged'",
    "UPDATE anchor_trigger_event_records SET evidence='{}'",
    "UPDATE acquisition_outbound_events SET tenant_id='11' WHERE event_type='max_outbound_control'",
    "DELETE FROM acquisition_outbound_events WHERE event_type='scout_queue_successor'",
    "UPDATE acquisition_missions SET payload=jsonb_set(payload,'{predecessorMissionId}','\"other\"') WHERE id LIKE 'mission_anchor_scout_queue_%'",
    "UPDATE acquisition_missions SET payload=jsonb_set(payload,'{structuredMission,immutable}','false')",
    "UPDATE acquisition_missions SET payload=jsonb_set(payload,'{structuredMission,market,segment}','\"other\"')",
    "UPDATE acquisition_missions SET payload=jsonb_set(payload,'{structuredMission,triggerEventResearchBudget,deferContactEnrichment}','false')",
    "UPDATE acquisition_outbound_programs SET authorized_by='99' WHERE mode='shadow'",
  ])await invalid(sql);
});
