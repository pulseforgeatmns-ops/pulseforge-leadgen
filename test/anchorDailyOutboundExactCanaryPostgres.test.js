'use strict';
const test = require('node:test');
const assert = require('node:assert/strict');
require('./helpers/denyExternalProviders.cjs');
const { Pool } = require('pg');
const { startDisposablePostgres } = require('./helpers/disposablePostgres');
const { hash } = require('../packages/acquisition-mission/DailyOutboundPolicy');
const { contentDigest, materializeExact, validateExact } = require('../services/paigeExactCopy');
const { windowCheck, checkRequest, assertSnapshot, consume } = require('../services/emmettExactCanary');
const { service } = require('../services/governedOutbound');

const copy = { subject:'Cleaning for your showroom',
  body:'Hi Grace,\n\nWould you like a quote for cleaning your showroom?\n\nBest,\nLocal Services\n\nAdvertisement from Local Services\n123 Example Lane, Example, NH 03000\nTo stop receiving emails, reply “unsubscribe.”' };
const scope = {tenantId:'10',missionId:'m',operatorId:33,candidateId:'k',prospectId:'p',companyId:'c',
  company:'Example',email:'grace@example.test',contentDigest:contentDigest(copy),decisionHash:'verified',
  senderEmail:'owner@example.test',senderName:'Owner',priorRevision:'rev1'};
const crm={id:'p',company_id:'c',company_name:'Example',email:scope.email};
const variant={candidateId:'k',companyName:'Example'};
const decision={record_hash:scope.decisionHash,prospect_id:'p',company_id:'c'};

test('exact wire bytes and provenance survive approval, no normalization or substitutions',()=>{
  const compose=(edit={})=>materializeExact({copy,scope,...edit},variant,{tenantId:'10'},crm,decision);
  const r=compose();
  assert.equal(r.ok,true);
  assert.deepEqual(r.message,copy);
  assert.equal(r.provenance.approval,hash(scope));
  assert.equal(r.provenance.supersedes,'rev1');
  for(const edit of [{body:copy.body+' '},{subject:copy.subject+' '},{body:copy.body.replace('“','"')}]){
    assert.throws(()=>compose({copy:{...copy,...edit}}));
  }
  for(const edit of [{email:'new@example.test'},{prospectId:'q'},{companyId:'d'},{tenantId:'11'},{candidateId:'x'}]){
    assert.throws(()=>compose({scope:{...scope,...edit}}));
  }
  assert.throws(()=>validateExact({...copy,body:copy.body.split('Advertisement')[0]},{}),{code:'exact_compliance_footer'});
  assert.throws(()=>validateExact({...copy,subject:'A\nBcc: another@example.test'},{}));
  assert.throws(()=>checkRequest({tenantId:'10',operatorId:33,copy}),{code:'emmett_exact_approval'});
  const entry={...scope,sender:scope,revision:'rev2',message:{...r.message,candidateId:'k',
    qualificationRecordHash:'verified',qualificationDisposition:'pursue'}};
  assertSnapshot(scope,entry,'rev2');
  for(const patch of [{email:'a@example.test'},{revision:'rev1'},{sender:{...scope,senderName:'Other'}},
    {message:{...entry.message,subject:'substitute'}},{message:{...entry.message,qualificationRecordHash:'old'}}]){
    assert.throws(()=>assertSnapshot(scope,{...entry,...patch},'rev2'));
  }
});

test('half-open Eastern business window, no expired send or recurring tick',async()=>{
  const p={startsAt:'2026-12-17T14:00:00.000Z',expiresAt:'2026-12-17T22:00:00.000Z',
    timeZone:'America/New_York',weekdays:[1,2,3,4,5],startHour:9,endHour:17,exactCanary:{}};
  windowCheck(p,new Date(p.startsAt),true);
  windowCheck(p,new Date(Date.parse(p.expiresAt)-1),true);
  assert.throws(()=>windowCheck(p,new Date(Date.parse(p.startsAt)-1),true));
  assert.throws(()=>windowCheck(p,new Date(p.expiresAt),true));
  assert.throws(()=>windowCheck(p,new Date(p.expiresAt),false));
  const api=service({tenantId:'10',pool:{},adapters:{},enabled:()=>true});
  api.store.program=async()=>({id:'synthetic',policy:p,mode:'active'});
  api.store.lock=fn=>fn();
  api.store.event=api.store.health=async()=>{};
  assert.equal((await api.tick()).halted,'exact_manual_only');
  await assert.rejects(api.setMode('synthetic','active',null,{id:33,role:'admin'}),{code:'exact_manual_only'});
});

test('exact revision plans on the reviewed successor only, retaining live capacity checks',async()=>{
  const amo=require('../packages/acquisition-mission');
  const steps=require('../packages/max/workspace/AmoOperatorApproval');
  const { liveScoutStub }=require('../packages/max/workspace/tests/amoTestRuntime');
  const { fixtureInfrastructureSnapshot }=require('../packages/max/workspace/EmmettCapacityExecution');
  const engine=amo.createAcquisitionMissionEngine();
  const mission=engine.create({tenantId:'10',objective:'Acquire commercial cleaning customers in Manchester NH for law firms.',targetSegment:'Law Firms'});
  for(const step of [steps.advancePlanAfterApproval,steps.advanceDiscoveryAfterApproval,
    steps.advancePrioritizationAfterApproval,steps.advanceMaxPrioritization,
    steps.advanceAcquisitionApproach,steps.advancePaigeVariants,steps.advanceEmmettCapacity]){
    await step({engine,mission:engine.get(mission.id,'10'),tenantId:'10',
      question:'Approved.',runScout:liveScoutStub,allowFixtureFallback:true});
  }
  const snapshot=engine.inspect(mission.id,{tenantId:'10'});
  const priorPaige=amo.findPaigeVariants(snapshot.contributions,snapshot.mission);
  const beforeRevision=amo.computePreparedArtifactRevision(mission.id,snapshot.contributions);
  const { adapters }=require('../services/governedOutboundAdapters');
  const { assessOperatingCapacity }=require('../packages/emmett-outbound');
  const { policy }=require('../packages/acquisition-mission/DailyOutboundPolicy');
  const at=new Date('2026-12-17T15:05:34.851Z');
  const p=policy({tenantId:'10',sourceMissionId:'source',senderEmail:scope.senderEmail,
    inboxIntegrationId:'inbox',aoOwnerIds:[33],startsAt:'2026-12-17T14:00:00.000Z',
    expiresAt:'2026-12-17T22:00:00.000Z',dailyCap:1,totalCap:1},at);
  const prior={...p,startsAt:'2026-12-01T14:00:00.000Z',expiresAt:'2026-12-10T18:50:18.082Z'};
  const old=Object.freeze({id:'old',tenant_id:'10',authorized_by:'33',mode:'shadow',
    policy:Object.freeze(prior),policy_hash:hash(prior),scope_hash:'market'});
  const binding={...scope,missionId:mission.id,priorRevision:beforeRevision,predecessor:old.id,policyHash:old.policy_hash,approval:'reviewed'};
  p.enrichmentLimit=0;
  p.preparationAttemptsPerDay=0;
  p.exactCanary={approval:binding.approval,binding:hash(binding),day:'2026-12-17'};
  const reviewHash=hash({scope:binding,policy:p,scopeHash:old.scope_hash});
  const assessment=(policy,recommended,totalAttempted)=>assessOperatingCapacity({policy,now:at,
    assessed:{capacity:{recommended},governor:{outcome:'proceed'}},totalAttempted});
  assert.equal(assessment(prior,5,0).planningDailyCapacity,0);
  let seen, recommended=5, attempted=0;
  let revisions=0;
  const adapter=adapters({}, {tenantId:'10',persist:false,runtime:{engine:()=>engine},infrastructure:async program=>{
    seen=program;
    const result=assessment(program.policy,recommended,attempted);
    if(!result.planningDailyCapacity)throw Object.assign(Error(),{code:'emmett_capacity_exhausted'});
    assert.equal(result.authorizationLimitedCapacity,1);
    return {snapshot:fixtureInfrastructureSnapshot('10')};
  }});
  const run=(edits={})=>adapter.reviseExact(snapshot,old,edits.scope||binding,async()=>{
    revisions++;
    return {...priorPaige.payload,variants:priorPaige.payload.variants.map(v=>({...v,...copy}))};
  },{p,reviewHash,...edits});
  const result=await run();
  assert.equal(result.action,'revise_prepared_outreach');
  const after=engine.inspect(mission.id,{tenantId:'10'});
  assert.notEqual(amo.computePreparedArtifactRevision(mission.id,after.contributions),beforeRevision);
  assert.equal(contentDigest(amo.findPaigeVariants(after.contributions,after.mission).payload.variants[0]),scope.contentDigest);
  assert.equal(after.mission.pendingOperatorDecision.kind,amo.OPERATOR_DECISION_KINDS.EXECUTION_APPROVAL);
  assert.equal(seen.id,'outbound_'+hash([p,old.scope_hash,'33']).slice(0,24));
  assert.equal(seen.policy,p);
  assert.equal(old.policy.expiresAt,'2026-12-10T18:50:18.082Z');
  recommended=0;
  await assert.rejects(run(),{code:'emmett_capacity_exhausted'});
  recommended=5;attempted=1;
  await assert.rejects(run(),{code:'emmett_capacity_exhausted'});
  seen=null;
  await assert.rejects(run({p:{...p,totalCap:2}}),{code:'exact_revision_scope'});
  await assert.rejects(run({reviewHash:'changed'}),{code:'exact_revision_scope'});
  await assert.rejects(run({scope:{...binding,missionId:'other'}}),{code:'exact_revision_scope'});
  assert.equal(seen,null);
  assert.equal(revisions,1);
});

test('PostgreSQL serializes the single-use authority before dispatch and never replays after a crash',async t=>{
  const server=await startDisposablePostgres('emmett-exact-');
  const pool=new Pool({connectionString:server.connectionString});
  t.after(async()=>{await pool.end();await server.stop()});
  await pool.query(`CREATE TABLE acquisition_outbound_programs(id text PRIMARY KEY,tenant_id text,mode text,policy_hash text,policy jsonb);
    CREATE TABLE acquisition_outbound_envelopes(id text PRIMARY KEY,tenant_id text,program_id text,manifest_hash text,approval_id text,status text);
    CREATE TABLE acquisition_outbound_items(id text PRIMARY KEY,tenant_id text,envelope_id text,status text,attempted_at timestamptz,snapshot jsonb);
    CREATE TABLE acquisition_outbound_events(id text PRIMARY KEY,tenant_id text,program_id text,envelope_id text,item_id text,event_type text,payload jsonb);
    INSERT INTO acquisition_outbound_envelopes VALUES('en','10','pr','mh','approval','authorized');
    INSERT INTO acquisition_outbound_items VALUES('it','10','en','pending',NULL,'{}');`);
  const policy={startsAt:new Date(Date.now()-60000).toISOString(),expiresAt:new Date(Date.now()+120000).toISOString()};
  const p={id:'pr',policy_hash:hash(policy),policy};
  const e={id:'en',manifest_hash:'mh',approval_id:'approval'};
  const i={id:'it',snapshot:{}};
  await pool.query("INSERT INTO acquisition_outbound_programs VALUES('pr','10','shadow',$1,$2)",[p.policy_hash,p.policy]);
  async function run(item=i) {
    const db=await pool.connect();
    try{
      await db.query('BEGIN');
      await consume(db,p,e,item,'binding');
      await db.query('COMMIT');
    }catch(err){await db.query('ROLLBACK');throw err}
    finally{db.release(true)}
  }
  await assert.rejects(run({...i,snapshot:{email:'other@example.test'}}));
  const results=await Promise.allSettled([run(),run()]);
  assert.equal(results.filter(x=>x.status==='fulfilled').length,1);
  // Simulate a restart after an uncertain handoff, even with a restored shadow state.
  await pool.query("UPDATE acquisition_outbound_programs SET mode='shadow'");
  await assert.rejects(run(),{code:'23505'});
  assert.equal((await pool.query('SELECT * FROM acquisition_outbound_events')).rowCount,1);
  assert.equal((await pool.query('SELECT mode FROM acquisition_outbound_programs')).rows[0].mode,'shadow');
});
