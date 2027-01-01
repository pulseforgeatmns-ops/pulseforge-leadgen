'use strict';
// Integration rehearsal against disposable PostgreSQL only. No external effects.
const test=require('node:test'),assert=require('node:assert/strict');
const fs=require('node:fs'),vm=require('node:vm'),{createRequire}=require('node:module');
const {Pool}=require('pg');
const {startDisposablePostgres}=require('./helpers/disposablePostgres');

function fixture(){
  const filename=require.resolve('./anchorScopedResumeCrmPreparationPostgres.test');
  const local=createRequire(filename),module={exports:{}};
  vm.runInNewContext(fs.readFileSync(filename,'utf8')+'\nmodule.exports={setup};',{
    module,exports:module.exports,__dirname,process,console,
    require(id){return id==='node:test'?()=>{}:local(id);}
  },{filename});
  return module.exports.setup;
}
function syntheticCatalog(t){
  const book={sender:'sender@synthetic-recovery.test',name:'Synthetic Sender',series:{
    dental:{kind:'relationship',steps:Array.from({length:4},()=>({
      subject:'Evening cleaning at [Practice]',
      body:'Hi [First name],\n\nI run Anchor Cleaning in Manchester. We can plan nightly cleaning at [Practice] after you close at [Closing time] on [Late day]. Your team could check the visit report in our client portal before the first patient arrives.\n\nCould I send you a sample report?\n\nSynthetic Sender\nAnchor Cleaning\n\nAdvertisement from Anchor Cleaning\n123 Example Street, Manchester, NH 03101\nTo opt out, reply "unsubscribe".'
    }))}
  }};
  // The private catalog is absent in CI. Substitute only the catalog loader
  // in this isolated test process. Keep V3 rendering and all evidence checks.
  const filename=require.resolve('../services/anchorV3'),old=require.cache[filename];
  const module={exports:{}};
  const src=fs.readFileSync(filename,'utf8').replace(/function catalog\(\) \{[\s\S]*?\n\}/,'function catalog(){ return synthetic; }');
  vm.runInThisContext('(function(require,module,exports,synthetic){'+src+'\n})',{filename})(createRequire(filename),module,module.exports,book);
  require.cache[filename]={...module,filename,loaded:true,id:filename};
  t.after(()=>{if(old)require.cache[filename]=old;else delete require.cache[filename];});
}

test('saved qualified business recovers failed contact, transfers release, reserves verification, CRM, READY and shadow without sending',
  {skip:process.env.ANCHOR_OUTBOUND_TEST_POSTGRES!=='true',timeout:120000},async t=>{
  const pg=await startDisposablePostgres('anchor-continuous-handoff-');
  const pool=new Pool({connectionString:pg.connectionString,max:12});
  t.after(async()=>{require('../services/acquisitionMissionRuntime').resetAcquisitionMissionRuntime();await pool.end();await pg.stop();});
  const blocked=()=>assert.fail('external request forbidden');
  for(const method of ['get','post','request'])t.mock.method(require('axios'),method,blocked);
  t.mock.method(require('node:https'),'request',blocked);
  t.mock.method(globalThis,'fetch',blocked);
  syntheticCatalog(t);
  const at='2026-10-19T16:00:00Z',now=Date.parse(at);
  t.mock.timers.enable({apis:['Date'],now});
  const env={ANCHOR_RESEARCH_PROVIDERS_PAUSED:'true',ANCHOR_GOVERNED_OUTBOUND_ENABLED:'true',BOUNCER_ENABLED:'true',BOUNCER_API_KEY:'synthetic-test',ANCHOR_MONID_ENABLED:'true',EXA_API_KEY:'synthetic-test'};
  for(const [key,value] of Object.entries(env)){
    const old=process.env[key];process.env[key]=value;
    t.after(()=>{if(old===undefined)delete process.env[key];else process.env[key]=old;});
  }
  const f=await fixture()(pool);
  await pool.query("ALTER TABLE acquisition_outbound_programs ALTER COLUMN mode SET DEFAULT 'shadow';"+
    "ALTER TABLE companies ALTER COLUMN id SET DEFAULT gen_random_uuid()::text;"+
    "ALTER TABLE prospects ALTER COLUMN id SET DEFAULT gen_random_uuid()::text,ADD COLUMN updated_at timestamptz,ADD COLUMN first_name text,ADD COLUMN last_name text,ADD COLUMN job_title text,ADD COLUMN verified_at timestamptz,ADD COLUMN email_verification_method text;"+
    "CREATE TABLE verifier_call_log(vendor text,email text,status text,response_payload jsonb,duration_ms int);"+
    "CREATE TABLE knowledge_evidence(tenant_id text,id text PRIMARY KEY,body jsonb,metadata jsonb,created_at timestamptz,updated_at timestamptz);"+
    "CREATE TABLE IF NOT EXISTS acquisition_candidate_decisions(id text PRIMARY KEY,tenant_id text,candidate_id text,prospect_id text,company_id text,mission_id text,program_id text,disposition text,record jsonb,record_hash text,evaluator_version text,decided_at timestamptz);"+
    "CREATE TABLE anchor_v3_followups(first_item_id text,step smallint,status text,tenant_id text,local_day date,program_id text,attempted_at timestamptz,provider_message_id text);"+
    "INSERT INTO users(id,client_id,role,active) VALUES('33',10,'manager',true)");
  const G=require('../services/anchorContinuousGrant'),R=require('../services/anchorRampGrant');
  const I=require('../services/anchorInventoryWorker'),pair=require('../services/anchorPairResume');
  const P=require('../services/anchorContinuousProjection'),S=require('../services/anchorContinuousResearch');
  const worker=require('../services/anchorContinuousWorker'),prep=require('../services/anchorContinuousPreparation');
  const {hash}=require('../packages/acquisition-mission/DailyOutboundPolicy');
  const scope={...f.program.policy,sender:f.client.sender_email,inbox:f.integration.id,operatorId:'33',owners:[1],prior:R.ROOT,
    dailyCap:50,totalCap:879,minimumSpacing:9,catalog:require('../services/anchorV3').DIGEST,expiresAt:'2026-11-18T00:00:00.000Z'};
  await pool.query("UPDATE acquisition_outbound_programs SET policy=policy || jsonb_build_object('anchorRampGrant',$1::text) WHERE id=$2",[hash('ramp'),f.program.id]);
  t.mock.method(require('../services/anchorEmailRecoveryRetirement'),'readRetirement',async()=>({id:'synthetic-retirement'}));
  Object.assign(scope,{revision:G.FROM,purpose:'anchor_emmett_v3_30d',maxSequenceStep:4});
  const payload={type:'anchor_ramp_approved',scope};
  const ramp={id:hash(payload),event_type:payload.type,payload};
  const original={type:'anchor_inventory_approved',scope:I.bounds({startsAt:scope.startsAt,expiresAt:scope.expiresAt,revision:G.FROM,actorId:'33'})};
  const inventory={id:hash(original),event_type:original.type,payload:original};
  const prior={to:G.FROM,ramp:ramp.id,inventory:inventory.id},before=hash([prior,ramp,inventory]);
  let revision=G.RECOVERY_FROM;
  t.mock.method(I,'context',async()=>({revision,now}));
  t.mock.method(I,'last',async()=>inventory);

  t.mock.method(pair,'receipt',async()=>prior);
  t.mock.method(pair,'bound',async()=>G.FROM);
  t.mock.method(R,'latest',async()=>ramp);

  t.mock.method(R,'current',async()=>({id:ramp.id,scope,now:new Date(now)}));
  t.mock.method(R,'guard',async()=>({today:0}));
  t.mock.method(require('../services/scoutQueueAdmission'),'operator',async()=>true);
  t.mock.method(require('../utils/freshConfirmation'),'consume',async()=>true);
  const actor={id:'33',role:'manager',sessionId:'synthetic'},accounts={bouncer:1};
  await assert.rejects(G.approve(pool,actor,{accounts}),{code:'continuous_free_confirmation'});
  const request={accounts,freeOnlyConfirmed:true};
  const {planHash}=await G.approve(pool,actor,request);
  await G.approve(pool,actor,{...request,planHash});
  await pool.query("UPDATE acquisition_outbound_events SET created_at=$1 WHERE id=$2",[at,planHash]);
  let g=await G.current(pool);
  const originalRelease=await G.receipt(pool,revision),originalGrant=hash(g.scope);
  const page={sourceUrl:'https://example-dental.test/',capturedAt:new Date(now).toISOString(),
    html:'<html><head><title>Example Dental</title></head><body><h1>Example Dental</h1><p>42 Main Street, Bedford, NH 03110</p><p>New patients and dental services</p><p>Office hours Thursday: 8:00 AM to 7:00 PM</p><article><h3>Jane Sample</h3><p>Practice Manager</p><p>jsample@example-dental.test</p></article></body></html>'};
  const initial={...page,html:page.html.replace('<p>jsample@example-dental.test</p>','')};
  const rows=S.discoveredRows(initial,'Bedford','dental');assert.equal(rows.length,1);
  const row=rows[0],candidate=S.stableCandidate(row);
  await worker.write(pool,candidate,'discovered',null,{grant:g.id,row,sourceUrl:initial.sourceUrl,proof:S.pageProof(initial)});
  let fallbackCalls=0,monidAttempts=0;
  const net=require('../services/anchorSearchHttp');
  t.mock.method(net,'capture',async(_web,url)=>url.endsWith('/staff')?{...page,sourceUrl:url}:initial);
  t.mock.method(net,'search',async(provider,domain,company,city,web,request,person)=>{
    assert.equal(provider,'exa');assert.equal(person,'Jane Sample');fallbackCalls++;
    assert.equal((await G.counts(pool,g,'exa')).remaining,0);
    return ['https://example-dental.test/staff'];
  });
  t.mock.method(require('../services/anchorMonidCandidate'),'continuousEnrich',async()=>{
    monidAttempts++;throw Object.assign(Error('synthetic ambiguous rejection'),{code:'monid_http_error'});
  });
  t.mock.method(require('../services/anchorInventory'),'inventory',async()=>[]);
  await pool.query('CREATE TABLE scout_unenriched(id int,client_id int)');
  t.mock.method(require('../services/anchorReleaseTransfer'),'bound',async()=>G.FROM);
  let verifications=0;
  t.mock.method(require('../utils/bouncerSpend'),'meteredBouncerEmailVerify',async({email})=>{
    verifications++;
    assert.equal((await G.counts(pool,g,'bouncer')).remaining,0);
    return {response:{ok:true},raw:{email,status:'deliverable',domain:{acceptAll:'no',disposable:'no'},account:{role:'no'}}};
  });
  const altered={...page,html:page.html.replace('Thursday: 8:00 AM to 7:00 PM','Hours available by phone')};
  const missing=S.qualify(row,[altered],now);
  assert.throws(()=>prep.reviewCopy(require('../services/anchorV3').catalog(),row,missing,missing.contact),{code:'continuous_copy_field_review'});
  assert.equal((await worker.cycle(pool,g)).step,'research');
  assert.equal((await worker.cycle(pool,g)).step,'contact');
  const beforeRecovery=await P.readEvents(pool);
  assert.equal(P.stageCounts(beforeRecovery).qualified,1);
  assert.equal(P.stageCounts(beforeRecovery).holds.monid_http_error,1);
  assert.equal(monidAttempts,1);
  // The original, opaque submission failure is never retried. Only a new,
  // manager-bound recovery release with an explicit free Exa balance can
  // recover the already-qualified candidate through an official page.
  const oldGrantId=g.id,oldReleaseHash=hash(originalRelease);
  revision=G.CONTACT_RECOVERY_FROM;
  await assert.rejects(G.current(pool),{code:'continuous_inactive'});
  await assert.rejects(G.bound(pool,ramp,revision,'ramp'),{code:'anchor_release_not_confirmed'});
  const nextRequest={accounts:{exa:1,bouncer:1},freeOnlyConfirmed:true};
  const nextPlan=await G.approve(pool,actor,nextRequest);
  assert.equal(nextPlan.plan.from,G.RECOVERY_FROM);
  assert.equal(nextPlan.plan.ramp,ramp.id);
  assert.equal(nextPlan.plan.inventory,inventory.id);
  await G.approve(pool,actor,{...nextRequest,planHash:nextPlan.planHash});
  await pool.query("UPDATE acquisition_outbound_events SET created_at=$1 WHERE id=$2",[new Date(now-1000).toISOString(),oldGrantId]);
  await pool.query("UPDATE acquisition_outbound_events SET created_at=$1 WHERE id=$2",[at,nextPlan.planHash]);
  g=await G.current(pool);
  assert.equal(g.id,nextPlan.planHash);
  assert.equal(hash(await G.receipt(pool,G.RECOVERY_FROM)),oldReleaseHash);
  const storedOld=(await pool.query("SELECT payload FROM acquisition_outbound_events WHERE id=$1",[oldGrantId])).rows[0];
  assert.ok(storedOld);assert.equal(hash(storedOld.payload),originalGrant);
  assert.equal(await G.bound(pool,ramp,revision,'ramp'),G.FROM);
  assert.equal((await worker.cycle(pool,g)).step,'corroboration');
  assert.equal(monidAttempts,1);
  assert.equal(fallbackCalls,1);
  assert.equal((await worker.cycle(pool,g)).step,'verification');
  const events=await P.readEvents(pool);
  assert.equal(events.at(-1).payload.status,'verified',JSON.stringify(events.at(-1).payload));
  assert.equal(verifications,1);
  await assert.rejects(G.reserve(pool,g.id,'bouncer',hash('second')),{code:'continuous_free_capacity_exhausted'});
  const batch=await prep.create(pool,[candidate],1);
  assert.ok(batch,JSON.stringify((await P.readEvents(pool)).at(-1)));
  assert.equal((await prep.create(pool,[candidate],1)).operation,batch.operation);
  const result=await prep.run(pool,events,1);
  assert.equal(result.readyForReview,true);assert.equal(result.sent,0);
  assert.equal(await prep.run(pool,events,1),null);
  assert.equal((await pool.query("SELECT 1 FROM prospects WHERE email='jsample@example-dental.test'")).rowCount,1);
  const {GovernedOutboundStore}=require('../services/governedOutboundStore');
  const store=new GovernedOutboundStore(pool,'10');
  const live={id:ramp.id,scope,now:new Date(now)};
  assert.equal((await P.ready(pool,live)).length,1);
  await pool.query("INSERT INTO acquisition_outbound_envelopes(id,tenant_id,program_id,mission_id,local_day,status) VALUES('completed','10',$1,$2,'2026-10-19','authorized')",[f.program.id,f.program.source_mission_id]);
  await pool.query("INSERT INTO acquisition_outbound_items(id,tenant_id,envelope_id,status,attempted_at,provider_message_id) VALUES('prior','10','completed','sent','2026-10-19T14:00:00Z','<first@example.test>')");
  const usage=await require('../services/anchorRamp').usage(pool,scope,live.now,50);
  assert.equal((await P.status(pool)).demand.covered,1);
  assert.equal(usage.today,1);assert.equal(usage.due,true);
  await pool.query("INSERT INTO anchor_v3_followups(first_item_id,step,status,tenant_id,local_day,program_id,attempted_at,provider_message_id) VALUES('historical',2,'sent','10','2026-10-19',$1,'2026-10-19T12:00:00Z','<followup@example.test>')",[f.program.id]);
  const withFollowup=await require('../services/anchorRamp').usage(pool,scope,live.now,50);
  assert.equal(withFollowup.today,2);assert.equal(withFollowup.total,usage.total+1);
  assert.equal(withFollowup.stage,usage.stage);
  assert.equal((await P.status(pool)).demand.windows[0].capacity,withFollowup.remaining);
  await pool.query("UPDATE anchor_v3_followups SET status='uncertain' WHERE first_item_id='historical'");
  await assert.rejects(require('../services/anchorRamp').usage(pool,scope,live.now,50),{code:'anchor_ramp_hold'});
  await pool.query("UPDATE anchor_v3_followups SET status='sent' WHERE first_item_id='historical'");
  assert.equal(batch.source.structuredMission.anchorV3Reviews[0].fields['Late day'].value,'Thursday');
  const step=await require('../services/anchorRampDispatch').tick(pool,await store.program(),{sendFor:blocked});
  assert.equal(step?.mode,'shadow',JSON.stringify(step));assert.equal(step.sent,0);
  const shadow=await store.program();
  assert.equal(shadow.mode,'shadow');assert.equal(shadow.source_mission_id,result.missionId);
  assert.equal(shadow.policy.anchorContinuousOperation,batch.operation);
  // Match production's program/day index. Keep the earlier completed
  // envelope intact and require a separate shadow manifest for this cohort.
  await pool.query("ALTER TABLE acquisition_outbound_envelopes DROP CONSTRAINT recovery_day_unique;"+
    "CREATE UNIQUE INDEX test_program_day ON acquisition_outbound_envelopes(tenant_id,program_id,local_day) WHERE status NOT IN ('cancelled','expired');"+
    "ALTER TABLE acquisition_outbound_programs ADD COLUMN last_tick_at timestamptz, ADD COLUMN last_error text;"+
    "ALTER TABLE prospects ADD COLUMN notes text,ADD COLUMN website_url text,ADD COLUMN employee_count_estimate int,ADD COLUMN practice_area text,ADD COLUMN firm_size text,ADD COLUMN icp_score int,ADD COLUMN created_at timestamptz;"+
    "ALTER TABLE companies ADD COLUMN google_place_id text,ADD COLUMN size text,ADD COLUMN practice_area text,ADD COLUMN firm_size text;"+
    "CREATE TABLE agent_actions(created_by text,action_type text,title text,description text,payload jsonb,client_id int,status text)");
  const real=require('../services/governedOutboundAdapters').adapters(pool,{tenantId:'10'});
  const adapters={...real,sendFor:blocked,execute:blocked,approve:blocked,
    loadMission:id=>real.loadMission(id,{preinitializedSchema:true}),
    validateTenant:p=>real.validateTenant(p,{preinitializedSchema:true}),
    prepared:(snapshot,p)=>real.prepared(snapshot,p,{preinitializedSchema:true}),
    infrastructure:async()=>({operating:{governor:'proceed',planningDailyCapacity:5}})};

  const tick=await require('../services/governedOutbound').service({pool,adapters,tenantId:'10'}).tick();
  assert.equal(tick.mode,'shadow',JSON.stringify(tick));assert.equal(tick.sent,0);
  assert.equal(tick.planned,1);
  const frozen=await store.envelope('2026-10-19',shadow.id);
  assert.equal(frozen.status,'frozen');assert.equal(frozen.approval_id,null);
  assert.equal(frozen.manifest[0].email,'jsample@example-dental.test');
  assert.equal(hash({subject:frozen.manifest[0].message.subject,body:frozen.manifest[0].message.body}),batch.drafts[0]);
  assert.equal((await pool.query("SELECT 1 FROM acquisition_outbound_events WHERE event_type='anchor_ramp_shadow_passed' AND program_id=$1",[shadow.id])).rowCount,1);
  assert.equal(hash([prior,ramp,inventory]),before);
  assert.equal(ramp.id,hash(ramp.payload));assert.equal(inventory.id,hash(inventory.payload));
  assert.equal((await pool.query("SELECT 1 FROM acquisition_outbound_items WHERE status='sent'")).rowCount,1);
  assert.equal(verifications,1);
  // A third revision must have its own confirmed release; retain both
  // predecessor receipts, grants, original ramp and inventory intact.
  const predecessor=await G.receipt(pool,revision);
  revision=G.RESUME_RECOVERY_FROM;
  await assert.rejects(G.current(pool),{code:'continuous_inactive'});
  await assert.rejects(G.bound(pool,ramp,revision,'ramp'),{code:'anchor_release_not_confirmed'});
  const thirdRequest={accounts:{exa:0,parallel:0,bouncer:0},freeOnlyConfirmed:true};
  const third=await G.approve(pool,actor,thirdRequest);
  assert.equal(third.plan.from,G.CONTACT_RECOVERY_FROM);
  assert.equal(third.plan.parentHash,hash(predecessor));
  assert.equal(third.plan.ramp,ramp.id);assert.equal(third.plan.inventory,inventory.id);
  await G.approve(pool,actor,{...thirdRequest,planHash:third.planHash});
  await pool.query("UPDATE acquisition_outbound_events SET created_at=$1 WHERE id=$2",[new Date(now-500).toISOString(),nextPlan.planHash]);
  await pool.query("UPDATE acquisition_outbound_events SET created_at=$1 WHERE id=$2",[at,third.planHash]);
  assert.equal((await G.current(pool)).id,third.planHash);
  assert.equal(hash(await G.receipt(pool,G.CONTACT_RECOVERY_FROM)),hash(predecessor));
  assert.equal(hash(await G.receipt(pool,G.RECOVERY_FROM)),oldReleaseHash);
  assert.equal(await G.bound(pool,ramp,revision,'ramp'),G.FROM);
  const resumePredecessor=await G.receipt(pool,revision);
  revision='c'.repeat(40);
  await assert.rejects(G.current(pool),{code:'continuous_inactive'});
  await assert.rejects(G.bound(pool,ramp,revision,'ramp'),{code:'anchor_release_not_confirmed'});
  const fourth=await G.approve(pool,actor,thirdRequest);
  assert.equal(fourth.plan.from,G.RESUME_RECOVERY_FROM);
  assert.equal(fourth.plan.parentHash,hash(resumePredecessor));
  assert.equal(fourth.plan.ramp,ramp.id);assert.equal(fourth.plan.inventory,inventory.id);
  await G.approve(pool,actor,{...thirdRequest,planHash:fourth.planHash});
  await pool.query("UPDATE acquisition_outbound_events SET created_at=$1 WHERE id=$2",[new Date(now-250).toISOString(),third.planHash]);
  await pool.query("UPDATE acquisition_outbound_events SET created_at=$1 WHERE id=$2",[at,fourth.planHash]);
  assert.equal((await G.current(pool)).id,fourth.planHash);
  assert.equal(hash(await G.receipt(pool,G.RESUME_RECOVERY_FROM)),hash(resumePredecessor));
  assert.equal(await G.bound(pool,ramp,revision,'ramp'),G.FROM);
  assert.equal(verifications,1);assert.equal(monidAttempts,1);
});
