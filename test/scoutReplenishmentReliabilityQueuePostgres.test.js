'use strict';
const guard = require('./helpers/denyExternalProviders.cjs');
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const {startDisposablePostgres} = require('./helpers/disposablePostgres');
const {createTrackedPostgresPool,closePostgresFixture} = require('./helpers/closePostgresPool');
const P = require('../services/scoutQueueRecoveryPolicy');
const recovery = require('../services/scoutQueueRecovery');
const {assertResearchProviderAllowed} = require('../utils/anchorResearchProviderPause');
const {hash} = require('../packages/acquisition-mission/DailyOutboundPolicy');
const {QUERIES} = require('../scripts/anchorScoutScorecard');
const targeting = require('../config/anchorTriggerEventTargeting');
const {targetingStrategyHash,resolveTriggerEventTargeting} = require('../packages/acquisition-mission/AnchorTriggerEventTargeting');

const schema = `
CREATE TABLE clients(id integer,active boolean,service_area text);
INSERT INTO clients VALUES (10,true,'Manchester, NH');
CREATE TABLE acquisition_outbound_programs(id text,tenant_id text,mode text,source_mission_id text,policy jsonb,authorized_at timestamptz);
INSERT INTO acquisition_outbound_programs VALUES ('anchor','10','shadow','m','{}',now());
CREATE TABLE acquisition_missions(id text,tenant_id text,objective text,target_segment text,status text,payload jsonb);
CREATE TABLE acquisition_outbound_events(id text primary key,tenant_id text,program_id text,event_type text,payload jsonb,created_at timestamptz default now());
CREATE TABLE acquisition_outbound_lifecycle(tenant_id text,company_id text,suppressed boolean,state text,email text);
CREATE TABLE acquisition_outbound_items(tenant_id text,attempted_at timestamptz,id text,email text,company_id text,
  envelope_id text,prospect_id text,candidate_id text,status text,reason text);
CREATE TABLE acquisition_outbound_envelopes(id text,tenant_id text,program_id text,mission_id text,revision text);
CREATE TABLE acquisition_mission_outbound_executions(tenant_id text,status text,mission_id text,payload jsonb,prospect_id text,id text);
CREATE TABLE anchor_email_quarantines(tenant_id text,item_id text);
CREATE TABLE anchor_email_recovery_control(singleton boolean,maintenance_armed boolean,manifest jsonb);
INSERT INTO anchor_email_recovery_control VALUES(true,true,null);
CREATE TABLE anchor_email_recovery_retirements(id text,tenant_id text,approval_ref text,operator_id text,decision_hash text,evidence jsonb);
CREATE TABLE scout_unenriched(id uuid primary key default gen_random_uuid(),client_id integer,company text,website_url text,domain text,
  vertical text,location text,source text,enrichment_attempts integer,last_attempt_at timestamptz,notes text);
CREATE TABLE companies(id serial primary key, name text,business_name_short text,business_name_short_confidence text,
  business_name_short_flags text[],domain text,website text,industry text,location text,client_id integer,created_at timestamptz,updated_at timestamptz);
CREATE TABLE prospects(id serial primary key,company_id int,first_name text,last_name text,email text unique,phone text,status text,source text,
 icp_score int,notes text,vertical text,client_id integer,service_area_match text,discovery_method text,website_url text,
 email_verified boolean,email_verification_method text,verified_at timestamptz,do_not_contact boolean,
 email_status text,verifier_response jsonb,verifier_checked_at timestamptz,enrichment_provenance jsonb,
 acquisition_metadata jsonb,assigned_ao_id int,last_contacted_at timestamptz,closer_id int,last_reply_at timestamptz,updated_at timestamptz,
 ao_outreach_review_required boolean default false);
CREATE TABLE ao_leads(id int,client_id int,business_name text,crm_prospect_id int);
CREATE TABLE ao_contacts(lead_id int,email text);
CREATE TABLE ao_prospect_tasks(client_id int,prospect_id int);
CREATE TABLE touchpoints(client_id int,prospect_id int,action_type text);
CREATE TABLE knowledge_evidence(id text,tenant_id text,body jsonb,metadata jsonb);
CREATE TABLE verifier_call_log(vendor text,email text,status text,response_payload jsonb,duration_ms integer);
CREATE TABLE anchor_trigger_event_records(tenant_id text,mission_id text,targeting_hash text);
`;

test('Scout fixed queue recovery under the production restrictions', {timeout:120000}, async t => {
  const server = await startDisposablePostgres('scout-queue-');
  assert.equal(new URL(server.connectionString).hostname,'127.0.0.1');
  const saved = {...process.env};
  process.env.DATABASE_URL = server.connectionString;
  t.after(()=>{
    for (const k of Object.keys(process.env)) if (!(k in saved)) delete process.env[k];
    Object.assign(process.env,saved);
  });
  const pool = createTrackedPostgresPool({connectionString:server.connectionString});
  t.after(()=>closePostgresFixture(pool,server));
  const q = async (s,args) => (await pool.query(s,args)).rows;
  const sql = file => fs.readFileSync(require.resolve('../migrations/'+file),'utf8');
  await q(schema);
  for (const f of ['2026-10-14-api-usage-control.sql','2026-12-03-bouncer-api-spend.sql','2026-12-07-serpapi-api-spend-provider.sql'])
    await q(sql(f));
  const decisions = sql('2026-12-02-anchor-acquisition-candidate-decisions.sql');
  await q(decisions.slice(decisions.indexOf('CREATE TABLE'),decisions.indexOf('COMMIT;')));
  const retired = {version:1,tenantId:'10',approvalRef:'test',operatorId:'fixture',controlArmed:true,controlManifestNull:true,unresolvedBlocking:0};
  await q("INSERT INTO anchor_email_recovery_retirements VALUES ($1,'10','test','fixture',$2,$3)",['retirement_'+hash(retired),hash(retired),retired]);
  const strategy = {specId:targeting.SPEC_ID,version:targeting.TARGETING_VERSION,enabled:true,geography:{cities:[...targeting.SERVICE_CITIES],state:'NH'}};
  const structuredMission = {immutable:true,targetingStrategy:strategy,geography:{cities:['Manchester']},market:{segment:'managed_facilities'}};
  const targetingHash = targetingStrategyHash(resolveTriggerEventTargeting({payload:{structuredMission}}));
  structuredMission.triggerEventResearchBudget = {authorized:true,targetingHash,limits:{cycleUsd:0.4,google_places:{text_search:0,place_details:0},serpQueries:0,contactEnrichment:P.limits}};
  await q("INSERT INTO acquisition_missions VALUES ('m','10','test','managed_facilities','active',$1)",[{id:'m',tenantId:'10',structuredMission}]);
  await q("INSERT INTO anchor_trigger_event_records VALUES ('10','m',$1)",[targetingHash]);
  await q(`INSERT INTO api_spend_policies(provider,paused,daily_request_limit,monthly_request_limit,updated_by)
    VALUES ('hunter',false,20,200,'test'),('bouncer',false,20,200,'test')
    ON CONFLICT(provider) DO UPDATE SET paused=false,daily_request_limit=20,monthly_request_limit=200`);

  const env = process.env;
  Object.assign(env,P.controls,{RENDER_GIT_COMMIT:'a'.repeat(40),HUNTER_API_KEY:'fixture',BOUNCER_API_KEY:'fixture',BOUNCER_ENABLED:'true'});
  delete env.SCOUT_P0_QUEUE_ENABLED;
  delete env.SCOUT_P0_QUEUE_AUTHORITY;
  delete env.ANCHOR_EMAIL_RECOVERY_MANIFEST_ID;
  delete env.ANCHOR_EMAIL_SCOPED_RESUME_ID;
  const start = '2026-12-16';
  let time, a, hunter, bouncer, duringLookup, duringVerify;
  // Only substitute the wall clock in the isolated client. All locks,
  // accounting, classification, ownership and writes execute on PostgreSQL.
  const db = {query:pool.query.bind(pool),async connect(){
    const client = await pool.connect();
    return {release:x=>client.release(x),query:(s,p)=>s.includes('FROM clock_timestamp() t')
      ? client.query(s.replace('FROM clock_timestamp() t','FROM (SELECT $1::timestamptz AS t) fixture'),[time])
      : client.query(s,p)};
  }};
  const run = () => recovery.runScheduled(db);
  const arm = obj => {env.SCOUT_P0_QUEUE_ENABLED='true';env.SCOUT_P0_QUEUE_AUTHORITY=JSON.stringify(obj)};
  const days = P.dates(start);
  const quote = {verified:true,maxMicros:200000,reference:'fixture-contract',verifiedAt:'2026-12-01T12:00:00Z',validUntil:'2026-12-24T12:00:00Z'};
  const reset = async () => {
    time = start+'T22:01:00Z';
    hunter = bouncer = 0;
    duringLookup = duringVerify = null;
    await q('TRUNCATE acquisition_outbound_events,api_usage_events,knowledge_evidence,scout_unenriched,prospects,companies,acquisition_candidate_decisions,verifier_call_log,ao_leads,acquisition_outbound_lifecycle,anchor_email_quarantines');
    for(let i=1;i<=5;i++) {
      const domain = 'plant'+i+'.example';
      const id = '00000000-0000-4000-9000-00000000000'+i;
      const evidence = [];
      for(const statement of ['Facilities director purchases cleaning services','Two industrial buildings on the site']) {
        const key = id+'-'+evidence.length;
        await q("INSERT INTO knowledge_evidence VALUES($1,'10',$2,$3)",[key,{candidateId:id,statement},
          {paigeEvidenceStatus:'verified',verifiedBy:'test',verifiedAt:'2026-12-01T00:00:00Z',sourceSystem:'site',sourceRecordId:key}]);
        evidence.push({id:key,statement,source:'company_website',candidateId:id,tenantId:'10'});
      }
      const notes = 'fixture | facility_decision: {"admission":{"status":"admitted","downstreamAuthorized":true}} | business_evidence: '+JSON.stringify({evidence});
      await q(`INSERT INTO scout_unenriched VALUES ($1,10,$2,$3,$4,'commercial_office','Manchester, NH','max_buffer_replenishment',0,null,$5)`,
        [id,'Plant '+i,'https://'+domain,domain,notes]);
    }
    const plan = await P.inspect(pool);
    assert.equal(plan.eligible,5,JSON.stringify(plan));
    a = {...plan.proposal,release:env.RENDER_GIT_COMMIT,approvalRef:'test-only',start,internalHandoff:true,prices:{hunter:quote,bouncer:quote}};
    arm(a);
  };
  t.mock.method(require('axios'),'get',async(url,opts)=>{
    hunter++;
    assert.equal(url,'https://api.hunter.io/v2/domain-search');
    assert.equal(opts.maxRedirects,0);
    assert.equal((await q("SELECT count(*) n FROM api_usage_events WHERE status='reserved' AND provider='hunter'"))[0].n,'1');
    for(const name of ['google_places','prospeo','bouncer','serpapi']) assert.throws(()=>assertResearchProviderAllowed(name,10));
    if(duringLookup) await duringLookup();
    return {status:200,data:{data:{emails:[{position:'Facilities Director',value:'director@'+opts.params.domain}]}}};
  });
  t.mock.method(globalThis,'fetch',async(url,opts)=>{
    bouncer++;
    assert.equal(new URL(url).hostname,'api.usebouncer.com');
    assert.equal(opts.redirect,'error');
    assert.throws(()=>assertResearchProviderAllowed('hunter',10));
    if(duringVerify) await duringVerify();
    return {status:200,ok:true,json:async()=>({status:'deliverable'})};
  });
  await assert.rejects(run(),{code:'scout_queue_controls'});
  await reset();
  await t.test('two workers, one claim, verified promotion and durable internal-only handoff',async()=>{
    const results = await Promise.all([run(),run()]);
    assert.deepEqual(results.map(r=>r.status).sort(),['already_claimed','replenished']);
    assert.deepEqual([hunter,bouncer],[1,1]);
    assert.equal((await run()).status,'already_claimed');
    assert.deepEqual((await q('SELECT event_type FROM acquisition_outbound_events ORDER BY 1')).map(r=>r.event_type),
      ['scout_queue_claim','scout_queue_handoff','scout_queue_outcome','scout_queue_promotion']);
    assert.equal((await q('SELECT disposition FROM acquisition_candidate_decisions'))[0].disposition,'pursue');
    assert.equal((await q('SELECT * FROM acquisition_outbound_items')).length,0);
    assert.equal((await q(QUERIES.replenishmentDaily,[10,7]))[0].new_qualified_inventory,1);
    const [score] = await q(QUERIES.queueRecovery,[10,7]);
    assert.equal(score.status,'replenished');
    assert.equal(score.internal_handoff,true);
    assert.deepEqual([score.hunter,score.bouncer,score.other_providers,score.held,Number(score.reserved_usd)],[1,1,0,0,0.4]);
    assert.equal((await q("SELECT count(*) n FROM scout_unenriched WHERE notes LIKE '%queue_terminal:%'"))[0].n,'1');
  });
  await t.test('five distinct Eastern business slots, lifetime ceilings and automatic expiration',async()=>{
    assert.deepEqual(days,['2026-12-16','2026-12-17','2026-12-18','2026-12-21','2026-12-22']);
    for (const day of days.slice(1)) {
      time = day+'T22:00:00Z';
      assert.equal((await run()).status,'replenished');
    }
    assert.deepEqual([hunter,bouncer],[5,5]);
    const [usage] = await q(`SELECT count(distinct usage->>'day')::int AS days,count(distinct usage->>'slot')::int AS candidates,
      count(*) FILTER (WHERE status='ok')::int AS finished, sum(reserved_usd)=2 AS bounded
      FROM api_usage_events WHERE tenant_id=10 AND mission_id='m'`);
    assert.deepEqual(usage,{days:5,candidates:5,finished:10,bounded:true});
    for(const timestamp of ['2026-12-22T22:15:00Z','2026-12-19T22:00:00Z','2026-12-23T22:01:00Z',
      '2026-12-16T21:59:59Z']) {
      time = timestamp;
      await assert.rejects(run(),{code:'scout_queue_outside_window'});
    }
    assert.deepEqual([hunter,bouncer],[5,5]);
    assert.equal((await q('SELECT * FROM acquisition_outbound_items')).length,0);
    assert.equal((await q('SELECT * FROM acquisition_mission_outbound_executions')).length,0);
  });
  await t.test('all five unverified source records fail closed before creating the manifest',async()=>{
    await reset();
    await q(`UPDATE scout_unenriched SET notes=replace(notes,',"tenantId":"10"','')`);
    const report = await P.inspect(pool);
    assert.equal(report.preliminaryPass,5);
    assert.equal(report.eligible,0);
    assert.equal(report.proposal,null);
    assert.equal(report.holds.scout_queue_evidence_scope_unverified,5);
    await assert.rejects(run(),{code:'scout_queue_manifest'});
    assert.equal(hunter,0);
  });
  await t.test('foreign tenant, missing price, tampered scope, paused policy and no substitutions',async()=>{
    await reset();
    for(const patch of [{tenantId:'13'},{internalHandoff:false},{release:'b'.repeat(40)},
      {slots:Array(5).fill(a.slots[0])},{slots:a.slots.slice().reverse()},{binding:'b'.repeat(64)},
      {prices:{}},{prices:{hunter:{...quote,verified:false},bouncer:quote}},{prices:{hunter:{...quote,maxMicros:200001},bouncer:quote}},
      {prices:{hunter:{...quote,validUntil:'2026-12-16T22:00:00Z'},bouncer:quote}},
      {prices:{hunter:{...quote,reference:''},bouncer:quote}},{missionId:'other'},{extraProvider:'prospeo'}]){
      arm({...a,...patch}); await assert.rejects(run(),{code:/^scout_queue_/});
    }
    arm(a);
    for(const [name,value] of Object.entries(P.controls)){
      env[name]='unexpected';
      await assert.rejects(run(),{code:'scout_queue_controls'});
      env[name]=value;
    }
    await q("UPDATE scout_unenriched SET client_id=13 WHERE company='Plant 1'");
    await assert.rejects(run(),{code:'scout_queue_manifest'});
    await q("UPDATE scout_unenriched SET client_id=10,company='Replacement' WHERE client_id=13");
    await assert.rejects(run(),{code:'scout_queue_manifest'});
    await q("UPDATE scout_unenriched SET company='Plant 1' WHERE company='Replacement'");
    await q("INSERT INTO acquisition_outbound_items(tenant_id,status) VALUES('10','uncertain')");
    await assert.rejects(run(),{code:'scout_queue_containment'});
    await q("TRUNCATE acquisition_outbound_items");
    await q("UPDATE api_spend_policies SET paused=true WHERE provider='hunter'");
    await assert.rejects(run(),{code:'api_provider_paused'});
    await q("UPDATE api_spend_policies SET paused=false WHERE provider='hunter'");
    assert.deepEqual([hunter,bouncer],[0,0]);
    assert.equal((await q('SELECT * FROM api_usage_events')).length,0);
  });
  await t.test('no publication, refill, preparation, broad providers or discovery in or outside recovery',async()=>{
    await reset();
    const closed = () => {
      for(const name of ['research','google_places','hunter','bouncer','prospeo','serpapi'])
        assert.throws(()=>assertResearchProviderAllowed(name,'10'),{code:'anchor_research_provider_paused'});
    };
    closed();
    // No discovery, refill, preparation or send schemas exist in this fixture.
    // The sole outbound items table is present for the canonical read guard.
    const routes = require('../services/maxOutboundControlLoop');
    const trap = () => { throw Error('unrelated execution'); };
    const hooks = ['runMaxOutboundControlLoop','applyPreparationRefill','persistDiscoveredCompanies']
      .map(name=>t.mock.method(routes,name,trap));
    assert.equal((await run()).status,'replenished');
    for(const hook of hooks){assert.equal(hook.mock.callCount(),0);hook.mock.restore()}
    closed();
    assert.equal((await q('SELECT * FROM acquisition_outbound_items')).length,0);
    assert.deepEqual([hunter,bouncer],[1,1]);
  });
  await t.test('uncertain transport persists, including across restart and the next day',async()=>{
    await reset();
    duringLookup = async()=>{ throw Error('response lost'); };
    await assert.rejects(run(),/response lost/);
    const path = require.resolve('../services/scoutQueueRecovery');
    delete require.cache[path];
    const restarted = require(path);
    assert.equal((await restarted.runScheduled(db)).status,'already_claimed');
    time = days[1]+'T22:02:00Z';
    await assert.rejects(restarted.runScheduled(db),{code:'scout_queue_prior_hold'});
    require.cache[path].exports = recovery;
    assert.deepEqual(await q('SELECT status,reserved_usd=0.2 AS held FROM api_usage_events'),[{status:'uncertain',held:true}]);
    assert.deepEqual([hunter,bouncer],[1,0]);
  });
  await t.test('crash between claim and receipt cannot be taken over or replayed',async()=>{
    await reset();
    duringLookup = async()=>{time = '2026-12-16T22:15:00Z'};
    await assert.rejects(run(),{code:'scout_queue_outside_window'});
    assert.deepEqual([hunter,bouncer],[1,0]);
    await q("DELETE FROM acquisition_outbound_events WHERE event_type='scout_queue_outcome'");
    assert.equal((await q(QUERIES.queueRecovery,[10,7]))[0].status,'unresolved');
    time = days[1]+'T22:02:00Z';
    await assert.rejects(run(),{code:'scout_queue_prior_hold'});
    assert.deepEqual([hunter,bouncer],[1,0]);
  });
  await t.test('ownership, address suppression, quarantine and changed evidence block verification',async()=>{
    for(const sql of [
      "INSERT INTO ao_leads VALUES (1,10,'Plant 1',null)",
      "INSERT INTO acquisition_outbound_lifecycle VALUES ('10',null,true,'dnc','director@plant1.example')",
      "INSERT INTO anchor_email_quarantines VALUES ('10','unverifiable')",
      "UPDATE knowledge_evidence SET metadata='{}'",
      "UPDATE scout_unenriched SET notes='changed' WHERE company='Plant 1'",
      "UPDATE acquisition_outbound_events SET payload=jsonb_set(payload,'{fence}',to_jsonb('lost'::text))"
    ]){
      await reset();
      duringLookup = async()=>{await q(sql)};
      await assert.rejects(run(),{code:/^scout_queue_/});
      assert.deepEqual([hunter,bouncer],[1,0]);
      assert.equal((await q('SELECT * FROM prospects')).length,0);
    }
  });
  await t.test('authority expiry and failed handoff roll back the entire promotion',async()=>{
    await reset();
    duringVerify = async()=>{time = '2026-12-16T22:15:00Z'};
    await assert.rejects(run(),{code:'scout_queue_outside_window'});
    assert.equal((await q('SELECT * FROM prospects')).length,0);
    await reset();
    await q("ALTER TABLE acquisition_outbound_events ADD CONSTRAINT stop_handoff CHECK (event_type<>'scout_queue_handoff')");
    await assert.rejects(run(),{code:'23514'});
    await q('ALTER TABLE acquisition_outbound_events DROP CONSTRAINT stop_handoff');
    assert.equal((await q('SELECT * FROM prospects')).length,0);
    assert.equal((await q('SELECT * FROM acquisition_candidate_decisions')).length,0);
    assert.equal((await q('SELECT * FROM companies')).length,0);
    assert.equal((await q("SELECT * FROM acquisition_outbound_events WHERE event_type='scout_queue_promotion'")).length,0);
    assert.equal((await q('SELECT * FROM api_usage_events')).length,2);
    assert.equal((await q(QUERIES.replenishmentDaily,[10,7]))[0].status,'blocked');
  });
  await t.test('daily, provider and aggregate caps count every durable reservation',async()=>{
    for(const [n,provider,day,status] of [[1,'hunter',start,'ok'],[5,'hunter','earlier','ok'],
      [2,'bouncer',start,'ok'],[10,'bouncer','earlier','ok'],[1,'hunter','earlier','reserved']]){
      await reset();
      await q(`INSERT INTO api_usage_events(id,provider,agent_name,tenant_id,mission_id,operation,status,reserved_usd,pricing_basis,usage)
        SELECT gen_random_uuid(),$2,'fixture',10,'m','test',$3,0.2,'test',$4 FROM generate_series(1,$1::int)`,
      [n,provider,status,{budgetScope:'scout_p0_queue_v1',day}]);
      await assert.rejects(run(),{code:n===2||n===10?'scout_queue_spend_limit':'scout_queue_request_limit'});
      assert.deepEqual([hunter,bouncer],[0,0]);
    }
  });
  await t.test('existing pending contact skips Hunter and mission withdrawal prevents the next dispatch',async()=>{
    await reset();
    const {appendPendingContactResolution} = require('../services/scoutFacilityBuyerEvidenceCompletion');
    const [row] = await q("SELECT * FROM scout_unenriched WHERE company='Plant 1'");
    const notes = appendPendingContactResolution(row.notes,{email:'director@plant1.example',source:['hunter']});
    await q("UPDATE scout_unenriched SET notes=$1 WHERE id=$2",[notes,row.id]);
    arm({...a,...(await P.inspect(pool)).proposal});
    assert.equal((await run()).status,'replenished');
    assert.deepEqual([hunter,bouncer],[0,1]);
    await reset();
    duringLookup = () => q("UPDATE acquisition_missions SET status='cancelled'");
    await assert.rejects(run(),{code:'scout_queue_mission'});
    assert.deepEqual([hunter,bouncer],[1,0]);
    await q("UPDATE acquisition_missions SET status='active'");
  });
  await t.test('mission zero caps and trigger deferral hold even with approved prices',async()=>{
    await reset();
    await q(`UPDATE acquisition_missions SET payload=jsonb_set(payload,
      '{structuredMission,triggerEventResearchBudget,limits,contactEnrichment,hunter}','0')`);
    arm({...a,...(await P.inspect(pool)).proposal});
    await assert.rejects(run(),{code:'scout_queue_mission_authority'});
    await q("UPDATE acquisition_missions SET payload=$1",[{id:'m',tenantId:'10',structuredMission}]);
    await q('TRUNCATE anchor_trigger_event_records');
    arm(a);
    await assert.rejects(run(),{code:'scout_queue_mission_authority'});
    assert.deepEqual([hunter,bouncer],[0,0]);
  });
  await t.test('the existing weekday tick selects queue-only work once and never runs the ordinary batch',async sub=>{
    await reset();
    const calls = [];
    const fakeClock = sub.mock.method(globalThis,'setInterval',(fn,period)=>{
      calls.push({fn,period}); return {unref(){}};
    });
    sub.mock.method(globalThis,'setTimeout',()=>({unref(){}}));
    const tick = sub.mock.method(recovery,'runScheduled',async()=>({status:'already_claimed'}));
    const {startAnchorUnenrichedEnrichmentScheduler} = require('../scoutUnenrichedEnrichmentAgent');
    startAnchorUnenrichedEnrichmentScheduler();
    assert.equal(fakeClock.mock.callCount(),0);
    startAnchorUnenrichedEnrichmentScheduler({queueOnly:true});
    assert.equal(calls.length,1);
    assert.equal(calls[0].period,60000);
    sub.mock.timers.enable({apis:['Date'],now:Date.parse('2026-12-16T21:59:00Z')});
    await calls[0].fn();
    assert.equal(tick.mock.callCount(),0);
    sub.mock.timers.setTime(Date.parse('2026-12-16T22:01:00Z'));
    await calls[0].fn();
    await calls[0].fn();
    sub.mock.timers.setTime(Date.parse('2026-12-17T22:15:00Z'));
    await calls[0].fn();
    assert.equal(tick.mock.callCount(),1);
    assert.equal(hunter+bouncer,0);
  });
  assert.equal(guard.attempts(),0);
});
