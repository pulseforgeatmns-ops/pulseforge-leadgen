'use strict';
const guard = require('./helpers/denyExternalProviders.cjs');
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const {startDisposablePostgres} = require('./helpers/disposablePostgres');
const {createTrackedPostgresPool,closePostgresPool,closePostgresFixture} = require('./helpers/closePostgresPool');
const P = require('../services/scoutQueueRecoveryPolicy');
const recovery = require('../services/scoutQueueRecovery');
const {assertResearchProviderAllowed} = require('../utils/anchorResearchProviderPause');
const {hash} = require('../packages/acquisition-mission/DailyOutboundPolicy');
const {QUERIES} = require('../scripts/anchorScoutScorecard');
const targeting = require('../config/anchorTriggerEventTargeting');
const {targetingStrategyHash,resolveTriggerEventTargeting} = require('../packages/acquisition-mission/AnchorTriggerEventTargeting');

const schema = `
CREATE TABLE users(id int primary key,client_id int,active boolean,role text);
INSERT INTO users VALUES (71,10,true,'admin');
CREATE TABLE "session"(sid text primary key,expire timestamptz,sess json);
CREATE TABLE clients(id integer,active boolean,service_area text);
INSERT INTO clients VALUES (10,true,'Manchester, NH');
CREATE TABLE acquisition_outbound_programs(id text,tenant_id text,mode text,source_mission_id text,policy jsonb,authorized_at timestamptz);
CREATE UNIQUE INDEX acquisition_outbound_one_program ON acquisition_outbound_programs(tenant_id) WHERE mode <> 'revoked';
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
  vertical text CONSTRAINT scout_unenriched_vertical_canonical_chk CHECK (vertical ~ '^[a-z][a-z0-9_]*$'),
  location text,source text,enrichment_attempts integer,last_attempt_at timestamptz,notes text);
CREATE TABLE companies(id uuid primary key default gen_random_uuid(), name text,business_name_short text,business_name_short_confidence text,
  business_name_short_flags text[],domain text,website text,industry text,location text,client_id integer,created_at timestamptz,updated_at timestamptz);
CREATE TABLE prospects(id uuid primary key default gen_random_uuid(),company_id uuid REFERENCES companies(id),first_name text,last_name text,email text unique,phone text,status text,source text,
 icp_score int,notes text,vertical text CONSTRAINT prospects_vertical_canonical_chk CHECK (vertical ~ '^[a-z][a-z0-9_]*$'),
 client_id integer,service_area_match text,discovery_method text,website_url text,
 email_verified boolean,email_verification_method text,verified_at timestamptz,do_not_contact boolean,
 email_status text,verifier_response jsonb,verifier_checked_at timestamptz,enrichment_provenance jsonb,
 acquisition_metadata jsonb,assigned_ao_id int,last_contacted_at timestamptz,closer_id int,last_reply_at timestamptz,updated_at timestamptz,
 ao_outreach_review_required boolean);
CREATE TABLE ao_leads(id int,client_id int,business_name text,crm_prospect_id uuid);
CREATE TABLE ao_contacts(lead_id int,email text);
CREATE TABLE ao_prospect_tasks(client_id int,prospect_id uuid);
CREATE TABLE touchpoints(client_id int,prospect_id uuid,action_type text);

CREATE TABLE verifier_call_log(id bigserial primary key,vendor text NOT NULL,email text NOT NULL,status text NOT NULL,
  response_payload jsonb,duration_ms integer,called_at timestamptz default now());
CREATE TABLE anchor_trigger_event_records(tenant_id text,mission_id text,targeting_hash text);
`;

test('Scout fixed queue recovery under the production restrictions', {timeout:120000}, t=>fixture(t,false));
test('Ordinary intake through restricted runtime, production queue writer and five-slot successor',
  {timeout:120000},t=>fixture(t,true));

test('Explicit bootstrap closure and five-day successor through the restricted queue writer',
  {timeout:120000},t=>fixture(t,true,true));

test('Scout autonomous replenishment with no admitted roster under the restricted runtime',
  {timeout:120000},t=>fixture(t,true,false,'growth'));

test('Scout autonomous budget hold preserves unprocessed scope',
  {timeout:120000},t=>fixture(t,true,false,'budget'));

test('Scout autonomous authority fails closed after an uncertain paid attempt',
  {timeout:120000},t=>fixture(t,true,false,'uncertain'));
test('Scout successor spans five attempts with explicit cumulative Hunter headroom',
  {timeout:120000},t=>fixture(t,true,false,'successor'));
test('Scout successor verifies beyond the base Bouncer ceiling only with its bound approval',
  {timeout:120000},t=>fixture(t,true,false,'successor_bouncer'));
test('Scout progresses untouched history and keeps repeated discovery fenced across successors',
  {timeout:120000},t=>fixture(t,true,false,'history'));

for(const scenario of ['A','B','C','D','mixed']) {
  test('SCOUT-P0-026B '+scenario+' synthetic premises and discovery history',
    {timeout:120000},t=>fixture(t,true,false,'binding-'+scenario));
}

// Independent synthetic review probes for 54b20930. One disposable server per case.
for (const key of ['same-id','different-ids','prior-review','in-flight','after-failure',
  'pending-action','other-buyer','other-buyer-pronoun','plain','floor-care','building-maintenance','suite']) {
  test('SCOUT-P0-026B independent '+key,{timeout:120000},t=>fixture(t,true,false,'probe-'+key));
}

test('SCOUT-P0-026C two consecutive verified businesses after five conflicting IDs, worker and authority replay',
  {timeout:120000},t=>fixture(t,true,false,'conversion'));

// Independent 026C review. Each scenario uses the existing isolated scheduler and provider doubles.
const checks026C = {
  'clean':1, 'clean-footer':1, 'clean-emphasis':1,
  'neighbor':0, 'neighbor-large':0, 'neighbor-label':0,
  'suite-same':1, 'suite-different':0, 'suite-simple':0,
  'floor-numeric':0, 'floor-words':0,
  'prior-claims':1, 'prior-review-keys':1,
  'aliases-suite':1, 'aliases-city':1, 'ticket-suite':0, 'ticket-city':0,
};
for(const key of Object.keys(checks026C))
  test('Independent 026C '+key,{timeout:120000},t=>fixture(t,true,false,'probe-c-'+key));

test('SCOUT-P0-026D mixed durable dispositions before Cedar under competing workers',
  {timeout:120000},t=>fixture(t,true,false,'durable'));

// Independent 026D review. Each case gets an isolated restricted-runtime fixture.
const review026D={
  'single':1, 'footer-only':1, 'repeat-footer':1, 'different-footer':0, 'topic-heading':1,
  'two-pages':1, 'other-address-first':0, 'other-address-last':0,
  'self':1, 'other-business':0,
  'ticket-fresh':1, 'ticket-operator':0, 'ticket-reject':0, 'ticket-usage':0, 'ticket-terminal':0,
  'cycle-reject':1, 'cycle-usage':1, 'cycle-terminal':1,
};
for(const key of Object.keys(review026D))
  test('Independent 026D '+key,{timeout:120000},t=>fixture(t,true,false,'probe-d-'+key));

// Independent 026E. Separate restricted fixture per scenario. Every target uses a full identity card.
// Independent 026F review. Values are expected verified handoffs, or due/claim counts for ticket probes.
// Independent 026H. A scheduled 1 requires exactly one atomic handoff for the correct
// business, 0 withholds it. A ticket 1 permits exactly one new claim, 0 permits none.
// Every case runs with a pristine restricted database. Existing probes are unchanged.
const review026H={
  'batch-simple':1,'batch-joint':1,'batch-suffix':1,'batch-dotted':1,
  'ticket-suffix':0,'ticket-dotted':0,'ticket-compass':0,'ticket-west':1,
  'cycle-suffix':1,'cycle-dotted':1,'cycle-compass':1,'cycle-west':1,
  'simple':1,'joint':1,'local-shipping':1,'local-postal':1,'conflicting-postal':0,
  'location-here':1,'location-elsewhere':0,'headquarters-here':1,'headquarters-elsewhere':0,
  'moved-body':0,'moved-footer':0,'buyer-inside':1,'buyer-landlord':0,'buyer-footer':0,
  'physical-output':1,'simulation-only':0,
};
for(const key of Object.keys(review026H))
  test('Independent 026H '+key,{timeout:120000},t=>fixture(t,true,false,'probe-h-'+key));

// Independent 026G. Expected handoffs for scheduled probes and new claims for ticket probes.
// Explicit expected operators prevent a protected success from standing in for a different business.
const review026G={
  'batch-plain':1,'batch-currently':1,'batch-matched':1,'batch-direction':1,
  'ticket-matched':0,'ticket-direction':0,'ticket-reversed':0,'ticket-units':0,'ticket-south':1,
  'cycle-matched':1,'cycle-direction':1,'cycle-reversed':1,'cycle-units':1,'cycle-south':1,
  'operator':1,'operator-currently':1,'area-long':1,'area-short':1,
  'production-local':1,'simulation':0,'software':0,'campus-local':1,'campus-remote':0,
  'plant-local':1,'plant-remote':0,
  'footer-hours':1,'footer-closed':0,'body-closed':0,'footer-denial':0,'body-denial':0,
  'visits-allowed':1,'visits-prohibited':1,
};
for(const key of Object.keys(review026G))
  test('Independent 026G '+key,{timeout:120000},t=>fixture(t,true,false,'probe-g-'+key));

const review026F={
  'batch-open':1,'batch-sunday':1,'batch-prior':1,'batch-alias':1,
  'ticket-prior':0,'ticket-alias':0,'ticket-reverse':0,'ticket-distinct':1,
  'cycle-prior':1,'cycle-alias':1,'cycle-reverse':1,'cycle-distinct':1,
  'office-open':1,'office-sunday':1,'tours-required':1,'tours-optional':1,
  'facility-running':1,'facility-closed':0,'facility-demolished':0,'facility-future':0,
  'buyer-active':1,'buyer-negated':0,'buyer-zero':0,'buyer-absent':0,
  'local':1,'remote':0,'only-local':1,'only-remote':0,
};
for(const key of Object.keys(review026F))
  test('Independent 026F '+key,{timeout:120000},t=>fixture(t,true,false,'probe-f-'+key));

const review026E={
  'batch-formatted':1, 'batch-digits':1, 'batch-identical':1, 'batch-extended':1,
  'full-street':1, 'short-same':1, 'short-different':0,
  'area-formatted':1, 'area-digits':1, 'plain':1, 'bullet-list':1,
  'own-name':1, 'foreign-name':0,
  'local-clause':1, 'foreign-clause':0, 'foreign-upper':0, 'foreign-simple':0,
  'active':1, 'closed':0, 'negative-buyer':0,
  'ticket-identical':0, 'ticket-extended':0, 'ticket-distinct':1,
  'cycle-identical':1, 'cycle-extended':1, 'cycle-distinct':1,
};
for(const key of Object.keys(review026E))
  test('Independent 026E '+key,{timeout:120000},t=>fixture(t,true,false,'probe-e-'+key));

async function fixture(t,intakeOnly,early=false,autonomous=false) {
  const server = await startDisposablePostgres('scout-queue-');
  assert.equal(new URL(server.connectionString).hostname,'127.0.0.1');
  const saved = {...process.env};
  process.env.DATABASE_URL = server.connectionString;
  t.after(()=>{
    for (const k of Object.keys(process.env)) if (!(k in saved)) delete process.env[k];
    Object.assign(process.env,saved);
  });
  // Only inside the fresh loopback cluster. Exercise the actual database-name guard.
  const local = new URL(server.connectionString);
  if (intakeOnly || process.env.PF_006J_ROUND === '1') {
    const bootstrap = createTrackedPostgresPool({connectionString:local.href});
    try {
      await bootstrap.query('CREATE DATABASE pulseforge_production');
      local.pathname='/pulseforge_production';
    } finally { await closePostgresPool(bootstrap); }
  }
  const pool = createTrackedPostgresPool({connectionString:local.href});
  t.after(()=>closePostgresFixture(pool,server));
  const q = async (s,args) => (await pool.query(s,args)).rows;
  const sql = file => fs.readFileSync(require.resolve('../migrations/'+file),'utf8');
  await q(schema);
  const graph=sql('2026-07-26-knowledge-graph-persistent.sql');
  await q(graph.slice(graph.indexOf('CREATE TABLE IF NOT EXISTS knowledge_evidence'),graph.indexOf('CREATE TABLE IF NOT EXISTS knowledge_claims')));
  for (const f of ['2026-10-14-api-usage-control.sql','2026-12-03-bouncer-api-spend.sql','2026-12-07-serpapi-api-spend-provider.sql'])
    await q(sql(f));
  const decisions = sql('2026-12-02-anchor-acquisition-candidate-decisions.sql');
  await q(decisions.slice(decisions.indexOf('CREATE TABLE'),decisions.indexOf('COMMIT;')));
  const retired = {version:1,tenantId:'10',approvalRef:'test',operatorId:'fixture',controlArmed:true,controlManifestNull:true,unresolvedBlocking:0};
  await q("INSERT INTO anchor_email_recovery_retirements VALUES ($1,'10','test','fixture',$2,$3)",['retirement_'+hash(retired),hash(retired),retired]);
  const strategy = {specId:targeting.SPEC_ID,version:targeting.TARGETING_VERSION,enabled:true,geography:{cities:[...targeting.SERVICE_CITIES],state:'NH'}};
  const structuredMission = {immutable:true,targetingStrategy:strategy,
    geography:{cities:intakeOnly?[...targeting.SERVICE_CITIES]:['Manchester']},
    market:intakeOnly?{segment:'managed_facilities',eligibleSubsegments:['managed_facilities','restaurant_foh']}:{segment:'managed_facilities'}};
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
  const start = early ? '2026-12-17' : '2026-12-16';
  let time, a, hunter, bouncer, duringLookup, duringVerify, hunterRows, verifierReply;
  // Only substitute the wall clock in the isolated client. All locks,
  // accounting, classification, ownership and writes execute on PostgreSQL.
  let runtime=pool;
  const controlledClock=(c,s,args)=>{
    if(s.includes('FROM clock_timestamp() t'))
      return c.query(s.replace('FROM clock_timestamp() t','FROM (SELECT $1::timestamptz AS t) fixture'),[time]);
    if(autonomous && s.includes('clock_timestamp() AS instant, count'))
      return c.query(s.replace('clock_timestamp() AS instant','$1::timestamptz AS instant'),[time]);
    return c.query(s,args);
  };
  const db = {query:(s,args)=>controlledClock(runtime,s,args),async connect(){
    const client = await runtime.connect();
    return {release:x=>client.release(x),query:(s,args)=>controlledClock(client,s,args)};
  }};
  const run = () => recovery.runScheduled(db);
  const arm = obj => {env.SCOUT_P0_QUEUE_ENABLED='true';env.SCOUT_P0_QUEUE_AUTHORITY=JSON.stringify(obj)};
  const days = P.dates(start);
  const quote = {verified:true,maxMicros:200000,reference:'fixture-contract',verifiedAt:'2026-12-01T12:00:00Z',validUntil:'2026-12-24T12:00:00Z'};
  const crypto = require('node:crypto');
  const fresh = require('../utils/freshConfirmation');
  const {operation,processAdmission} = require('../services/scoutQueueAdmission');
  const {hash:queueHash} = require('../services/scoutBoundedAcquisitionBudget');
  const {statementHash} = require('../services/paigeGovernancePolicy');
  const {persistDiscoveredCompanies} = require('../services/maxOutboundControlLoop');
  const {GovernedOutboundStore} = require('../services/governedOutboundStore');
  const B = require('../services/scoutFacilityBuyerEvidenceCompletion');
  env.MAX_OBJECTIVE_AUTHORITY_USER_IDS='71';
  async function confirmed(planHash) {
    const actor={id:'71',role:'admin',sessionId:crypto.randomUUID()};
    const freshConfirmation={...fresh.marker(actor.id,'scout_queue_admission'),planHash};
    await q(`INSERT INTO "session" VALUES($1,now()+interval '1 hour',$2)`,[actor.sessionId,{freshConfirmation}]);
    return actor;
  }
  const reviewed = row => {
    const sourceUrl = 'https://'+row.domain+'/';
    const statements = [
      row.company+' operates commercial office facilities in Manchester.',
      'The facilities director purchases cleaning services for '+row.company+'.',
    ];
    const text = '<html><body><p>'+statements.join(' ')+'</p><h2>'+row.company+'</h2><address>'+row.location+'</address></body></html>';
    const review = {tenantId:'10',candidateId:row.id,queueHash:queueHash(row),
      verifiedAt:'2026-12-16T20:00:00Z',pages:[{sourceSystem:'company_website',sourceRecordId:'snapshot-'+row.id,
        sourceUrl,snapshotSha256:crypto.createHash('sha256').update(text).digest('hex'),
        capturedAt:'2026-12-16T19:30:00Z',statements:statements.map(statementHash)}]};
    return {operation,expiresAt:'2026-12-23T00:00:00Z',review,captures:[text]};
  };
  const submit = async packet=>{
    const plan = await processAdmission(db,packet);
    assert.equal(plan.applied,false);
    return processAdmission(db,packet,{planHash:plan.planHash},await confirmed(plan.planHash));
  };
  let batch;
  const approved = proposal => ({...proposal,release:env.RENDER_GIT_COMMIT,approvalRef:'test-only',start,
    internalHandoff:true,prices:{hunter:quote,bouncer:quote}});
  const reset = async ({admit=true,pending=false,count=5,vertical='commercial_office',suffix='example'}={}) => {
    time = start+'T22:01:00Z';
    hunter = bouncer = 0;
    duringLookup = duringVerify = hunterRows = null;
    verifierReply = {status:'deliverable'};
    delete env.SCOUT_P0_QUEUE_ENABLED;
    delete env.SCOUT_P0_QUEUE_AUTHORITY;
    await q('TRUNCATE acquisition_outbound_events,api_usage_events,knowledge_evidence,scout_unenriched,prospects,companies,acquisition_candidate_decisions,verifier_call_log,ao_leads,acquisition_outbound_lifecycle,anchor_email_quarantines');
    const companies = Array.from({length:count},(_,i)=>({name:'Plant '+(i+1),domain:'plant'+(i+1)+'.'+suffix,
      website:'https://plant'+(i+1)+'.'+suffix+'/',location:(300+i)+' Lake Street, Manchester, NH 03101',description:'Commercial office building',vertical}));
    const ctx = await P.binding(pool);
    const acquired = await persistDiscoveredCompanies(pool,new GovernedOutboundStore(pool,'10'),{
      companies,tenantId:'10',scoutContext:{scope:ctx.scope,source:ctx.source,program:ctx.program,
        allowedCities:['Manchester'],serviceAreas:['Manchester'],clientId:10}});
    assert.equal(acquired.inserted,count,JSON.stringify(acquired));
    batch = [];
    for(const row of await q('SELECT * FROM scout_unenriched ORDER BY id')){
      assert.equal(row.source,'max_buffer_replenishment');
      assert.doesNotMatch(row.notes,/facility_decision/);
      const text=reviewed(row).captures[0];
      t.mock.timers.enable({apis:['Date'],now:Date.parse('2026-12-15T15:00:00Z')});
      let result;
      try {
        result=await B.attemptBuyerEvidenceCompletionBeforeBouncer(pool,row,{
          fetchPage:async url=>({url,ok:true,status:200,text})});
      } finally {t.mock.timers.reset()}
      assert.equal(result.deferral,null);
      let notes=result.notes;
      if(pending && !batch.length) notes=B.appendPendingContactResolution(notes,{email:'alex.rivera@'+row.domain,source:['hunter']});
      const [stored]=await q('UPDATE scout_unenriched SET notes=$1 WHERE id=$2 RETURNING *',[notes,row.id]);
      batch.push(reviewed(stored));
    }
    if(!admit)return;
    for(const packet of batch) assert.equal((await submit(packet)).applied,true);
    const plan = await P.inspect(db);
    assert.equal(plan.eligible,count,JSON.stringify(plan));
    a = approved(plan.proposal);
    arm(a);
  };
  t.mock.method(require('axios'),'get',async(url,opts)=>{
    hunter++;
    assert.equal(url,'https://api.hunter.io/v2/domain-search');
    assert.equal(opts.maxRedirects,0);
    assert.equal((await q("SELECT count(*) n FROM api_usage_events WHERE status='reserved' AND provider='hunter'"))[0].n,'1');
    for(const name of ['google_places','prospeo','bouncer','serpapi']) assert.throws(()=>assertResearchProviderAllowed(name,10));
    if(duringLookup) await duringLookup();
    const emails = hunterRows ?? [{position:'Facilities Director',value:'alex.rivera@'+opts.params.domain}];
    return {status:200,data:{data:{emails}}};
  });
  t.mock.method(globalThis,'fetch',async(url,opts)=>{
    bouncer++;
    assert.equal(new URL(url).hostname,'api.usebouncer.com');
    assert.equal(opts.redirect,'error');
    assert.throws(()=>assertResearchProviderAllowed('hunter',10));
    if(duringVerify) await duringVerify();
    return {status:200,ok:true,json:async()=>verifierReply};
  });
  await assert.rejects(run(),{code:'scout_queue_controls'});
  if(autonomous) {
    await t.test("scheduled discovery through canonical inventory",autonomousFixture);
    assert.equal(guard.attempts(),0);
    return;
  }
  if(intakeOnly) {
    await t.test(early?'preserved zero yields, two promotions and one verification rejection':'two prior reservations, five new premises, two retained contacts',sealed);
    assert.equal(guard.attempts(),0);
    return;
  }
  await reset();
  await t.test('two workers, one claim, verified promotion and durable internal-only handoff',async()=>{
    const results = await Promise.all([run(),run()]);
    assert.deepEqual(results.map(r=>r.status).sort(),['already_claimed','replenished']);
    assert.deepEqual([hunter,bouncer],[1,1]);
    assert.equal((await run()).status,'already_claimed');
    assert.deepEqual((await q("SELECT event_type FROM acquisition_outbound_events WHERE event_type LIKE 'scout_queue_%' ORDER BY 1")).map(r=>r.event_type),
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
  await t.test('two ordinary admissions and three research holds preserve all five observation days',async()=>{
    await reset({admit:false});
    const held = batch.slice(2).map(p=>p.review.candidateId);
    const marker = ' | facility_decision: {"admission":{"status":"eligible_for_research_retention","downstreamAuthorized":false}}';
    const restricted = await q('UPDATE scout_unenriched SET notes=notes||$1 WHERE id=ANY($2::uuid[]) RETURNING *',[marker,held]);
    assert.equal(restricted.length,3);
    for (const row of restricted) await assert.rejects(submit(reviewed(row)),{code:'scout_queue_facility_hold'});
    for (const packet of batch.slice(0,2)) await submit(packet);
    const plan = await P.inspect(db);
    assert.deepEqual([plan.preliminaryPass,plan.eligible,plan.holds.scout_queue_facility_hold],[5,2,3]);
    assert.equal(plan.proposal.slots.length,2);
    const subjects = batch.map(p=>P.subjectKey(p.review.candidateId));
    assert.equal((await P.inspect(db,{subjects:subjects.slice(0,3)})).proposal,null);
    assert.deepEqual((await P.inspect(db,{subjects:subjects.slice(0,2)})).proposal,plan.proposal);
    arm(approved(plan.proposal));
    for(const [i,day] of days.entries()){
      time=day+'T22:02:00Z';
      if(i<2) assert.equal((await run()).status,'replenished');
      else assert.deepEqual((await Promise.all([run(),run()])).map(x=>x.status),['observation_only','observation_only']);
    }
    const scores = (await q(QUERIES.queueRecovery,[10,7])).sort((x,y)=>x.day.localeCompare(y.day));
    assert.deepEqual(scores.map(r=>r.day),days);
    assert.deepEqual(scores.map(r=>r.status),['replenished','replenished','observation_only','observation_only','observation_only']);
    assert.ok(scores.slice(0,2).every(r=>r.internal_handoff));
    assert.ok(scores.slice(2).every(r=>r.reason==='no_scheduled_candidate' && !r.internal_handoff &&
      !r.hunter && !r.bouncer && !r.other_providers && !Number(r.reserved_usd)));
    assert.equal((await q(QUERIES.replenishmentDaily,[10,7])).reduce((sum,r)=>sum+r.cycles,0),2);
    assert.deepEqual([hunter,bouncer],[2,2]);
    assert.equal((await q("SELECT * FROM acquisition_outbound_events WHERE event_type='scout_queue_claim'")).length,2);
    assert.equal((await q('SELECT * FROM acquisition_candidate_decisions WHERE candidate_id=ANY($1::text[])',[held])).length,0);
    assert.deepEqual(await q('SELECT * FROM scout_unenriched WHERE id=ANY($1::uuid[]) ORDER BY id',[held]),
      restricted.sort((x,y)=>x.id.localeCompare(y.id)));
    assert.equal((await q('SELECT * FROM acquisition_outbound_items')).length,0);
    time='2026-12-23T22:00:00Z';
    await assert.rejects(run(),{code:'scout_queue_outside_window'});
  });
  await t.test('choose one to five ordinary rows before approval, never grow or replace an approved cohort',async()=>{
    await reset({count:6});
    assert.equal(a.slots.length,5);
    const subjects = batch.map(p=>P.subjectKey(p.review.candidateId));
    for(const invalid of [[],subjects,[subjects[0],subjects[0]],['invalid'],['0'.repeat(16)]]){
      await assert.rejects(P.inspect(db,{subjects:invalid}),{code:'scout_queue_selection'});
    }
    for(const n of [1,2,3,4,5]){
      const plan=await P.inspect(db,{subjects:subjects.slice(-n)});
      assert.equal(plan.proposal.slots.length,n);
      assert.equal(plan.eligible,n);
    }
    const single = approved((await P.inspect(db,{subjects:subjects.slice(-1)})).proposal);
    assert.ok(!a.slots.includes(single.slots[0]));
    for(const slots of [[],[...a.slots,...single.slots],[single.slots[0],single.slots[0]]]){
      arm({...single,slots});
      await assert.rejects(run(),{code:'scout_queue_authority'});
    }
    arm({...single,slots:[a.slots[0]]});
    await assert.rejects(run(),{code:'scout_queue_mission_authority'});
    arm(single);
    assert.equal((await run()).status,'replenished');
    assert.deepEqual(await q("SELECT payload->>'queueId' AS id FROM acquisition_outbound_events WHERE event_type='scout_queue_claim'"),
      [{id:batch[5].review.candidateId}]);
    time=days[1]+'T22:02:00Z';
    arm(a);
    await assert.rejects(run(),{code:'scout_queue_authority_changed'});
    arm(single);
    assert.equal((await run()).status,'observation_only');
    assert.deepEqual([hunter,bouncer],[1,1]);
  });
  await t.test('short schedules never backfill a missed day or substitute for a changed slot',async()=>{
    await reset();
    const subjects = batch.slice(1,3).map(p=>P.subjectKey(p.review.candidateId));
    const pair=approved((await P.inspect(db,{subjects})).proposal);
    arm(pair);
    await q("UPDATE scout_unenriched SET notes=notes||' changed' WHERE id=$1",[batch[2].review.candidateId]);
    assert.equal((await P.inspect(db)).proposal.slots.length,4);
    await assert.rejects(run(),{code:'scout_queue_manifest'});
    time=days[2]+'T22:02:00Z';
    assert.equal((await run()).status,'observation_only');
    arm(a);
    await assert.rejects(run(),{code:'scout_queue_authority_changed'});
    assert.deepEqual([hunter,bouncer],[0,0]);
    await reset();
    arm(approved((await P.inspect(db,{subjects:batch.slice(0,2).map(p=>P.subjectKey(p.review.candidateId))})).proposal));
    assert.equal((await run()).status,'replenished');
    await q("UPDATE scout_unenriched SET notes=notes||' changed' WHERE id=$1",[batch[1].review.candidateId]);
    time=days[1]+'T22:02:00Z';
    await assert.rejects(run(),{code:'scout_queue_slot'});
    assert.deepEqual([hunter,bouncer],[1,1]);
  });
  await t.test('all five unverified source records fail closed before creating the manifest',async()=>{
    await reset();
    await q('DELETE FROM knowledge_evidence');
    const report = await P.inspect(db);
    assert.equal(report.preliminaryPass,5);
    assert.equal(report.eligible,0);
    assert.equal(report.proposal,null);
    assert.equal(report.holds.scout_queue_source_changed,5);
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
      "INSERT INTO ao_leads SELECT 1,10,company,null FROM scout_unenriched ORDER BY id LIMIT 1",
      "INSERT INTO acquisition_outbound_lifecycle SELECT '10',null,true,'dnc','alex.rivera@'||domain FROM scout_unenriched ORDER BY id LIMIT 1",
      "INSERT INTO anchor_email_quarantines VALUES ('10','unverifiable')",
      "UPDATE knowledge_evidence SET metadata=metadata-'businessBinding'",
      "UPDATE knowledge_evidence SET metadata='{}'",
      "UPDATE knowledge_evidence SET metadata=jsonb_set(metadata,'{paigeEvidenceStatus}','\"revoked\"')",
      "UPDATE acquisition_outbound_programs SET policy='{\"changed\":true}'",
      "UPDATE scout_unenriched SET notes='changed' WHERE id=(SELECT id FROM scout_unenriched ORDER BY id LIMIT 1)",
      "UPDATE acquisition_outbound_events SET payload=jsonb_set(payload,'{fence}',to_jsonb('lost'::text))"
    ]){
      await reset();
      duringLookup = async()=>{await q(sql)};
      await assert.rejects(run(),{code:/^scout_queue_/});
      assert.deepEqual([hunter,bouncer],[1,0]);
      assert.equal((await q('SELECT * FROM prospects')).length,0);
      await q("UPDATE acquisition_outbound_programs SET policy='{}'");
    }
  });
  await t.test('unreviewed ordinary rows, forged statements and conflicting authority cannot bootstrap admission',async()=>{
    await reset({admit:false});
    const report = await P.inspect(db);
    assert.equal(report.preliminaryPass,5);
    assert.equal(report.eligible,0);
    assert.equal(report.proposal,null);
    const packet = batch[0], {review} = packet;
    const check = async (input,reason)=>assert.rejects(processAdmission(db,input),{code:'scout_queue_'+reason});
    await check({...packet,approvedBy:'71'}, 'operation');
    await check({...packet,review:{...review,verifiedBy:'scout'}},'review_scope');
    await check({...packet,captures:['fabricated claim']}, 'snapshot');
    await check({...packet,operation:'outbound'},'operation');
    await check({...packet,review:{...review,candidateId:batch[1].review.candidateId}},'review_scope');
    await check({...packet,review:{...review,tenantId:'13'}},'review_scope');
    await check({...packet,expiresAt:review.verifiedAt},'expiry');
    const page=review.pages[0];
    for(const [patch,code] of [[{sourceUrl:'https://other.example/'},'source_domain'],
      [{statements:[statementHash('generated') ]},'statement'],[{statements:[page.statements[0]]},'insufficient_verified'],
      [{sourceRecordId:''},'snapshot'],[{statements:[page.statements[0],page.statements[0]]},'statement']]){
      const invalid={...review,pages:[{...page,...patch}]};
      await check({...packet,review:invalid},code);
    }
    const preview=await processAdmission(db,packet);
    const auth={planHash:preview.planHash};
    await assert.rejects(processAdmission(db,packet,auth),{code:'scout_queue_approval'});
    const actor=await confirmed(auth.planHash);
    await assert.rejects(processAdmission(db,packet,{planHash:'f'.repeat(64)},actor),{code:'scout_queue_confirmation'});
    await assert.rejects(processAdmission(db,packet,auth,{...actor,id:'72'}),{code:'scout_queue_operator'});
    await q("UPDATE acquisition_outbound_programs SET policy='{\"version\":2}'");
    await assert.rejects(processAdmission(db,packet,auth,actor),{code:'scout_queue_approval'});
    await assert.rejects(processAdmission(db,packet,auth,actor),{code:'scout_queue_confirmation'});
    await q("UPDATE acquisition_outbound_programs SET policy='{}'");
    await q("UPDATE acquisition_missions SET payload=jsonb_set(payload,'{researchOnly}','true')");
    await check(packet,'mission');
    await q("UPDATE acquisition_missions SET payload=payload-'researchOnly'");
    const [r] = await q("UPDATE scout_unenriched SET notes=notes||' | facility_decision: {\"admission\":{\"status\":\"eligible_for_research_retention\",\"downstreamAuthorized\":false}}' WHERE id=$1 RETURNING *",[review.candidateId]);
    await check(reviewed(r),'facility_hold');
    const [changed] = await q("UPDATE scout_unenriched SET notes=replace(notes,'{\"statement\":','{\"tenantId\":\"13\",\"statement\":') WHERE id=$1 RETURNING *",[batch[1].review.candidateId]);
    await check(reviewed(changed),'identity');
    assert.equal((await q('SELECT * FROM knowledge_evidence')).length,0);
    assert.equal((await q('SELECT * FROM acquisition_candidate_decisions')).length,0);
    assert.deepEqual([hunter,bouncer],[0,0]);
  });
  await t.test('review is atomically admitted once, expires independently and rejects mutated authority',async()=>{
    await reset({admit:false});
    const packet={...batch[0],expiresAt:'2026-12-16T22:03:00Z'};
    const both=await Promise.allSettled([submit(packet),submit(packet)]);
    assert.equal(both.filter(x=>x.status==='fulfilled').length,1);
    assert.equal((await q('SELECT * FROM knowledge_evidence')).length,2);
    const [decision]=await q('SELECT * FROM acquisition_candidate_decisions');
    assert.equal(decision.record.policyVersions.scoutQueueAdmission.operation,operation);
    const [raw]=await q('SELECT * FROM knowledge_evidence LIMIT 1');
    assert.equal(raw.metadata.sourceRecordId,packet.review.pages[0].sourceRecordId);
    assert.equal(raw.metadata.verifiedBy,'scout_source_replay_v1');
    const receipts=await q("SELECT payload FROM acquisition_outbound_events WHERE event_type='scout_admission_approved'");
    assert.equal(receipts.length,1);
    assert.equal(receipts[0].payload.approvedBy,'71');
    assert.equal(receipts[0].payload.decisionId,decision.id);
    assert.equal(receipts[0].payload.evidenceHash,decision.record.policyVersions.scoutQueueAdmission.evidenceHash);
    assert.equal(raw.metadata.verifiedAt,packet.review.verifiedAt);
    assert.equal(raw.metadata.statementHash,statementHash(raw.body.statement));
    for(const p of batch.slice(1))await submit(p);
    const plan=await P.inspect(db);
    assert.equal(plan.eligible,5);
    arm({...a,...plan.proposal});
    time=start+'T22:04:00Z';
    await assert.rejects(run(),{code:'scout_queue_manifest'});
    assert.equal((await P.inspect(db)).holds.scout_queue_admission,1);
    time=start+'T22:01:00Z';
    await q("UPDATE acquisition_candidate_decisions SET record=jsonb_set(record,'{policyVersions,scoutQueueAdmission,operation}','\"discovery\"')");
    await assert.rejects(run(),{code:'scout_queue_manifest'});
    assert.deepEqual([hunter,bouncer],[0,0]);
  });
  await t.test('missing operator authority or changed receipt invalidates admission',async()=>{
    await reset();
    await q("UPDATE users SET active=false");
    assert.equal((await P.inspect(db)).eligible,0);
    await q("UPDATE users SET active=true");
    await q("UPDATE acquisition_outbound_events SET payload=payload-'approvedAt' WHERE event_type='scout_admission_approved'");
    assert.equal((await P.inspect(db)).eligible,0);
    assert.deepEqual([hunter,bouncer],[0,0]);
  });
  await t.test('revocation between lookup, verification and promotion always stops the next effect',async()=>{
    for(const stage of ['before','after_lookup','after_verify']){
      await reset();
      const revoke=()=>require('../services/acquisitionCandidateDecision').persistDecision(pool,{
        tenantId:'10',candidateId:batch[0].review.candidateId,disposition:'defer',
        disqualifiers:['operator_revoked'],missionId:'m',programId:'anchor'});
      if(stage==='before') await revoke();
      if(stage==='after_lookup')duringLookup=revoke;
      if(stage==='after_verify')duringVerify=revoke;
      await assert.rejects(run(),{code:/^scout_queue_/});
      assert.deepEqual([hunter,bouncer],[stage==='before'?0:1,stage==='after_verify'?1:0]);
      assert.equal((await q('SELECT * FROM prospects')).length,0);
      assert.equal((await q("SELECT * FROM acquisition_outbound_events WHERE event_type='scout_queue_handoff'")).length,0);
    }
  });
  await t.test('existing weekday tick executes the reviewed ordinary writer cohort through the real queue path',async sub=>{
    await reset({admit:false});
    // Admission and the later promotion are ordered by decided_at. Keep
    // both on the fixture clock even after the runner passes the test date.
    sub.mock.timers.enable({apis:['Date'],now:Date.parse(time)-60000});
    for(const packet of batch) assert.equal((await submit(packet)).applied,true);
    const plan = await P.inspect(db);
    assert.equal(plan.eligible,5,JSON.stringify(plan));
    arm(approved(plan.proposal));
    const shared = require('../db');
    const calls=[];
    const {startAnchorUnenrichedEnrichmentScheduler} = require('../scoutUnenrichedEnrichmentAgent');
    const timer=sub.mock.method(globalThis,'setInterval',(fn,period)=>{
      calls.push({fn,period});return {unref(){}};
    });
    const initial=sub.mock.method(globalThis,'setTimeout',()=>({unref(){}}));
    startAnchorUnenrichedEnrichmentScheduler({queueOnly:true});
    timer.mock.restore();initial.mock.restore();
    const promotions = require('../scripts/promoteUnenriched');
    const promote = promotions.promoteRecord;
    const {isQueuePromotion} = require('../utils/anchorResearchProviderPause');
    const transactions = [];
    let active = false, boundCalls = 0;
    const checkout = async () => {
      assert.equal(active,false,'promotion must not check out another client');
      const client = await db.connect();
      const statements = [];
      transactions.push(statements);
      return {...client,query(sql,args) {
        statements.push(sql.trim());
        return client.query(sql,args);
      }};
    };
    sub.mock.method(promotions,'promoteRecord', async (row,opts) => {
      active = true;
      try {
        assert.equal(isQueuePromotion(row,opts.db),true);
        for (const [source,adapter] of [[{...row},opts.db],[row,{query:opts.db.query}]]) {
          assert.equal(isQueuePromotion(source,adapter),false);
          await assert.rejects(promote(source,{...opts,db:adapter,queueOnly:true,pinned:true,inTransaction:true}),
            /promotion_requires_pinned_pool/);
        }
        boundCalls++;
        return await promote(row,opts);
      } finally { active = false; }
    });
    sub.mock.method(shared,'connect',checkout);

    sub.mock.method(shared,'query',db.query);
    sub.mock.timers.setTime(Date.parse(time));
    await calls[0].fn();
    await calls[0].fn();
    assert.equal(boundCalls,1);
    const writes = transactions.filter(sql=>sql.some(s=>/^INSERT INTO prospects/i.test(s)));
    assert.equal(writes.length,1);
    const [sql] = writes;
    assert.deepEqual(sql.filter(s=>/^(BEGIN|ROLLBACK|COMMIT)/i.test(s)),['BEGIN','COMMIT']);
    assert.equal(sql.at(-1),'COMMIT');
    assert.equal(sql.filter(s=>/^UPDATE scout_unenriched/i.test(s)).length,1);
    assert.ok(sql.some(s=>/^INSERT INTO acquisition_candidate_decisions/i.test(s)));
    assert.equal(sql.some(s=>/^(DELETE|ALTER|CREATE|GRANT)/i.test(s)),false);
    const [score]=await q(QUERIES.queueRecovery,[10,7]);
    assert.equal(score?.status,'replenished');
    assert.equal(score.internal_handoff,true);
    const [receipt]=await q("SELECT payload FROM acquisition_outbound_events WHERE event_type='scout_queue_handoff'");
    assert.equal((await q("SELECT * FROM acquisition_candidate_decisions WHERE id=$1 AND record->'policyVersions' ? 'scoutQueueAdmission'",[receipt.payload.admissionId])).length,1);
    assert.deepEqual([hunter,bouncer],[1,1]);
    assert.equal((await q('SELECT * FROM acquisition_outbound_items')).length,0);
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
    assert.equal((await q('SELECT * FROM acquisition_candidate_decisions WHERE prospect_id IS NOT NULL')).length,0);
    assert.equal((await q('SELECT * FROM acquisition_candidate_decisions')).length,5);
    assert.equal((await q('SELECT * FROM companies')).length,0);
    assert.equal((await q("SELECT * FROM acquisition_outbound_events WHERE event_type='scout_queue_promotion'")).length,0);
    assert.equal((await q('SELECT * FROM api_usage_events')).length,2);
    assert.equal((await q(QUERIES.replenishmentDaily,[10,7]))[0].status,'blocked');
    const [score]=await q(QUERIES.queueRecovery,[10,7]);
    assert.deepEqual(score.failure,{stage:'internal_handoff',sqlState:'23514'});
  });
  await t.test('the scoped insert never repairs a held or unknown prospect or ignores a new hold',async()=>{
    await reset();
    const [legacy]=await q("INSERT INTO prospects(client_id,email,ao_outreach_review_required) VALUES (10,'held@example.org',true) RETURNING *");
    const [unknown]=await q("INSERT INTO prospects(client_id,email) VALUES (10,'unknown@example.org') RETURNING *");
    await q(`CREATE FUNCTION fixture_hold() RETURNS trigger LANGUAGE plpgsql AS $$
      BEGIN NEW.ao_outreach_review_required := true; RETURN NEW; END $$;
      CREATE TRIGGER fixture_hold BEFORE INSERT ON prospects FOR EACH ROW EXECUTE FUNCTION fixture_hold()`);
    try {
      await assert.rejects(run(),{code:'outreach_review_required'});
      const [score]=await q(QUERIES.queueRecovery,[10,7]);
      assert.deepEqual(score.failure,{stage:'outreach_hold',sqlState:null,code:'outreach_review_required'});
      assert.equal(score.internal_handoff,false);
      assert.deepEqual(await q('SELECT * FROM prospects ORDER BY email'),[legacy,unknown]);
      assert.equal((await q('SELECT * FROM companies')).length,0);
    } finally {
      await q('DROP TRIGGER fixture_hold ON prospects; DROP FUNCTION fixture_hold()');
    }
  });
  // Exercise ordinary admission and the real scheduled path. Only the clock,
  // first-party source pages and provider transports are synthetic.
  async function contactCase(vertical, rows) {
    await reset({vertical,count:1});
    const [{domain}] = await q('SELECT domain FROM scout_unenriched');
    hunterRows = rows.map(([local,position,type]) => ({
      value:local && local+'@'+domain, position, type,
      first_name:'private-first-name', last_name:'private-last-name',
      sources:[{uri:'https://user:private-token@'+domain+'/?secret=private-token'}],
    }));
    return domain;
  }
  async function checkReceipt(status, reason, expectedVerification) {
    const scores = await q(QUERIES.queueRecovery,[10,7]);
    assert.equal(scores.length,1);
    const [score] = scores;
    assert.deepEqual([score.status,score.reason,score.internal_handoff],[status,reason,status==='replenished']);
    assert.deepEqual([score.hunter,score.bouncer,score.other_providers,score.held],[hunter,bouncer,0,0]);
    const events = await q("SELECT event_type,payload FROM acquisition_outbound_events WHERE event_type LIKE 'scout_queue_%'");
    const receipt = events.find(x=>x.event_type==='scout_queue_outcome').payload;
    assert.ok(events.every(x=>x.payload.fence===receipt.fence && x.payload.authority===P.authority().id));
    assert.equal(receipt.netCleanInventoryDelta,Number(status==='replenished'));
    assert.deepEqual(score.contact_resolution,receipt.contactResolution);
    assert.equal(receipt.contactResolution.verification,expectedVerification);
    assert.doesNotMatch(JSON.stringify(events),/@|private-|api_key|authorization|position|first_name/i);
    assert.equal((await q('SELECT * FROM acquisition_outbound_items')).length,0);
    assert.equal((await q('SELECT * FROM acquisition_mission_outbound_executions')).length,0);
    assert.equal((await run()).status,'already_claimed');
    assert.deepEqual([hunter,bouncer],[score.hunter,score.bouncer]);
    return receipt.contactResolution.hunter;
  }
  await t.test('zero contacts, missing titles, incidental roles and unusable addresses remain distinguishable',async()=>{
    for (const [rows,usableEmails,withTitles,roleMatches] of [
      [[],0,0,0],
      [[['director','Facilities Director']],0,1,1],
      [[['facilities.research',null]],1,0,0],
      [[['lee','Junior Operations Manager'],['pat','Sales Operations Manager'],['jo','Maintenance Technician']],3,3,0],
      [[[null,'Owner'],['info','Facilities Director'],['riley','Plant Mgr','generic']],0,3,3],
    ]) {
      await contactCase('manufacturer',rows);
      assert.deepEqual(await run(),{status:'zero_yield',reason:'email_unresolved'});
      assert.deepEqual([hunter,bouncer],[1,0]);
      const stats=await checkReceipt('zero_yield','email_unresolved','not_attempted');
      assert.deepEqual(stats,{zeroContacts:!rows.length,contactsReturned:rows.length,usableEmails,withTitles,
        roleMatches,roleExclusions:rows.length-roleMatches,selectedRole:null,duplicates:0});
      assert.equal((await q('SELECT * FROM prospects')).length,0);
    }
  });
  await t.test('vertical and seniority choose one address and bind verification, promotion and handoff',async()=>{
    const competition=[['jordan','Plant Mgr.'],['taylor','Whse. Manager'],['pat','Maintenance Technician'],
      ['sam','C.E.O.'],['JORDAN','Plant Mgr.'],['jules','Facilities Assistant']];
    for(const [vertical,rows,winner,category] of [
      ['manufacturer',competition,'jordan','plant'],
      ['warehouse',competition,'taylor','warehouse'],
      ['commercial_office',[['chris','Co-Founder'],['alex','Product Owner']],'chris','owner_founder'],
      ['commercial_office',[['jess','C.O.O.'],['tess','IT Operations Director']],'jess','executive'],
      ['manufacturer',[['joe','Operations Supervisor'],['pat','V.P. of Ops.']],'pat','operations'],
    ]){
      const domain = await contactCase(vertical,rows);
      const email = winner+'@'+domain;
      verifierReply = {status:'deliverable',email,extra:'private-provider-response'};
      assert.equal((await run()).status,'replenished');
      assert.deepEqual([hunter,bouncer],[1,1]);
      const stats=await checkReceipt('replenished','verified_internal_handoff','valid');
      assert.equal(stats.selectedRole,category);
      assert.equal(stats.duplicates,Number(rows===competition));
      const [crm]=await q('SELECT id,email,verifier_response,enrichment_provenance FROM prospects');
      assert.equal(crm.email,email);
      assert.deepEqual(crm.verifier_response,{email,status:'deliverable'});
      assert.doesNotMatch(JSON.stringify(crm.enrichment_provenance),/private-/);
      assert.deepEqual(await q('SELECT email,response_payload FROM verifier_call_log'),[{email,response_payload:crm.verifier_response}]);
      const ids=await q("SELECT payload->>'prospectId' AS prospect FROM acquisition_outbound_events WHERE event_type IN ('scout_queue_promotion','scout_queue_handoff')");
      assert.deepEqual(ids,[{prospect:String(crm.id)},{prospect:String(crm.id)}]);
    }
  });
  await t.test('duplicate, held or suppressed winner stops before Bouncer without falling through',async()=>{
    for(const [reviewState,reason] of [[false,'duplicate_contact'],[null,'ownership'],[null,'contact']]){
      const duplicate=reason!=='contact';
      const domain=await contactCase('warehouse',[['taylor','Warehouse Mgr'],['lee','Co-Founder']]);
      const email='taylor@'+domain;
      duringLookup=async()=>{
        if(duplicate) {
          await q("INSERT INTO companies(client_id,name,domain) VALUES(10,'Existing','different.example')");
          await q('INSERT INTO prospects(client_id,company_id,email,ao_outreach_review_required) SELECT 10,id,$1,$2 FROM companies',
            [email,reviewState]);
        } else {
          await q("INSERT INTO acquisition_outbound_lifecycle VALUES ('10',null,true,'dnc',$1)",[email]);
        }
      };
      await assert.rejects(run(),{code:'scout_queue_'+reason});
      assert.deepEqual([hunter,bouncer],[1,0]);
      const [score]=await q(QUERIES.queueRecovery,[10,7]);
      assert.equal((await checkReceipt('blocked',score.reason,'not_attempted')).selectedRole,'warehouse');
      assert.equal((await q('SELECT * FROM prospects')).length,Number(duplicate));
    }
  });
  await t.test('Bouncer rejection or uncertain verification never promotes or dispatches again',async()=>{
    for(const [reply,verification,reason] of [
      [{status:'undeliverable'},'invalid','email_not_verified'],
      [{status:'risky',reason:'catch_all'},'catchall','email_not_verified'],
      [{status:'unknown'},'unknown','scout_queue_verification_unknown'],
      [{status:'deliverable',email:'wrong@other.example'},'unconfirmed','scout_queue_verification_recipient'],
    ]){
      await contactCase('manufacturer',[['pat','Plant Manager']]);
      verifierReply={...reply,extra:'private-provider-response'};
      const blocked=reason.startsWith('scout_queue_');
      if(blocked) await assert.rejects(run(),{code:reason});
      else assert.equal((await run()).reason,reason);
      assert.deepEqual([hunter,bouncer],[1,1]);
      await checkReceipt(blocked?'blocked':'zero_yield',reason,verification);
      assert.equal((await q('SELECT * FROM prospects')).length,0);
      assert.doesNotMatch(JSON.stringify(await q('SELECT * FROM verifier_call_log')),/private-/);
    }
  });
  await t.test('terminal failure and final evidence revocation roll back only the promotion transaction',async()=>{
    for (const terminal of [true,false]) {
      await reset();
      const before = await q('SELECT * FROM scout_unenriched ORDER BY id');
      if (terminal) {
        await q("ALTER TABLE scout_unenriched ADD CONSTRAINT refuse_terminal CHECK(notes NOT LIKE '%queue_terminal:%')");
      } else {
        await q(`CREATE FUNCTION invalidate_source() RETURNS trigger LANGUAGE plpgsql AS $$
          BEGIN UPDATE knowledge_evidence SET metadata='{}'; RETURN NEW; END $$;
          CREATE TRIGGER revoke_after_handoff AFTER INSERT ON acquisition_outbound_events
          FOR EACH ROW WHEN (NEW.event_type='scout_queue_handoff') EXECUTE FUNCTION invalidate_source()`);
      }
      try {
        await assert.rejects(run(), {code:terminal ? '23514' : /scout_queue_.*source_changed/});
      } finally {
        await q(terminal ? 'ALTER TABLE scout_unenriched DROP CONSTRAINT refuse_terminal' :
          'DROP TRIGGER revoke_after_handoff ON acquisition_outbound_events; DROP FUNCTION invalidate_source()');
      }
      assert.deepEqual(await q('SELECT * FROM scout_unenriched ORDER BY id'),before);
      for (const table of ['companies','prospects','acquisition_outbound_items']) {
        assert.deepEqual(await q('SELECT * FROM '+table),[]);
      }
      assert.deepEqual(await q('SELECT * FROM acquisition_candidate_decisions WHERE prospect_id IS NOT NULL'),[]);
      assert.deepEqual(await q("SELECT * FROM acquisition_outbound_events WHERE event_type IN ('scout_queue_handoff','scout_queue_promotion')"),[]);
      assert.equal((await q("SELECT * FROM api_usage_events WHERE status='ok'")).length,2);
      assert.deepEqual(await run(),{status:'already_claimed'});
      assert.equal((await q('SELECT * FROM api_usage_events')).length,2);
      assert.deepEqual([hunter,bouncer],[1,1]);
    }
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
    await reset({pending:true});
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
    const {keys} = await P.binding(db);
    arm({...a,...keys,binding:queueHash([keys.binding,a.slots])});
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
  await t.test('manager preview, venue hold, warehouse alone or warehouse then reviewed manufacturer',async sub=>{
    await reset({admit:false,count:3});
    await q(`UPDATE acquisition_missions SET payload=jsonb_set(payload,
      '{structuredMission,market,eligibleSubsegments}','["managed_facilities","restaurant_foh"]') WHERE id='m'`);
    // The transition and its durable witness have their own PostgreSQL suite.
    sub.mock.method(require('../services/scoutQueueSuccessor'),'continuity',async()=>true);
    const review=require('../services/scoutQueueReview');
    const specs=require('../config/scoutQueueReview.json');
    // Choose the warehouse last in natural order so UUID order cannot swap the days.
    const rows=await q("SELECT * FROM scout_unenriched ORDER BY id DESC");
    const keys=rows.map(x=>P.subjectKey(x.id));
    const captures=new Map();
    for (const [i,item] of rows.slice(0,2).entries()) {
      const [row]=await q('UPDATE scout_unenriched SET vertical=$2 WHERE id=$1 RETURNING *',
        [item.id,i?'restaurant':'warehouse']);
      const packet=reviewed(row);
      const {pages,verifiedAt,queueHash}=packet.review;
      specs[keys[i]]={expiresAt:packet.expiresAt,pages,verifiedAt,queueHash,cohortDay:i?null:1,classification:i?'entertainment_venue':'warehouse'};
      captures.set(pages[0].sourceUrl,packet.captures[0]);
    }
    const [plant]=await q("UPDATE scout_unenriched SET vertical='manufacturer',notes=$1 WHERE id=$2 RETURNING *",[
      'ordinary | business_evidence: '+JSON.stringify({source:'company_website',
        quote:'We offer CNC machining, EDM, assembly and special processes for jobs ranging from prototype to high-volume production.',
        observed_at:'2026-12-15T01:00:00Z'}),rows[2].id]);
    const H=require('../utils/scoutUnenrichedQueueHygiene');
    assert.equal(H.deferPaidVerificationBeforeBouncer(plant).reason,'qualification_evidence_deferred');
    const statement='Our company operates a manufacturing facility in Manchester.';
    const urls=['https://'+plant.domain+'/','https://'+plant.domain+'/about.htm'];
    const pages=[H.extractQualificationEvidenceFromNotes(plant.notes)[0].statement,statement].map((s,i)=>{
      const text='<html><body><p>'+s+'</p><a data-cfemail="abcd"></a><h2>'+plant.company+'</h2><address>'+plant.location+'</address></body></html>';
      captures.set(urls[i],text.replace('abcd','1234'));
      return {sourceUrl:urls[i],sourceSystem:'company_website',sourceRecordId:'plant-'+i,
        capturedAt:'2026-12-16T19:30:00Z',snapshotSha256:crypto.createHash('sha256').update(text).digest('hex'),
        statements:[statementHash(s)]};
    });
    specs[keys[2]]={expiresAt:batch[0].expiresAt,cohortDay:2,classification:'manufacturer',queueHash:queueHash(plant),
      pages,verifiedAt:'2026-12-16T20:00:00Z',archiveFields:[['abcd'],['abcd']],
      supplement:{statement,source:'company_website',kind:'facility_operator',source_url:urls[1],
        sourceRecordId:pages[1].sourceRecordId,observed_at:pages[1].capturedAt}};
    const sourceFetch=sub.mock.method(globalThis,'fetch',async (url,opts)=>{
      assert.equal(opts.redirect,'error');
      assert.ok(captures.has(url));
      return new Response(captures.get(url));
    });
    const actor={role:'manager',id:'33',sessionId:crypto.randomUUID()};
    await q("INSERT INTO users VALUES(33,10,true,'manager')");
    env.MAX_OBJECTIVE_AUTHORITY_USER_IDS='33';
    sub.after(async()=>{
      env.MAX_OBJECTIVE_AUTHORITY_USER_IDS='71';
      keys.forEach(key=>delete specs[key]);
      await q('DELETE FROM users WHERE id=33');
    });
    await assert.rejects(review.preview(db,'other',actor),{code:'scout_queue_selection'});
    const axe=await review.preview(db,keys[1],actor);
    assert.ok(axe.plan.hold);
    assert.equal(axe.packet,null);
    const packet=reviewed((await q("SELECT * FROM scout_unenriched WHERE vertical='restaurant'"))[0]);
    const {planHash}=await processAdmission(db,packet);
    async function submitOnce(packet,planHash){
      const marker={...fresh.marker('33','scout_queue_admission'),planHash};
      await q(`INSERT INTO "session" VALUES($1,now()+interval '1 hour',$2)
        ON CONFLICT(sid) DO UPDATE SET sess=EXCLUDED.sess`,[actor.sessionId,{freshConfirmation:marker}]);
      return processAdmission(db,packet,{planHash},actor);
    }
    await assert.rejects(submitOnce(packet,planHash),{code:'scout_queue_business_classification'});
    const bgb=await review.preview(db,keys[0],actor);
    assert.equal(bgb.plan.hold,null);
    assert.equal((await q('SELECT * FROM knowledge_evidence')).length,0);
    assert.equal((await submitOnce(bgb.packet,bgb.plan.planHash)).applied,true);
    const plan=await P.inspect(db,{subjects:[keys[0]]});
    assert.equal(plan.eligible,1);
    assert.equal(plan.proposal.slots.length,1);
    assert.equal((await P.inspect(db,{subjects:keys})).proposal,null);
    assert.equal(hunter+bouncer,0);
    const raw=captures.get(urls[1]);
    captures.set(urls[1],raw.replace('Manchester','Albany'));
    await assert.rejects(review.preview(db,keys[2],actor),{code:'scout_queue_source_changed'});
    captures.set(urls[1],raw);
    const preview=await review.preview(db,keys[2],actor);
    assert.equal(preview.plan.evidenceCount,2);
    assert.equal(preview.plan.sources[0].observedAt,'2026-12-15T01:00:00Z');
    assert.equal(preview.plan.sources[1].statement,statement);
    const bad=structuredClone(preview.packet);
    bad.captures[1]=raw;
    await assert.rejects(submitOnce(bad,preview.plan.planHash),{code:'scout_queue_snapshot'});
    assert.equal((await q('SELECT count(*)::int n FROM knowledge_evidence'))[0].n,2);
    assert.equal((await submitOnce(preview.packet,preview.plan.planHash)).applied,true);
    assert.deepEqual((await q('SELECT * FROM scout_unenriched WHERE id=$1',[plant.id]))[0],plant);
    assert.equal((await P.inspect(db,{subjects:[keys[2]]})).proposal,null);
    assert.equal((await P.inspect(db,{subjects:[keys[2],keys[0]]})).proposal,null);
    const checked=await P.inspect(db,{subjects:[keys[0],keys[2]]});
    assert.deepEqual(checked.holds,{});
    const pair=checked.proposal;
    assert.equal(pair.slots[0],plan.proposal.slots[0]);
    assert.equal(pair.slots.length,2);
    assert.equal((await P.inspect(db,{approved:pair.slots.slice().reverse()})).proposal,null);
    assert.deepEqual((await P.inspect(db,{subjects:[keys[0]]})).proposal,plan.proposal);
    await q('UPDATE users SET active=false WHERE id=33');
    assert.equal((await P.inspect(db,{subjects:[keys[0]]})).proposal,null);
    await q('UPDATE users SET active=true WHERE id=33');
    sourceFetch.mock.restore();
    arm(approved(pair));
    await assert.rejects(run(),{code:'scout_queue_reviewed_limits'});
    const auth=approved(pair);
    auth.prices={hunter:{...quote,maxMicros:24500},bouncer:{...quote,maxMicros:7000}};
    const reversed=pair.slots.slice().reverse();
    arm({...auth,slots:reversed,binding:queueHash([preview.plan.binding,reversed])});
    await assert.rejects(run(),{code:'scout_queue_manifest'});
    arm(auth);
    assert.deepEqual([hunter,bouncer],[0,0]);
    assert.equal((await run()).status,'replenished');
    time=days[1]+'T22:01:00Z';
    assert.deepEqual((await Promise.all([run(),run()])).map(x=>x.status).sort(),['already_claimed','replenished']);
    assert.deepEqual([hunter,bouncer],[2,2]);
    const [cost]=await q("SELECT sum(reserved_usd)*1000000 AS micros FROM api_usage_events");
    assert.equal(Number(cost.micros),63000);
    assert.equal((await q("SELECT * FROM acquisition_outbound_events WHERE event_type='scout_queue_handoff'")).length,2);
    assert.equal((await q('SELECT * FROM acquisition_outbound_items')).length,0);
  });
  if (process.env.PF_006J_ROUND === '1') await t.test('006J single operator HTTP admission', async sub=>{
    await reset({admit:false,count:2});
    await require('./helpers/admission006j.cjs')(sub,{q,local,batch,time});
    assert.equal(hunter+bouncer,0);
  });
  await t.test('consecutive sealed windows reuse manager approval and never reset the ledger',sealed);
  async function autonomousFixture(sub){
    const config=require('../config/scoutQueueSuccessor');
    const authority=require('../services/scoutAutonomousAuthority');
    const successor=autonomous.startsWith('successor');
    const scenario=autonomous.startsWith('binding-') && autonomous.slice(8);
    const mixed=scenario==='mixed';
    const binding=require('./helpers/scoutPremisesBinding.cjs');
    const bouncerHistory=autonomous==='successor_bouncer' ? 2 : 1;
    const originalMission=sql('2026-08-19-acquisition-mission-orchestration.sql');
    await q('ALTER TABLE acquisition_missions RENAME TO fixture_missions');
    await q(originalMission.slice(0,originalMission.indexOf('CREATE TABLE IF NOT EXISTS acquisition_mission_events')));
    await q(`INSERT INTO users VALUES (33,10,true,'manager');
      ALTER TABLE acquisition_outbound_programs ADD PRIMARY KEY(id), ADD COLUMN policy_hash text,
        ADD COLUMN scope_hash text,ADD COLUMN authorized_by text,ALTER COLUMN authorized_at SET DEFAULT now(),
        ALTER COLUMN mode SET DEFAULT 'shadow';
      ALTER TABLE acquisition_outbound_events ADD COLUMN item_id text,ADD COLUMN envelope_id text;
      ALTER TABLE anchor_trigger_event_records ADD COLUMN organization_key text,ADD COLUMN evidence jsonb,ADD COLUMN provenance jsonb;
      ALTER TABLE acquisition_mission_outbound_executions ADD COLUMN execution_identity text,ADD COLUMN attempted_at timestamptz;
      INSERT INTO acquisition_mission_outbound_executions(tenant_id,status,execution_identity,attempted_at)
        SELECT 'other','attempted','unknown-'||n,'2026-11-20' FROM generate_series(1,20)n;
      CREATE TABLE tenant_outreach_messages(tenant_id int,id text,direction text,status text,failure_code text,
        provider_message_id text,sent_at timestamptz,metadata jsonb);
      INSERT INTO tenant_outreach_messages VALUES(13,'tom_9c1d4737b41a4f2cd5d63860','OUTBOUND','failed','ESOCKET',null,null,'{}');
      CREATE TABLE agent_actions(client_id int,action_type text,payload jsonb,status text);
      CREATE TABLE scout_research_candidates(tenant_id text,company text,domain text,website_url text,location text);
      INSERT INTO scout_research_candidates VALUES ('10','Held Works','held-work.example.org',null,null);
      INSERT INTO api_spend_policies(provider,paused,daily_request_limit,monthly_request_limit,updated_by) VALUES ('google_places',false,20,200,'fixture');
      INSERT INTO api_usage_events(id,tenant_id,provider,agent_name,operation,status,reserved_usd,pricing_basis,usage)
        SELECT gen_random_uuid(),10,'hunter','fixture','domain_search','ok',0.0245,'fixture',
          jsonb_build_object('budgetScope','scout_p0_queue_v1','day',day,'authority','historic')
        FROM unnest(ARRAY['2026-12-17','2026-12-18']) day;
      INSERT INTO acquisition_outbound_events(id,tenant_id,program_id,event_type,payload)
        VALUES('old-claim','10','anchor','scout_queue_claim','{"day":"2026-12-21","fence":"historic"}'),
        ('old-outcome','10','anchor','scout_queue_outcome','{"day":"2026-12-21","fence":"historic","halted":true}')`);
    await q(sql('2026-10-17-scout-query-checkpoints.sql'));
    await q(sql('2026-10-19-scout-candidate-tickets.sql'));
    await q(sql('2026-12-04-scout-candidate-operator-review.sql'));
    if(successor) await q(`INSERT INTO api_usage_events
      (id,tenant_id,provider,agent_name,operation,status,reserved_usd,pricing_basis,usage)
      SELECT gen_random_uuid(),10,p,'fixture',op,'ok',cost,'fixture',
        jsonb_build_object('budgetScope','scout_p0_queue_v1','day','2026-12-21','authority','historic')
      FROM (SELECT 'hunter' AS p,'domain_search' AS op,0.0245 AS cost
        UNION ALL SELECT 'bouncer','email.verify',0.007 FROM generate_series(1,$1::int)) AS prior`,[bouncerHistory]);
    const placesAttribution=require('../utils/placesCostAttribution');
    await placesAttribution.ensurePlacesAttributionSchema(pool);
    if(autonomous==='successor_bouncer') await q(`INSERT INTO places_api_requests
      (tenant_id,caller,feature,endpoint,cost_class,normalized_query,cache_hit)
      VALUES(10,'fixture','Discovery','search_text','fixture',$1,false)`,[
      placesAttribution.normalizePlacesQuery(authority.searchTerm({city:'Nashua',vertical:'manufacturer'}))]);
    const structured={...structuredMission,targetingStrategy:require('../services/anchorTriggerEventMissionRevision').buildTargetingStrategy()};
    await q(`INSERT INTO acquisition_missions(id,tenant_id,client_id,stage,status,objective,target_segment,payload)
      VALUES('m','10',10,'ready','active','Synthetic','managed_facilities',$1)`,[
      {id:'m',tenantId:'10',clientId:10,stage:'ready',priority:'normal',structuredMission:structured},
    ]);
    const historical=await q("SELECT * FROM acquisition_outbound_events WHERE program_id='anchor' ORDER BY id");
    const historicalUsage=await q("SELECT * FROM api_usage_events WHERE usage->>'authority'='historic' ORDER BY id");
    runtime=await require('./helpers/scoutOrdinaryIntake.cjs').restrictedRuntime(sub,local,q);
    Object.assign(env,{RENDER_SERVICE_ID:'srv-dbtgtp3bc2fs73f5ukr0',MAX_OBJECTIVE_AUTHORITY_USER_IDS:'33',
      GOOGLE_PLACES_KEY:'fixture',EMMETT_AUTOSEND_ENABLED:'false',SCOUT_P0_QUEUE_ENABLED:'false'});
    delete env.SCOUT_P0_AUTONOMOUS_ENABLED;
    delete env.SCOUT_P0_AUTONOMOUS_AUTHORITY;
    time='2027-01-04T20:00:00Z';
    const manager={id:'33',role:'manager',sessionId:crypto.randomUUID()};
    const input={tenantId:'10',parentMissionId:'m',start:'2027-01-04',approvalRef:'SCOUT-FIXTURE',
      sectors:[{city:'Manchester',vertical:'manufacturer'}],
      limits:{google_places:1,hunter:3,bouncer:2,dailyMicros:71500,maxMicros:127500},
      prices:Object.fromEntries(Object.entries(authority.prices).map(([k,maxMicros])=>[k,{
        maxMicros,reference:'verified-fixture',verifiedAt:'2027-01-01T00:00:00Z',validUntil:'2027-01-09T00:00:00Z',
      }]))};
    if(successor) {
      input.sectors.push({city:'Nashua',vertical:'manufacturer'},{city:'Londonderry',vertical:'warehouse'},
        {city:'Merrimack',vertical:'warehouse'},{city:'Bedford',vertical:'commercial_office'});
      if(autonomous==='successor_bouncer') input.sectors.unshift(input.sectors.splice(1,1)[0]);
      input.limits={google_places:5,hunter:5,bouncer:6-bouncerHistory,dailyMicros:71500,
        maxMicros:322500+(6-bouncerHistory)*7000};
      input.successorBudget={approvalRef:'SCOUT-FIXTURE-SUPPLEMENT',extraLifetimeRequests:{hunter:3,bouncer:1}};
    }
    await assert.rejects(authority.processApproval(db,{...input,tenantId:'13'},null,manager),{code:'scout_queue_autonomous_policy'});
    await assert.rejects(authority.processApproval(db,{...input,sectors:[{city:'Boston',vertical:'manufacturer'}]},null,manager),
      {code:'scout_queue_autonomous_targeting'});
    if(successor) {
      await q("UPDATE api_spend_policies SET daily_request_limit=NULL WHERE provider='google_places'");
      await assert.rejects(authority.processApproval(db,input,null,manager),{code:'scout_queue_autonomous_shared_request_policy'});
      await q("UPDATE api_spend_policies SET daily_request_limit=20 WHERE provider='google_places'");
    }
    let plan=await authority.processApproval(db,input,null,manager);
    assert.equal(plan.applied,false);
    if(successor) {
      assert.equal(plan.operation,'scout_autonomous_successor_approve');
      assert.deepEqual(plan.policy.openingLedger,{hunter:3,bouncer:bouncerHistory,reservedMicros:73500+7000*bouncerHistory});
      assert.deepEqual(plan.policy.previouslySearched,autonomous==='successor_bouncer' ? [input.sectors[0]] : []);
      const different=(hunter)=>({...input,successorBudget:{...input.successorBudget,extraLifetimeRequests:{hunter,bouncer:1}}});
      await assert.rejects(authority.processApproval(db,different(4),null,manager),{code:'scout_queue_autonomous_successor_budget'});
      await assert.rejects(authority.processApproval(db,different(2),null,manager),{code:'scout_queue_autonomous_successor_headroom'});
    }
    await assert.rejects(authority.processApproval(db,input,plan.planHash,manager),{code:'scout_queue_autonomous_confirmation'});
    await q(`INSERT INTO "session" VALUES($1,now()+interval '1 hour',$2)`,[manager.sessionId,{
      freshConfirmation:{...fresh.marker('33','scout_autonomous_approve'),planHash:plan.planHash}}]);
    if(successor) {
      await assert.rejects(authority.processApproval(db,input,plan.planHash,manager),{code:'scout_queue_autonomous_confirmation'});
      await q('UPDATE "session" SET sess=$1 WHERE sid=$2',[{
        freshConfirmation:{...fresh.marker('33',plan.operation),planHash:plan.planHash}},manager.sessionId]);
    }
    if(autonomous==='successor_bouncer') {
      const [prior]=await q(`INSERT INTO api_usage_events
        (id,tenant_id,provider,agent_name,operation,status,reserved_usd,pricing_basis,usage)
        VALUES(gen_random_uuid(),10,'google_places','fixture','search_text','reserved',0.04,'fixture',
          '{"budgetScope":"scout_p0_autonomous_v1","day":"2026-12-24","authority":"previous-auto"}') RETURNING id`);
      await assert.rejects(authority.processApproval(db,input,plan.planHash,manager),{code:'scout_queue_autonomous_accounting_uncertain'});
      await q("UPDATE api_usage_events SET status='ok' WHERE id=$1",[prior.id]);
      await assert.rejects(authority.processApproval(db,input,plan.planHash,manager),{code:'scout_queue_autonomous_confirmation'});
      plan=await authority.processApproval(db,input,null,manager);
      assert.equal(plan.policy.openingLedger.reservedMicros,127500);
      await q('UPDATE "session" SET sess=$1 WHERE sid=$2',[{
        freshConfirmation:{...fresh.marker('33',plan.operation),planHash:plan.planHash}},manager.sessionId]);
    }
    // Production permits one non-revoked program. The bootstrap is retired;
    // its receipts and ledger survive the next independently reviewed grant.
    await q("UPDATE acquisition_outbound_programs SET mode='revoked' WHERE id='anchor'");
    const approved=(await Promise.allSettled([
      authority.processApproval(db,input,plan.planHash,manager),authority.processApproval(db,input,plan.planHash,manager),
    ])).filter(x=>x.status==='fulfilled');
    assert.equal(approved.length,1);
    if(successor) await assert.rejects(authority.processApproval(db,{...input,start:'2027-01-11',
      prices:Object.fromEntries(Object.entries(input.prices).map(([k,v])=>[k,{...v,validUntil:'2027-01-16T00:00:00Z'}])),
    },null,manager),{code:'scout_queue_autonomous_successor_approval_reused'});
    env.SCOUT_P0_AUTONOMOUS_ENABLED='true';
    env.SCOUT_P0_AUTONOMOUS_AUTHORITY=plan.authorityId;
    assert.equal((await q('SELECT id FROM scout_unenriched')).length,0);
    assert.equal((await q('SELECT id FROM acquisition_candidate_decisions')).length,0);
    assert.throws(()=>assertResearchProviderAllowed('google_places',10),{code:'anchor_research_provider_paused'});

    const website = key=>'https://'+key+'.example.org/';
    const entries = [
      ['held-work','Held Works',11],['rejected-source','No Evidence Works',22],
      ['unresolved','Unresolved Works',33],['one','Maple Works',44],['two','Cedar Works',55],
      ['two','Alternate Alias',55],...(autonomous==='budget' ? [['over-budget','Extra Works',66]] : []),
      ...(successor ? [['unverified','Ash Works',77],['three','Birch Works',88]] : []),
    ];
    let reusedQueue;
    const cedarKey=require('../services/scoutCandidateTickets').candidateKey({placeId:'place-4'});
    if(autonomous==='history') {
      [reusedQueue]=await q(`INSERT INTO scout_unenriched(client_id,company,domain,website_url,location,vertical,
        source,enrichment_attempts,notes) VALUES(10,'Maple Works','one.example.org',$1,
        '44 Elm St, Manchester, NH 03101','manufacturer','max_buffer_replenishment',0,'Discovered; unfinished qualification') RETURNING id`,[website('one')]);
      await q(`INSERT INTO scout_candidate_work(tenant_id,search_fingerprint,plan_version,ticket_version,candidate_key,state,attempts)
        VALUES('10','durable-search','v1','v1','${cedarKey}','pending',0);
        INSERT INTO scout_query_checkpoints(tenant_id,search_fingerprint,query_key,plan_version,state,candidates)
          VALUES('10','durable-search','query1','v1','fetched','[]');
        INSERT INTO scout_candidate_memberships(tenant_id,raw_candidate,search_fingerprint,plan_version,ticket_version,candidate_key,
          query_key,payload_hash,ordinal,member_key) VALUES('10',
          '{"placeId":"place-4","company":"Cedar Works","domain":"two.example.org","location":"55 Elm Street, Manchester, NH 03101"}',
          'durable-search','v1','v1','${cedarKey}','query1','payload1',0,'member1');
        INSERT INTO scout_candidate_memberships(tenant_id,raw_candidate,search_fingerprint,plan_version,ticket_version,candidate_key,
          query_key,payload_hash,ordinal,member_key)
          SELECT tenant_id,raw_candidate,search_fingerprint,plan_version,ticket_version,candidate_key,
            query_key,payload_hash,n,'repeat-member-'||n FROM scout_candidate_memberships CROSS JOIN generate_series(1,4) n`);
      const ctx=await require('../services/scoutAutonomousAuthority').authorize(db,plan.authorityId).catch(()=>null);
      assert.equal(ctx,null); // outside the execution window
    }
    const places=entries.map(([key,name,number],index)=>({
      id:'place-'+index,displayName:{text:name},websiteUri:website(key),
      businessStatus:'OPERATIONAL',formattedAddress:number+' Elm Street, Manchester, NH 03101',
    }));
    places.unshift(
      {id:'foreign-place',displayName:{text:'Outside Plant'},websiteUri:'https://outside.example.org/',
        businessStatus:'OPERATIONAL',formattedAddress:'12 Elm Street, Boston, MA 02108'},
      {id:'credential-place',displayName:{text:'Bad URL Works'},websiteUri:'https://user:fixture-secret@bad-url.example.org/',
        businessStatus:'OPERATIONAL',formattedAddress:'12 Main Street, Manchester, NH 03101'});
    // Held Works no longer counts as an attempted qualification. Include a
    // fresh, misleading first-party page to keep three real day-one attempts.
    if(autonomous==='history') places.splice(2,0,{
      id:'foreign-operator',displayName:{text:'Hazel Works'},websiteUri:website('hazel'),
      businessStatus:'OPERATIONAL',formattedAddress:'85 Oak Road, Manchester, NH 03101',
    });
    const probe=autonomous.startsWith('probe-') && autonomous.slice(6);
    const aliases=['same-id','different-ids'].includes(probe);
    const failedFetch=['in-flight','after-failure'].includes(probe);
    const ticketAPI=require('../services/scoutCandidateTickets');
    const maple={id:'maple-test',displayName:{text:'Maple Works'},websiteUri:website('one'),
      businessStatus:'OPERATIONAL',formattedAddress:'44 Elm Street, Manchester, NH 03101'};
    const cedar={...maple,id:'cedar',displayName:{text:'Cedar Works'},websiteUri:website('two'),
      formattedAddress:'55 Elm Street, Manchester, NH 03101'};
    async function transfer(fingerprint,placeId) {
      const raw={placeId,name:maple.displayName.text,domain:'one.example.org',location:maple.formattedAddress};
      const store=ticketAPI.createCandidateTicketStore({pool:db,tenantId:'10',fingerprint,
        planVersion:'v1',ticketVersion:'v1'});
      await q(`INSERT INTO scout_query_checkpoints
        (tenant_id,search_fingerprint,query_key,plan_version,state,candidates)
        VALUES('10',$1,'query','v1','fetched',$2::jsonb)`,[fingerprint,JSON.stringify([raw])]);
      await store.transferQuery('query');
      return store;
    }
    let prior;
    const ticketResults=[];
    async function tryClaim(store) {
      const options={dependencyKey:'test-successor'};
      const {due}=await store.snapshot(options);
      const items=await store.claimDue(options);
      ticketResults.push({due,claims:items.length,ids:items.flatMap(x=>x.members.map(m=>m.placeId))});
    }
    if(probe) {
      places.splice(0,places.length,maple);
      if(aliases) {
        for(let i=1;i<=4;i++) places.push({...maple,id:probe==='same-id'?maple.id:'dup-'+i});
        places.push(cedar);
      }
      if(failedFetch || probe==='pending-action') prior=await transfer('original',maple.id);
      if(probe==='prior-review') {
        await transfer('prior','old-maple-id');
        await q(`UPDATE scout_candidate_work SET state='operator_review',reason='operator_review_required',
          attempts=1,outcome_evidence=$1 WHERE search_fingerprint='prior'`,
          [{company:'Maple Works',unresolvedQuestion:'Hold for review'}]);
      }
      if(['pending-action','prior-review'].includes(probe)) {
        const placeId=probe==='prior-review'?'old-maple-id':maple.id;
        await q(`INSERT INTO agent_actions(client_id,action_type,payload,status)
          VALUES(10,'scout_acquisition_operator_review',$1,'pending')`,
          [{candidateKey:ticketAPI.candidateKey({placeId}),company:'Maple Works'}]);
      }
    }
    const fCase=probe && probe.startsWith('f-') && probe.slice(2);
    const gCase=probe && probe.startsWith('g-') && probe.slice(2);
    const hCase=probe && probe.startsWith('h-') && probe.slice(2);
    const eCase=hCase || gCase || fCase || (probe && probe.startsWith('e-') && probe.slice(2));
    const eBatch=eCase && eCase.startsWith('batch-');
    const eProtected=eBatch && ['batch-identical','batch-extended','batch-prior','batch-alias','batch-matched','batch-direction','batch-suffix','batch-dotted'].includes(eCase);
    if(eBatch) {
      const firstFive=[maple,...['Alder','Elm','Pine','Aspen'].map((label,i)=>({
        ...maple,id:'new-'+i,websiteUri:website('site-'+i),displayName:{text:label+' Works'},
        formattedAddress:(60+i)+' Pine Street, Manchester, NH 03101',
      }))];
      if(fCase && eProtected) for(const item of firstFive)
        item.formattedAddress=item.formattedAddress.replace(' Street,',' Parkway,');
      if(gCase && eProtected) for(const item of firstFive)
        item.formattedAddress=item.formattedAddress.replace(' ',' North ');
      places.splice(0,places.length,...firstFive,cedar);
      if(eProtected) {
        const previous=firstFive.map((item,i)=>({placeId:'prior-'+i,
          name:item.displayName.text+(hCase?(hCase==='batch-dotted'?', L.L.C.':', LLC'):''),
          domain:new URL(item.websiteUri).hostname,
          location:gCase==='batch-direction'?item.formattedAddress.replace(' North ',' N '):
            fCase==='batch-alias'?item.formattedAddress.replace(' Parkway,',' Pkwy,'):
            item.formattedAddress+(eCase==='batch-extended'?'-1234':'')}));
        await q(`INSERT INTO scout_query_checkpoints
          (tenant_id,search_fingerprint,query_key,plan_version,state,candidates)
          VALUES('10','old-search','batch','v1','fetched',$1::jsonb)`,[JSON.stringify(previous)]);
        const old=ticketAPI.createCandidateTicketStore({pool:db,tenantId:'10',fingerprint:'old-search',
          planVersion:'v1',ticketVersion:'v1'});
        await old.transferQuery('batch');
        assert.equal((await old.claimDue({dependencyKey:'initial'})).length,5);
      }
    }
    const eCycle=eCase && eCase.startsWith('cycle-');
    const eHeld=eCycle && eCase!=='cycle-distinct' && gCase!=='cycle-south' && hCase!=='cycle-west';
    const eRead=()=>q("SELECT * FROM scout_candidate_work WHERE tenant_id='10' AND search_fingerprint='old-search'");
    let eBefore;
    if(eProtected) {
      eBefore=await eRead();
      assert.equal(eBefore.length,5);
      assert.ok(eBefore.every(x=>x.claim_token));
    }
    if(eCase && (eCycle || eCase.startsWith('ticket-'))) {
      const kind=eCase.split('-')[1];
      // Start with a real active ticket in a separate search, never a fabricated state.
      if(fCase) maple.formattedAddress=maple.formattedAddress.replace(' Street,',kind==='reverse'?' Pkwy,':' Parkway,');
      if(gCase) {
        maple.formattedAddress=kind==='units'?'44 Elm Street, Building 2, Suite 7-A, Manchester, NH 03101':
          maple.formattedAddress.replace(' Elm ',kind==='reversed'?' N Elm ':' North Elm ');
      }
      if(hCase && ['compass','west'].includes(kind))
        maple.formattedAddress=maple.formattedAddress.replace(' Elm ',' Northeast Elm ');
      const raw={placeId:'old-id',name:'Maple Works',domain:'one.example.org',location:maple.formattedAddress};
      if(hCase && kind==='suffix') raw.name+=', LLC';
      if(hCase && kind==='dotted') raw.name+=', L.L.C.';
      if(hCase && kind==='compass') raw.location=raw.location.replace(' Northeast ',' N.E. ');
      if(hCase && kind==='west') raw.location=raw.location.replace(' Northeast ',' Northwest ');
      if(gCase && kind==='direction') raw.location=raw.location.replace(' North ',' N ');
      if(gCase && kind==='reversed') raw.location=raw.location.replace(' N ',' North ');
      if(gCase && kind==='south') raw.location=raw.location.replace(' North ',' South ');
      if(gCase && kind==='units') raw.location=raw.location.replace('Building 2, Suite 7-A','Suite 7-A, Building 2');
      if(fCase && kind==='alias') raw.location=raw.location.replace(' Parkway,',' Pkwy,');
      if(fCase && kind==='reverse') raw.location=raw.location.replace(' Pkwy,',' Parkway,');
      if(kind==='extended') raw.location+='-1234';
      if(kind==='distinct') Object.assign(raw,{name:'Delta Assembly',location:'16 Pine Road, Manchester, NH 03101'});
      const old=ticketAPI.createCandidateTicketStore({pool:db,tenantId:'10',fingerprint:'old-search',
        planVersion:'v1',ticketVersion:'v1'});
      await q(`INSERT INTO scout_query_checkpoints
        (tenant_id,search_fingerprint,query_key,plan_version,state,candidates)
        VALUES('10','old-search','query','v1','fetched',$1::jsonb)`,[JSON.stringify([raw])]);
      await old.transferQuery('query');
      const initialClaims=await old.claimDue({dependencyKey:'initial'});
      assert.equal(initialClaims.length,1);
      assert.equal(initialClaims[0].members[0].placeId,raw.placeId);
      eBefore=await eRead();
      assert.ok(eBefore[0].claim_token);
      const current=await transfer('new-search',maple.id);
      if(!eCycle) {
        const summary=await require('../services/scoutQueueEligibilitySummary').loadScoutCandidateWorkSummary(db,10);
        await tryClaim(current);
        const outbound=(await q("SELECT * FROM acquisition_outbound_items")).length;
        sub.diagnostic('E_TICKET '+JSON.stringify({eCase,summary,ticketResults,outbound,initialClaims:initialClaims.length,
          priorUnchanged:JSON.stringify(await eRead())===JSON.stringify(eBefore),externalAttempts:guard.attempts()}));
        assert.deepEqual(await eRead(),eBefore);
        assert.equal(guard.attempts(),0);
        assert.equal(outbound,0);
        const n=(hCase?review026H:gCase?review026G:fCase?review026F:review026E)[eCase];
        assert.deepEqual([summary.due,ticketResults[0].due,ticketResults[0].claims],[n,n,n]);
        return;
      }
      places.push(cedar);
    }
    const reviewCase=probe && probe.startsWith('d-') && probe.slice(2);
    const pairedCycle=reviewCase && reviewCase.startsWith('cycle-');
    if(reviewCase && (pairedCycle || reviewCase.startsWith('ticket-'))) {
      // Supply the exact same protected canonical identity to both entry points.
      // Decision uses the same format as the published mixed-disposition test.
      const candidateKey=ticketAPI.candidateKey({placeId:maple.id});
      const kind=reviewCase.split('-')[1];
      if(kind==='operator') await q("INSERT INTO agent_actions(client_id,action_type,payload,status) VALUES(10,'scout_acquisition_operator_review',$1,'pending')",[{candidateKey}]);
      if(kind==='reject') await q("INSERT INTO acquisition_candidate_decisions(id,tenant_id,candidate_id,disposition,record,record_hash) VALUES('historical','10',$1,'reject','{}','historical')",[candidateKey]);
      if(kind==='usage') await q(`INSERT INTO api_usage_events(id,tenant_id,provider,agent_name,operation,status,reserved_usd,pricing_basis,usage)
        VALUES(gen_random_uuid(),10,'hunter','fixture','domain_search','ok',0.0245,'fixture',$1)`,
        [{candidateKey,day:'2026-12-17',authority:'historic'}]);
      if(kind==='terminal') await q(`INSERT INTO scout_unenriched(client_id,company,domain,website_url,location,vertical,source,enrichment_attempts,notes)
        VALUES(10,'Maple Works','one.example.org',$1,$2,'manufacturer','max_buffer_replenishment',1,$3)`,
        [maple.websiteUri,maple.formattedAddress,'Discovery | discovery: '+JSON.stringify({placeId:maple.id,candidateKey})+' | queue_terminal: {"reason":"exhausted"}']);
      const store=await transfer('fresh-fingerprint',maple.id);
      if(!pairedCycle) {
        const summary=await require('../services/scoutQueueEligibilitySummary').loadScoutCandidateWorkSummary(db,10);
        await tryClaim(store);
        const outbound=(await q("SELECT * FROM acquisition_outbound_items")).length;
        sub.diagnostic('D_TICKET '+JSON.stringify({reviewCase,summary,ticketResults,outbound,externalAttempts:guard.attempts()}));
        assert.equal(guard.attempts(),0);
        assert.equal(outbound,0);
        const n=review026D[reviewCase];
        assert.deepEqual([summary.due,ticketResults[0].due,ticketResults[0].claims],[n,n,n]);
        return;
      }
      places.push(cedar);
    }
    const extraCase=probe && probe.startsWith('c-') && probe.slice(2);
    const priorBatch=['prior-claims','prior-review-keys'].includes(extraCase);
    const aliasBatch=['aliases-suite','aliases-city'].includes(extraCase);
    let beforeWork;
    const priorState=()=>q("SELECT * FROM scout_candidate_work WHERE tenant_id='10' ORDER BY candidate_key");
    if(extraCase==='ticket-suite'||extraCase==='ticket-city') {
      const add=async(fingerprint,raw)=>{
        const store=ticketAPI.createCandidateTicketStore({pool:db,tenantId:'10',fingerprint,planVersion:'v1',ticketVersion:'v1'});
        await q("INSERT INTO scout_query_checkpoints (tenant_id,search_fingerprint,query_key,plan_version,state,candidates) VALUES('10',$1,'query','v1','fetched',$2::jsonb)",
          [fingerprint,JSON.stringify([raw])]);
        await store.transferQuery('query');
        return store;
      };
      const held={name:'Maple Works',domain:'one.example.org',placeId:'old-place',location:'44 Elm St Ste 7, Manchester, NH 03101'};
      const store=await add('previous-search',held);
      await q("INSERT INTO agent_actions(client_id,action_type,payload,status) VALUES(10,'scout_acquisition_operator_review',$1,'pending')",
        [{candidateKey:ticketAPI.candidateKey(held),company:held.name}]);
      assert.equal((await store.snapshot({dependencyKey:'earlier'})).due,0);
      const changed=await add('new-search',{...held,placeId:'new-place',location:'44 Elm Street, Suite 7, Manchester, NH 03101',
        name:extraCase==='ticket-city'?'Maple Works | Manchester, NH':held.name});
      const summary=await require('../services/scoutQueueEligibilitySummary').loadScoutCandidateWorkSummary(db,10);
      await tryClaim(changed);
      const outbound=(await q('SELECT * FROM acquisition_outbound_items')).length;
      sub.diagnostic('TICKET '+JSON.stringify({extraCase,summary,ticketResults,outbound,externalAttempts:guard.attempts()}));
      assert.equal(guard.attempts(),0);
      assert.equal(outbound,0);
      assert.deepEqual([summary.due,ticketResults[0].due,ticketResults[0].claims],[0,0,0],'held alias became due or claimable');
      return;
    }
    if(priorBatch) {
      const batch=Array.from({length:5},(_,i)=>({...maple,id:'old-'+i,
        displayName:{text:'Prior Works '+i},formattedAddress:(10+i)+' Main Street, Manchester, NH 03101',
        websiteUri:website('old'+i)}));
      const raws=batch.map(x=>({placeId:x.id,name:x.displayName.text,domain:new URL(x.websiteUri).hostname,location:x.formattedAddress}));
      const store=ticketAPI.createCandidateTicketStore({pool:db,tenantId:'10',fingerprint:'previous-search',planVersion:'v1',ticketVersion:'v1'});
      await q("INSERT INTO scout_query_checkpoints (tenant_id,search_fingerprint,query_key,plan_version,state,candidates) VALUES('10','previous-search','query','v1','fetched',$1::jsonb)",[JSON.stringify(raws)]);
      await store.transferQuery('query');
      if(extraCase==='prior-claims') {
        assert.equal((await store.claimDue({dependencyKey:'previous-work'})).length,5);
      } else {
        for(const raw of raws) await q("INSERT INTO agent_actions(client_id,action_type,payload,status) VALUES(10,'scout_acquisition_operator_review',$1,'pending')",
          [{candidateKey:ticketAPI.candidateKey(raw),company:raw.name}]);
        assert.equal((await store.snapshot({dependencyKey:'test'})).due,0);
      }
      beforeWork=await priorState();
      places.splice(0,places.length,...batch,cedar);
    }
    if(aliasBatch) {
      // Only one variant adds the explicit city qualifier. All addresses have the same unit.
      const batch=Array.from({length:5},(_,i)=>({...maple,id:'alias-'+i,
        displayName:{text:i===0 && extraCase==='aliases-city'?'Maple Works | Manchester, NH':'Maple Works'},
        formattedAddress:i===0?'44 Elm Street, Suite 7, Manchester, NH 03101':'44 Elm St Ste 7, Manchester, NH 03101'}));
      places.splice(0,places.length,...batch,cedar);
    }
    if(extraCase && extraCase.startsWith('suite-')) maple.formattedAddress='44 Elm Street Suite 7-A, Manchester, NH 03101';
    if(extraCase && extraCase.startsWith('floor-')) maple.formattedAddress='44 Elm Street Floor 1, Manchester, NH 03101';
    const conversion=autonomous==='conversion' && require('./helpers/scoutInventoryConversion.cjs');
    if(conversion) places.splice(0,places.length,...conversion.batch(maple,cedar));
    const durable=autonomous==='durable' && await require('./helpers/scoutDurableDispositions.cjs')({
      db,q,places,maple,cedar,website,ticketAPI,
    });
    const regression=scenario && await binding.seed(q,scenario);
    if(regression) places.splice(0,places.length,...regression.batch);
    let searches=0;
    sub.mock.method(require('axios'),'post',async(url,body,opts)=>{
      assert.equal(url,'https://places.googleapis.com/v1/places:searchText');
      assert.equal(body.textQuery,'manufacturing facility in Manchester, New Hampshire');
      assert.equal(opts.maxRedirects,0);
      assert.equal((await q("SELECT count(*)::int AS n FROM api_usage_events WHERE status='reserved' AND provider='google_places'"))[0].n,1);
      searches++;
      return {status:200,data:{places}};
    });
    const web=require('../services/scoutCommercialEvidenceCollection');
    const fetched=[];
    sub.mock.method(web,'resolvePublicHost',async()=>({address:'192.0.2.1'}));
    sub.mock.method(web,'httpsTransport',async url=>{
      fetched.push(url.href);
      if(probe) {
        if(eBatch) {
          const item=places.find(x=>x.websiteUri===url.href);
          assert.ok(item);
          if(eProtected && item!==cedar) return {status:503,body:'Protected work must be skipped.'};
          const hours=item!==cedar && ['batch-open','batch-sunday'].includes(fCase)?
            '<p>Our office is '+(fCase==='batch-open'?'open':'closed')+' on Sundays.</p>':'';
          const adverb=hCase==='batch-joint' && item!==cedar?'own and ':
            gCase==='batch-currently' && item!==cedar?'currently ':'';
          const area=eCase==='batch-digits'?'50000':'50,000';
          return {status:200,body:'<section><h2>'+item.displayName.text+'</h2><address>'+item.formattedAddress+
            '</address></section><p>We '+adverb+'operate a manufacturing facility. Our facilities director manages janitorial contracts.</p>'+
            hours+(item===cedar?'':'<p>Our production area is '+area+' square feet.</p>')};
        }
        if(eCase && !eCycle) {
          assert.equal(url.href,maple.websiteUri);
          const card='<section><h2>Maple Works</h2><address>'+maple.formattedAddress+'</address></section>';
          const op='We operate a manufacturing facility.';
          const buyer='Our facilities director manages janitorial contracts.';
          const both='<p>'+op+' '+buyer+'</p>';
          const text=line=>'<p>'+line+' '+buyer+'</p>';
          const body={
            'simple':both,
            'joint':text('We own and operate a manufacturing facility.'),
            'local-shipping':text('We operate a manufacturing facility in Manchester and ship nationwide.'),
            'local-postal':text('We operate a manufacturing facility in Manchester, NH 03101.'),
            'conflicting-postal':text('We operate a manufacturing facility in Manchester, NH 03103.'),
            'location-here':text('We operate a manufacturing facility at our Manchester location.'),
            'location-elsewhere':text('We operate a manufacturing facility at our Nashua location.'),
            'headquarters-here':text('We operate a manufacturing facility at our Manchester headquarters.'),
            'headquarters-elsewhere':text('We operate a manufacturing facility at our Nashua headquarters.'),
            'moved-body':both+'<p>We have moved our only manufacturing facility to Nashua.</p>',
            'moved-footer':both+'<footer>We have moved our only manufacturing facility to Nashua.</footer>',
            'buyer-inside':'<p>'+op+' Our facilities director has exclusive purchasing authority for janitorial services.</p>',
            'buyer-landlord':'<p>'+op+' Our landlord has exclusive purchasing authority for janitorial services.</p>',
            'buyer-footer':both+'<footer>Our landlord has exclusive purchasing authority for janitorial services.</footer>',
            'physical-output':text('We operate a manufacturing facility that produces precision tools.'),
            'simulation-only':text('We operate a manufacturing facility that exists only in a simulation.'),
            'operator':both,
            'operator-currently':text('We currently operate a manufacturing facility.'),
            'area-long':text('We operate a 50,000 square foot manufacturing facility.'),
            'area-short':text('We operate a 50,000 sq. ft. manufacturing facility.'),
            'production-local':text('We manufacture precision tooling at our manufacturing facility in Manchester.'),
            'simulation':text('We simulate operating a manufacturing facility.'),
            'software':text('We make software for companies operating a manufacturing facility.'),
            'campus-local':text('We operate our manufacturing facility at our Manchester campus.'),
            'campus-remote':text('We operate our manufacturing facility at our Nashua campus.'),
            'plant-local':text('We operate our manufacturing facility in Manchester.'),
            'plant-remote':text('We operate our manufacturing facility in Nashua.'),
            'footer-hours':both+'<footer>Our office is closed on Sundays.</footer>',
            'footer-closed':both+'<footer>Our only manufacturing facility has closed permanently.</footer>',
            'body-closed':both+'<p>Our only manufacturing facility has closed permanently.</p>',
            'footer-denial':both+'<footer>We have no purchasing authority.</footer>',
            'body-denial':both+'<p>We have no purchasing authority.</p>',
            'visits-allowed':both+'<p>We offer public tours of our manufacturing facility.</p>',
            'visits-prohibited':both+'<p>We do not offer public tours of our manufacturing facility.</p>',
            'office-open':both+'<p>Our office is open on Sundays.</p>',
            'office-sunday':both+'<p>Our office is closed on Sundays.</p>',
            'tours-required':both+'<p>An appointment is required for facility tours.</p>',
            'tours-optional':both+'<p>No appointment is required for facility tours.</p>',
            'facility-running':text('Our manufacturing facility opened in 2024.'),
            'facility-closed':text('Our only manufacturing facility permanently closed in 2024.'),
            'facility-demolished':text('Our only manufacturing facility was demolished in 2024.'),
            'facility-future':text('Our first manufacturing facility will open in 2029.'),
            'buyer-active':both,
            'buyer-negated':'<p>'+op+' We have no facilities director or janitorial contracts.</p>',
            'buyer-zero':'<p>'+op+' We have zero janitorial contracts and zero purchasing authority.</p>',
            'buyer-absent':'<p>'+op+' Janitorial contracts and purchasing authority are absent.</p>',
            'local':text('We operate a manufacturing facility in Manchester.'),
            'remote':text('We operate a manufacturing facility in Nashua.'),
            'only-local':text('We operate a manufacturing facility exclusively in Manchester.'),
            'only-remote':text('We operate a manufacturing facility exclusively in Nashua.'),
            'full-street':text('We operate a manufacturing facility at '+maple.formattedAddress+'.'),
            'short-same':text('We operate a manufacturing facility at 44 Elm Street.'),
            'short-different':text('We operate a manufacturing facility at 85 Oak Road.'),
            'area-formatted':both+'<p>Our production area is 50,000 square feet.</p>',
            'area-digits':both+'<p>Our production area is 50000 square feet.</p>',
            'plain':'<p>'+op+'</p><p>'+buyer+'</p>',
            'bullet-list':'<ul><li>'+op+'</li><li>'+buyer+'</li></ul>',
            'own-name':text('Our company name is Maple Works. '+op),
            'foreign-name':text('Our company name is Birch Machines. '+op),
            'local-clause':text('We operate a manufacturing facility in Manchester that produces custom tooling.'),
            'foreign-clause':text('We operate a manufacturing facility in Nashua that produces custom tooling.'),
            'foreign-upper':text('We operate a manufacturing facility in NASHUA.'),
            'foreign-simple':text('We operate a manufacturing facility in Nashua.'),
            'active':text('Our manufacturing facility opened in 2024.'),
            'closed':text('Our manufacturing facility permanently closed in 2024.'),
            'negative-buyer':'<p>'+op+' We do not have a facilities director or janitorial contracts.</p>',
          }[eCase];
          assert.ok(body);
          return {status:200,body:card+body};
        }
        if(reviewCase && url.href!==cedar.websiteUri) {
          const loc=maple.formattedAddress;
          const other='85 Oak Road, Nashua, NH 03060';
          const card=at=>'<section><h2>Maple Works</h2><address>'+at+'</address></section>';
          const buyer='Our facilities director manages janitorial contracts.';
          const operations='We operate a manufacturing facility.';
          const proof='<p>'+operations+' '+buyer+'</p>';
          const foreign='<p>We operate a manufacturing facility at '+other+'. '+buyer+'</p>';
          const verified='<p>Maple Works operates a manufacturing facility at '+loc+'. '+buyer+'</p>';
          const intro=who=>card(loc)+'<p>We are '+who+', a leading manufacturer. '+operations+' '+buyer+'</p>';
          const link='<a href="/locations">Locations</a>';
          const first=url.pathname==='/';
          const body={
            'single':verified,
            'footer-only':proof+'<footer>'+card(loc)+'</footer>',
            'repeat-footer':verified+'<footer><address>'+loc+'</address></footer>',
            'different-footer':verified+'<footer><address>'+other+'</address></footer>',
            'topic-heading':'<h1>Maple Works</h1><h2>Capabilities</h2>'+verified,
            'two-pages':first?proof+link:card(loc),
            'other-address-first':first?foreign+link:card(loc),
            'other-address-last':first?card(loc)+link:foreign,
            'self':intro('Maple Works'),
            'other-business':intro('Birch Machines'),
          }[reviewCase];
          return {status:200,body:body||verified};
        }
        if(extraCase && url.href!==cedar.websiteUri) {
          const loc=maple.formattedAddress;
          const buyer='Our facilities director manages janitorial contracts.';
          const card='<section><h2>Maple Works</h2><address>'+loc+'</address></section>';
          const valid='<p>Maple Works operates a manufacturing facility at '+loc+'. '+buyer+'</p>';
          const neighbor=modifier=>card+'<p>Birch Machines operates a '+modifier+'manufacturing facility. '+buyer+'</p>';
          const body={
            'clean':valid,
            'clean-footer':valid+'<footer><h2>Get in Touch</h2></footer>',
            'clean-emphasis':valid.replace('manufacturing facility','<strong>manufacturing facility</strong>'),
            'neighbor':neighbor(''),
            'neighbor-large':neighbor('large '),
            'neighbor-label':card+'<p><b>Birch Machines</b><br>We operate a manufacturing facility. '+buyer+'</p>',
            'suite-same':valid+'<p>Our office is located in Suite 7-A.</p>',
            'suite-different':valid+'<p>Our office is located in Suite 7-B.</p>',
            'suite-simple':valid+'<p>Our office is located in Suite 8.</p>',
            'floor-numeric':valid+'<p>Our facility is on the 2nd floor.</p>',
            'floor-words':valid+'<p>Our facility is on the second floor.</p>',
          }[extraCase];
          return body?{status:200,body}:{status:503,body:'This held business must never be fetched'};
        }
        if(probe==='in-flight' && fetched.length===1) await tryClaim(prior);
        if((aliases || failedFetch) && url.href===maple.websiteUri)
          return {status:503,body:'Synthetic unavailable source'};
        if(['other-buyer','other-buyer-pronoun'].includes(probe)) {
          const subject=probe==='other-buyer'?'Birch Machines operates':'We operate';
          return {status:200,body:'<article><h2>Maple Works</h2><address>'+maple.formattedAddress+
            '</address></article><article><h2>Birch Machines</h2><p>'+subject+
            ' a manufacturing facility. Our facilities director manages janitorial contracts.</p></article>'};
        }
        const business=url.href===cedar.websiteUri?cedar:maple;
        const extra=({'floor-care':'<p>Services include floor care.</p>',
          'building-maintenance':'<p>Contact our building maintenance team.</p>',
          suite:'<p>Suite 29</p>'})[probe]||'';
        return {status:200,body:'<p>'+business.displayName.text+' operates a manufacturing facility at '+
          business.formattedAddress+'. Our facilities director manages janitorial contracts.</p>'+extra};
      }
      if(regression && binding.directory(url)) return binding.directory(url);
      const row=places.find(p=>p.websiteUri===url.href) || (autonomous==='history' &&
        places.find(p=>new URL(p.websiteUri).hostname===url.hostname));
      assert.ok(row);
      if(autonomous==='history' && url.hostname==='hazel.example.org')
        return {status:200,body:'<section><h2>Hazel Works</h2><address>'+row.formattedAddress+
          '</address></section><p><b>Other Operator</b><br>We operate a manufacturing facility. Our facilities director manages janitorial contracts.</p>'};
      if(autonomous==='history' && url.hostname==='rejected-source.example.org')
        return {status:503,body:'Synthetic unavailable source'};
      if(autonomous==='history' && url.hostname==='one.example.org') {
        const body=url.pathname==='/' ? '<p>We operate a manufacturing facility. Our facilities director manages janitorial contracts.</p><a href="/locations/manchester">Official location</a>' :
          '<p>Maple Works</p><address>44 Elm Street, Manchester, New Hampshire 03101</address>';
        return {status:200,body};
      }
      const info=url.href===website('rejected-source') ? 'Unrelated copy' :
        row.displayName.text+' operates a manufacturing facility at '+row.formattedAddress+
        '. Our facilities director manages janitorial contracts.';
      return {status:200,body:'<html><body><p>'+info+'</p></body></html>'};
    });
    hunter=bouncer=0;
    verifierReply={status:"deliverable"};
    hunterRows=[];
    const shared=require('../db');
    sub.mock.method(shared,'connect',db.connect);
    sub.mock.method(shared,'query',db.query);
    const ticks=[];
    const timer=sub.mock.method(globalThis,'setInterval',(fn,ms)=>{ticks.push({fn,ms});return {unref(){}}});
    const initial=sub.mock.method(globalThis,'setTimeout',()=>({unref(){}}));
    require('../scoutUnenrichedEnrichmentAgent').startAnchorUnenrichedEnrichmentScheduler({autonomous:true});
    initial.mock.restore();
    timer.mock.restore();
    sub.mock.timers.enable({apis:['Date'],now:Date.parse(time)});
    const days=P.dates(input.start);
    const tick=(i)=>{
      time=days[i]+'T22:01:00Z';
      sub.mock.timers.setTime(Date.parse(time));
      return ticks[0].fn();
    };
    assert.deepEqual(ticks.map(x=>x.ms),[60000]);
    if(autonomous==='successor_bouncer') {
      await q("UPDATE api_spend_policies SET monthly_request_limit=NULL WHERE provider='google_places'");
      await assert.rejects(recovery.runAutonomousScheduled(db),{code:'scout_queue_autonomous_window'});
      time=days[0]+'T22:01:00Z';
      sub.mock.timers.setTime(Date.parse(time));
      await assert.rejects(recovery.runAutonomousScheduled(db),{code:'scout_queue_autonomous_shared_request_policy'});
      assert.equal((await q("SELECT 1 FROM acquisition_outbound_events WHERE event_type='scout_autonomous_claim'")).length,0);
      await q("UPDATE api_spend_policies SET monthly_request_limit=200 WHERE provider='google_places'");
    }
    if(durable) {
      hunterRows=null;
      return durable({sub,tick,fetched,counts:()=>[searches,hunter,bouncer]});
    }
    if(conversion) {
      hunterRows=null;
      return conversion.exercise({sub,db,q,local,plan,input,manager,places,tick,fetched,
        clock:at=>{time=at;sub.mock.timers.setTime(Date.parse(time))},counts:()=>[searches,hunter,bouncer]});
    }
    if(probe) {
      hunterRows=null;
      const result=await tick(0);
      if(['after-failure','pending-action'].includes(probe)) await tryClaim(await transfer('new-search',maple.id));
      const events=async type=>(await q('SELECT payload FROM acquisition_outbound_events WHERE event_type=$1',
        ['scout_autonomous_'+type])).map(x=>x.payload);
      const counts={attempts:(await events('candidate')).length,admissions:(await events('admission')).length,
        handoffs:(await events('handoff')).length,prospects:(await q('SELECT * FROM prospects')).length,
        outbound:(await q('SELECT * FROM acquisition_outbound_items')).length};
      const companies=(await q('SELECT name FROM companies')).map(row=>row.name);
      const rejected=(await events('candidate_rejected')).map(r=>[r.reason,r.history?.blockedBy]);
      const evidence=(await q('SELECT body FROM knowledge_evidence')).map(r=>r.body.statement);
      sub.diagnostic('REVIEW '+JSON.stringify({probe,status:result.status,reason:result.reason,...counts,
        searches,hunter,bouncer,companies,fetched,rejected,ticketResults,evidence,externalAttempts:guard.attempts()}));
      if(eCase) {
        const expected=(hCase?review026H:gCase?review026G:fCase?review026F:review026E)[eCase];
        const proof=await q(`SELECT p.email_verified AS verified,c.name AS company,
          (p.xmin=h.xmin AND c.xmin=h.xmin AND d.xmin=h.xmin AND o.xmin=h.xmin) AS atomic
          FROM acquisition_outbound_events h
          JOIN prospects p ON p.id::text=h.payload->>'prospectId'
          JOIN companies c ON c.id=p.company_id
          JOIN acquisition_candidate_decisions d ON d.id=h.payload->>'decisionId'
          JOIN acquisition_outbound_events o ON o.event_type='scout_autonomous_outcome'
            AND o.payload->>'fence'=h.payload->>'fence' AND o.payload->>'reason'='verified_internal_handoff'
          WHERE h.event_type='scout_autonomous_handoff'`);
        const holds=(await events('identity_hold')).map(x=>x.reason);
        const unchanged=(eCycle || eProtected)?JSON.stringify(eBefore)===JSON.stringify(await eRead()):null;
        sub.diagnostic('E_PROOF '+JSON.stringify({eCase,proof,holds,priorUnchanged:unchanged}));
        assert.equal(guard.attempts(),0);
        assert.equal(counts.outbound,0);
        assert.equal(searches,1);
        assert.equal(counts.attempts,1);
        assert.equal(counts.admissions,expected,'admissions');
        assert.deepEqual([counts.prospects,counts.handoffs,hunter,bouncer],[expected,expected,expected,expected]);
        assert.deepEqual(proof,expected?[{verified:true,company:(eHeld || eProtected)?'Cedar Works':'Maple Works',atomic:true}]:[]);
        if(eBatch) {
          const site=eProtected?cedar.websiteUri:maple.websiteUri;
          assert.deepEqual(fetched,[site,site]);
          if(eProtected) assert.deepEqual(await eRead(),eBefore);
        }
        if(eCycle) {
          assert.deepEqual(await eRead(),eBefore);
          const site=eHeld?cedar.websiteUri:maple.websiteUri;
          assert.deepEqual(fetched,[site,site]);
        }
        return;
      }
      if(reviewCase) {
        const expected=review026D[reviewCase];
        const proof=await q(`SELECT p.email_verified AS verified,c.name AS company,
          (p.xmin=h.xmin AND c.xmin=h.xmin AND d.xmin=h.xmin AND o.xmin=h.xmin) AS atomic
          FROM acquisition_outbound_events h
          JOIN prospects p ON p.id::text=h.payload->>'prospectId'
          JOIN companies c ON c.id=p.company_id
          JOIN acquisition_candidate_decisions d ON d.id=h.payload->>'decisionId'
          JOIN acquisition_outbound_events o ON o.event_type='scout_autonomous_outcome'
            AND o.payload->>'fence'=h.payload->>'fence' AND o.payload->>'reason'='verified_internal_handoff'
          WHERE h.event_type='scout_autonomous_handoff'`);
        const exclusions=(await events('candidate_rejected')).filter(x=>x.attempted===false).map(x=>x.history.blockedBy);
        sub.diagnostic('D_PROOF '+JSON.stringify({reviewCase,proof,exclusions}));
        assert.equal(guard.attempts(),0);
        assert.equal(counts.outbound,0);
        assert.equal(searches,1);
        assert.equal(counts.admissions,expected,'admissions');
        assert.deepEqual([counts.prospects,counts.handoffs,hunter,bouncer],[expected,expected,expected,expected]);
        assert.deepEqual(proof,expected?[{verified:true,company:pairedCycle?'Cedar Works':'Maple Works',atomic:true}]:[]);
        if(pairedCycle) {
          assert.equal(counts.attempts,1);
          assert.equal(exclusions.length,1);
          assert.deepEqual(fetched,[cedar.websiteUri,cedar.websiteUri]);
        }
        return;
      }
      if(extraCase) {
        const holds=await events('identity_hold');
        const expected=checks026C[extraCase];
        const proof=await q(`SELECT p.email_verified AS verified,c.name AS company,
          (p.xmin=h.xmin AND c.xmin=h.xmin AND d.xmin=h.xmin AND o.xmin=h.xmin) AS atomic
          FROM acquisition_outbound_events h
          JOIN prospects p ON p.id::text=h.payload->>'prospectId'
          JOIN companies c ON c.id=p.company_id
          JOIN acquisition_candidate_decisions d ON d.id=h.payload->>'decisionId'
          JOIN acquisition_outbound_events o ON o.event_type='scout_autonomous_outcome'
            AND o.payload->>'fence'=h.payload->>'fence' AND o.payload->>'reason'='verified_internal_handoff'
          WHERE h.event_type='scout_autonomous_handoff'`);
        sub.diagnostic('PROOF '+JSON.stringify({extraCase,proof,holds:holds.map(h=>h.reason)}));
        assert.equal(guard.attempts(),0);
        assert.equal(counts.outbound,0);
        assert.equal(searches,1);
        if(priorBatch) assert.deepEqual(await priorState(),beforeWork,'previous work changed');
        assert.equal(counts.admissions,expected,'admissions');
        assert.equal(counts.prospects,expected,'prospects');
        assert.equal(counts.handoffs,expected,'handoffs');
        assert.deepEqual([hunter,bouncer],[expected,expected]);
        assert.deepEqual(proof,expected?[{verified:true,company:priorBatch||aliasBatch?'Cedar Works':'Maple Works',atomic:true}]:[]);
        if(priorBatch||aliasBatch) {
          assert.deepEqual(fetched,[cedar.websiteUri,cedar.websiteUri],'only Cedar capture and replay');
          assert.equal(counts.attempts,1,'only one eligible qualification attempt');
          if(aliasBatch) assert.equal(new Set(holds.map(x=>x.identity.place)).size,5);
        }
        return;
      }
      const expected=aliases || ['plain','floor-care','building-maintenance'].includes(probe)?1:0;
      assert.equal(guard.attempts(),0);
      assert.equal(counts.outbound,0);
      assert.equal(searches,1);
      if(aliases) assert.ok(fetched.filter(url=>url===maple.websiteUri).length<=1,'duplicate 503 attempts');
      if(probe==='prior-review' || probe==='pending-action') assert.equal(fetched.length,0,'operator review bypass');
      if(failedFetch || probe==='pending-action') {
        assert.equal(ticketResults.length,1);
        assert.equal(ticketResults[0].claims,0,'ticket was claimable');
        assert.equal(ticketResults[0].due,0,'ticket reported as due');
        if(failedFetch) assert.equal(fetched.length,1);
      }
      assert.equal(counts.admissions,expected,'admissions');
      assert.equal(counts.prospects,expected,'prospects');
      assert.equal(counts.handoffs,expected,'handoffs');
      assert.deepEqual([hunter,bouncer],[expected,expected]);
      assert.deepEqual(companies,expected?[aliases?'Cedar Works':'Maple Works']:[]);
      return;
    }
    assert.deepEqual((await Promise.all([tick(0),recovery.runAutonomousScheduled(db)])).map(x=>x.status).sort(),
      ['already_claimed', ['A','C','D'].includes(scenario)?'scope_exhausted':'zero_yield']);
    const checkBatch=()=>regression.check({sub,fetched,calls:[searches,hunter,bouncer]});
    if(regression && !mixed) {
      if(scenario==='B') await tick(1);
      await checkBatch();
      return;
    }
    if(autonomous==='history' || mixed) {
      // Replayed discovery is durable data, not a new research opportunity.
      await q(`INSERT INTO acquisition_outbound_events(id,tenant_id,program_id,event_type,payload)
        SELECT 'repeat-page','10',program_id,event_type,payload FROM acquisition_outbound_events
        WHERE event_type='scout_autonomous_page'`);
      if(mixed) await binding.legacyChecks(sub,db,await authority.authorize(db,plan.authorityId));
      else await require('./helpers/scoutZeroInventoryHistory.cjs')({sub,db,adminQ:q,
        ctx:await authority.authorize(db,plan.authorityId)});
    }
    assert.equal((await q('SELECT count(*)::int n FROM prospects'))[0].n,0);
    hunterRows=null;
    if(autonomous==='uncertain') {
      duringVerify=async()=>{throw Object.assign(Error('synthetic transport timeout'),{code:'ETIMEDOUT'})};
      time=days[1]+'T22:01:00Z';
      sub.mock.timers.setTime(Date.parse(time));
      await assert.rejects(recovery.runAutonomousScheduled(db));
      assert.deepEqual(await q("SELECT provider,status FROM api_usage_events WHERE status='uncertain'"),[
        {provider:'bouncer',status:'uncertain'},
      ]);
      time=days[2]+'T22:01:00Z';
      sub.mock.timers.setTime(Date.parse(time));
      await assert.rejects(recovery.runAutonomousScheduled(db),{code:'scout_queue_autonomous_prior_hold'});
      assert.deepEqual([searches,hunter,bouncer],[1,2,1]);
      assert.equal((await q('SELECT count(*)::int n FROM prospects'))[0].n,0);
      return;
    }
    assert.equal((await tick(1)).status,'replenished',JSON.stringify(await q("SELECT payload FROM acquisition_outbound_events WHERE event_type='scout_autonomous_candidate_rejected'")));
    const recoveredModule=require.resolve('../services/scoutQueueRecovery');
    delete require.cache[recoveredModule];
    assert.equal((await require('../services/scoutQueueRecovery').runAutonomousScheduled(db)).status,'already_claimed');
    assert.equal((await tick(2)).status,'replenished');
    if(autonomous==='history') {
      const admissions=await q("SELECT payload FROM acquisition_outbound_events WHERE event_type='scout_autonomous_admission' ORDER BY payload->>'day'");
      assert.equal(admissions[1].payload.queueId,reusedQueue.id);
      assert.equal(admissions[1].payload.reusedQueue,true);
      assert.equal(admissions[1].payload.priorQueue.notes,'Discovered; unfinished qualification');
      const [retained]=await q('SELECT notes FROM scout_unenriched WHERE id=$1',[reusedQueue.id]);
      assert.ok(retained.notes.includes(admissions[1].payload.priorQueue.notes));
      assert.equal((await q("SELECT count(DISTINCT body->>'sourceUrl')::int n FROM knowledge_evidence WHERE body->>'candidateId'=$1",[reusedQueue.id]))[0].n,2);
      assert.equal(admissions[2].payload.unfinishedStage.memberships[0].candidateKey,cedarKey);
      assert.equal(admissions[2].payload.unfinishedStage.memberships.length,5);
      assert.equal((await q("SELECT count(*)::int n FROM scout_candidate_memberships"))[0].n,5);
      assert.equal((await q("SELECT attempts FROM scout_candidate_work"))[0].attempts,'0');
      assert.equal((await q("SELECT state FROM scout_candidate_work"))[0].state,'handled');
    }
    const expectedTail=successor ? ['email_not_verified','verified_internal_handoff'] :
      autonomous==='budget' ? ['budget_exhausted','scope_incomplete'] : ['scope_exhausted','scope_exhausted'];
    if(successor) verifierReply={status:'undeliverable'};
    assert.equal((await tick(3)).reason,expectedTail[0]);
    if(successor) verifierReply={status:'deliverable'};
    assert.equal((await tick(4)).reason,expectedTail[1]);
    assert.equal(searches,1);
    const expectedCalls=successor ? [5,4] : [3,2];
    assert.deepEqual([hunter,bouncer],expectedCalls);
    assert.equal(fetched.includes(website('held-work')),false);
    assert.doesNotMatch(JSON.stringify(fetched),/outside|bad-url/);
    assert.doesNotMatch(JSON.stringify(await q("SELECT payload FROM acquisition_outbound_events WHERE event_type='scout_autonomous_page'")),
      /fixture-secret|Outside Plant/);
    assert.equal(fetched.filter(x=>x===website('two')).length,2);
    assert.deepEqual(await q("SELECT * FROM acquisition_outbound_events WHERE program_id='anchor' ORDER BY id"),historical);
    assert.deepEqual(await q("SELECT * FROM api_usage_events WHERE usage->>'authority'='historic' ORDER BY id"),historicalUsage);
    if(successor) assert.deepEqual(await q(`SELECT provider,count(*)::int AS n FROM api_usage_events
      WHERE usage->>'successorBudgetRef'=$1 GROUP BY provider ORDER BY provider`,[input.successorBudget.approvalRef]),
    [...(bouncerHistory===2 ? [{provider:'bouncer',n:1}] : []),{provider:'hunter',n:3}]);
    const scores=await q(QUERIES.autonomousRecovery,[10,7]);
    if(autonomous==='history') {
      const [exclusion]=scores[0].eligibility_exclusions;
      assert.equal(scores[0].eligibility_exclusions.length,1);
      assert.deepEqual(exclusion.history.blockedBy,['research_reconciliation_required']);
      assert.equal(exclusion.identity.candidateKey,ticketAPI.candidateKey({placeId:'place-0'}));
      assert.equal(fetched.filter(x=>x===website('hazel')).length,1);
      assert.ok(scores[0].candidate_rejections.some(x=>x.reason==='scout_queue_intake_identity'));
      assert.equal((await q("SELECT 1 FROM acquisition_outbound_events WHERE event_type='scout_autonomous_candidate' AND payload#>>'{identity,place}'=$1",[exclusion.identity.place])).length,0);
      assert.deepEqual(scores.map(x=>x.completed_identities),[0,1,1,0,0]);
      assert.deepEqual(scores.map(x=>x.attempted_identities),[3,1,1,0,0]);
      assert.equal(scores[0].candidate_rejections.length,2);
      assert.deepEqual(scores[0].candidate_rejections.find(x=>x.reason==='scout_queue_source_unavailable').failure,
        {stage:'source_http',networkCode:null,httpStatus:503});
    }
    assert.deepEqual(scores.map(r=>[r.reason,r.new_qualified_inventory,r.internal_handoff,r.places,r.hunter,r.bouncer]),[
      ['email_unresolved',0,false,1,1,0],['verified_internal_handoff',1,true,0,1,1],
      ['verified_internal_handoff',1,true,0,1,1],
      ...(successor ? [['email_not_verified',0,false,0,1,1],['verified_internal_handoff',1,true,0,1,1]] :
        expectedTail.map(reason=>[reason,0,false,0,0,0])),
    ]);
    if(successor) {
      assert.deepEqual(scores.map(r=>r.supplemental_hunter),[0,0,1,1,1]);
      assert.deepEqual(scores.map(r=>r.supplemental_bouncer),[0,0,0,0,Number(bouncerHistory===2)]);
    }
    const [proof]=await q(`SELECT count(*)::int handoffs,count(DISTINCT p.id)::int prospects,count(DISTINCT c.id)::int companies
      FROM acquisition_outbound_events h
      JOIN prospects p ON p.id::text=h.payload->>'prospectId' AND p.xmin=h.xmin AND p.client_id=10
      JOIN companies c ON c.id=p.company_id AND c.xmin=h.xmin AND c.client_id=10
      JOIN acquisition_candidate_decisions d ON d.id=h.payload->>'decisionId' AND d.xmin=h.xmin
      JOIN acquisition_outbound_events o ON o.event_type='scout_autonomous_outcome' AND o.xmin=h.xmin
        AND o.payload->>'fence'=h.payload->>'fence'
      WHERE h.event_type='scout_autonomous_handoff'`);
    const promoted=successor ? 3 : 2;
    assert.deepEqual(proof,{handoffs:promoted,prospects:promoted,companies:promoted});
    assert.equal((await q('SELECT count(*)::int n FROM prospects'))[0].n,promoted);
    assert.equal((await q('SELECT count(*)::int n FROM acquisition_outbound_items'))[0].n,0);
    assert.equal((await q("SELECT sum(reserved_usd)::text AS usd FROM api_usage_events WHERE usage->>'authority'=$1",[plan.authorityId]))[0].usd,
      successor ? '0.19050000' : '0.12750000');
    time=days.at(-1)+'T22:15:00Z';
    sub.mock.timers.setTime(Date.parse(time));
    await assert.rejects(recovery.runAutonomousScheduled(db),{code:'scout_queue_autonomous_window'});
    const revokePlan=await authority.processApproval(db,{authorityId:plan.authorityId},null,manager,true);
    await q('UPDATE "session" SET sess=$1 WHERE sid=$2',[{
      freshConfirmation:{...fresh.marker('33','scout_autonomous_revoke'),planHash:revokePlan.planHash}},manager.sessionId]);
    await authority.processApproval(db,{authorityId:plan.authorityId},revokePlan.planHash,manager,true);
    await assert.rejects(recovery.runAutonomousScheduled(db),{code:'scout_queue_autonomous_approval'});
    assert.deepEqual([searches,hunter,bouncer],[1,...expectedCalls]);
    if(autonomous==='history' || mixed) {
      if(mixed) await checkBatch();
      const preserved=await q('SELECT * FROM api_usage_events ORDER BY id');
      const attempts=await q("SELECT * FROM acquisition_outbound_events WHERE event_type='scout_autonomous_candidate' ORDER BY id");
      env.SCOUT_P0_AUTONOMOUS_ENABLED='false';delete env.SCOUT_P0_AUTONOMOUS_AUTHORITY;
      time='2027-01-08T22:16:00Z';sub.mock.timers.setTime(Date.parse(time));
      const next={...input,approvalRef:'SCOUT-HISTORY-SUCCESSOR',start:'2027-01-11',
        sectors:[{city:'Nashua',vertical:'manufacturer'}],
        prices:Object.fromEntries(Object.entries(input.prices).map(([k,v])=>[k,{...v,validUntil:'2027-01-16T00:00:00Z'}]))};
      const preview=await authority.processApproval(db,next,null,manager);
      await q('UPDATE "session" SET sess=$1 WHERE sid=$2',[{freshConfirmation:{...fresh.marker('33',preview.operation),planHash:preview.planHash}},manager.sessionId]);
      await authority.processApproval(db,next,preview.planHash,manager);
      env.SCOUT_P0_AUTONOMOUS_ENABLED='true';env.SCOUT_P0_AUTONOMOUS_AUTHORITY=preview.authorityId;
      // A successor receives exactly the same batch, including aliases and
      // historical failures. Restart the worker and race two invocations.
      await q(`INSERT INTO acquisition_outbound_events(id,tenant_id,program_id,event_type,payload)
        SELECT 'successor-page','10',$1,event_type,payload||jsonb_build_object('authority',$2::text,'sector',$3::jsonb)
        FROM acquisition_outbound_events WHERE id='repeat-page'`,[preview.programId,preview.authorityId,next.sectors[0]]);
      delete require.cache[require.resolve('../services/scoutAutonomousCycle')];
      time='2027-01-11T22:01:00Z';sub.mock.timers.setTime(Date.parse(time));
      async function freshWorker() {
        const uri=new URL(local);
        uri.username='pulseforge_runtime';
        const exec=require('node:util').promisify(require('node:child_process').execFile);
        const {stdout}=await exec(process.execPath,[require.resolve('./helpers/scoutReplayWorker.cjs')],{
          timeout:30000,env:{...process.env,DATABASE_URL:uri.href,SCOUT_REPLAY_CLOCK:time},
        });
        return JSON.parse(stdout.match(/^REPLAY (.+)$/m)[1]);
      }
      const worker=mixed ? freshWorker : ()=>recovery.runAutonomousScheduled(db);
      const replay=await Promise.all([worker(),worker()]);
      assert.deepEqual(replay.map(x=>x.status).sort(),['already_claimed','scope_exhausted']);
      assert.equal(replay.find(x=>x.reason)?.reason,'scope_exhausted');
      assert.deepEqual(await q('SELECT * FROM api_usage_events ORDER BY id'),preserved);
      assert.deepEqual(await q("SELECT * FROM acquisition_outbound_events WHERE event_type='scout_autonomous_candidate' ORDER BY id"),attempts);
      assert.equal((await q('SELECT count(*)::int n FROM prospects'))[0].n,2);
      assert.equal((await q("SELECT count(*)::int n FROM acquisition_outbound_events WHERE event_type='scout_autonomous_handoff'"))[0].n,2);
      assert.equal((await q('SELECT count(*)::int n FROM acquisition_outbound_items'))[0].n,0);
      assert.deepEqual([searches,hunter,bouncer],[1,3,2]);
      if(mixed) {
        await checkBatch();
        await binding.ticketReplay(sub,db,q);
      }
    }
    require.cache[recoveredModule].exports=recovery;
  }

  async function sealed(sub){
    await reset({admit:false,count:7,vertical:'warehouse',suffix:'example.org'});
    const config=require('../config/scoutQueueSuccessor');
    const {actor,retired,predecessor}=config;
    const Sfile=require.resolve('../services/scoutQueueSuccessor');
    const specs=require('../config/scoutQueueReview.json');
    const W=require('../services/scoutQueueWindow');
    const review=require('../services/scoutQueueReview');
    const web=require('../services/scoutCommercialEvidenceCollection');
    const canary=require('../services/emmettExactCanary');
    const items=await q('SELECT * FROM scout_unenriched ORDER BY id DESC');
    const packets=items.map(reviewed);
    const specsFor=rows=>rows.map(row=>{
      const {queueHash,verifiedAt,pages}=reviewed(row).review;
      return {key:P.subjectKey(row.id),queueHash,classification:row.vertical,verifiedAt,pages};
    });
    const html=new Map(packets.map(p=>[p.review.pages[0].sourceUrl,p.captures[0]]));
    sub.mock.method(web,'resolvePublicHost',async()=>({address:'192.0.2.1'}));
    sub.mock.method(web,'httpsTransport',async url=>({status:200,body:html.get(url.href)}));
    // Install the original bootstrap through the real successor transaction.
    const root={id:predecessor,objective:'Example',target_segment:'managed_facilities',status:'active',
      payload:{id:predecessor,tenantId:'10',stage:'ready',priority:'normal',structuredMission:{
        ...structuredMission,targetingStrategy:require('../services/anchorTriggerEventMissionRevision').buildTargetingStrategy(),
        triggerEventResearchBudget:{authorized:true,targetingHash:config.targetingHash,deferContactEnrichment:true}}}};
    const retiredPolicy={exactCanary:{binding:'fixture'}};
    const digest=queueHash({predecessor,sourceHash:queueHash(root),policyHash:hash(retiredPolicy),
      targetingHash:config.targetingHash,limits:{...structuredMission.triggerEventResearchBudget.limits,procurementSerpQueries:0},
      deferContactEnrichment:true});
    const configFile=require.resolve('../config/scoutQueueSuccessor');
    require.cache[configFile].exports=Object.freeze({...config,digest});
    delete require.cache[Sfile];
    delete require.cache[require.resolve('../scripts/scoutQueueSuccessor.cjs')];
    const cli=require('../scripts/scoutQueueSuccessor.cjs');
    const originalKey=P.subjectKey(items[0].id);
    specs[originalKey]={expiresAt:packets[0].expiresAt,...specsFor([items[0]])[0],cohortDay:1};
    sub.after(()=>{delete specs[originalKey];require.cache[configFile].exports=config;delete require.cache[Sfile]});
    if(!intakeOnly) sub.mock.method(canary,'containment',async()=>new Date(time));
    else await q(`ALTER TABLE acquisition_mission_outbound_executions ADD COLUMN execution_identity text, ADD COLUMN attempted_at timestamptz;
      INSERT INTO acquisition_mission_outbound_executions(tenant_id,status,execution_identity,attempted_at)
        SELECT 'other','attempted','unknown-'||n,'2026-11-20' FROM generate_series(1,20)n;
      CREATE TABLE tenant_outreach_messages(tenant_id int,id text,direction text,status text,failure_code text,
        provider_message_id text,sent_at timestamptz,metadata jsonb);
      INSERT INTO tenant_outreach_messages VALUES(13,'tom_9c1d4737b41a4f2cd5d63860','OUTBOUND','failed','ESOCKET',null,null,'{}');
      CREATE TABLE scout_research_candidates(tenant_id text,company text,domain text,website_url text,location text,notes text);
      CREATE TABLE scout_candidate_memberships(tenant_id text,raw_candidate jsonb)`);
    // The reduced mailbox receipt is never sufficient without the original
    // sent execution and its unique delivery, even after mission rollover.
    const executionId='amo_send_2c89d45b-755a-4212-b359-45ee4365b67e';
    await q(`ALTER TABLE acquisition_mission_outbound_executions
      ADD COLUMN prepared_artifact_revision text, ADD COLUMN provider text,
      ADD COLUMN provider_message_id text, ADD COLUMN execution_approval_contribution_id text;
      CREATE TABLE acquisition_mission_provider_events(
        id text,execution_record_id text,tenant_id text,mission_id text,prospect_id text,
        prepared_artifact_revision text,provider text,provider_message_id text,event_type text)`);
    await q(`INSERT INTO acquisition_mission_outbound_executions
      (id,tenant_id,mission_id,prospect_id,prepared_artifact_revision,provider,
        provider_message_id,execution_approval_contribution_id,status)
      VALUES($1,'10',$2,'buyer','revision','brevo','<fixture>','approval','sent')`,[executionId,predecessor]);
    await q(`INSERT INTO acquisition_mission_provider_events
      VALUES('link',$1,'10',$2,'buyer','revision','brevo','<fixture>','delivered')`,[executionId,predecessor]);
    sub.mock.method(canary,'receipt',async store=>({
      retryAllowed:false,revision:'revision',brevoMessageId:'<fixture>',approvalId:'approval',
      programMode:(await store.one('SELECT mode FROM acquisition_outbound_programs WHERE id=$1',[retired])).mode,
      authority:'consumed',attempts:1,canonicalSends:1,accepted:true,events:{delivered:1},
      executionId:'amo_send_2c89d45b-755a-4212-b359-45ee4365b67e'}));
    const migration=sql('2026-08-19-acquisition-mission-orchestration.sql');
    await q('ALTER TABLE acquisition_missions RENAME TO fixture_missions');
    await q(migration.slice(0,migration.indexOf('CREATE TABLE IF NOT EXISTS acquisition_mission_events')));
    await q(`INSERT INTO users VALUES (33,10,true,'manager');
      ALTER TABLE acquisition_outbound_programs ADD PRIMARY KEY(id), ADD COLUMN policy_hash text,
        ADD COLUMN scope_hash text, ADD COLUMN authorized_by text, ALTER COLUMN authorized_at SET DEFAULT now(),
        ALTER COLUMN mode SET DEFAULT 'shadow';
      ALTER TABLE acquisition_outbound_events ADD COLUMN item_id text, ADD COLUMN envelope_id text;
      ALTER TABLE anchor_trigger_event_records ADD COLUMN id text, ADD COLUMN invalidated_at timestamptz,
        ADD COLUMN record_kind text, ADD COLUMN cycle_id text, ADD COLUMN organization_key text,
        ADD COLUMN provenance jsonb,ADD COLUMN evidence jsonb, ADD COLUMN created_at timestamptz DEFAULT now()`);
    await q(`INSERT INTO acquisition_missions(id,tenant_id,client_id,stage,status,objective,target_segment,payload)
      VALUES($1,'10',10,'ready','active','Example','managed_facilities',$2)`,[predecessor,root.payload]);
    await q(`UPDATE acquisition_outbound_programs SET mode='paused',id=$1,source_mission_id=$2,policy=$3,
      policy_hash=$4,scope_hash='00ebf5464f27476e5514fdea5db23bb9a9fcf3b792544fa30ff55920d036fa97'`,
      [retired,predecessor,retiredPolicy,hash(retiredPolicy)]);
    await q(`INSERT INTO anchor_trigger_event_records(tenant_id,mission_id,targeting_hash,id,record_kind,cycle_id,organization_key,provenance,evidence)
      VALUES('10',$1,$2,$3,'duplicate','cycle','org','{"cycleId":"cycle"}','{"observation":true}')`,
      [predecessor,config.targetingHash,hash(['duplicate',predecessor,'org','cycle'])]);
    await q(`INSERT INTO acquisition_outbound_events(id,tenant_id,program_id,event_type,payload)
      VALUES($1,'10','old','max_outbound_control',$2)`,[hash(['max_outbound_control',['old','cycle']]),
      {programId:'old',sourceMissionId:predecessor,cycleId:'cycle',cycleCompletedAt:'2026-12-07T12:00:00Z'}]);
    env.MAX_OBJECTIVE_AUTHORITY_USER_IDS=actor;
    env.RENDER_SERVICE_ID='srv-dbtgtp3bc2fs73f5ukr0';
    const manager={id:actor,role:'manager',sessionId:crypto.randomUUID()};
    const off=()=>{env.SCOUT_P0_QUEUE_ENABLED='false';delete env.SCOUT_P0_QUEUE_AUTHORITY};
    const enter=async (packet,planHash)=>{
      const marker={...fresh.marker(actor,'scout_queue_admission'),planHash};
      await q(`INSERT INTO "session" VALUES($1,now()+interval '1 hour',$2)
        ON CONFLICT(sid) DO UPDATE SET sess=EXCLUDED.sess`,[manager.sessionId,{freshConfirmation:marker}]);
      return processAdmission(db,packet,{planHash},manager);
    };
    const grant=(p,start)=>({...approved(p),start,prices:Object.fromEntries(
      Object.entries(W.prices).map(([k,maxMicros])=>[k,{...quote,maxMicros,validUntil:'2028-01-01T00:00:00Z'}]))});
    const cliRun=(mode,input,approval)=>cli.main(db,[mode,env.RENDER_GIT_COMMIT,...(approval?[approval]:[])],input);
    const dayAt=(d,clock='22:01')=>{time=d+'T'+clock+':00Z'};
    const snapshot=async()=>queueHash(await q(`SELECT id,payload FROM acquisition_outbound_events
      WHERE event_type LIKE 'scout_queue_%' ORDER BY id`));
    off();
    if(intakeOnly){
      runtime=await require('./helpers/scoutOrdinaryIntake.cjs').restrictedRuntime(sub,local,q);
      const verticals=require('../utils/replenishmentVertical').missionCompatibleVerticals({
        missionSegments:structuredMission.market.eligibleSubsegments,
      });
      assert.deepEqual(verticals,['property_manager','commercial_office','dealership','school',
        'campus','manufacturer','warehouse','restaurant']);
      const tx=await runtime.connect();
      try {
        await tx.query('BEGIN');
        const applied=await tx.query(`INSERT INTO prospects (client_id,vertical,ao_outreach_review_required)
          SELECT 10,vertical,false FROM unnest($1::text[]) AS vertical RETURNING vertical`,[verticals]);
        assert.deepEqual(applied.rows.map(r=>r.vertical),verticals);
        await assert.rejects(tx.query('SELECT id FROM verifier_call_log'),{code:'42501'});
      } finally {
        try { await tx.query('ROLLBACK'); } finally { tx.release(); }
      }
    }
    await cliRun('apply',null,digest);
    // A write-time evidence change must abort even if the plan was valid.
    async function lateChange(action) {
      const before=await snapshot();
      // Change the evidence through an independent fixture-owner session.
      // The actual transition retains the restricted login and real SQL.
      const connect=db.connect;
      let changed=0;
      db.connect=async()=>{
        const c=await connect();
        return {...c,async query(sql,args){
          const result=await c.query(sql,args);
          if(/UPDATE acquisition_outbound_programs SET mode/i.test(sql)){
            await q("UPDATE acquisition_mission_provider_events SET id='replaced'");
            changed++;
          }
          return result;
        }};
      };
      try {
        await assert.rejects(action(),{code:'scout_queue_canary'});
        assert.equal(changed,1);
        assert.equal(await snapshot(),before);
      } finally {
        db.connect=connect;
        await q("UPDATE acquisition_mission_provider_events SET id='link'");
      }
    }
    const first=packets[0];
    await enter(first,(await processAdmission(db,first)).planHash);
    const subjects=[originalKey];
    if(intakeOnly){
      const k=P.subjectKey(items[1].id);
      specs[k]={expiresAt:packets[1].expiresAt,...specsFor([items[1]])[0],cohortDay:2};
      sub.after(()=>delete specs[k]);
      await enter(packets[1],(await processAdmission(db,packets[1])).planHash);
      subjects.push(k);
    }
    const bootstrap=grant((await P.inspect(db,{subjects})).proposal,start);
    arm(bootstrap);
    hunterRows=[];
    const source=P.authority().id;
    assert.equal((await run()).reason,'email_unresolved');
    const input={previousAuthority:source,start:'2027-01-04',reviews:specsFor(items.slice(1,3))};
    off();
    await assert.rejects(cliRun('plan-window',input),{code:'scout_queue_incomplete_window'});
    arm(bootstrap);
    if(intakeOnly){dayAt(days[1]);assert.equal((await run()).reason,'email_unresolved')}
    if(early) return exerciseClosure();
    async function exerciseClosure() {
      const releaseA='a'.repeat(40), releaseB='b'.repeat(40), releaseC='c'.repeat(40);
      assert.equal(bootstrap.release,releaseA);
      // Different binaries for the original claims and this disabled deployment.
      const held={previousAuthority:source};
      const preview=()=>cliRun('plan-close',held);
      const close=d=>cliRun('apply-close',held,d);
      await assert.rejects(preview(),{code:'scout_queue_controls'});
      off();
      env.RENDER_GIT_COMMIT=releaseB;
      dayAt(days[1],'22:14');
      await assert.rejects(preview(),{code:'scout_queue_closure_time'});
      dayAt(days[2],'22:00');
      await assert.rejects(preview(),{code:'scout_queue_closure_time'});
      dayAt('2026-12-20','16:00');
      await assert.rejects(cliRun('plan-close',{previousAuthority:'f'.repeat(64)}),{code:'scout_queue_prior_receipt'});
      await assert.rejects(cliRun('plan-close',{...held,assigned:1}),{code:'scout_queue_closure_scope'});
      const original=await q('SELECT * FROM acquisition_outbound_events ORDER BY id');
      const charges=await q('SELECT * FROM api_usage_events ORDER BY id');
      const [missing]=await q("DELETE FROM acquisition_outbound_events WHERE event_type='scout_queue_outcome' AND payload->>'index'='1' RETURNING *");
      await assert.rejects(preview(),{code:'scout_queue_prior_hold'});
      await q("INSERT INTO acquisition_outbound_events SELECT (jsonb_populate_record(null::acquisition_outbound_events,$1)).*",[missing]);
      const outcome=original.find(x=>x.event_type==='scout_queue_outcome');
      const later=original.find(x=>x.event_type==='scout_queue_claim' && x.payload.index===1);
      assert.deepEqual(original.filter(x=>x.event_type==='scout_queue_claim').map(x=>x.payload.release),
        [releaseA,releaseA]);
      const restore=async row=>q('UPDATE acquisition_outbound_events SET payload=$1 WHERE id=$2',[row.payload,row.id]);
      await q("UPDATE acquisition_outbound_events SET payload=payload||'{\"halted\":true}' WHERE id=$1",[outcome.id]);
      await assert.rejects(preview(),{code:'scout_queue_prior_hold'});
      await restore(outcome);
      await q("UPDATE acquisition_outbound_events SET payload=payload||'{\"slot\":null}' WHERE id=$1",[later.id]);
      await assert.rejects(preview(),{code:/^scout_queue_prior_/});
      await restore(later);
      await q("UPDATE api_usage_events SET status='uncertain'");
      await assert.rejects(preview(),{code:'scout_queue_prior_debit'});
      await q("UPDATE api_usage_events SET status='ok'");
      const before=await preview();
      assert.equal(before.applied,false);
      assert.equal(before.completed,false);
      assert.deepEqual(before.observedDays,days.slice(0,2));
      assert.deepEqual(before.unobservedDays,days.slice(2));
      await assert.rejects(close('0'.repeat(64)),{code:'scout_queue_proposal'});
      await lateChange(()=>close(before.digest));
      const attempts=await Promise.allSettled([close(before.digest),close(before.digest)]);
      assert.equal(attempts.filter(r=>r.status==='fulfilled').length,1);
      const result=attempts.find(r=>r.status==='fulfilled').value;
      assert.equal(result.mode,'paused');
      assert.equal(result.executionAuthorized,false);
      await assert.rejects(close(before.digest),{code:'scout_queue_program'});
      assert.deepEqual(await q('SELECT * FROM acquisition_outbound_events WHERE id=ANY($1) ORDER BY id',
        [original.map(e=>e.id)]),original);
      assert.deepEqual(await q('SELECT * FROM api_usage_events ORDER BY id'),charges);
      assert.equal((await q(QUERIES.queueRecovery,[10,30])).length,2);
      const [report]=await q(QUERIES.queueClosures,[10,30]);
      assert.equal(report.status,'abbreviated');
      assert.deepEqual(report.unobserved_days,days.slice(2));
      const [seal]=await q("SELECT * FROM acquisition_outbound_events WHERE event_type='scout_queue_abbreviated'");
      await q("UPDATE acquisition_outbound_events SET payload=payload||'{\"completed\":true}' WHERE id=$1",[seal.id]);
      await assert.rejects(P.binding(db,source),{code:'scout_queue_closure'});
      await restore(seal);
      dayAt(days[2]);
      env.RENDER_GIT_COMMIT=bootstrap.release;
      arm(bootstrap);
      await assert.rejects(run(),{code:'scout_queue_program'});
      off();
      env.RENDER_GIT_COMMIT=releaseB;
      dayAt('2026-12-20','16:01');
      env.SCOUT_ANCHOR_FACILITY_RECOVERY_ENABLED='true';
      env.EMMETT_AUTOSEND_ENABLED='false';
      const {prepareDiscoveredPacket}=require('../services/scoutQueueIntake');
      const intake=require('../services/maxOutboundControlLoop').intakeOrdinaryCandidate;
      const {scope}=await P.binding(db,source);
      const reviews=[];
      assert.equal(seal.payload.release,releaseB);
      let closureReleaseReceipt, firstRow, originalBytes;
      const receipts=async()=> (await runtime.query(`SELECT * FROM acquisition_outbound_events
        WHERE tenant_id='10' AND event_type='scout_ordinary_intake' ORDER BY id`)).rows;
      const bytes=async()=> (await runtime.query('SELECT to_jsonb(e)::text AS body FROM acquisition_outbound_events e WHERE id=$1',
        [closureReleaseReceipt.id])).rows[0].body;
      const queueRows=async domain=>(await runtime.query(
        'SELECT * FROM scout_unenriched WHERE client_id=10 AND domain=$1',[domain])).rows;
      const discoveries=[
        {companyName:'Maple Works',website:'https://maple-works.example.org/',address:'14 Elm Street, Manchester, NH 03101',
          premise:'manufacturing facility'},
        {companyName:'Cedar Forwarding',website:'https://cedar-forwarding.example.org/',address:'88 Granite Road, Bedford, NH 03110',
          premise:'distribution facility'},
        {companyName:'Pine Assembly',website:'https://pine-assembly.example.org/',address:'51 River Road, Nashua, NH 03060',
          premise:'manufacturing facility'},
      ];
      for(const [index,candidate] of discoveries.entries()){
        const n=index+3;
        const sourceUrl=candidate.website;
        const body='<html><body><p>'+candidate.companyName+' operates a '+candidate.premise+' at '+candidate.address+
          '.</p><p>Our facilities director manages janitorial contracts.</p></body></html>';
        html.set(sourceUrl,body);
        const packet=prepareDiscoveredPacket({candidate,originals:[{
          sourceUrl,html:body,capturedAt:'2026-12-20T08:00:00Z',
        }],previousAuthority:source,scope,now:new Date(time)});
        const {planHash,packet:ignored,applied:pending,...plan}=await intake(db,packet,null,manager);
        assert.equal(plan.release,n===3?releaseB:releaseC);
        assert.equal(queueHash(plan),planHash);
        if(n===4){
          const stale=queueHash({...plan,release:releaseB});
          await q('UPDATE "session" SET sess=$2 WHERE sid=$1',[manager.sessionId,
            {freshConfirmation:{...fresh.marker(actor,'scout_queue_intake'),planHash:stale}}]);
          for(const hash of [stale,planHash])
            await assert.rejects(intake(db,packet,{planHash:hash},manager),{code:'scout_queue_confirmation'});
        }
        const marker={...fresh.marker(actor,'scout_queue_intake'),planHash};
        await q(`INSERT INTO "session" VALUES($1,now()+interval '1 hour',$2)
          ON CONFLICT(sid) DO UPDATE SET sess=EXCLUDED.sess`,[manager.sessionId,{freshConfirmation:marker}]);
        if(n===5){
          const url=packet.pages[0].sourceUrl;
          const captured=html.get(url);
          html.set(url,captured+' changed');
          try {
            await assert.rejects(intake(db,packet,{planHash},manager),{code:'scout_queue_source_changed'});
          } finally { html.set(url,captured); }
          assert.deepEqual(await queueRows(packet.company.domain),[]);
          assert.equal((await receipts()).length,2);
          await assert.rejects(intake(db,packet,{planHash},manager),{code:'scout_queue_confirmation'});
          await q('UPDATE "session" SET sess=$2 WHERE sid=$1',[manager.sessionId,
            {freshConfirmation:{...fresh.marker(actor,'scout_queue_intake'),planHash}}]);
        }
        if(n===4) {
          // Reject the receipt after insertion, then require fresh confirmation.
          await q(`ALTER TABLE acquisition_outbound_events ADD CONSTRAINT reject_receipt
            CHECK(event_type<>'scout_ordinary_intake') NOT VALID`);
          try {
            await assert.rejects(intake(db,packet,{planHash},manager),{code:'23514'});
            assert.equal((await q('SELECT id FROM scout_unenriched WHERE domain=$1',[packet.company.domain])).length,0);
            assert.equal((await q("SELECT id FROM acquisition_outbound_events WHERE payload->>'planHash'=$1",[planHash])).length,0);
            await assert.rejects(intake(db,packet,{planHash},manager),{code:'scout_queue_confirmation'});
          } finally {
            await q('ALTER TABLE acquisition_outbound_events DROP CONSTRAINT reject_receipt');
          }
          await q('UPDATE "session" SET sess=$2 WHERE sid=$1',[manager.sessionId,
            {freshConfirmation:{...fresh.marker(actor,'scout_queue_intake'),planHash}}]);
        }
        if(n===3) {
          // Lose the acknowledgement only after the writer's actual COMMIT.
          let lost=0;
          const interrupted={...db,async connect(){
            const c=await db.connect();
            let inserting=false;
            return {...c,async query(sql,args){
              const result=await c.query(sql,args);
              if(/INSERT INTO scout_unenriched/i.test(sql)) inserting=true;
              if(inserting && sql==='COMMIT'){
                lost++;
                throw new Error('synthetic_lost_ack');
              }
              return result;
            }};
          }};
          await assert.rejects(intake(interrupted,packet,{planHash},manager),{code:'bounded_commit_uncertain'});
          assert.equal(lost,1);
          const inspect=async()=>runtime.query(`SELECT e.payload->'review' AS review
            FROM acquisition_outbound_events e JOIN scout_unenriched s
            ON s.id::text=e.payload->>'queueId' AND s.client_id=10
            WHERE e.tenant_id='10' AND e.event_type='scout_ordinary_intake'
            AND e.payload->>'planHash'=$1`,[planHash]);
          const durable=await inspect();
          assert.equal(durable.rowCount,1);
          await assert.rejects(intake(db,packet,{planHash},manager),{code:'scout_queue_intake_history'});
          assert.deepEqual((await inspect()).rows,durable.rows);
          const events=await receipts();
          const rows=await queueRows(packet.company.domain);
          assert.equal(events.length,1);
          assert.equal(rows.length,1);
          [closureReleaseReceipt]=events;
          [firstRow]=rows;
          const proof=closureReleaseReceipt.payload;
          assert.equal(proof.release,seal.payload.release);
          assert.equal(proof.planHash,planHash);
          assert.equal(proof.queueId,firstRow.id);
          assert.equal(proof.company,firstRow.company);
          assert.equal(proof.domain,firstRow.domain);
          assert.equal(proof.review.queueHash,queueHash(firstRow));
          assert.deepEqual(proof.review,durable.rows[0].review);
          originalBytes=await bytes();
          reviews.push(durable.rows[0].review);
          env.RENDER_GIT_COMMIT=releaseC;
          continue;
        }
        const receipt=await intake(db,packet,{planHash},manager);
        reviews.push(receipt.review);
        const events=await receipts();
        assert.equal(events.length,n-2);
        const current=events.filter(e=>e.payload.planHash===planHash);
        assert.equal(current.length,1);
        assert.equal(current[0].payload.release,releaseC);
        assert.deepEqual(current[0].payload.review,receipt.review);
      }
      const next={...held,start:'2026-12-21',reviews};
      const counts=async()=> (await runtime.query(`SELECT
        (SELECT count(*) FROM api_usage_events) reservations,
        (SELECT count(*) FROM acquisition_outbound_items) outbound,
        (SELECT count(*) FROM scout_unenriched) queued,
        (SELECT count(*) FROM acquisition_outbound_events) events`)).rows;
      const beforePlan=await counts();
      sub.diagnostic('006U mixed-release planning after verified A/B/C intake');
      const manifest=await cliRun('plan-window',next);
      assert.equal(manifest.release,releaseC);
      assert.deepEqual(await counts(),beforePlan);
      assert.equal(await bytes(),originalBytes);
      env.RENDER_GIT_COMMIT='d'.repeat(40);
      await assert.rejects(cliRun('plan-window',next),{code:'scout_queue_intake_receipt'});
      env.RENDER_GIT_COMMIT=releaseC;
      const ctx=await P.binding(db,source);
      const {requireReceipt}=require('../services/scoutQueueIntake');
      const check=({program=ctx.program,keys=ctx.keys,row=firstRow,item=reviews[0],
        previous=closureReleaseReceipt.payload.previous,origin=releaseB})=>
        requireReceipt(runtime,{program,keys},row,item,previous,origin);
      await check({});
      for(const patch of [{program:{...ctx.program,mode:'shadow'}},{program:{...ctx.program,id:'other'}},
        {keys:{...ctx.keys,tenantId:'13'}},{previous:'f'.repeat(64)},{origin:null},{origin:releaseA},
        {row:{...firstRow,id:'0'}},{item:reviews[1]}])
        await assert.rejects(check(patch),{code:'scout_queue_intake_receipt'});
      assert.deepEqual(await counts(),beforePlan);
      assert.deepEqual(manifest.requested,{hunter:3,bouncer:3,maxMicros:94500});
      assert.deepEqual(manifest.days,['2026-12-21','2026-12-22','2026-12-23','2026-12-24','2026-12-25']);
      assert.equal(manifest.expiresAt,'2026-12-25T22:15:00.000Z');
      const applied=await cliRun('apply-window',next,manifest.digest);
      assert.equal(applied.release,releaseC);
      assert.equal((await P.binding(db)).window.release,releaseC);
      assert.equal(await bytes(),originalBytes);
      assert.equal((await receipts()).length,3);
      assert.deepEqual((await q('SELECT * FROM acquisition_outbound_events WHERE id=$1',
        [closureReleaseReceipt.id]))[0],closureReleaseReceipt);
      sub.mock.timers.enable({apis:['Date'],now:Date.parse(time)});
      const shared=require('../db');
      const callbacks=[];
      const timer=sub.mock.method(globalThis,'setInterval',(fn,ms)=>{
        callbacks.push({fn,ms});return {unref(){}};
      });
      const initial=sub.mock.method(globalThis,'setTimeout',()=>({unref(){}}));
      require('../scoutUnenrichedEnrichmentAgent').startAnchorUnenrichedEnrichmentScheduler({queueOnly:true});
      timer.mock.restore();initial.mock.restore();
      sub.mock.method(shared,'connect',db.connect);
      sub.mock.method(shared,'query',db.query);
      assert.deepEqual(callbacks.map(c=>c.ms),[60000]);
      const tick=()=>{
        sub.mock.timers.setTime(Date.parse(time));
        return callbacks[0].fn();
      };
      assert.equal(applied.mode,'shadow');
      await assert.rejects(preview(),{code:'scout_queue_closure_scope'});
      const keys=manifest.orderedSubjects;
      for(const k of keys){
        const shown=await review.preview(db,k,manager);
        await enter(shown.packet,shown.plan.planHash);
      }
      const proposal=(await P.inspect(db,{subjects:keys})).proposal;
      assert.equal(proposal.slots.length,3);
      assert.equal((await P.inspect(db,{subjects:keys.slice().reverse()})).proposal,null);
      const auth=grant(proposal,next.start);
      dayAt(next.start);
      arm(bootstrap);
      env.RENDER_GIT_COMMIT=bootstrap.release;
      await assert.rejects(run(),{code:'scout_queue_window'});
      env.RENDER_GIT_COMMIT=auth.release;
      arm(auth);
      hunterRows=null;
      assert.deepEqual((await Promise.all([tick(),run()])).map(x=>x.status).sort(),['already_claimed','replenished']);
      delete require.cache[require.resolve('../services/scoutQueueRecovery')];
      assert.equal((await require('../services/scoutQueueRecovery').runScheduled(db)).status,'already_claimed');
      require.cache[require.resolve('../services/scoutQueueRecovery')].exports=recovery;
      dayAt(manifest.days[1]);
      assert.equal((await tick()).status,'replenished');
      dayAt(manifest.days[2]);
      verifierReply={status:'undeliverable'};
      assert.equal((await tick()).reason,'email_not_verified');
      for(const day of manifest.days.slice(3)){
        dayAt(day);
        assert.equal((await tick()).status,'observation_only');
      }
      dayAt(manifest.days.at(-1),'22:15');
      await assert.rejects(run(),{code:'scout_queue_outside_window'});
      off();
      const scores=(await q(QUERIES.queueRecovery,[10,30])).filter(x=>x.release===auth.release).sort((x,y)=>x.day.localeCompare(y.day));
      assert.deepEqual(scores.map(x=>x.status),['replenished','replenished','zero_yield','observation_only','observation_only']);
      assert.deepEqual(scores.map(x=>x.internal_handoff),[true,true,false,false,false]);
      assert.deepEqual(scores.map(x=>x.hunter),[1,1,1,0,0]);
      assert.deepEqual(scores.map(x=>x.bouncer),[1,1,1,0,0]);
      assert.deepEqual(scores.map(x=>x.contact_resolution?.verification),['valid','valid','invalid',undefined,undefined]);
      assert.equal(scores.reduce((sum,x)=>sum+x.other_providers+x.held,0),0);
      assert.deepEqual([hunter,bouncer],[5,3]);
      assert.deepEqual(await W.headroom(db),{hunter:0,bouncer:2,reservedMicros:143500,remainingMicros:1856500,blocked:0});
      assert.equal((await q(QUERIES.replenishmentDaily,[10,30])).reduce((n,r)=>n+r.new_qualified_inventory,0),2);
      assert.equal((await q('SELECT * FROM prospects')).length,2);
      assert.deepEqual(await q('SELECT vertical,ao_outreach_review_required FROM prospects ORDER BY vertical'),[
        {vertical:'manufacturer',ao_outreach_review_required:false},
        {vertical:'warehouse',ao_outreach_review_required:false},
      ]);
      const handoffs=await q(`SELECT count(*)::int receipts,count(DISTINCT e.xmin::text)::int transactions,
          count(DISTINCT e.payload->>'prospectId')::int prospects
        FROM acquisition_outbound_events e
        JOIN (SELECT payload->>'fence' AS fence,xmin AS tx FROM acquisition_outbound_events
          WHERE event_type='scout_queue_handoff' AND payload->>'destination'='clean_inventory') h
        ON h.fence=e.payload->>'fence' AND h.tx=e.xmin
        JOIN prospects p ON p.id::text=e.payload->>'prospectId' AND p.xmin=e.xmin AND p.client_id=10
        JOIN companies c ON c.id=p.company_id AND c.xmin=p.xmin AND c.client_id=10
        WHERE e.event_type IN ('scout_queue_handoff','scout_queue_promotion','scout_queue_outcome')`);
      assert.deepEqual(handoffs,[{receipts:6,transactions:2,prospects:2}]);
      assert.equal((await q('SELECT * FROM acquisition_outbound_items')).length,0);
      assert.equal((await q("SELECT * FROM acquisition_outbound_events WHERE event_type='scout_queue_observation'")).length,2);
      const successor=(await P.binding(db)).program;
      assert.equal(successor.policy.scoutWindow.history[0].abbreviated,true);
      await q("UPDATE acquisition_outbound_events SET payload=payload||'{\"completed\":true}' WHERE id=$1",[seal.id]);
      await assert.rejects(P.binding(db),{code:'scout_queue_closure'});
      await restore(seal);
      await W.closeProof(db,successor,queueHash(auth));
      return;
    }
    for(const day of days.slice(subjects.length)){dayAt(day);assert.equal((await run()).status,'observation_only')}
    off();
    const plan=x=>cliRun('plan-window',x);
    await assert.rejects(plan(input),{code:'scout_queue_window_overlap'});
    dayAt(days.at(-1),'22:16');
    if(intakeOnly){
      hunterRows=null;
      env.SCOUT_ANCHOR_FACILITY_RECOVERY_ENABLED='true';
      env.EMMETT_AUTOSEND_ENABLED='false';
      const proof=require('./helpers/scoutOrdinaryIntake.cjs');
      await proof.exerciseWriter({sub,db,q,html,source,manager,plan,exercise,dayAt,enter});
      assert.deepEqual([hunter,bouncer],[5,5]);
      return;
    }
    await assert.rejects(plan({...input,previousAuthority:'b'.repeat(64)}),{code:'scout_queue_prior_receipt'});
    await assert.rejects(plan({...input,reviews:specsFor([items[0]])}),{code:'scout_queue_duplicate'});
    await assert.rejects(plan({...input,reviews:specsFor([items[1],items[1]])}),{code:'scout_queue_duplicate'});
    const [alias]=await q('UPDATE scout_unenriched SET company=$2 WHERE id=$1 RETURNING *',[items[6].id,items[0].company]);
    await assert.rejects(plan({...input,reviews:specsFor([alias])}),{code:'scout_queue_duplicate'});
    await q('UPDATE scout_unenriched SET company=$2 WHERE id=$1',[alias.id,items[6].company]);
    const substituted=structuredClone(input);
    substituted.reviews[0].pages[0].sourceUrl='https://other.example.org/';
    await assert.rejects(plan(substituted),{code:'scout_queue_source_domain'});
    await assert.rejects(plan({...input,reviews:specsFor(items.slice(1))}),{code:'scout_queue_manifest'});
    await assert.rejects(plan({...input,reviews:specsFor(items.slice(1,6))}),{code:'scout_queue_headroom'});
    // A valid, retained contact needs no new Hunter call.
    [items[5]]=await q('UPDATE scout_unenriched SET notes=$2 WHERE id=$1 RETURNING *',
      [items[5].id,B.appendPendingContactResolution(items[5].notes,{email:'casey@'+items[5].domain,source:['hunter']})]);
    for(let n=1;n<=5;n++){
      const preview=await plan({...input,reviews:specsFor(items.slice(1,n+1))});
      assert.equal(preview.orderedSubjects.length,n);
      assert.equal(preview.requested.hunter,Math.min(n,4));
      assert.equal(preview.applied,false);
    }
    const prior=await snapshot();
    await q("UPDATE api_usage_events SET status='uncertain'");
    await assert.rejects(plan(input),{code:'scout_queue_prior_debit'});
    await q("UPDATE api_usage_events SET status='ok'");
    const [grantReceipt]=await q("SELECT id,payload FROM acquisition_outbound_events WHERE event_type='scout_admission_approved'");
    await q("UPDATE acquisition_outbound_events SET payload=payload-'queueHash' WHERE id=$1",[grantReceipt.id]);
    await assert.rejects(plan(input),{code:'scout_queue_prior_admission'});
    await q('UPDATE acquisition_outbound_events SET payload=$2 WHERE id=$1',[grantReceipt.id,grantReceipt.payload]);
    const oldEvents=await q('SELECT * FROM acquisition_outbound_events ORDER BY id');
    const oldSpend=await q('SELECT * FROM api_usage_events');
    hunterRows=null;
    async function exercise(input){
      const manifest=await plan(input);
      const keys=manifest.orderedSubjects;
      const apply=(x,d)=>cliRun('apply-window',x,d);
      if(keys.length>1) await assert.rejects(apply({...input,reviews:input.reviews.slice().reverse()},manifest.digest),{code:'scout_queue_proposal'});
      await lateChange(()=>apply(input,manifest.digest));
      const applied=await apply(input,manifest.digest);
      assert.equal(applied.executionAuthorized,false);
      assert.deepEqual((await review.subjects(db)).map(x=>x.key),keys);
      const [saved]=await q(`SELECT id,payload FROM acquisition_outbound_events
        WHERE event_type='scout_queue_observation' AND payload->>'authority'=$1 LIMIT 1`,[source]);
      await q("UPDATE acquisition_outbound_events SET payload=payload||jsonb_build_object('index',-1) WHERE id=$1",[saved.id]);
      await assert.rejects(P.binding(db),{code:'scout_queue_prior_receipt'});
      await q('UPDATE acquisition_outbound_events SET payload=$2 WHERE id=$1',[saved.id,saved.payload]);
      for(const k of keys){
        const preview=await review.preview(db,k,manager);

        await enter(preview.packet,preview.plan.planHash);
        if(keys.length>1) assert.equal((await P.inspect(db,{subjects:[k]})).proposal,null);
      }
      const current=(await P.inspect(db,{subjects:keys})).proposal;
      assert.equal(current.slots.length,keys.length);
      if(keys.length>1) assert.equal((await P.inspect(db,{subjects:keys.slice().reverse()})).proposal,null);
      const auth=grant(current,input.start);
      arm({...auth,start:manifest.days[1]});
      dayAt(manifest.days[1]);
      await assert.rejects(run(),{code:'scout_queue_window'});
      arm(auth);
      const authority=P.authority().id;
      dayAt(manifest.days[0]);
      await q("UPDATE acquisition_outbound_programs SET mode='revoked' WHERE id=$1",[applied.programId]);
      await assert.rejects(run(),{code:'scout_queue_program'});
      await q("UPDATE acquisition_outbound_programs SET mode='shadow' WHERE id=$1",[applied.programId]);
      assert.deepEqual((await Promise.all([run(),run()])).map(x=>x.status).sort(),['already_claimed','replenished']);
      delete require.cache[require.resolve('../services/scoutQueueRecovery')];
      assert.equal((await require('../services/scoutQueueRecovery').runScheduled(db)).status,'already_claimed');
      require.cache[require.resolve('../services/scoutQueueRecovery')].exports=recovery;
      for(const day of manifest.days.slice(1,keys.length)){
        dayAt(day);
        assert.equal((await run()).status,'replenished');
      }
      for (const day of manifest.days.slice(keys.length)){dayAt(day);assert.equal((await run()).status,'observation_only')}
      dayAt(manifest.days.at(-1),'22:15');
      await assert.rejects(run(),{code:'scout_queue_outside_window'});
      off();
      return authority;
    }
    const middle=await exercise(input);
    assert.notEqual(middle,source);
    assert.notEqual(await snapshot(),prior);
    const last=await exercise({previousAuthority:middle,start:'2027-01-11',reviews:specsFor(items.slice(3,5))});
    assert.notEqual(last,middle);
    assert.deepEqual(oldEvents,await q('SELECT * FROM acquisition_outbound_events WHERE id=ANY($1) ORDER BY id',[oldEvents.map(x=>x.id)]));
    assert.deepEqual(oldSpend,await q('SELECT * FROM api_usage_events WHERE id=$1',[oldSpend[0].id]));
    assert.deepEqual([hunter,bouncer],[5,4]);
    assert.deepEqual(await W.headroom(pool),{hunter:0,bouncer:1,reservedMicros:150500,remainingMicros:1849500,blocked:0});
    await assert.rejects(plan({previousAuthority:last,start:'2027-01-18',reviews:specsFor([items[6]])}),{code:'scout_queue_headroom'});
    const [stats]=await q(`SELECT count(*) FILTER(WHERE event_type='scout_queue_handoff' AND payload->>'destination'='clean_inventory')::int handoffs,
      count(*) FILTER(WHERE event_type='scout_queue_promotion')::int promotions,
      count(*) FILTER(WHERE event_type='scout_queue_observation')::int observations,
      (SELECT count(*)::int FROM prospects) growth,
      (SELECT count(*)::int FROM acquisition_outbound_items) outbound FROM acquisition_outbound_events`);
    assert.deepEqual(stats,{handoffs:4,promotions:4,observations:10,growth:4,outbound:0});
    const retained=await exercise({previousAuthority:last,start:'2027-01-18',reviews:specsFor([items[5]])});
    assert.deepEqual([hunter,bouncer],[5,5]);
    assert.deepEqual(await W.headroom(pool),{hunter:0,bouncer:0,reservedMicros:157500,remainingMicros:1842500,blocked:0});
    await assert.rejects(plan({previousAuthority:retained,start:'2027-01-25',reviews:specsFor([items[6]])}),{code:'scout_queue_headroom'});
    assert.equal((await q('SELECT * FROM acquisition_outbound_items')).length,0);
  }
  assert.equal(guard.attempts(),0);
}
