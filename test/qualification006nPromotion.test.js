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

CREATE TABLE verifier_call_log(vendor text,email text,status text,response_payload jsonb,duration_ms integer);
CREATE TABLE anchor_trigger_event_records(tenant_id text,mission_id text,targeting_hash text);
`;

test('006N ordered promotion source and evidence rollback', {timeout:120000}, async t => {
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
  if (process.env.PF_006J_ROUND === '1') {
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
  const db = {query:(s,args)=>s.includes('FROM clock_timestamp() t') ?
    pool.query(s.replace('FROM clock_timestamp() t','FROM (SELECT $1::timestamptz AS t) fixture'),[time]):pool.query(s,args),async connect(){
    const client = await pool.connect();
    return {release:x=>client.release(x),query:(s,p)=>s.includes('FROM clock_timestamp() t')
      ? client.query(s.replace('FROM clock_timestamp() t','FROM (SELECT $1::timestamptz AS t) fixture'),[time])
      : client.query(s,p)};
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
  const reset = async ({admit=true,pending=false,count=5}={}) => {
    time = start+'T22:01:00Z';
    hunter = bouncer = 0;
    duringLookup = duringVerify = null;
    delete env.SCOUT_P0_QUEUE_ENABLED;
    delete env.SCOUT_P0_QUEUE_AUTHORITY;
    await q('TRUNCATE acquisition_outbound_events,api_usage_events,knowledge_evidence,scout_unenriched,prospects,companies,acquisition_candidate_decisions,verifier_call_log,ao_leads,acquisition_outbound_lifecycle,anchor_email_quarantines');
    const companies = Array.from({length:count},(_,i)=>({name:'Plant '+(i+1),domain:'plant'+(i+1)+'.example',
      website:'https://plant'+(i+1)+'.example/',location:(300+i)+' Lake Street, Manchester, NH 03101',description:'Commercial office building',vertical:'commercial_office'}));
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
    return {status:200,data:{data:{emails:[{position:'Facilities Director',value:'alex.rivera@'+opts.params.domain}]}}};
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
  // Mirror the 006M manager fixture. Each scenario starts from a fresh
  // admission, with day one's CRM and accounting already committed.
  for (const fault of ['single','source','terminal','handoff','supplement','success']) {
   await t.test(fault,async sub=>{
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
    const auth=approved(fault==='single'?plan.proposal:pair);
    auth.prices={hunter:{...quote,maxMicros:24500},bouncer:{...quote,maxMicros:7000}};
    arm(auth);
    const original=await q('SELECT * FROM scout_unenriched ORDER BY id');
    const count=async sql=>Number((await q('SELECT count(*) n FROM '+sql))[0].n);
    const snapshot=async()=>Promise.all(['companies','prospects','acquisition_candidate_decisions',
      "acquisition_outbound_events WHERE event_type IN ('scout_queue_handoff','scout_queue_promotion')",
      'scout_unenriched','knowledge_evidence'].map(table=>q('SELECT xmin::text,* FROM '+table+' ORDER BY id')));
    assert.equal((await run()).status,'replenished');
    const before=await snapshot();
    time=days[1]+'T22:01:00Z';
    if(fault==='single'){
      assert.equal((await run()).status,'observation_only');
      assert.deepEqual([hunter,bouncer],[1,1]);
      assert.deepEqual(await snapshot(),before);
      return;
    }
    if(fault==='terminal'){
      await q("ALTER TABLE scout_unenriched ADD CONSTRAINT fail_terminal CHECK(vertical<>'manufacturer' OR notes NOT LIKE '%queue_terminal:%')");
      sub.after(()=>q('ALTER TABLE scout_unenriched DROP CONSTRAINT fail_terminal'));
    }
    if(fault==='handoff'){
      await q(`CREATE FUNCTION change_proof() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN UPDATE knowledge_evidence SET metadata='{}';RETURN NEW;END $$;
        CREATE TRIGGER revoke_after_handoff AFTER INSERT ON acquisition_outbound_events
        FOR EACH ROW WHEN (NEW.event_type='scout_queue_handoff') EXECUTE FUNCTION change_proof()`);
      sub.after(()=>q('DROP TRIGGER revoke_after_handoff ON acquisition_outbound_events;DROP FUNCTION change_proof()'));
    }
    const promotions=require('../scripts/promoteUnenriched');
    const promote=promotions.promoteRecord;
    let attempts=0;
    sub.mock.method(promotions,'promoteRecord',async(row,opts)=>{
      attempts++;
      assert.deepEqual(row,plant);
      const evidence=recovery.promotionEvidence(row,opts.db);
      assert.notEqual(evidence.notes,row.notes);
      for(const [copy,adapter] of [[{...row},opts.db],[row,{query:opts.db.query}],[evidence,opts.db]]){
        assert.throws(()=>recovery.promotionEvidence(copy,adapter),{code:'scout_queue_promotion_binding'});
      }
      await assert.rejects(promote(row,{...opts,qualificationRow:evidence}),/queue_promotion_override/);
      if(fault==='source')await opts.db.query("UPDATE scout_unenriched SET notes=notes||' mutation' WHERE id=$1",[row.id]);
      const result=await promote(row,opts);
      if(fault==='supplement')specs[keys[2]].supplement.statement='Withdrawn';
      return result;
    });
    if(fault==='success'){
      assert.deepEqual((await Promise.all([run(),run()])).map(x=>x.status).sort(),['already_claimed','replenished']);
      const [crm]=await q("SELECT enrichment_provenance FROM prospects WHERE vertical='manufacturer'");
      assert.deepEqual(crm.enrichment_provenance.business.evidence.map(x=>x.statement),
        [H.extractQualificationEvidenceFromNotes(plant.notes)[0].statement,statement]);
      const after=await q('SELECT * FROM scout_unenriched ORDER BY id');
      for(const [i,row] of after.entries()){
        if(row.vertical==='restaurant')assert.deepEqual(row,original[i]);
        else{
          const parts=row.notes.split(' | queue_terminal: ');
          assert.equal(parts.length,2);
          assert.equal(parts[0],original[i].notes);
        }
      }
    }else{
      const failures={source:/promotion_source_changed/,terminal:{code:'23514'},handoff:{code:'scout_queue_source_changed'},supplement:/scout_queue_/};
      await assert.rejects(run(),failures[fault]);
      assert.deepEqual(await snapshot(),before);
    }
    assert.deepEqual(await run(),{status:'already_claimed'});
    assert.equal(attempts,1);
    assert.deepEqual([hunter,bouncer],[2,2]);
    assert.equal(await count("acquisition_outbound_events WHERE event_type='scout_queue_claim'"),2);
    assert.equal(await count("api_usage_events WHERE status='ok'"),4);
    assert.equal(Number((await q('SELECT sum(reserved_usd)*1000000 AS micros FROM api_usage_events'))[0].micros),63000);
    assert.equal(await count('acquisition_outbound_items'),0);
    for(const table of ['companies','prospects','acquisition_candidate_decisions WHERE prospect_id IS NOT NULL',
      "acquisition_outbound_events WHERE event_type='scout_queue_handoff'",
      "scout_unenriched WHERE notes LIKE '%queue_terminal:%'"])
      assert.equal(await count(table),fault==='success'?2:1,table);
   });
  }
  assert.equal(guard.attempts(),0);
});
