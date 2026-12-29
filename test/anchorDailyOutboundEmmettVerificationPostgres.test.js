'use strict';
const test = require('node:test');
const assert = require('node:assert/strict');
const network = require('./helpers/denyExternalProviders.cjs');
const { readFileSync } = require('node:fs');
const { Pool } = require('pg');
const { startDisposablePostgres } = require('./helpers/disposablePostgres');
const { seedScopedResume } = require('./helpers/anchorScopedResumePostgresFixture');
const retirement = require('../services/anchorEmailRecoveryRetirement');
const { persistDecision } = require('../services/acquisitionCandidateDecision');
const { applyFacilityBuyerQualification } = require('../services/acquisitionFacilityBuyerQualification');
const { evaluateEmailVerificationFreshness } = require('../utils/emailVerificationFreshness');
const { plan, execute } = require('../services/emmettContactVerification');
const { assertResearchProviderAllowed } = require('../utils/anchorResearchProviderPause');
const { getResearchBudgetScope } = require('../services/anchorTriggerEventResearchBudget');
const { BOUNCER_VERIFY_URL } = require('../utils/bouncerSpend');
const variable = 'EMMETT_CONTACT_VERIFICATION_AUTHORITY';
const iso = ms => new Date(Date.now()+ms).toISOString();

test('Emmett single-credit existing-contact verification under the research pause', async t => {
  const server = await startDisposablePostgres('emmett-verify-');
  const admin = new Pool({connectionString:server.connectionString});
  const env = { ...process.env };
  const denied = globalThis.fetch;
  let pool, calls = 0;
  t.after(async () => {
    globalThis.fetch = denied;
    for (const key of Object.keys(process.env)) if (!(key in env)) delete process.env[key];
    Object.assign(process.env,env);
    await pool?.end(); await admin.end(); await server.stop();
  });
  Object.assign(process.env, { DATABASE_URL:server.connectionString, ANCHOR_RESEARCH_PROVIDERS_PAUSED:'true',
    PF_DISABLE_BACKGROUND_WORKERS:'1', RENDER_GIT_COMMIT:'a'.repeat(40), MAX_OBJECTIVE_AUTHORITY_USER_IDS:'33',
    BOUNCER_ENABLED:'true', BOUNCER_API_KEY:'offline-only', ANCHOR_EMAIL_RECOVERY_MAINTENANCE:'false' });
  delete process.env[variable];
  for (const key of ['SCOUT_P0_QUEUE_ENABLED','ANCHOR_GOVERNED_OUTBOUND_ENABLED','EMMETT_AUTOSEND_ENABLED',
    'ANCHOR_GOVERNED_OUTBOUND_SCHEDULER_ENABLED','GOVERNED_OUTBOUND_EXECUTION_CLOCK_ENABLED',
    'ANCHOR_MAX_OUTBOUND_CONTROL_ENABLED','ANCHOR_GOVERNED_PREPARATION_ENABLED']) process.env[key]='false';
  const f = await seedScopedResume(admin, {schemaInstalled:false});
  const subject = { tenantId:'10',firstName:'Grace',lastName:'Test',company:f.companies[0].name,email:f.item.email };
  const ids = {tenantId:'10', prospectId:f.prospect.id, companyId:f.prospect.company_id, candidateId:f.item.candidate_id};
  const prep = await retirement.planRetirement(admin);
  await retirement.applyRetirement(admin,{confirm:prep.planHash,operatorId:'33',operatorRole:'admin',approvalRef:'test-retirement'});
  for (const file of ['2026-10-14-api-usage-control','2026-12-03-bouncer-api-spend','2026-12-02-anchor-acquisition-candidate-decisions']) {
    await admin.query(readFileSync(require.resolve('../migrations/'+file+'.sql'),'utf8'));
  }
  await admin.query(`ALTER TABLE prospects ADD first_name text, ADD last_name text, ADD verified_at timestamptz,
    ADD verifier_checked_at timestamptz, ADD email_verification_method text, ADD verifier_response jsonb;
    UPDATE prospects SET first_name='Grace', last_name='Test',email_verification_method='bouncer',
      verified_at=now()-interval '50 days',verifier_checked_at=now()-interval '50 days' WHERE ao_outreach_review_required=false;
    UPDATE users SET id='33',role='manager';
    CREATE TABLE knowledge_evidence(id text PRIMARY KEY,tenant_id text,body jsonb,metadata jsonb);
    CREATE TABLE verifier_call_log(id bigserial PRIMARY KEY, vendor text,email text,status text,response_payload jsonb,prospect_id uuid,called_at timestamptz);
    CREATE ROLE emmett_runtime LOGIN;
    GRANT USAGE ON SCHEMA public TO emmett_runtime;
    GRANT USAGE ON SEQUENCE verifier_call_log_id_seq TO emmett_runtime;`);
  const rights = require('../scripts/database/runtime-grants.json');
  for (const {tablename} of (await admin.query("SELECT tablename FROM pg_tables WHERE schemaname='public'")).rows) {
    for (const [acl,tables] of Object.entries(rights)) {
      if (Array.isArray(tables) && tables.includes(tablename)) await admin.query('GRANT '+acl+' ON '+tablename+' TO emmett_runtime');
    }
  }
  const url = new URL(server.connectionString);
  url.username = 'emmett_runtime';
  const open = () => new Pool({ connectionString:url.href });
  pool = open();
  const evidence = ['The facility team manages cleaning contracts for its premises.',
    'This building has a public showroom and a service office.',
    'We operate a warehouse at this facility.'].map((statement,i) =>
    ({ id:'src'+i,tenantId:'10',candidateId:ids.candidateId,statement,source:'original',kind:'facility_buyer' }));
  for(const item of evidence) await admin.query('INSERT INTO knowledge_evidence VALUES($1,$2,$3,$4)',
    [item.id,'10',item,{verifiedBy:'fixture-reviewer',verifiedAt:iso(-2000),sourceSystem:'fixture',sourceRecordId:item.id,paigeEvidenceStatus:'verified'}]);
  await applyFacilityBuyerQualification({priorities:[{...ids,name:subject.company,vertical:'warehouse',
    targetingAlignment:{facilityBuyer:true},evidence,rationale:evidence[0].statement}]},
    {pool:admin, mission:f.sourceMission, programId:f.program.id});
  const proposal = await plan(pool,subject);
  const grant = { ...proposal,approvalRef:'test-review',operatorId:33,release:process.env.RENDER_GIT_COMMIT,
    validFrom:iso(-60000),expiresAt:iso(300000) };
  delete grant.applied;
  function authorize(patch={}){ process.env[variable]=JSON.stringify({...grant,...patch}); }
  const run = () => execute(pool,subject,proposal.binding);
  const count = async sql => (await admin.query('SELECT count(*)::int n FROM '+sql)).rows[0].n;
  const read = async () => (await admin.query('SELECT * FROM prospects WHERE id=$1',[ids.prospectId])).rows[0];
  const fresh = async () => evaluateEmailVerificationFreshness(await read()).eligible;
  const clearFixture = async () => admin.query("TRUNCATE api_usage_events,acquisition_outbound_events,verifier_call_log");
  const checkPaused = () => {
    assert.equal(getResearchBudgetScope(),null);
    for (const provider of ['bouncer','research','hunter','google_places','prospeo']) {
      assert.throws(()=>assertResearchProviderAllowed(provider,'10'),/anchor_research_provider_paused/);
    }
  };
  await t.test('plan cannot dispatch and no caller can broaden the reviewed scope', async () => {
    assert.equal(proposal.applied,false);
    await assert.rejects(run,/emmett_verify_authority/);
    for(const patch of [{tenantId:'11'},{maxCredits:2},{operation:'research'},{otherRecipients:[]},
      {binding:'c'.repeat(64)},{operatorId:7},{release:'b'.repeat(40)},{expiresAt:iso(-5000)},{validFrom:iso(60000)}]){
      authorize(patch); await assert.rejects(run);
    }
    authorize();
    process.env.ANCHOR_RESEARCH_PROVIDERS_PAUSED='false';
    await assert.rejects(run,/isolation/);
    process.env.ANCHOR_RESEARCH_PROVIDERS_PAUSED='true';
    await assert.rejects(require('../utils/anchorResearchProviderPause').withResearchProviderScope(
      '13',run),/isolation/);
    await assert.rejects(require('../services/anchorTriggerEventResearchBudget').withResearchBudgetScope(
      { authorization:{} },run),/isolation/);
    await assert.rejects(execute(pool,subject,'a'.repeat(64)),/confirmation/);
    await assert.rejects(execute(pool,{...subject,tenantId:'13'},proposal.binding),/subject/);
    await assert.rejects(execute(pool,{...subject,email:'someone@other.test'},proposal.binding),/identity/);
    await assert.rejects(execute(pool,{...subject,firstName:'Different'},proposal.binding),/identity/);
    await assert.rejects(execute(pool,{...subject,approved:true},proposal.binding),/subject/);
    await assert.rejects(require('../utils/emailVerifier').verifyEmail(subject.email,{tenantId:'10'}),/anchor_research_provider_paused/);
    checkPaused();
    assert.equal(await count('api_usage_events'),0);
  });
  await t.test('deny stale approval, negative qualification, inactive evidence, ownership and spend violations before reserving', async()=>{
    await admin.query("UPDATE users SET active=false");
    await assert.rejects(run,/operator/);
    await admin.query("UPDATE users SET active=true");
    await admin.query("UPDATE knowledge_evidence SET metadata=metadata-'paigeEvidenceStatus'");
    await assert.rejects(run,/evidence/);
    await admin.query(`UPDATE knowledge_evidence SET metadata=metadata||'{"paigeEvidenceStatus":"verified"}'`);
    for(const [field,problem,fixed] of [['assigned_ao_id','4','NULL'],['do_not_contact','true','false'],
      ['last_contacted_at','now()','NULL'],['last_reply_at','now()','NULL'],
      ['ao_outreach_review_required','true','false'],['verified_at','now()', 'verifier_checked_at']]){
      await admin.query('UPDATE prospects SET '+field+'='+problem+' WHERE id=$1',[ids.prospectId]);
      await assert.rejects(run);
      await admin.query('UPDATE prospects SET '+field+'='+fixed+' WHERE id=$1',[ids.prospectId]);
    }
    const d=await persistDecision(admin,{...ids,disposition:'reject',decidedAt:iso(1000)});
    await assert.rejects(run,/qualification/);
    await admin.query('DELETE FROM acquisition_candidate_decisions WHERE id=$1',[d.id]);
    const newer=await persistDecision(admin,{tenantId:'10',candidateId:ids.candidateId,disposition:'reject',decidedAt:iso(1000)});
    await assert.rejects(run,/conflicting_decision/);
    await admin.query('DELETE FROM acquisition_candidate_decisions WHERE id=$1',[newer.id]);
    await admin.query("INSERT INTO acquisition_outbound_lifecycle(tenant_id,suppressed,email,state) VALUES('10',true,$1,'unsubscribe')",[subject.email]);
    await assert.rejects(run,/suppression/);
    await admin.query('DELETE FROM acquisition_outbound_lifecycle WHERE email=$1',[subject.email]);
    for(const patch of ['paused=true','daily_request_limit=0','monthly_request_limit=0','daily_usd_limit=0.25']){
      await admin.query("UPDATE api_spend_policies SET "+patch+" WHERE provider='bouncer'");
      await assert.rejects(run,/api_/);
      await admin.query("UPDATE api_spend_policies SET paused=false,daily_request_limit=20,monthly_request_limit=200,daily_usd_limit=NULL WHERE provider='bouncer'");
    }
    assert.equal(await count('api_usage_events'),0);
    assert.equal(await count('acquisition_outbound_events'),0);
  });
  await t.test('revocation after the durable claim blocks dispatch without releasing the credit',async()=>{
    const disarm = { async connect() {
      const client=await pool.connect();
      return {release:()=>client.release(),async query(sql,params){
        const r=await client.query(sql,params);
        if(sql==='COMMIT') delete process.env[variable];
        return r;
      }};
    }};
    assert.equal((await execute(disarm,subject,proposal.binding)).status,'stopped');
    assert.equal(await count("api_usage_events WHERE status='error'"),1);
    authorize();
    await assert.rejects(run,/already_reserved/);
    assert.equal(network.attempts(),0);
    await clearFixture();
  });
  await t.test('process death at the dispatch boundary leaves a non-replayable reservation',async()=>{
    const child = require('node:child_process').spawnSync(process.execPath,['-e',`
      require('./test/helpers/denyExternalProviders.cjs');
      const pool=new (require('pg').Pool)({connectionString:process.env.DATABASE_URL});
      globalThis.fetch=()=>process.exit(47);
      require('./services/emmettContactVerification').execute(pool,${JSON.stringify(subject)},'${proposal.binding}')
        .then(()=>process.exit(1)).catch(()=>process.exit(2));
    `],{timeout:15000,env:{...process.env,DATABASE_URL:url.href}});
    assert.equal(child.status,47);
    assert.equal(await count("api_usage_events WHERE status='reserved'"),1);
    assert.equal(await count("acquisition_outbound_events WHERE event_type='emmett_verification_claim'"),1);
    await assert.rejects(run,/already_reserved/);
    assert.equal(await fresh(),false);
    await clearFixture();
  });
  await t.test('wrong address, malformed response and negative verdict never renew the CRM',async()=>{
    for(const [raw,expected] of [
      [{email:'wrong@other.test',status:'deliverable'},'uncertain'],
      [{email:subject.email,status:['deliverable']},'uncertain'],
      [{email:subject.email,status:'unknown'},'uncertain'],
      [{email:subject.email,status:'undeliverable'},'rejected']]){
      let attempts=0;
      globalThis.fetch=async()=>{attempts++;return {ok:true,status:200,json:async()=>raw}};
      assert.equal((await run()).status,expected);
      await assert.rejects(run,/already_reserved/);
      assert.equal(attempts,1);
      assert.equal(await fresh(),false);
      await clearFixture();
    }
  });
  await t.test('suppression during transport cannot refresh the CRM or reopen the reservation',async()=>{
    let attempts=0;
    globalThis.fetch=async()=>{
      attempts++;
      await admin.query("INSERT INTO acquisition_outbound_lifecycle(tenant_id,suppressed,email,state) VALUES('10',true,$1,'unsubscribe')",[subject.email]);
      return {ok:true,status:200,json:async()=>({email:subject.email,status:'deliverable'})};
    };
    await assert.rejects(run,/suppression/);
    assert.equal(await count("api_usage_events WHERE status='reserved'"),1);
    assert.equal(await count('verifier_call_log'),0);
    assert.equal(await fresh(),false);
    await assert.rejects(run,/already_reserved/);
    assert.equal(attempts,1);
    await admin.query('DELETE FROM acquisition_outbound_lifecycle WHERE email=$1',[subject.email]);
    await clearFixture();
  });
  await t.test('concurrent requests see committed reservation and restart cannot replay an uncertain HTTP attempt', async()=>{
    let transportChecked=false;
    globalThis.fetch=async (url,opts)=>{
      calls++; checkPaused();
      assert.equal(new URL(url).origin+new URL(url).pathname,BOUNCER_VERIFY_URL);
      assert.equal(new URL(url).searchParams.get('email'),subject.email);
      assert.equal(opts.redirect,'error');
      assert.equal(await count("api_usage_events WHERE status='reserved'"),1);
      transportChecked=true;
      throw Error('connection lost');
    };
    const results=await Promise.allSettled([run(),run(),run()]);
    assert.equal(results.filter(x=>x.status==='fulfilled').length,1);
    assert.equal(results.find(x=>x.status==='fulfilled').value.status,'uncertain');
    assert.equal(calls,1);
    assert.equal(transportChecked,true);
    assert.equal((await admin.query('SELECT status FROM api_usage_events')).rows[0].status,'uncertain');
    assert.equal(await fresh(),false);
    await pool.end(); pool=open();
    authorize({approvalRef:'renewed'});
    await assert.rejects(run,/already_reserved/);
    assert.equal(calls,1);
  });
  await t.test('valid verification updates only the existing contact and survives restart',async()=>{
    await clearFixture(); authorize();
    globalThis.fetch=async()=>{calls++;return {status:200,ok:true,json:async()=>({email:subject.email,status:'deliverable'})}};
    const old=await count('acquisition_outbound_items');
    const result=await run();
    assert.equal(result.status,'verified');
    assert.equal(await fresh(),true);
    assert.equal(await count('verifier_call_log'),1);
    assert.equal(await count("api_usage_events WHERE status='ok' AND provider='bouncer' AND tenant_id=10 AND usage->>'creditsReserved'='1'"),1);
    assert.equal(await count('acquisition_outbound_items'),old);
    await pool.end(); pool=open();
    await assert.rejects(run,/already_reserved/);
    assert.equal(calls,2);
    checkPaused();
    assert.equal(network.attempts(),0);
  });
});
