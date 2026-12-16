'use strict';
const assert = require('node:assert/strict');

exports.max = async function max(app, owner, password) {
  const path = '/api/v1/max/decisions/';
  const {rows:[{id}]} = await owner.query(`INSERT INTO prospects(client_id,assigned_ao_id,status)
    VALUES(10,73,'cold') RETURNING id`);
  const {rows:[exp]} = await owner.query(`INSERT INTO max_open_expectations
    (client_id,prospect_id,ao_id,expectation_type,expected_window,status)
    VALUES(10,$1,73,'inbound_call','{"ends_at":"2026-09-01T00:00:00Z"}','OVERDUE') RETURNING *`,[id]);
  const body = JSON.stringify({trigger_type:'EXPECTATION_OVERDUE',payload:{expectation_id:exp.id,prospect_id:id}});
  assert.notEqual((await app.request(path+'evaluate',{},body)).status,200);
  await owner.query(`INSERT INTO users(id,name,email,role,client_id,password_hash,active,email_verified)
    SELECT 973,'Manager','manager@example.test','manager',10,password_hash,true,true FROM users WHERE id=73`);
  let decision;
  for (const email of ['runtime@example.test','manager@example.test']) {
    const login = await app.request('/login',{'content-type':'application/x-www-form-urlencoded'},
      new URLSearchParams({email,password}).toString());
    const headers = {cookie:login.headers['set-cookie'][0].split(';')[0],'content-type':'application/json'};
    const evaluate = () => app.request(path+'evaluate',headers,body);
    if (!decision) {
      await owner.query(`ALTER TABLE max_operational_decisions ADD CONSTRAINT synthetic_interrupt
        CHECK (client_id <> 10) NOT VALID`);
      try {
        assert.equal((await evaluate()).status,500);
        assert.equal((await owner.query('SELECT FROM max_operational_decisions WHERE subject_id=$1',[exp.id])).rowCount,0);
      } finally {
        await owner.query('ALTER TABLE max_operational_decisions DROP CONSTRAINT synthetic_interrupt');
      }
    }
    const response = await evaluate();
    assert.equal(response.status,200,response.text);
    const result = JSON.parse(response.text);
    assert.equal(result.execution_status,'EXECUTED',response.text);
    if (decision) assert.equal(result.decision_id,decision);
    decision = result.decision_id;
    const receipt = await app.request(path+decision+'/receipt',headers);
    assert.equal(receipt.status,200,receipt.text);
    assert.equal(JSON.parse(receipt.text).decision.execution_status,'EXECUTED');
    assert.equal((await app.request(path+'evaluate?client_id=11',headers,body)).status,403);
    assert.equal((await app.request(path+decision+'/receipt?client_id=11',headers)).status,403);
    if (email.startsWith('runtime')) {
      const {rows:[open]} = await owner.query(`INSERT INTO max_open_expectations
        (client_id,prospect_id,ao_id,expectation_type,expected_window,status)
        VALUES(10,$1,73,'inbound_call','{"ends_at":"2099-09-01T00:00:00Z"}','OPEN') RETURNING id`,[id]);
      const noop = await app.request(path+'evaluate',headers,body.replace(exp.id,open.id).replace('OVERDUE','OPEN'));
      assert.equal(JSON.parse(noop.text).execution_status,'NO_ACTION_RECORDED',noop.text);
      for (const table of ['max_operational_action_intents','max_ao_follow_up_tasks','max_attention_items']) {
        const {rows:[other]} = await owner.query(`INSERT INTO max_open_expectations
          (client_id,prospect_id,ao_id,expectation_type,expected_window,status)
          SELECT client_id,prospect_id,ao_id,expectation_type,expected_window,status
          FROM max_open_expectations WHERE id=$1 RETURNING id`,[exp.id]);
        const submit = () => app.request(path+'evaluate',headers,body.replace(exp.id,other.id));
        await owner.query(`ALTER TABLE ${table} ADD CONSTRAINT synthetic_interrupt CHECK (client_id <> 10) NOT VALID`);
        try {
          assert.equal((await submit()).status,500);
          assert.equal((await owner.query('SELECT FROM max_operational_decisions WHERE subject_id=$1',[other.id])).rowCount,0);
          assert.equal((await owner.query('SELECT FROM max_ao_follow_up_tasks WHERE expectation_id=$1',[other.id])).rowCount,0);
        } finally {
          await owner.query(`ALTER TABLE ${table} DROP CONSTRAINT synthetic_interrupt`);
        }
        const pair = await Promise.all([submit(),submit()]);
        const [a,b] = pair.map(r => { assert.equal(r.status,200,r.text); return JSON.parse(r.text); });
        assert.equal(a.decision_id,b.decision_id);
        assert.notEqual(a.duplicate,b.duplicate);
        assert.equal(a.execution_status,'EXECUTED');
        for (const rel of ['max_operational_action_intents','max_ao_follow_up_tasks','max_attention_items']) {
          const key = rel === 'max_attention_items' ? 'source_decision_id' : 'decision_id';
          assert.equal((await owner.query(`SELECT FROM ${rel} WHERE ${key}=$1`,[a.decision_id])).rowCount,1);
        }
        if (table === 'max_operational_action_intents') {
          await owner.query('DELETE FROM max_operational_action_intents WHERE decision_id=$1',[a.decision_id]);
          assert.equal((await submit()).status,409);
          assert.equal((await app.request(path+a.decision_id+'/receipt',headers)).status,409);
          assert.equal((await owner.query('SELECT FROM max_ao_follow_up_tasks WHERE expectation_id=$1',[other.id])).rowCount,1);
        }
      }
    }
    if (email.startsWith('manager')) {
      await owner.query("UPDATE users SET active=false WHERE id=973");
      assert.equal((await evaluate()).status,403);
      await owner.query("UPDATE users SET active=true,role='viewer' WHERE id=973");
      assert.equal((await evaluate()).status,403);
    }
  }
  assert.equal((await owner.query('SELECT FROM max_attention_items WHERE source_decision_id=$1 AND client_id=10',[decision])).rowCount,1);
  for (const table of ['max_operational_action_intents','max_ao_follow_up_tasks']) {
    assert.equal((await owner.query('SELECT FROM '+table+' WHERE decision_id=$1 AND client_id=10',[decision])).rowCount,1);
  }
};

exports.providers = async function providers(t, owner, runtime) {
  require('./denyExternalProviders.cjs');
  const db = require('../../db');
  assert.equal(db.options.connectionString, runtime.options.connectionString);
  await require('../../utils/runtimeSchema').prepareRuntime(db);
  const axios = require('axios');
  const original = axios.defaults.adapter;
  let fail = false;
  let attempts = 0;
  axios.defaults.adapter = async config => {
    attempts++;
    const response = {status:fail===429 ? 429 : fail ? 503 : 200, data:{status:fail ? 'UNKNOWN_ERROR':'OK',results:[],
      result:{}, places:[]}};
    if (fail && !config.validateStatus(503)) throw Object.assign(Error('synthetic unavailable'),{response});
    if (config.url.includes('hunter.io')) response.data = {data:{emails:[{
      value:'operator@fixture.example',type:'personal',confidence:95,phone_number:'5550101'}]}};
    if (config.url.includes('prospeo.io')) response.data = {results:[{person:{
      first_name:'Synthetic',last_name:'Owner',job_title:'Owner',email:'owner@fixture.example'}}]};
    return response;
  };
  const spend = require('../../utils/apiSpendControl');
  try {
    await spend.updateApiPolicy('google_places',{paused:true},{db:owner});
    await assert.rejects(require('../../utils/placesApi').geocodeAddress({address:'local',apiKey:'synthetic'},{db}),
      {code:'api_provider_paused'});
    assert.equal(attempts,0);
    for (const provider of ['google_places','hunter']) {
      await spend.updateApiPolicy(provider,{paused:false,daily_request_limit:100,monthly_request_limit:200},{db:owner});
    }
    for (const fn of ['legacyTextSearch','legacyPlaceDetails','v1SearchText','v1PlaceDetails','geocodeAddress']) {
      await t.test('005W '+fn,async () => {
        const api = require('../../utils/placesApi');
        const attribution = require('../../utils/placesCostAttribution');
        const call = () => attribution.withPlacesContext({caller:'Synthetic',feature:'Discovery',
          tenantId:1,missionId:'w-'+fn},()=>api[fn]({query:'local',placeId:'local',fields:['name'],
          address:'local',body:{textQuery:'local'},apiKey:'synthetic',useCache:false},
        {db,strictAttribution:true}));
        const before = attempts;
        for (fail of [false,true,false]) {
          if (fail && fn.startsWith('legacy')) await assert.rejects(call(), /synthetic unavailable/);
          else assert.equal((await call()).ok,!fail);
        }
        assert.equal(attempts-before,3);
        const rows = async (table,field) => (await owner.query('SELECT '+field+' AS value FROM '+table+
          ' WHERE mission_id=$1 ORDER BY created_at',['w-'+fn])).rows.map(r=>r.value);
        assert.deepEqual(await rows('api_usage_events','status'),['ok',fn.startsWith('legacy') ? 'uncertain' : 'error','ok']);
        assert.deepEqual(await rows('places_api_requests','http_status'),[200,503,200]);
      });
    }
    await spend.updateApiPolicy('google_places',{daily_request_limit:1},{db:owner});
    const prior = attempts;
    await assert.rejects(require('../../utils/placesApi').geocodeAddress({address:'local',apiKey:'synthetic'},{db}),
      {code:'api_daily_request_limit'});
    assert.equal(attempts,prior);
    await t.test('005W Prospeo quota and method audit',async () => {
      const leadgen = require('../../leadgen');
      fail = true;
      assert.equal(await leadgen.enrichWithProspeo('fixture.example'),null);
      fail = false;
      const result = await leadgen.runEnrichmentChain('fixture.example','owner',{clientId:1});
      assert.equal(result.email,'owner@fixture.example');
      assert.equal((await owner.query("SELECT count FROM api_usage WHERE api='prospeo'")).rows[0].count,2);
      assert.equal((await owner.query("SELECT FROM agent_log WHERE action='email_enrichment_method' AND payload->>'method'='prospeo'")).rowCount,1);
    });
    await t.test('005X atomic promotion, interruptions and prior evidence recovery',async () => {
      const {promoteRecord} = require('../../scripts/promoteUnenriched');
      const {rows:[record]} = await db.query(`INSERT INTO scout_unenriched
        (client_id,company,website_url,domain,vertical,location,source)
        VALUES(1,'Synthetic Tools','https://fixture.example','fixture.example','cleaning','Nashua, NH','scout') RETURNING *`);
      const options = {db,loadClientConfig:async()=>({id:1}),verify:async()=>({
        emailVerified:true,emailVerificationMethod:'bouncer',emailStatus:'valid',doNotContact:false,
        verifiedAt:new Date(),verifierCheckedAt:new Date()})};
      const before = attempts;
      for (const changed of [{client_id:2},{company:'wrong'}])
        assert.equal((await promoteRecord({...record,...changed},options)).reason,'source_unavailable');
      assert.equal(attempts,before);
      const stale = {...options,enrich:async()=>{
        await owner.query("UPDATE scout_unenriched SET company='Changed' WHERE id=$1",[record.id]);
        return {email:'owner@fixture.example',source:['prospeo']};
      }};
      await assert.rejects(promoteRecord(record,stale),/promotion_source_changed/);
      await owner.query('UPDATE scout_unenriched SET company=$2 WHERE id=$1',[record.id,record.company]);
      const count = async () => (await db.query("SELECT FROM prospects WHERE client_id=1 AND email='owner@fixture.example'")).rowCount;
      for (const [table,rule] of [['prospects',"email <> 'owner@fixture.example'"],['scout_unenriched',"notes NOT LIKE '%queue_terminal%'"]]) {
        await owner.query(`ALTER TABLE ${table} ADD CONSTRAINT synthetic_interrupt CHECK (${rule}) NOT VALID`);
        try {
          await assert.rejects(promoteRecord(record,options),{code:'23514'});
          assert.equal(await count(),0);
          assert.equal((await db.query('SELECT notes FROM scout_unenriched WHERE id=$1',[record.id])).rows[0].notes,record.notes);
        } finally { await owner.query(`ALTER TABLE ${table} DROP CONSTRAINT synthetic_interrupt`); }
      }
      assert.equal((await owner.query("SELECT count FROM api_usage WHERE api='prospeo'")).rows[0].count,4);
      const pair = await Promise.all([promoteRecord(record,options),promoteRecord(record,options)]);
      assert.equal(pair.filter(r=>r.promoted).length,1,JSON.stringify(pair));
      assert.equal(pair.filter(r=>r.reason==='promotion_busy').length,1);
      assert.equal(await count(),1);
      const id = pair.find(r=>r.promoted).prospectId;
      const eligibility = require('../../scoutUnenrichedEnrichmentAgent')._test.ENRICHMENT_ELIGIBILITY_SQL;
      assert.equal((await db.query(`SELECT (${eligibility}) AS state FROM scout_unenriched WHERE id=$1 AND $4::int>0`,
        [record.id,3,1,1,null])).rows[0].state,'terminal_excluded');
      const after = attempts;
      assert.equal((await promoteRecord(record,options)).reason,'source_unavailable');
      await assert.rejects(db.query('DELETE FROM scout_unenriched WHERE id=$1',[record.id]),{code:'42501'});
      await owner.query('UPDATE scout_unenriched SET notes=$2 WHERE id=$1',[record.id,record.notes]);
      await owner.query('UPDATE prospects SET do_not_contact=true WHERE id=$1',[id]);
      await assert.rejects(promoteRecord(record,options),/ambiguous_prior_promotion/);
      await owner.query('UPDATE prospects SET do_not_contact=false WHERE id=$1',[id]);
      assert.equal((await promoteRecord(record,options)).prospectId,id);
      assert.equal(attempts,after);
      const {rows:[again]} = await db.query(`INSERT INTO scout_unenriched(client_id,company,website_url,domain,vertical,location,source)
        SELECT client_id,company,website_url,domain,vertical,location,source FROM scout_unenriched WHERE id=$1 RETURNING *`,[record.id]);
      assert.equal((await promoteRecord(again,options)).prospectId,id);
      assert.equal(await count(),1);
      assert.equal((await db.query("SELECT FROM scout_unenriched WHERE id=ANY($1) AND notes LIKE '%queue_terminal:%canonical_promotion%'",[[record.id,again.id]])).rowCount,2);
    });
    await t.test('005W scheduled Scout failure, retry and audit',async () => {
      const worker = require('../../scoutUnenrichedEnrichmentAgent');
      const {rows:[row]} = await db.query(`INSERT INTO scout_unenriched(client_id,company,domain,vertical,source,last_attempt_at)
        VALUES(1,'Worker','worker.example','cleaning','scout',now()-interval '30 days') RETURNING id`);
      for (const failed of [true,false]) {
        const summary = await worker.run({clientId:1,db,limit:1,promote:async record => {
          assert.equal(record.id,row.id);
          if (failed) throw Error('synthetic failure');
          return {promoted:false,reason:'email_unresolved'};
        }});
        assert.equal(summary.considered,1);
        assert.equal(summary.failed,Number(failed));
        await owner.query("UPDATE scout_unenriched SET last_attempt_at=now()-interval '30 days' WHERE id=$1",[row.id]);
      }
      assert.equal((await db.query("SELECT FROM agent_log WHERE action='retry_unenriched' AND client_id=1")).rowCount,2);
    });
    await t.test('005W Hunter CRM and audit',async () => {
      const {rows:[row]} = await owner.query(`WITH c AS (INSERT INTO companies(client_id,domain,name)
        VALUES(1,'fixture.example','Synthetic') RETURNING id)
        INSERT INTO prospects(client_id,company_id,created_at) SELECT 1,id,now() FROM c RETURNING id`);
      const agent = require('../../enrichProspects');
      for (fail of [true,false]) await agent.run({clientId:1});
      assert.equal((await owner.query('SELECT phone FROM prospects WHERE id=$1',[row.id])).rows[0].phone,'5550101');
      assert.deepEqual((await owner.query('SELECT status FROM agent_log WHERE prospect_id=$1 ORDER BY id',[row.id])).rows.map(r=>r.status),['failed','success']);
    });
    await t.test('005X Hunter alternate caller, rate limiting and budget refusal',async()=>{
      const {resolveAlternateContacts} = require('../../services/sameCompanyContactRecovery')._test;
      const empty = async()=>({status:'ok',contacts:[]});
      const call = ()=>resolveAlternateContacts({domain:'fixture.example',sources:{website:empty,prospeo:empty}});
      const policy = values=>spend.updateApiPolicy('hunter',values,{db:owner});
      await policy({paused:false,daily_request_limit:100,monthly_request_limit:1000});
      fail=429;
      try { assert.equal((await call()).sourceStatus.hunter,'error'); } finally { fail=false; }
      assert.equal((await call()).contacts[0].email,'operator@fixture.example');
      const before = attempts;
      for(const limits of [{paused:true},{paused:false,daily_request_limit:1}]) {
        await policy(limits);
        assert.equal((await call()).sourceStatus.hunter,'error');
        assert.equal(attempts,before);
      }
      assert.deepEqual((await owner.query("SELECT status,http_status FROM api_usage_events WHERE agent_name='same_company_recovery' ORDER BY created_at")).rows,
        [{status:'error',http_status:429},{status:'ok',http_status:200}]);
      await policy({daily_request_limit:100});
      const leadgen = require('../../leadgen');
      fail=true;
      assert.equal(await leadgen.enrichWithHunter('fixture.example'),null);
      fail=false;
      assert.ok(await leadgen.enrichWithHunter('fixture.example'));
    });
    await t.test('005X Prospeo 429, retry, open breaker and Hunter fallback audit',async()=>{
      const leadgen = require('../../leadgen');
      const before = attempts;
      const quota = async ()=>(await owner.query("SELECT count FROM api_usage WHERE api='prospeo' AND day=current_date")).rows[0].count;
      const initial = await quota();
      const adapter = axios.defaults.adapter;
      axios.defaults.adapter = async config=>{
        fail=attempts===before ? 429 : false;
        return adapter(config);
      };
      try {
        assert.equal((await leadgen.enrichWithProspeo('fixture.example')).email,'owner@fixture.example');
      } finally { axios.defaults.adapter=adapter; fail=false; }
      assert.equal(attempts-before,2);
      assert.equal(await quota(),initial+1);
      assert.equal((await owner.query("SELECT FROM agent_log WHERE action='prospeo_rate_limited' AND status='skipped'")).rowCount,1);
      assert.equal(await leadgen.enrichWithProspeo('fixture.example'),null);
      assert.equal(attempts-before,2);
      assert.equal((await leadgen.runEnrichmentChain('fixture.example','owner',{clientId:1})).email,'operator@fixture.example');
      assert.equal(attempts-before,3);
      assert.equal((await owner.query("SELECT FROM agent_log WHERE action='email_enrichment_method' AND payload->>'method'='hunter'")).rowCount,1);
    });
    await t.test('005X tiered website failure to verified company and queue resolution',async()=>{
      const {rows:[row]} = await owner.query(`WITH c AS (INSERT INTO companies(client_id,domain,name)
        VALUES(1,'syntheticlaw.example','Synthetic Law') RETURNING id)
        INSERT INTO prospects(client_id,company_id,first_name,last_name) SELECT 1,id,'Jane','Lewis' FROM c
        RETURNING *,id AS prospect_id`);
      const agent = require('../../tieredEnrichmentAgent');
      const previous=global.fetch;
      global.fetch=async url=>{ assert.match(url,/robots.txt$/); return new Response(''); };
      process.env.BOUNCER_ENABLED='true';
      process.env.BOUNCER_API_KEY='synthetic';
      try {
        for(const valid of [false,true]) {
          const {outcomes:[outcome]}=await agent.run({clientId:1,prospectIds:[row.id],
            fetchDelayMs:0,fetchPage:async url=>({url,ok:true,status:200,text:'<html><p>Personal injury attorney Jane Lewis jane@syntheticlaw.example</p></html>'}),
            verifyEmail:async()=>({valid,status:valid?'valid':'invalid',method:'bouncer'})});
          assert.equal(outcome.resolved,valid,JSON.stringify(outcome));
          assert.equal((await owner.query('SELECT status FROM enrichment_manual_queue WHERE prospect_id=$1',[row.id])).rows[0].status,valid?'resolved':'open');
        }
        assert.equal((await agent.run({clientId:1,prospectIds:[row.id]})).summary.attempted,0);
        assert.equal((await owner.query("SELECT FROM agent_log WHERE action='tiered_enrichment_run' AND client_id=1")).rowCount,3);
        assert.equal((await owner.query("SELECT FROM prospects WHERE id=$1 AND email_verified AND email_verification_method='bouncer'",[row.id])).rowCount,1);
        assert.equal((await owner.query("SELECT practice_area FROM companies WHERE id=$1",[row.company_id])).rows[0].practice_area,'personal injury');
      } finally { global.fetch=previous; delete process.env.BOUNCER_API_KEY; delete process.env.BOUNCER_ENABLED; }
    });
    await t.test('005W manual queue retry',async () => {
      const {rows:[row]} = await owner.query('INSERT INTO prospects(client_id) VALUES(1) RETURNING id AS prospect_id,client_id');
      const agent = require('../../tieredEnrichmentAgent');
      for (let i=0;i<2;i++) await agent._test.processProspect({...row,company_name:'Fixture'},{bucketAOnly:true});
      assert.equal((await owner.query("SELECT FROM enrichment_manual_queue WHERE prospect_id=$1 AND status='open'",[row.prospect_id])).rowCount,1);
    });
  } finally {
    axios.defaults.adapter = original;
    await db.end();
  }
};
