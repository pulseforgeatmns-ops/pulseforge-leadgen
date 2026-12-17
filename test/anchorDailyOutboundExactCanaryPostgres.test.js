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
