'use strict';
const test = require('node:test');
const assert = require('node:assert/strict');
const network = require('./helpers/denyExternalProviders.cjs');
const {Pool} = require('pg');
const {startDisposablePostgres} = require('./helpers/disposablePostgres');
const {schema, now, boundary} = require('../scripts/qualification006g/continuity.cjs');
const {insertBrevoEvent} = require('../utils/brevoEvents');
const {buildInboxSnapshot} = require('../services/emmettOutboundSnapshot');
const {evaluateGovernor} = require('../packages/emmett-outbound');
const {loadBestCrmProspectForMissionBoundKey} = require('../packages/max/workspace/MissionBoundCrmResolver');
const {evaluateEmailVerificationFreshness} = require('../utils/emailVerificationFreshness');
const {refreshEmailVerificationIfStale} = require('../services/emailVerificationRefresh');

async function fixture(t) {
  const pg = await startDisposablePostgres('signals-');
  const url = new URL(pg.connectionString);
  assert.equal(url.hostname, '127.0.0.1');
  const owner = new Pool({connectionString:url.href});
  url.username = 'signal_test';
  const pool = new Pool({connectionString:url.href});
  t.after(async () => {
    await pool.end();
    await owner.end();
    await pg.stop();
    assert.equal(network.attempts(),0);
  });
  await owner.query(`${schema}
    CREATE ROLE signal_test LOGIN;
    GRANT SELECT ON clients,prospects,companies,email_events,agent_log TO signal_test;`);
  assert.equal((await pool.query('SELECT current_user')).rows[0].current_user,'signal_test');
  return {owner,pool};
}

test('006G restricted Brevo lifecycle, source preservation, operational limits and unresolved risk',async t=>{
  const {owner,pool} = await fixture(t);
  await owner.query(`
    CREATE TYPE open_source AS ENUM ('unknown','human','proxy');
    ALTER TABLE email_events ADD event_id text UNIQUE, ADD prospect_id text,
      ADD sending_domain text, ADD subject_line text, ADD sequence text, ADD step int,
      ADD open_source open_source, ADD open_source_reason text,
      ADD open_source_classified_at timestamptz, ADD user_agent text, ADD ip_address text,
      ADD sender_identity_reason text;
    GRANT INSERT,UPDATE ON email_events TO signal_test;
    GRANT USAGE ON email_events_id_seq TO signal_test;`);
  // As in the release mapper fixture, isolate unrelated bootstrap, correlation
  // and notification interfaces. Execute all event writes and collision checks.
  const db = {async query(sql,args) {
    if (/INSERT INTO email_events|SELECT 1 FROM email_events WHERE event_id/i.test(sql))
      return pool.query(sql,args);
    return {rows:[],rowCount:0};
  }};
  const event = (event,messageId='m',email='a@example.test',client_id=10) =>
    insertBrevoEvent({event_id:'shared',event,messageId,email,client_id,date:new Date().toISOString()},db);
  const snapshot = id => buildInboxSnapshot(id || 10,{pool,strictReadOnly:true,skipEnsure:true,authentication:{smtp:true,spf:true,dkim:true,dmarc:true}});
  const counts = async (expected,id) => {
    const {uniqueSends,providerAccepted,delivered} = (await snapshot(id)).lifecycle;
    assert.deepEqual([uniqueSends,providerAccepted,delivered],expected);
  };
  assert.ok((await event('request','m',' A@EXAMPLE.test ')).inserted);
  assert.ok((await event('delivered')).inserted);
  assert.ok((await event('delivered')).duplicate);
  await counts([1,1,1]);
  assert.ok((await event('delivered','other')).inserted);
  await counts([2,1,2]);
  assert.ok((await event('request','other')).inserted);
  assert.ok((await event('delivered','m','b@example.test')).inserted);
  assert.ok((await event('delivered','m','a@example.test',11)).inserted);
  await counts([1,0,1],11);
  await counts([3,2,3]);
  assert.equal((await owner.query('SELECT id FROM email_events')).rowCount,6);
  await owner.query(`
    INSERT INTO email_events(client_id,brevo_message_id,recipient_email,event_type,event_at,sender_identity_status)
      VALUES(10,'expired','a@example.test','sent',now()-interval '9 days','match'),
            (10,'wrong','a@example.test','sent',now(),'mismatch');
    INSERT INTO agent_log SELECT 10,'emmett','email_sent',now() FROM generate_series(1,4);
    INSERT INTO agent_log VALUES(10,'emmett','email_sent',now()-interval '1 day');`);
  await counts([3,2,3]);
  const volume = await snapshot();
  assert.deepEqual([volume.inboxAgeDays,volume.sentToday,volume.sentYesterday],[9,4,1]);
  assert.equal(evaluateGovernor(volume,{score:95},{recommended:10}).slowCap,6);
  assert.equal((await event('request','no-recipient',' ')).reason,'missing_email_or_event_type');
  assert.ok((await insertBrevoEvent({event:'request',client_id:10,email:'a@example.test',uuid:'callback'},db)).inserted);
  await owner.query(`INSERT INTO email_events(client_id,brevo_message_id,recipient_email,event_type)
    VALUES (10,'lost',null,'delivered'),(10,null,'a@example.test','hard_bounce')`);
  const risk = await snapshot();
  assert.equal(risk.governorEmergency,true);
  assert.equal(evaluateGovernor(risk,{score:95},{recommended:10}).halt,true);
  await owner.query(`INSERT INTO email_events(client_id,brevo_message_id,recipient_email,event_type)
    SELECT 10,'m',' A@example.test ',kind FROM unnest(ARRAY['sent','delivered','deferred','blocked',
      'hard_bounce','soft_bounce','opened','reply','complaint']) kind CROSS JOIN generate_series(1,2)`);
  const s = await snapshot();
  assert.equal((await owner.query('SELECT id FROM email_events')).rowCount,29);
  assert.deepEqual(s.lifecycle,{uniqueSends:3,providerAccepted:2,delivered:3,deferred:1,blocked:1,
    hardBounces:1,softBounces:1,uniqueOpens:1,uniqueClicks:0,uniqueReplies:1,complaints:1,
    missingProviderIdEvents:2,missingRecipientEvents:1});
  for(const rate of [s.openRate,s.replyRate,s.bounceRate,s.complaintRate]) assert.equal(rate,1/3);
});

test('006G CRM precedence, bounded refresh and truthful refusals',async t=>{
  const {owner,pool} = await fixture(t);
  const read = (missionBoundKey='target',db=pool) =>
    loadBestCrmProspectForMissionBoundKey({pool:db,clientId:10,missionBoundKey});
  const check = async code => {
    const freshness = evaluateEmailVerificationFreshness(await read(),{now});
    assert.equal(freshness.code,code);
    assert.equal(freshness.eligible,code===null);
  };
  assert.equal(await read('foreign'),null);
  await check('verification_timestamp_missing');
  const columns = ['email_verified_at','verification_checked_at','bouncer_verified_at','verified_at','verifier_checked_at'];
  await owner.query(`ALTER TABLE prospects ${columns.map(k=>'ADD '+k+' timestamptz').join(',')};
    CREATE TABLE acquisition_candidate_decisions(tenant_id text,candidate_id text,prospect_id text,
      disposition text,decided_at timestamptz);
    GRANT SELECT ON acquisition_candidate_decisions TO signal_test;
    GRANT UPDATE(email_verified,email_status,email_verification_method,verified_at,
      verifier_checked_at,acquisition_metadata) ON prospects TO signal_test;`);
  const set = (fields,...args) => owner.query("UPDATE prospects SET "+fields+" WHERE id='target'",args);
  await set(columns.map(k=>k+'=$1').join(','),new Date(now));
  for(const key of columns) {
    for(const [ms,code] of [[boundary,null],[boundary-1,'verification_stale'],[now+1,'verification_timestamp_future']]) {
      await set(key+'=$1',new Date(ms));
      await check(code);
    }
    await set(key+'=NULL');
  }
  await check('verification_timestamp_missing');
  await set('verified_at=$1,email_verification_method=NULL',new Date(now));
  await check('bouncer_provenance_missing');
  await set("email_verification_method='mx_only'");
  await check('mx_only_not_bouncer');
  await set("email_verification_method='bouncer',email_verified=false");
  await check('verification_rejected');
  await set('email_verified=true,verified_at=$1,verifier_checked_at=$2',new Date(boundary-1),new Date(now));
  await check('verification_stale');
  const crm = await read();
  const rows = async () => (await owner.query('SELECT xmin::text,* FROM prospects ORDER BY id')).rows;
  const before = await rows();
  const refresh = row => refreshEmailVerificationIfStale(pool,row,{now,tenantId:10});
  let result;
  const stub = t.mock.method(require('../utils/emailVerifier'),'verifyEmail',async()=>result);
  await owner.query("INSERT INTO acquisition_candidate_decisions VALUES ('10',null,'target','reject',now())");
  assert.equal((await refresh(crm)).code,'qualification_rejected');
  assert.equal(stub.mock.callCount(),0);
  await owner.query("INSERT INTO acquisition_candidate_decisions VALUES ('10',null,'target','accept',now()+interval '1 second')");
  for(result of [{valid:false,vendor:'bouncer'},{valid:true,vendor:'mx'}]) {
    assert.equal((await refresh(crm)).accepted,false);
    assert.deepEqual(await rows(),before);
  }
  result = {valid:true,vendor:'bouncer',status:'valid'};
  for(const prospect_id of ['missing','foreign']) {
    const refusal = await refresh({...crm,prospect_id});
    assert.equal(refusal.reason,'verification_update_not_applied');
    assert.equal(refusal.accepted,false);
    assert.equal(refusal.freshness.eligible,false);
    assert.deepEqual(await rows(),before);
  }
  assert.equal(stub.mock.callCount(),4);
  t.mock.timers.enable({apis:['Date'],now});
  const success = await refresh(crm);
  t.mock.timers.reset();
  assert.equal(success.accepted,true);
  assert.equal(stub.mock.callCount(),5);
  const [foreign,target] = await rows();
  assert.deepEqual(foreign,before[0]);
  assert.equal(target.do_not_contact,before[1].do_not_contact);
  assert.equal(target.verified_at.getTime(),now);
  assert.equal(target.verifier_checked_at.getTime(),now);
  assert.equal(Date.parse(target.acquisition_metadata.bouncer_verified_at),now);
  const independent = await read('target',owner);
  assert.equal(evaluateEmailVerificationFreshness(independent,{now}).eligible,true);
  assert.equal(Date.parse(independent.verified_at),now);
  assert.equal(Date.parse(independent.verifier_checked_at),now);
});
