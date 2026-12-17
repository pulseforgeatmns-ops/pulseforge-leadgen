'use strict';
const test = require('node:test');
const assert = require('node:assert/strict');
const network = require('./helpers/denyExternalProviders.cjs');
const { startDisposablePostgres } = require('./helpers/disposablePostgres');
const { createTrackedPostgresPool, closePostgresPool, closePostgresFixture } = require('./helpers/closePostgresPool');
const { persistBrevoWebhook } = require('../utils/brevoEvents');
const { messageLifecycle } = require('../services/emmettOutboundSnapshot');

test('authenticated Brevo receipt persistence under restricted runtime grants', async t => {
  const server = await startDisposablePostgres('emmett-callback-');
  const owner = createTrackedPostgresPool({ connectionString:server.connectionString });
  t.after(() => closePostgresFixture(owner, server));
  await require('../services/acquisitionMissionOutboundPersistence').ensureOutboundExecutionSchema(owner);
  await owner.query(`
    CREATE TABLE clients(id int PRIMARY KEY, sending_domain text);
    INSERT INTO clients VALUES (10,'sender.test'),(11,'sender.test');
    CREATE TABLE prospects(id int PRIMARY KEY,client_id int,email text,vertical text);
    INSERT INTO prospects VALUES (15,10,'buyer@example.test','office'),(25,11,'buyer@example.test','office');
    CREATE TABLE agent_log(agent_name text,action text,prospect_id int,payload jsonb,status text,ran_at timestamptz,client_id int);
    CREATE TABLE acquisition_outbound_items(tenant_id text,candidate_id text,prospect_id text,
      provider_message_id text,email text,status text);
    CREATE TABLE email_events(id bigserial PRIMARY KEY,event_id text UNIQUE,client_id int,
      prospect_id int REFERENCES prospects(id),sending_domain text,recipient_email text,
      event_type text,subject_line text,sequence text,step int,brevo_message_id text,
      raw_payload jsonb,event_at timestamptz);
    INSERT INTO acquisition_mission_outbound_executions
      (id,mission_id,tenant_id,prospect_id,prepared_artifact_revision,provider_message_id,
        status,execution_identity,payload)
      SELECT 'exec-'||k,'mission-'||k,tenant,'candidate-'||k,'rev-'||k,'<'||k||'>','sent',
        'identity-'||k,'{"email":"buyer@example.test","subject":"Approved"}'::jsonb
      FROM (VALUES ('A','10'),('B','10'),('C','11')) v(k,tenant);
    INSERT INTO acquisition_outbound_items SELECT tenant_id,prospect_id,
      CASE tenant_id WHEN '10' THEN '15' ELSE '25' END,provider_message_id,payload->>'email',status
      FROM acquisition_mission_outbound_executions;
    CREATE ROLE webhook_runtime LOGIN;
    GRANT USAGE ON SCHEMA public TO webhook_runtime;
    GRANT SELECT ON ALL TABLES IN SCHEMA public TO webhook_runtime;
    GRANT SELECT,USAGE ON ALL SEQUENCES IN SCHEMA public TO webhook_runtime;
    GRANT INSERT ON acquisition_mission_provider_events TO webhook_runtime;
    GRANT INSERT,UPDATE ON email_events,agent_log TO webhook_runtime;`);
  await require('../utils/openSignalGate').ensureOpenSignalSchema(owner);
  await require('../utils/emailEventIdentitySchema').ensureSenderIdentityEventSchema(owner);
  t.mock.method(require('../utils/runtimeSchema'),'managedSchema',()=>true);
  const url = new URL(server.connectionString);
  url.username = 'webhook_runtime';
  const pool = createTrackedPostgresPool({connectionString:url.toString()});
  const email = 'buyer@example.test';
  const original = async () => (await owner.query('SELECT * FROM acquisition_mission_outbound_executions ORDER BY id')).rows;
  const before = await original();
  const push = (event,extra={}) => persistBrevoWebhook({
    email,event,messageId:'A',date:'2026-12-17T16:34:09Z',...extra
  },pool);
  try {
    assert.equal((await pool.query('SELECT current_user')).rows[0].current_user,'webhook_runtime');
    await t.test('unknown ID, contradictory recipient, mission or tenant cannot fall back to a matching email',async()=>{
      await owner.query(`INSERT INTO agent_log VALUES ('emmett','email_sent',15,'{"message_id":"different"}','success',now(),10)`);
      for(const wrong of [{messageId:'unknown'},{messageId:null},{email:'other@example.test'},
        {client_id:11},{clientId:10,metadata:{client_id:11}},{tags:['mission:another']},
        {'message-id':'other'},{messageId:'A',tags:['prospect:other']}]) {
        assert.equal((await push('delivered',wrong)).skipped,true);
      }
      assert.equal((await pool.query('SELECT * FROM email_events')).rowCount,0);
    });
    await t.test('concurrent out-of-order deliveries, history and live retries commit one execution link',async()=>{
      const results=await Promise.all(Array.from({length:6},(_,i)=>push('delivered',
        {messageId:i%2?'A':'<A>',event_id:'event-'+i})));
      assert.equal(results.filter(x=>x.inserted).length,1);
      assert.equal((await push('requests',{messageId:'<A>'})).inserted,true);
      assert.equal((await push('request',{uuid:'retry'})).duplicate,true);
      const events=await pool.query(`SELECT * FROM acquisition_mission_provider_events ORDER BY event_type`);
      assert.deepEqual(events.rows.map(x=>x.event_type),['delivered','sent']);
      for (const ev of events.rows) {
        assert.equal(ev.execution_record_id,'exec-A');
        assert.equal(ev.prepared_artifact_revision,'rev-A');
        assert.equal(ev.mission_id,'mission-A');
        assert.equal(ev.prospect_id,'candidate-A');
      }
      const stored=await pool.query('SELECT * FROM email_events');
      assert.equal(stored.rowCount,2);
      assert.ok(stored.rows.every(x=>x.prospect_id===15 && x.subject_line==='Approved'));
    });
    await t.test('repeated observations do not multiply metrics or collapse separate messages',async()=>{
      for (const event of ['opened','click','soft_bounce','hard_bounce']) {
        for(const id of ['a','a','b']) await push(event,{date:'2026-12-17T16:40:00Z',event_id:id});
      }
      const a=await messageLifecycle(pool,10,email,'A');
      for (const key of ['sends','accepted','delivered','opens','clicks','hard_bounces','soft_bounces','bounces']) {
        assert.equal(a[key],1,key);
      }
      await push('sent',{messageId:'B'});
      await push('delivered',{messageId:'C'});
      assert.equal((await messageLifecycle(pool,10,email,'B')).accepted,1);
      assert.equal((await messageLifecycle(pool,10,email,'C')).delivered,0);
      assert.equal((await messageLifecycle(pool,11,email,'C')).delivered,1);
      assert.equal((await messageLifecycle(pool,11,email,'A')).sends,0);
      assert.deepEqual(await original(),before);
    });
await t.test('history import requires the consumed exact receipt and replays only genuine matching records once',async()=>{
      const { recover,selectHistory } = require('../scripts/reconcileEmmettBrevo.cjs');
      const { hash } = require('../packages/acquisition-mission/DailyOutboundPolicy');
      const approved='b365b6af54d84f9ff0e4f5c3a2bd644dc73a632013e90263fd5cb39e90b131b2';
      await owner.query(`
        CREATE TABLE acquisition_outbound_programs(id text, tenant_id text, policy jsonb, mode text);
        CREATE TABLE acquisition_outbound_envelopes(id text,tenant_id text,program_id text,
          approval_id text,mission_id text,revision text);
        CREATE TABLE acquisition_outbound_events(id text,tenant_id text,event_type text,program_id text,payload jsonb);
        ALTER TABLE acquisition_outbound_items ADD id text, ADD envelope_id text, ADD attempted_at timestamptz;
        INSERT INTO acquisition_outbound_programs VALUES ('p','10','{}','paused');
        INSERT INTO acquisition_outbound_envelopes VALUES ('e','10','p','approval','mission-D','rev-D');
        INSERT INTO acquisition_outbound_items VALUES ('10','candidate-D','15','<D>','buyer@example.test','sent','i','e',now());
        INSERT INTO acquisition_mission_outbound_executions
          (id,mission_id,tenant_id,prospect_id,prepared_artifact_revision,provider_message_id,
          status,execution_identity,payload,sent_at,attempted_at,execution_approval_contribution_id)
          VALUES ('exec-D','mission-D','10','candidate-D','rev-D','<D>','sent','identity-D',
          '{"email":"buyer@example.test","subject":"Approved","senderEmail":"sender@sender.test"}',
          '2026-12-17T16:34:09Z','2026-12-17T16:34:08Z','approval');
        GRANT SELECT ON ALL TABLES IN SCHEMA public TO webhook_runtime;`);
      await owner.query(`INSERT INTO acquisition_outbound_events VALUES
        ($1,'10','emmett_exact_approved','p',$2),($3,'10','emmett_exact_consumed','p','{}')`,
      [hash([approved,'approval']),{scope:{email,missionId:'mission-D',candidateId:'candidate-D',contentDigest:'copy'},revision:'rev-D'},
        hash(['emmett_exact_attempt','10',approved])]);
      // Redirect only the production database identity check to the isolated fixture.
      const db = {connect:async()=>{
        const client=await pool.connect();
        return {release:()=>client.release(),query:(sql,args)=>sql.includes('current_database()')
          ? {rows:[{ok:true}]} : client.query(sql,args)};
      }};
      const base={messageId:'<D>',email,date:'2026-12-17T16:34:09Z',subject:'Approved'};
      const records=[{...base,event:'delivered'},{...base,event:'requests'},
        {...base,event:'requests'},{...base,event:'opened'},{...base,messageId:'<A>',event:'sent'}];
      for(const invalid of [{messageId:'other'},{templateId:4},{campaignId:6},{email:'wrong@example.test'},
        {from:'other@example.test'},{date:null},{subject:'changed'}]) {
        assert.throws(()=>selectHistory([{...records[0],...invalid},records[1]],
          {email,provider_message_id:'D',subject:'Approved',sender:'sender@sender.test'}));
      }
      const callbacks=[];
      async function provider(url,opts) {
        assert.equal(opts.redirect,'error');
        if(opts.method==='GET') {
          assert.equal(url.origin+url.pathname,'https://api.brevo.com/v3/smtp/statistics/events');
          assert.equal(url.searchParams.get('messageId'),'<D>');
          assert.equal(url.searchParams.get('email'),email);
          assert.equal(url.searchParams.get('startDate'),'2026-12-17');
          assert.equal(opts.headers.authorization,undefined);
          return {status:200,json:async()=>({events:records})};
        }
        assert.equal(opts.method,'POST');
        assert.equal(url,'https://pulseforge-api-migration.onrender.com/api/webhooks/brevo');
        assert.equal(opts.headers['api-key'],undefined);
        const event=JSON.parse(opts.body);
        callbacks.push(event);
        const result=await persistBrevoWebhook(event,pool);
        return {status:200,json:async()=>({ok:result.inserted})};
      }
      const args=[db,'exec-D','test-token','test-api',provider];
      await assert.rejects(recover(db,'exec-A','test-token','test-api',provider),{stage:'exact_receipt'});
      const prior=await original();
      for(let i=0;i<2;i++){
        const r=await recover(...args);
        assert.equal(r.mission,'mission-D');
        assert.equal(r.program,'p');
        assert.equal(r.receipt.delivery,'delivered');
        assert.equal(r.receipt.authority,'consumed');
        assert.equal(r.linkedDeliveries,1);
        assert.equal(r.providerTemplateId,null);
      }
      assert.deepEqual(callbacks,records.slice(0,2));
      assert.deepEqual(await original(),prior);
    });
    await t.test('failed canonical write rolls back the email row',async()=>{
      await owner.query('REVOKE INSERT ON acquisition_mission_provider_events FROM webhook_runtime');
      await assert.rejects(push('delivered',{messageId:'B'}),{code:'42501'});
      assert.equal((await messageLifecycle(pool,10,email,'B')).delivered,0);
    });
  } finally { await closePostgresPool(pool); }
  assert.equal(network.attempts(),0);
});
