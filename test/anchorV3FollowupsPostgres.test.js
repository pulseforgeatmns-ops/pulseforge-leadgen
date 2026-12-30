'use strict';
const {test}=require('node:test');
const assert=require('node:assert/strict');
const fs=require('node:fs');
const {Pool}=require('pg');
const {startDisposablePostgres}=require('./helpers/disposablePostgres');
test('Anchor follow-up permissions match the restricted runtime startup policy', () => {
  const { permissions } = require('../scripts/database/runtime-policy.cjs');
  const { columns } = require('../scripts/database/runtime-grants.json');
  assert.deepEqual(permissions.get('anchor_v3_followups'), ['SELECT', 'INSERT']);
  assert.deepEqual(columns.anchor_v3_followups, {
    UPDATE: ['status', 'provider_message_id', 'sent_at']
  });
});
test('Anchor follow-up storage keeps first-touch uniqueness, single claims and tenant scope',async()=>{
  const pg=await startDisposablePostgres('anchor-followups-');
  const db=new Pool({connectionString:pg.connectionString});
  try {
    await db.query(`CREATE TABLE acquisition_outbound_items(id text PRIMARY KEY,tenant_id text,email text,company_id text,attempted_at timestamptz);
      CREATE UNIQUE INDEX acquisition_outbound_contact_once ON acquisition_outbound_items(tenant_id,email) WHERE attempted_at IS NOT NULL;
      CREATE UNIQUE INDEX acquisition_outbound_company_once ON acquisition_outbound_items(tenant_id,company_id) WHERE attempted_at IS NOT NULL;
      CREATE TABLE acquisition_outbound_programs(id text PRIMARY KEY);
      INSERT INTO acquisition_outbound_programs VALUES ('program');
      INSERT INTO acquisition_outbound_items VALUES ('one','10','a@example.invalid','company',now());`);
    await db.query(fs.readFileSync(require.resolve('../migrations/2026-12-30-anchor-v3-followups.sql'),'utf8'));
    await db.query(`CREATE ROLE pulseforge_runtime;
      GRANT SELECT, INSERT, UPDATE(status,provider_message_id,sent_at) ON public.anchor_v3_followups TO pulseforge_runtime;`);
    const privileges=(await db.query(`SELECT column_name FROM information_schema.column_privileges
      WHERE grantee='pulseforge_runtime' AND table_schema='public' AND table_name='anchor_v3_followups'
        AND privilege_type='UPDATE' ORDER BY 1`)).rows;
    assert.deepEqual(privileges.map(r=>r.column_name),['provider_message_id','sent_at','status']);
    const conn=await db.connect();
    try {
      await conn.query('SET ROLE pulseforge_runtime');
      await assert.rejects(conn.query("UPDATE public.anchor_v3_followups SET email='other@test.net'"),{code:'42501'});
      await assert.rejects(conn.query("DELETE FROM public.anchor_v3_followups"),{code:'42501'});
      await conn.query('SELECT * FROM public.anchor_v3_followups');
    } finally {conn.release(true);}
    const claim=(tenant,step,prev='<1@x.test>')=>db.query(`INSERT INTO anchor_v3_followups
      (tenant_id,first_item_id,step,program_id,approval_ref,company_id,prospect_id,email,previous_message_id,payload_hash,status)
      VALUES ($1,'one',$2,'program','grant','company','a','a@example.invalid',$3,repeat('f',64),'attempted')`,[tenant,step,prev]);
    await assert.rejects(claim('21',2),{code:'23514'});
    await assert.rejects(claim('10',1),{code:'23514'});
    await assert.rejects(claim('10',5),{code:'23514'});
    await assert.rejects(claim('10',2,'injected\nmessage'),{code:'23514'});
    const results=await Promise.allSettled([claim('10',2),claim('10',2)]);
    assert.equal(results.filter(x=>x.status==='fulfilled').length,1);
    await assert.rejects(db.query("UPDATE anchor_v3_followups SET status='sent'"),{code:'23514'});
    await db.query("UPDATE anchor_v3_followups SET status='sent',sent_at=clock_timestamp(),provider_message_id='<2@x.test>'");
    await assert.rejects(claim('10',3,'<2@x.test>'),{code:'23505'});
    await assert.rejects(db.query("INSERT INTO acquisition_outbound_items VALUES('two','10','a@example.invalid','other',now())"),{code:'23505'});
    await assert.rejects(db.query("INSERT INTO acquisition_outbound_items VALUES('three','10','other@example.invalid','company',now())"),{code:'23505'});
  } finally {await db.end();await pg.stop();}
});
test('Anchor totals include previous program, followups, failed attempts and lower limits',async t=>{
  const pg=await startDisposablePostgres('anchor-budget-');
  const db=new Pool({connectionString:pg.connectionString});
  const {usage}=require('../services/anchorRamp');
  const {DIGEST}=require('../services/anchorV3');
  const recovery=require('../services/anchorEmailRecoveryIntegration');
  const mock=t.mock.method(recovery,'uncertaintyState',async()=>({blocking_uncertain:0,uncertain:20}));
  const scope={tenantId:'10',catalog:DIGEST,prior:'old',startsAt:'2026-12-30T16:00:00Z',
    expiresAt:'2027-01-29T16:00:00Z',dailyCap:50,totalCap:879,minimumSpacing:9,
    startHour:9,endHour:17,weekdays:[1,2,3,4,5],timeZone:'America/New_York'};
  const now=new Date('2027-01-04T17:00:00Z');
  try {
    await db.query(`CREATE TABLE acquisition_outbound_items(id text PRIMARY KEY,tenant_id text,envelope_id text,attempted_at timestamptz,status text,provider_message_id text);
      CREATE TABLE acquisition_outbound_envelopes(id text,program_id text,tenant_id text,local_day date);
      CREATE TABLE email_events(client_id int,event_type text,event_at timestamptz);
      CREATE TABLE acquisition_outbound_programs(id text PRIMARY KEY,tenant_id text,authorized_at timestamptz);
      INSERT INTO acquisition_outbound_programs VALUES ('old','10','2026-12-30 13:58Z'),('new','10','2026-12-31 13:58Z');
      INSERT INTO acquisition_outbound_envelopes VALUES ('e','old','10','2026-12-30'),('e2','new','10','2027-01-04');
      INSERT INTO acquisition_outbound_items VALUES ('one','10','e','2026-12-30 14:01Z','sent','<1@x.test>'),
       ('two','10','e2','2027-01-04 14:00Z','failed',NULL);`);
    await db.query(fs.readFileSync(require.resolve('../migrations/2026-12-30-anchor-v3-followups.sql'),'utf8'));
    await db.query(`INSERT INTO anchor_v3_followups
      (tenant_id,first_item_id,step,program_id,approval_ref,company_id,prospect_id,email,previous_message_id,payload_hash,status,attempted_at)
      VALUES ('10','one',2,'new','grant','company','a','a@example.invalid','<1@x.test>',repeat('a',64),'attempted','2027-01-04 15:40Z')`);
    await assert.rejects(usage(db,scope,now,50),/anchor_ramp_hold/);
    await db.query("UPDATE anchor_v3_followups SET status='sent',provider_message_id='<2@x.test>',sent_at='2027-01-04 15:41Z'");
    const b=await usage(db,scope,now,50);
    assert.deepEqual([b.total,b.today,b.days,b.due,b.spacing],[2,2,1,false,96]);
    assert.equal((await usage(db,scope,new Date('2027-01-04T17:20:00Z'),1)).remaining,1);
    await db.query("INSERT INTO email_events VALUES(10,'hard_bounce','2026-12-30 15:00Z')");
    await assert.rejects(usage(db,scope,now,50),/anchor_ramp_hold/);
    await db.query("DELETE FROM email_events");
    mock.mock.mockImplementation(async()=>({blocking_uncertain:1}));
    await assert.rejects(usage(db,scope,now,50),/anchor_ramp_hold/);
  }finally{await db.end();await pg.stop();}
});
