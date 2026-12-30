'use strict';
const {test}=require('node:test');
const assert=require('node:assert/strict');
const {Pool}=require('pg');
const {startDisposablePostgres}=require('./helpers/disposablePostgres');
const {hash,missionScope}=require('../packages/acquisition-mission/DailyOutboundPolicy');
test('manager ramp has a single-use session receipt and revocation disables parent and successors',async t=>{
  const pg=await startDisposablePostgres('ramp-approval-');
  const db=new Pool({connectionString:pg.connectionString});
  const before={...process.env};
  try {
    process.env.RENDER_SERVICE_ID='srv-dbtgtp3bc2fs73f5ukr0';
    process.env.RENDER_GIT_COMMIT='c'.repeat(40);
    const actor={id:'33',role:'manager',sessionId:'synthetic'};
    const v3=require('../services/anchorV3');
    const fresh=require('../utils/freshConfirmation');
    const m={id:'test',tenantId:'10',structuredMission:{immutable:true,anchorV3:v3.DIGEST}};
    const policy={tenantId:'10',sourceMissionId:m.id,anchorV3:v3.DIGEST,aoOwnerIds:[1],
      senderEmail:'sender@example.invalid',inboxIntegrationId:'mailbox',totalCap:1};
    t.mock.method(v3,'catalog',()=>({sender:policy.senderEmail}));
    t.mock.method(v3,'sourceOnly',()=>({mission:m}));
    t.mock.method(require('../services/scoutQueueAdmission'),'operator',async(d,id)=>assert.equal(id,'33'));
    t.mock.method(require('../services/anchorRamp'),'usage',async()=>({due:false}));
    const cached=require.resolve('../services/acquisitionMissionPersistence'),original=require.cache[cached];
    require.cache[cached]={loaded:true,exports:{loadMissionSnapshot:async()=>({mission:m})}};
    t.after(()=>{if(original)require.cache[cached]=original;else delete require.cache[cached];});
    const grant=require('../services/anchorRampGrant');
    await db.query(`CREATE TABLE acquisition_outbound_events(id text primary key,tenant_id text,event_type text,payload jsonb,created_at timestamptz default now());
      CREATE TABLE session(sid text PRIMARY KEY,sess json,expire timestamptz);
      CREATE TABLE acquisition_outbound_programs(id text,tenant_id text,authorized_at timestamptz,authorized_by text,
        mode text,policy jsonb,policy_hash text,source_mission_id text,scope_hash text);
      CREATE TABLE acquisition_outbound_items(id text,tenant_id text,envelope_id text,status text,provider_message_id text,snapshot jsonb);
      CREATE TABLE acquisition_outbound_envelopes(id text,tenant_id text,program_id text);
      INSERT INTO acquisition_outbound_items VALUES ('first','10','e','sent','<synthetic@x.invalid>','{}')`);
    await db.query("INSERT INTO acquisition_outbound_programs VALUES($1,'10',now(),'33','active',$2,$3,'test',$4)",
      [grant.ROOT,policy,hash(policy),hash(missionScope(m))]);
    await db.query("INSERT INTO acquisition_outbound_envelopes VALUES('e','10',$1)",[grant.ROOT]);
    const simulated={async connect(){
      const c=await db.connect();
      return {release:discard=>c.release(discard),query:(q,a)=>q.includes('current_database()')?
        c.query('SELECT clock_timestamp() AS instant,true AS ok'):c.query(q,a)};
    }};
    const req={startsAt:new Date().toISOString()};
    const sign=async planHash=>db.query("INSERT INTO session VALUES('synthetic',$1,now()+interval '1 hour') ON CONFLICT(sid) DO UPDATE SET sess=excluded.sess",
      [JSON.stringify({freshConfirmation:{...fresh.marker(actor.id,'anchor_emmett_v3_30d'),planHash}})]);
    const {planHash,plan}=await grant.approval(simulated,actor,req);
    await assert.rejects(grant.approval(simulated,actor,{...req,planHash}),/confirmation/);
    await sign('a'.repeat(64));
    await assert.rejects(grant.approval(simulated,actor,{...req,planHash}),/confirmation/);
    await sign(planHash);
    const approvals=await Promise.allSettled([1,2].map(()=>grant.approval(simulated,actor,{...req,planHash})));
    assert.equal(approvals.filter(v=>v.status==='fulfilled').length,1);
    const parent=(await db.query('SELECT * FROM acquisition_outbound_programs')).rows[0];
    const child=grant.childPolicy(plan.scope,planHash,'second');
    const next={...parent,id:'successor',source_mission_id:'second',policy:child,policy_hash:hash(child)};
    const session=await simulated.connect();
    try {
      assert.equal((await grant.current(session,parent)).id,planHash);
      assert.equal((await grant.current(session,next)).id,planHash);
      await assert.rejects(grant.current(session,{...next,mode:'paused'}));
      const revoke=await grant.approval(simulated,actor,{revoke:true});
      await sign(revoke.planHash);
      await grant.approval(simulated,actor,{revoke:true,planHash:revoke.planHash});
      for(const p of [parent,next])await assert.rejects(grant.current(session,p),/inactive/);
    } finally {session.release();}
  } finally {process.env=before;await db.end();await pg.stop();}
});
