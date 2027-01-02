'use strict';

// Only run inside the AO routing suite with a new loopback database.
const assert = require('node:assert/strict');
const { workerData } = require('node:worker_threads');
const { once } = require('node:events');
const express = require('express');
const { ids, connectionString } = workerData;
assert.equal(new URL(connectionString).hostname, '127.0.0.1');
assert.equal(process.env.DATABASE_URL, connectionString);
const db = require('../../db');

async function prepare() {
  // The shared fixture already supplies users, clients and the routing migrations.
  // Run the actual field, CRM, follow-up, flag and mailbox schema initializers.
  require('../../utils/clientContext').ensureClientArchitecture = async () => {};
  require('../../middleware/auth').ensureUsersTable = async () => {};
  await db.query(`
    ALTER TABLE ao_leads ADD COLUMN next_follow_up_date date;
    ALTER TABLE prospects ADD COLUMN job_title text, ADD COLUMN is_synthetic boolean DEFAULT false;
    ALTER TABLE touchpoints ADD COLUMN content_summary text;
    CREATE TABLE tenant_mailbox_integrations (id text PRIMARY KEY);
    CREATE TABLE agent_log (id bigserial PRIMARY KEY, agent_name text, action text, prospect_id uuid,
      payload jsonb, status text, ran_at timestamptz, client_id integer);
    INSERT INTO users (id,client_id,name,email,role) VALUES (301,10,'Test manager','review@example.test','manager');
  `);
  await require('../../utils/aoFieldSchema').ensureAoFieldSchema();
  await require('../../utils/aoCrmSchema').ensureAoCrmSchema(db);
  await require('../../utils/aoCommunicationIdentitySchema').ensureAoCommunicationIdentitySchema(db);
  await db.query("INSERT INTO users(id,client_id,role,name,email) VALUES(24,10,'ao','Tony','ao24@example.test')");
  await db.query(`UPDATE prospects SET
    assigned_ao_id=CASE WHEN client_id=11 THEN 201 WHEN id=$1 THEN 102 ELSE 24 END,
    prospect_motion='AO_LED', ao_current_status='ready_to_call', ao_next_action='call',
    do_not_contact=(id=$2), ao_call_suppressed=(id=$3)`, [ids.p3,ids.p4,ids.p2]);
  await db.query(`UPDATE prospects SET next_action_due_at=now()-interval '2 days' WHERE id=$1`,[ids.p1]);
  await db.query(`INSERT INTO ao_prospect_tasks
    (client_id,prospect_id,assigned_ao_id,assignment_category,motion,deadline)
    VALUES(10,$1,24,'HIGH_VALUE_ICP','AO_LED',current_date)`,[ids.p1]);
}

// A simulated transport exercises review binding and the actual sender lookup.
// No mailbox credential or provider is configured in this worker.
async function checkManualReview() {
  const { delivery } = require('../../services/aoWorkspaceEmail');
  await db.query(`
    ALTER TABLE tenant_mailbox_integrations ADD COLUMN tenant_id text, ADD COLUMN status text,
      ADD COLUMN mailbox_address text, ADD COLUMN disabled_at timestamptz, ADD COLUMN revoked_at timestamptz;
    CREATE TABLE tenant_sending_identities(id text,tenant_id text,mailbox_integration_id text,
      sender_email text,reply_to_address text,status text,disabled_at timestamptz,revoked_at timestamptz);
    CREATE TABLE acquisition_outbound_programs(tenant_id text,mode text);
    INSERT INTO tenant_mailbox_integrations(id,tenant_id,status,mailbox_address)
      VALUES('own-box','10','active','ao@example.test');
    INSERT INTO tenant_sending_identities VALUES
      ('own-sender','10','own-box','ao@example.test','ao@example.test','active',NULL,NULL);
    INSERT INTO ao_communication_identities(ao_id,tenant_id,email_address,reply_to_address,
        sender_enabled,mailbox_status,mailbox_integration_id)
      VALUES(101,10,'ao@example.test','ao@example.test',true,'ready','own-box');
  `);
  const session = {}, scope = {clientId:10,aoUserId:101,prospectId:ids.p1};
  const draft = {subjectLine:'Visit',emailDraft:'What time works?',status:'draft_ready',approvalPath:'ao_can_send'};
  const calls = [];
  const request = (action,body={})=>delivery({db,scope,draft,action,session,body,
    input:{contactEmail:'one@example.com'}}, {send:async payload=>{
      calls.push(payload);
      return {sent:true,message:{providerMessageId:'simulated-only'}};
    }});
  assert.equal((await request('review')).allowed,false);
  process.env.PF_AO_MANUAL_SEND='10/101';
  const review=await request('review');
  assert.equal(review.allowed,true);
  assert.equal(review.from,'ao@example.test');
  const body={token:review.token,confirm:true};
  await db.query("INSERT INTO acquisition_outbound_programs VALUES('10','active')");
  assert.equal((await request('send',body)).allowed,false);
  await db.query("UPDATE acquisition_outbound_programs SET mode='revoked'");
  await db.query("UPDATE ao_communication_identities SET sender_enabled=false");
  assert.equal((await request('send',body)).allowed,false);
  assert.equal(calls.length,0);
  await db.query("UPDATE ao_communication_identities SET sender_enabled=true");
  assert.equal((await request('send',body)).sent,true);
  assert.equal(calls.length,1);
  assert.equal(calls[0].sendingIdentityId,'own-sender');
  delete process.env.PF_AO_MANUAL_SEND;
}

async function run() {
  await prepare();
  let user = {id:24,client_id:10,role:'ao',name:'Tony'};
  const app = express();
  app.use(express.json());
  app.use((req,res,next) => { req.sessionID = 'local'; req.session = {user:{...user}}; next(); });
  app.use('/ao',require('../../routes/ao'));
  const server = app.listen(0,'127.0.0.1');
  await once(server,'listening');
  const base = 'http://127.0.0.1:' + server.address().port + '/ao';
  let key;
  async function call(path,body,status=200) {
    const response = await fetch(base+'/api/'+path,{
      method:body ? 'POST':'GET', redirect:'manual',
      headers:{Accept:'application/json','Content-Type':'application/json',...(key ? {'X-AO-Workspace':key} : {}),
        ...(path==='workspace/phone-handoff' ? {'Sec-Fetch-Site':'same-origin'} : {})},
      ...(body ? {body:JSON.stringify(body)} : {}),
    });
    const raw = await response.text();
    assert.equal(response.status,status,path+' '+raw.slice(0,300));
    return raw.startsWith('{') ? JSON.parse(raw) : raw;
  }
  try {
    const landing = async () => (await fetch(base,{redirect:'manual'})).headers.get('location');
    assert.equal(await landing(),'/ao/crm');
    await call('workspace',null,403);
    process.env.PF_AO_WORKSPACE='1';
    assert.equal(await landing(),'/ao/workspace');
    const view = await call('workspace?ao_user_id=102');
    assert.equal(view.scope,'10/24/0');
    key = view.scope;
    assert.deepEqual(view.queue,[ids.p1,ids.p2]);
    assert.deepEqual(view.accounts.map(a=>a.id).sort(),[ids.p1,ids.p2]);
    const first = view.accounts.find(a=>a.id===ids.p1);
    assert.ok(first.task);
    assert.equal(first.canDial,true);
    assert.equal(view.accounts.find(a=>a.id===ids.p2).canDial,false);
    assert.equal('phone' in first,false);
    assert.equal(view.accounts.find(a=>a.id===ids.p2).action,'Review non-call options');
    const account = id => 'crm/accounts/'+id;
    const phone = id => 'workspace/accounts/'+id+'/phone';
    const brief = id => ({prospect_id:id,source:'crm_card_brief_button'});
    for (const id of [ids.foreign,ids.p3,ids.p4]) {
      await call(account(id),null,409);
      await call('max/prospect-brief',brief(id),409);
      assert.equal((await call(phone(id))).tel,null);
    }
    assert.equal((await call(phone(ids.p1))).tel,'tel:6035550101');
    assert.equal((await call(phone(ids.p2))).tel,null);
    const held = await call(account(ids.p2));
    assert.equal(held.contact.phone,null);
    const heldBrief = await call('max/prospect-brief',brief(ids.p2));
    assert.doesNotMatch(heldBrief.brief,/6035550101/);
    assert.match(heldBrief.brief,/non-call/);
    const b = await call('max/prospect-brief',brief(ids.p1));
    const ask = {session_id:b.session_id, prospect_id:ids.p1, message:'Why this account?'};
    assert.equal((await call('max/ask',ask)).session_id,b.session_id);
    const history = 'max/conversations/'+b.session_id;
    const messages = (await call(history)).conversation.messages;
    assert.ok(messages.some(m=>m.content===ask.message));
    await call('max/ask',{...ask,prospect_id:ids.p2},409);
    await call('max/prospect-brief',{...brief(ids.p2),session_id:b.session_id},409);
    assert.deepEqual((await call(history)).conversation.messages,messages);
    const draft = await call(account(ids.p1)+'/followup/draft',{aoNotes:'Confirm the walkthrough dates.'});
    await call(account(ids.p2)+'/followup/save',draft,409);
    assert.equal((await call(account(ids.p1)+'/followup/save',draft)).ok,true);
    const savedEmail = account(ids.p1)+'/followup/drafts';
    const saved = (await call(savedEmail)).drafts;
    assert.equal(saved.length,1);
    assert.equal(saved[0].emailDraft,draft.draft.emailDraft);
    assert.equal(saved[0].approvalPath,draft.draft.approvalPath);
    assert.deepEqual((await call(account(ids.p2)+'/followup/drafts')).drafts,[]);
    const mail = 'workspace/accounts/'+ids.p1+'/email/';
    const handwritten = {subject:'Next steps',message:'Could we check the entrance on Thursday?\n\nTony'};
    assert.equal((await call(mail+'save',handwritten)).ok,true);
    const written = (await call(savedEmail)).drafts[0];
    assert.equal(written.subjectLine,handwritten.subject);
    assert.equal(written.emailDraft,handwritten.message);
    // Before personal mailbox setup, Tony may save but cannot request
    // review or send. The route rejects both before invoking delivery.
    await call(mail+'review',handwritten,403);
    await call(mail+'send',{...handwritten,confirm:true},403);
    await call(mail+'save',{...handwritten,subject:'line\nbreak'},400);
    const outcome = {outcome:'interested',notes:'Requested a walkthrough next week.',
      next_action:'follow_up',next_action_date:'2099-01-01',task_id:first.task};
    const save = account(ids.p1)+'/outcome';
    assert.equal((await call(save,outcome)).ok,true);
    await call(save,outcome,409);
    const updated = await call('workspace');
    assert.ok(!updated.queue.includes(ids.p1));
    assert.ok(updated.conversations.some(c=>c.session===b.session_id));
    const detail = await call(account(ids.p1));
    assert.equal(detail.sales_state.next_action,'follow_up');
    assert.equal(detail.history.filter(h=>h.notes===outcome.notes).length,1);
    const flag = account(ids.p2)+'/flag-for-jake';
    const reason = {reason:'other',note:''};
    const created = await call(flag,reason);
    const duplicate = await call(flag,reason);
    assert.equal(duplicate.flag.id,created.flag.id);
    assert.equal(duplicate.duplicate,true);
    assert.equal((await db.query('SELECT count(*)::int AS n FROM ao_flag_notifications WHERE client_id=10 AND user_id=301')).rows[0].n,1);
    assert.equal((await db.query('SELECT count(*)::int AS n FROM ao_followup_drafts WHERE tenant_id=10 AND assigned_ao_id=24')).rows[0].n,2);
    assert.equal((await db.query('SELECT count(*)::int AS n FROM touchpoints')).rows[0].n,0);
    await db.query('UPDATE prospects SET assigned_ao_id=101 WHERE id=$1',[ids.p1]);
    await checkManualReview();
    await db.query('UPDATE prospects SET assigned_ao_id=102 WHERE id=$1',[ids.p1]);
    for (const [path,body] of [[history,null],['max/ask',ask],['max/prospect-brief',brief(ids.p1)],
      [save,outcome],[account(ids.p1)+'/followup/save',draft]]) await call(path,body,409);
    await call(savedEmail,null,409);
    for(const action of ['assist','review','send','save']) await call(mail+action,handwritten,409);
    const after = await call('workspace');
    assert.ok(!after.accounts.some(a=>a.id===ids.p1));
    assert.ok(!after.conversations.some(c=>c.id===ids.p1));
    await db.query("UPDATE users SET ao_operational_status='paused' WHERE id=24");
    assert.deepEqual((await call('workspace')).queue,[]);
    await call(savedEmail,null,409);
    await call(flag,reason,403);
    user = {id:201,client_id:11,role:'ao',name:'Other AO'};
    await call('workspace',null,403);
    key = null;
    assert.equal(await landing(),'/ao/crm');
    await call('workspace',null,403);
    user = {id:101,client_id:10,role:'ao',name:'AO One'};
    assert.equal(await landing(),'/ao/crm');
    await call('workspace',null,403);
    user = {id:24,client_id:10,role:'ao',name:'Tony'};
    await db.query("UPDATE users SET ao_operational_status='active' WHERE id=24");
    await db.query('UPDATE prospects SET assigned_ao_id=102 WHERE assigned_ao_id=24');
    await require('./aoPersonalMailboxAcceptance.cjs')(db,ids.p3, async () => {
      const empty = await call('workspace');
      assert.deepEqual(empty.accounts,[]);
      assert.deepEqual(empty.queue,[]);
      assert.deepEqual(empty.mailbox,{address:'tony@goanchorcleaning.com',connected:false});
    });
    // The other-AO checks cleared the tab scope. A missing header must fail,
    // then restore Tony's actual workspace key before testing confirmation.
    await call('workspace/phone-handoff',{confirm:true},403);
    key = (await call('workspace')).scope;
    assert.equal(key,'10/24/0');
    await require('./aoOneTimePhoneAcceptance.cjs')(db,call);
    console.log('AO workspace PostgreSQL acceptance passed with two disposable tenants');
  } finally {
    server.closeAllConnections();
    await new Promise(resolve=>server.close(resolve));
  }
}

run().finally(()=>db.end()).catch(err=>{ throw err; });
