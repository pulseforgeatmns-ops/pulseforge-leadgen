'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { enabled, project, dialTarget, mount, checkSession } = require('../routes/aoWorkspace');
const { aoWorkingEligibilitySql } = require('../utils/aoWorkingEligibility');
const identity = { clientId: 10, aoUserId: 24, acting: false };
const handoff = require('../services/aoOneTimePhone');

test('one-time phone approval is independent, session-bound and consumed before returning a number', async t => {
  const before = { ...process.env };
  const flags = ['PF_AO_WORKSPACE','PF_AO_ONE_TIME_PHONE','TENANT_PILOT_PROSPECTING_ONLY_ADD'];
  t.after(() => {
    for (const k of flags) if (before[k] === undefined) delete process.env[k]; else process.env[k] = before[k];
  });
  process.env.PF_AO_WORKSPACE = '1';
  delete process.env.PF_AO_ONE_TIME_PHONE;
  const {createHash,randomUUID} = require('node:crypto');
  const row = {approval_id:randomUUID(),name:'Test Offices',phone:'(603) 555-0184',company_id:randomUUID(),
    version:'1', prospect_version:'2', company_version:'3',
    phone_digest:createHash('sha256').update('6035550184').digest('hex')};
  let queries=0, consumed=false, conflict=false, unknown=false, discarded=false;
  const db = { async connect(){return this;}, release(drop){discarded=drop;}, async query(q) {
    queries++;
    if (q.includes('SELECT g.approval_id')) return {rows:consumed?[]:[row]};
    if (q.startsWith('SELECT 1 WHERE')) return {rows:conflict?[{}]:[]};
    if (q.startsWith('UPDATE public.ao_one_time_phone')) {
      assert.equal(consumed,false);
      consumed=true;
      return {rowCount:1};
    }
    if (q==='COMMIT' && unknown) throw new Error('commit acknowledgement lost');
    assert.match(q,/^(BEGIN|SET LOCAL|ROLLBACK|COMMIT)/);
  }};
  const preview = (actor=identity) => handoff.preview(db,actor,'session');
  const claim = (body, sid='session') => handoff.redeem(db,identity,sid,body);
  assert.equal(await preview(),null);
  process.env.PF_AO_ONE_TIME_PHONE='10/24';
  for (const patch of [{clientId:11},{aoUserId:25},{acting:true}])
    assert.equal(await preview({...identity,...patch}),null);
  process.env.TENANT_PILOT_PROSPECTING_ONLY_ADD='10';
  assert.equal(await preview(),null);
  delete process.env.TENANT_PILOT_PROSPECTING_ONLY_ADD;
  assert.equal(queries,0);
  const card=await preview();
  assert.deepEqual(Object.keys(card).sort(),['name','token']);
  const body={token:card.token,confirm:true};
  for (const b of [{...body,confirm:false},{...body,phone:'6035550123'},{...body,prospectId:'other'}])
    assert.equal(await claim(b),null);
  assert.equal(await claim(body,'other-session'),null);
  row.phone='6035550100';
  assert.equal(await claim(body),null);
  row.phone='6035550184';
  conflict=true;
  assert.equal(await claim(body),null);
  conflict=false;
  assert.equal(consumed,false);
  assert.equal(await claim(body),'tel:+16035550184');
  assert.equal(await claim(body),null);
  assert.equal(await preview(),null);
  consumed=false;
  unknown=true;
  await assert.rejects(claim(body),/acknowledgement lost/);
  assert.equal(discarded,true);
  assert.equal(await claim(body),null);
});

function sources() {
  const base = { date: '2027-01-05', tenant_id: '10', ao_user: { id: '24', name: 'Sam' } };
  const rows = ['A','B','C','D','E','F','G'].map(id => ({
    prospect_id:id, assigned_ao_id:'24', company_name:id, current_status:'ready_to_call',
  }));
  rows[2].ao_paused = true;
  rows[3].assigned_ao_id = '9';
  rows[4].ao_review_bucket = 'needs_reassignment';
  rows[5].current_status = 'lost';
  rows[6].next_action_owner = 'manager';
  return [
    { ...base, summary:{ ao_queue_eligible:true }, sections:{ my_accounts:rows, today_queue:[...rows,rows[0]] } },
    { ...base, sections:{ priority_accounts:[{ prospect_id:'unassigned',assigned_ao_id:'24' },...rows.slice().reverse()],
      conversations_to_continue:rows.map(r=>({ ...r, session_id:r.prospect_id, conversation_status:'active' })) } },
  ];
}

test('only an enabled effective AO can open the workspace or reuse its scope', async t => {
  const prev = process.env.PF_AO_WORKSPACE;
  t.after(() => {
    if (prev == null) delete process.env.PF_AO_WORKSPACE;
    else process.env.PF_AO_WORKSPACE = prev;
  });
  const ao = { role:'ao', id:24, client_id:10 };
  const req = { user:ao, headers:{'x-ao-workspace':'10/24/0'}, query:{ ao_owner_id:9 } };
  const routes = {};
  const capture = (name,...handlers)=>{ routes[name] = handlers; };
  const pass = (_req,_res,next)=>next();
  mount({ get:capture, post:capture, use:capture },{ requireAoRead:pass, requireAoWrite:pass, refreshAoSession:pass });
  const res = { set(){}, sendStatus:code=>code, sendFile:()=>200 };
  const guard = profile => checkSession(req,res,()=>200,profile || { ...ao, active:true });
  const page = () => routes['/workspace'].at(-1)(req,res);
  delete process.env.PF_AO_WORKSPACE;
  assert.equal(enabled(req),false);
  assert.equal(page(),404);
  assert.equal(guard(),403);
  process.env.PF_AO_WORKSPACE = '1';
  assert.equal(page(),200);
  assert.equal(guard(),200);
  req.effectiveUser = { ...ao, client_id:11 };
  assert.equal(page(),404);
  assert.equal(guard(),403);
  req.effectiveUser = { ...ao, id:9 };
  assert.equal(page(),404);
  assert.equal(guard(),403);
  req.effectiveUser = { role:'manager' };
  assert.equal(page(),404);
  assert.equal(guard(),403);
  req.effectiveUser = ao;
  req.authenticatedUser = {role:'admin',id:1,client_id:10};
  assert.equal(page(),404);
  delete req.authenticatedUser;
  req.session = { impersonation:{ active:true } };
  assert.equal(page(),404);
  assert.equal(guard(),403);
  req.headers['x-ao-workspace'] = '10/24/1';
  assert.equal(guard(),403);
  delete req.session;
  req.headers['x-ao-workspace'] = '10/24/0';
  assert.equal(guard(),200);
  assert.equal(guard({ ...ao,active:true,client_id:null }),403);
  assert.equal(guard({ ...ao,active:false }),403);
  assert.equal(guard({ ...ao,active:true,role:'manager' }),403);
  req.method = 'POST';
  assert.equal(guard({ ...ao,active:true,ao_operational_status:'paused' }),403);
  req.method = 'GET';
  assert.equal(guard({ ...ao,active:true,ao_operational_status:'paused' }),200);
});

test('CRM admits work, Command Center orders it, the AO cannot inherit another owner’s accounts', () => {
  const [crm,center] = sources();
  const view = project(identity,crm,center);
  assert.deepEqual(view.queue,['B','A']);
  assert.equal(view.accounts.some(a=>a.id==='D'),false);
  assert.deepEqual(view.conversations.map(c=>c.id),['A','B','G']);
  assert.equal(view.scope,'10/24/0');
  assert.ok(view.reasons.some(r=>r.value==='other'));
  assert.ok(!view.reasons.some(r=>r.value==='conversation_flag'));
  crm.summary.ao_queue_eligible = false;
  const held = project(identity,crm,center);
  assert.deepEqual(held.queue,[]);
  assert.deepEqual(held.conversations,[]);
  assert.ok(held.accounts.every(a=>!a.available));
});

test('mixed owners, days and tenants fail closed', () => {
  const [crm,center] = sources();
  for (const change of [{ tenant_id:'11' },{ ao_user:{ id:'25' } },{ date:'2027-01-06' }]) {
    assert.throws(()=>project(identity,crm,{ ...center,...change }),/scope/);
  }
});

test('manual dialer checks current assignment, tenant, outreach eligibility and call restriction', async () => {
  const id = 'dd1bf9fa-560d-4d43-b8de-a2d679fa5edf';
  const allowed = { phone:'+1 (603) 555-0123', ao_current_status:'ready_to_call' };
  let rows = [allowed], calls = 0;
  const db = { async query(sql, args) {
    assert.deepEqual(args,[id,10,24]);
    assert.match(sql,/p\.assigned_ao_id = \$3/);
    assert.match(sql,/u\.active IS TRUE/);
    assert.ok(sql.includes(aoWorkingEligibilitySql('p')));
    return { rows };
  } };
  const tel = phone => 'tel:' + phone.replace(/[^+\d]/g,'');
  const allow = async (...args)=>{ calls++; assert.deepEqual(args,[db,id,10]); };
  assert.equal(await dialTarget(db,identity,id,allow,tel),'tel:+16035550123');
  await assert.rejects(dialTarget(db,identity,id,async()=>{ throw new Error('suppressed'); },tel),/suppressed/);
  for (rows of [[],[{...allowed,ao_paused:true}],[{...allowed,ao_review_bucket:'needs_reassignment'}],
    [{...allowed,phone:'5555555;ext=4'}],[{...allowed,ao_current_status:'won'}]]) {
    assert.equal(await dialTarget(db,identity,id,allow,tel),null);
  }
  assert.equal(calls,1);
});

test('a call hold keeps the account visible but removes phone recommendations, including unranked work', () => {
  const [crm,center] = sources();
  crm.sections.my_accounts[1].next_action = 'call';
  center.sections.priority_accounts = [];
  center.workspaceAccounts = new Map([
    ['B',{owner:'ao',callHeld:true,hasPhone:true}],['G',{owner:'manager',callHeld:false,hasPhone:true}],
  ]);
  const result = project(identity,crm,center);
  assert.deepEqual(result.accounts.map(a=>a.id),['B','G']);
  assert.deepEqual(result.queue,['B']);
  assert.equal(result.accounts[0].action,'Review non-call options');
  assert.equal(result.accounts[0].status,'call_restricted');
  assert.deepEqual(result.accounts.map(a => a.canDial),[false,true]);
  center.workspaceAccounts.get('G').hasPhone = false;
  assert.equal(project(identity,crm,center).accounts[1].canDial,false);
  assert.equal(result.conversations.some(c=>c.id==='A'),false);
});
