'use strict';
const test=require('node:test');
const assert=require('node:assert/strict');
const {createHash}=require('node:crypto');
const hash=x=>createHash('sha256').update(JSON.stringify(x)).digest('hex');
const source=require('node:fs').readFileSync(require.resolve('../services/anchorQualificationTransfer'),'utf8');
const actor={id:'33',role:'manager',sessionId:'test'};
function fixture(){
  const domains=Array.from({length:30},(_,i)=>i+'.example.org');
  const baseline=domains.map((domain,index)=>({index,domain,queueId:index+1,
    reason:index<8?'prior_review_hold':index<12?'research_exhausted':'premises_unverified',sources:[{url:'https://'+domain}]}));
  const prior={to:'f6fd36d5104ca1425840dd3e21dc91490de8302d',from:'root',ramp:'r',inventory:'i',sender:'sender',rampEnd:42,inventoryEnd:43};
  const old={historyHash:hash(baseline),resumes:'inventoryKey',resolvedTransfer:'stopKey'};
  const rows=baseline.map(p=>({id:hash([hash(['prev','benchmark',p.index]),'anchor_search_result']),
    payload:{...p,transfer:'prev',reason:'premises_unverified'}}));
  const state={rows,old,prior,confirmed:false,revision:'a'.repeat(40),active:true};
  const db={query:async(sql,args)=>{
    if(sql.startsWith('SELECT id,payload'))return {rows:rows.slice().reverse()};
    if(sql.startsWith('SELECT payload'))return {rows:state.saved?[{payload:state.saved}]:[]};
    if(sql.startsWith('INSERT')){state.saved=args[2];return {rowCount:1};}
    assert.match(sql,/advisory_xact_lock|READ ONLY/);
  }};
  const deps={
    '../packages/acquisition-mission/DailyOutboundPolicy':{hash},
    './anchorV3':{need:(ok,code)=>{if(!ok)throw Error(code);}},
    './scoutBoundedAcquisitionBudget':{transaction:(_,fn)=>fn(db)},
    '../utils/freshConfirmation':{consume:async(_,p)=>state.confirmed && p.userId==='33' && p.sessionId==='test' && p.purpose==='anchor_qualification_transfer_v5'},
    './anchorReleaseTransfer':{domains,receipt:async()=>prior},
    './anchorSearchResumeTransfer':{key:'inventoryKey'},
    './anchorParallelResume':{oldTransfer:'stopKey'},
    './anchorRetrievalTransfer':{key:'prev',originals:async()=>baseline,receipt:async()=>old,
      bound:async(_,row,rev,kind)=>{assert.equal(rev,'db3b618baf58830bd69e5df16cf86b7a5300d2df');assert.equal(row.id,prior[kind]);}},
    './scoutQueueAdmission':{operator:async()=>{}},
    './anchorInventoryWorker':{context:async()=>({revision:state.revision,now:1}),last:async()=>({id:'i'}),
      validateEvent:()=>{if(!state.active)throw Error('inactive');return {expiresAt:43};}},
    './anchorRampGrant':{latest:async()=>({id:'r'}),validate:()=>({expiresAt:42,sender:'sender'})}
  };
  const m={};
  new Function('module','require','process',source)(m,k=>deps[k],{env:{EXA_API_KEY:'stub',PARALLEL_API_KEY:'stub'}});
  return {T:m.exports,db,state};
}
test('one fresh approval binds both existing grants and preserves inventory accounting',async()=>{
  const {T,db,state}=fixture();
  const {plan,planHash}=await T.approve(db,actor,{});
  assert.equal(plan.resumes,'inventoryKey');
  assert.notEqual(T.key,'prev');
  assert.equal(plan.resolvedTransfer,'stopKey');
  assert.equal(plan.count,30);
  await assert.rejects(T.approve(db,actor,{planHash}),/confirmation/);
  state.confirmed=true;
  await assert.rejects(T.approve(db,actor,{planHash:'stale'}),/confirmation/);
  assert.deepEqual(await T.approve(db,actor,{planHash}),{id:planHash});
  await assert.rejects(T.approve(db,actor,{planHash}),/closed/);
  for(const kind of ['inventory','ramp'])
    assert.equal(await T.bound(db,{id:state.prior[kind]},state.revision,kind),'root');
  for(const change of [{freeOnly:false},{perProvider24h:31},{sender:'other'},{inventoryEnd:44},{rampEnd:50},{resumes:'reset'},{to:'other'},{count:31}])
    assert.equal(T.linked({...plan,...change},state.prior,state.revision),false);
  state.old.extra=true;
  await assert.rejects(T.bound(db,{id:'r'},state.revision,'ramp'),/not_confirmed/);
});
test('bind all thirty, retain holds and reject changed or duplicate history',async()=>{
  const {T,db,state}=fixture();
  const results=await T.originals(db);
  assert.equal(results.filter(p=>p.reason==='premises_unverified').length,18);
  state.rows[12].payload.reason='interrupted_hold';
  assert.equal((await T.originals(db))[12].reason,'interrupted_hold');
  state.rows[2]=state.rows[1];
  await assert.rejects(T.originals(db),/history_changed/);
});
test('stale preview, expired grant or wrong actor cannot transfer',async()=>{
  const {T,db,state}=fixture();
  const {planHash}=await T.approve(db,actor,{});
  state.confirmed=true;
  state.rows[13].payload.reason='research_error';
  await assert.rejects(T.approve(db,actor,{planHash}),/confirmation/);
  await assert.rejects(T.approve(db,{...actor,id:'34'},{}),/actor/);
  state.active=false;
  await assert.rejects(T.approve(db,actor,{}),/inactive/);
  assert.equal(state.saved,undefined);
});
