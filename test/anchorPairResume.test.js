'use strict';
const test=require('node:test');
const assert=require('node:assert/strict');
const fs=require('node:fs');
const locks=require('../packages/acquisition-mission/TransactionalPersistence');
const {runWithTaskFence,currentTaskFence,assertTaskFenceOnClient}=require('../services/maxReliability/taskExecutionContext');
const src=fs.readFileSync(require.resolve('../services/anchorPairResume'),'utf8');
const m={};
new Function('module','require',src)(m,n=>n.endsWith('DailyOutboundPolicy')?{hash:JSON.stringify}:{key:'previous'});
const {approved,failedDiscovery,FROM}=m.exports;
test('resume only the exact failed discovery, never an active or partially completed sequence',()=>{
  const t={logical_key:'anchor-crm-prep:op:0:APPROVE_DISCOVERY',state:'failed',specialist:'scout',recovery_reason:'failed:transaction_rolled_back'};
  assert.ok(failedDiscovery([t],'op'));
  for(const rows of [[],[t,t],...[{state:'completed'},{state:'running'},{state:'awaiting_verification'},
    {specialist:'emmett'},{logical_key:'different'},{recovery_reason:'unknown'}].map(x=>[{...t,...x}])])
    assert.ok(!failedDiscovery(rows,'op'));
});
test('release rollover requires the same saved approval, owner, ramp and two drafts',()=>{
  const p={planHash:'98e3ef9e44386c819c601f15fce1facda50becb1b958227d8bc5fd2b5764825f',actor:'33',
    tenant:'10',purpose:'anchor_ready_pair_v1',release:FROM,ramp:'r',admissions:[{},{}],drafts:['a','b']};
  const prior={to:FROM,ramp:'r'};
  assert.ok(approved(p,prior));
  for(const x of [{planHash:'changed'},{release:'other'},{actor:'34'},{ramp:'other'},{drafts:['a','a']},{admissions:[]}])
    assert.ok(!approved({...p,...x},prior));
});
test('pair stage uses a dedicated mission lease and checks task ownership inside it',async()=>{
  const code=fs.readFileSync(require.resolve('../services/anchorScopedResumeCrmPreparation'),'utf8');
  const block=code.match(/const stagePool = [^;]+;/)[0];
  assert.match(code,/routeExecutionRequest\(request, \{ engine, tenantId: '10', pool: stagePool/);
  const select=new Function('pool','canonical','checkBindings','pairBindings',block+'return stagePool;');
  const log=[],missionId='mission_crm_lease_test';
  const canonical={query:async()=>{throw Error('read connection used');}};
  const client={query:async sql=>{
    log.push(sql);
    return {rows:sql.includes('AS locked')?[{locked:true}]:sql.includes('FOR SHARE')?[{id:'t'}]:[]};
  },release:()=>log.push('released')};
  const pool={query:canonical.query,connect:async()=>client};
  const pair=()=>{};
  assert.equal((await locks.acquireMissionDurableLock(missionId,canonical)).skipped,true);
  const {lease}=await locks.acquireMissionDurableLock(missionId,select(pool,canonical,pair,pair),{tenantId:'10'});
  try{
    await runWithTaskFence({taskId:'t',tenantId:'10',ownershipToken:'owner',fenceEpoch:1,missionId},async()=>{
      await assertTaskFenceOnClient(lease.client,currentTaskFence());
      await assert.rejects(assertTaskFenceOnClient({query:async()=>({rows:[]})},currentTaskFence()),{code:'durable_task_fenced'});
    });
    await lease.commit();
  }finally{await locks.releaseMissionDurableLock(missionId);}
  assert.ok(log.some(x=>x.includes('FOR SHARE')));
  assert.equal(log.at(-1),'released');
});
