'use strict';
const {test}=require('node:test');
const assert=require('node:assert/strict');
const fs=require('node:fs');
const {startDisposablePostgres}=require('./helpers/disposablePostgres');
const {createTrackedPostgresPool,closePostgresFixture}=require('./helpers/closePostgresPool');
const {createExternalActionLedger,requestFingerprint}=require('../services/maxReliability/externalActionLedger');
const {createDurableExecutionOwnership}=require('../services/maxReliability/durableExecutionOwnership');
const index='max_external_action_claims_one_outbound_per_subject';
const progress='external_action_in_progress', unknown='external_action_outcome_unknown';
const subject='outreach_intent_already_dispatched';
const input=name=>({tenantId:'10',idempotencyKey:name,subjectRef:'prospect:'+name,
  missionId:'mission',actionKind:'amo_outbound_email',requestFingerprint:requestFingerprint(name)});
function blocked(r,code){
  assert.equal(r.outcome,'blocked');
  assert.equal(r.code,code);
  assert.ok(!JSON.stringify(r).includes('ownerToken'));
}

test('006P controlled faults on committed PostgreSQL winners',async t=>{
  const instance=await startDisposablePostgres('claim-006p-');
  const pool=createTrackedPostgresPool({connectionString:instance.connectionString});
  t.after(()=>closePostgresFixture(pool,instance));
  for(const file of ['003-reliability-core','004-durable-execution-ownership'])
    await pool.query(fs.readFileSync('migrations/2026-11-25-max-p0-'+file+'.sql','utf8'));
  const ledger=createExternalActionLedger(pool);
  const own=async x=>({...x,ownerToken:(await ledger.claim(x)).ownerToken});
  // Only the specified statement fails. All reads, transitions and audit
  // writes use the real schema. The fault is never a fabricated winner.
  async function inject(x,{update=false,error,read=false}={}){
    const fault=error||Object.assign(Error('injected named collision'),{code:'23505',constraint:index});
    let count=0;
    const adapter={query:async(sql,args)=>{
      if((update?/UPDATE max_external_action_claims/:/INSERT INTO max_external_action_claims/).test(sql)){
        count++;throw fault;
      }
      if(read && sql.includes('SELECT * FROM max_external_action_claims'))throw Error('injected read failure');
      return pool.query(sql,args);
    }};
    try{return await createExternalActionLedger(adapter).claim(x);}
    finally{assert.equal(count,1);}
  }
  await t.test('injected identical winner in progress',async()=>{
    const x=input('claimed');await own(x);
    blocked(await inject(x),progress);
  });
  await t.test('injected dispatch and unknown refuse without reclaim',async()=>{
    const x=input('uncertain'),h=await own(x);
    await ledger.markDispatchAttempted(h);
    blocked(await inject(x),unknown);
    await ledger.markOutcomeUnknown(h);
    blocked(await inject(x),unknown);
    assert.equal((await ledger.get('10',x.idempotencyKey)).attempt,1);
  });
  await t.test('injected acknowledged and verified receipt, identity and mismatch audit',async()=>{
    const x=input('sent'),h=await own(x);
    await ledger.markDispatchAttempted(h);
    await ledger.recordProviderResult(h,{success:true,providerMessageId:'synthetic-ref'});
    const replay=async()=>{
      const receipt=await ledger.get('10','sent');
      assert.equal(receipt.providerRef,'synthetic-ref');
      assert.deepEqual(await inject(x),{outcome:'replay',receipt});
    };
    await replay();
    await ledger.reconcile({...x,resolution:'verified',evidence:{source:'fixture'}});
    await replay();
    for(const change of [{requestFingerprint:requestFingerprint('changed')},{actionKind:'other'}])
      blocked(await inject({...x,...change}),'idempotency_key_reused');
    const audit=await pool.query("SELECT id FROM max_reliability_audit WHERE event='claim_rejected_fingerprint_mismatch'");
    assert.equal(audit.rowCount,2);
    for(const change of [{missionId:'other'},{subjectRef:'other'}]){
      for(const r of [await inject({...x,...change}),await ledger.claim({...x,...change})]){
        blocked(r,'idempotency_key_reused');assert.equal(r.receipt,null);
      }
    }
    const other={...x,tenantId:'11'};
    const missing=await inject(other);
    blocked(missing,progress);assert.equal(missing.receipt,null);
    await own(other);blocked(await inject(other),progress);
    const revised=await ledger.claim({...x,idempotencyKey:'revised'});
    blocked(revised,subject);assert.equal(revised.receipt,null);
  });
  await t.test('unreadable and unrelated SQL failures propagate',async()=>{
    await assert.rejects(inject(input('read'),{read:true}),/injected read failure/);
    for(const fields of [{code:'23505',constraint:'other'},{code:'42501',constraint:index}]){
      const error=Object.assign(Error('injected unrelated'),fields);
      await assert.rejects(inject(input('unrelated'),{error}),e=>e===error);
    }
  });
  for(const name of ['failed_definitive','abandoned_not_dispatched']){
    await t.test(name+' collision cannot grant ownership or change attempts',async()=>{
      const x=input(name),h=await own(x);
      if(name==='failed_definitive'){
        await ledger.markDispatchAttempted(h);
        await ledger.recordProviderResult(h,{success:false,definitive:true});
      }else await ledger.releaseUndispatched(h);
      const before=await ledger.get('10',name);
      assert.equal(before.state,name);
      blocked(await inject(x),progress);
      blocked(await inject(x,{update:true}),subject);
      assert.deepEqual(await ledger.get('10',name),before);
      const pair=await Promise.all([ledger.claim(x),ledger.claim(x)]);
      assert.equal(pair.filter(r=>r.outcome==='claimed').length,1);
      blocked(pair.find(r=>r.outcome!=='claimed'),progress);
      assert.equal((await ledger.get('10',name)).attempt,2);
      await assert.rejects(ledger.markDispatchAttempted(h));
    });
  }
  await t.test('actual competing subject blocks reclaim without changing the loser',async()=>{
    const x=input('loser');await ledger.releaseUndispatched(await own(x));
    await own({...x,idempotencyKey:'other-winner'});
    const before=await ledger.get('10','loser');
    const result=await ledger.claim(x);
    blocked(result,subject);assert.equal(result.receipt,null);
    assert.deepEqual(await ledger.get('10','loser'),before);
  });
  await t.test('task-linked marker and untasked reclaim stay fenced',async()=>{
    const {task}=await createDurableExecutionOwnership(pool).accept({tenantId:'10',logicalKey:'task-006p',
      specialist:'research',immutableInput:{n:1},dependencyRefs:[{id:'mission',version:'1'}],retryBudget:2});
    const x=input('task'),h=await own({...x,taskId:task.id});
    await assert.rejects(ledger.markDispatchAttempted(h),{code:'durable_task_fenced'});
    await ledger.releaseUndispatched(h);
    blocked(await ledger.claim(x),'external_action_task_linked');
    assert.equal((await ledger.get('10','task')).attempt,1);
  });
});
