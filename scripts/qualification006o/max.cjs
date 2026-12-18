'use strict';
// Compile the pinned bundle builder and lifecycle hooks under the original
// filename. Only the cases below are new. Run the original suite separately.
const fs=require('node:fs'), Module=require('node:module');
const file=process.cwd()+'/test/maxReliabilityOutboundAdapterPostgres.test.js';
const src=fs.readFileSync(file,'utf8');
const i=src.indexOf("test('concurrent executions");
if(i<0) throw Error('fixture drift');
const m=new Module(file);
m.filename=file;
m.paths=Module._nodeModulePaths(process.cwd());
m._compile(src.slice(0,i)+'\n('+scenarios.toString()+')()',file);

function scenarios(){
  const digest=k=>require('node:crypto').createHash('sha256').update(k).digest('hex').slice(0,16);
  const subject='outreach_intent_already_dispatched';
  const constraint='max_external_action_claims_one_outbound_per_subject';
  let seq=0;
  function log(...data){console.log(JSON.stringify([++seq,...data]));}
  function barrier(n){
    const gate=Promise.withResolvers();
    return ()=>{if(--n===0)gate.resolve();return gate.promise;};
  }
  function connected(client,label,hooks={}){
    const ledger=createExternalActionLedger({query:async(sql,args)=>{
      try{return await client.query(sql,args);}
      catch(e){log(label,e.code,e.constraint);hooks.error?.(e);throw e;}
    }});
    const traced={...ledger};
    for(const name of ['findBlockingForSubject','claim','markDispatchAttempted','recordProviderResult','markOutcomeUnknown']){
      traced[name]=async (...args)=>{
        const k=digest(args[0].idempotencyKey||args[0].excludeKey);
        log(label,name,k,'enter');
        await hooks.before?.(name,args[0]);
        const result=await ledger[name](...args);
        log(label,name,k,result?.outcome||result?.state||'empty',result?.code);
        await hooks.after?.(name,result);
        return result;
      };
    }
    return traced;
  }
  async function evidence(){
    const claims=(await fixture.pool.query('SELECT idempotency_key,state,attempt FROM max_external_action_claims ORDER BY idempotency_key')).rows;
    log('claims',claims.map(r=>[digest(r.idempotency_key),r.state,r.attempt]));
    log('audit',(await fixture.pool.query('SELECT id,subject_key_hash,event,from_state,to_state FROM max_reliability_audit ORDER BY id')).rows);
    assert.ok(claims.length && claims.every(r=>r.attempt===1));
  }
  function receipts(records){
    return records.map(r=>[r.prospectId,r.status,r.providerMessageId,r.providerErrorCode,!!r.deduplicated]);
  }
  test('five independent sessions at both claim barriers and exact reopen replay',{timeout:60000},async()=>{
    currentBundle=bundleFor('same');
    const clients=await Promise.all(Array.from({length:5},()=>fixture.pool.connect()));
    const calls=[],errors=[],offers=[];
    const lookup=[barrier(5),barrier(5)],insert=[barrier(5),barrier(5)],settle=[barrier(5),barrier(5)];
    const stub=async cmd=>{
      const id='synthetic-'+(calls.length+1);
      calls.push([digest(cmd.toEmail),id]);
      log('stub',id);
      return {success:true,providerMessageId:id};
    };
    let records;
    try{
      assert.equal(new Set(clients.map(c=>c.processID)).size,5);
      records=(await Promise.all(clients.map(async(c,i)=>{
        let j=-1;
        return run(connected(c,i,{
          before:async(name,arg)=>{
            if(name==='claim'){offers.push(arg);await insert[j]();}
            if(name==='markDispatchAttempted')await settle[j]();
          },
          after:async name=>{
            if(name==='findBlockingForSubject')await lookup[++j]();
            if(name==='claim')void settle[j]();
          },error:e=>errors.push(e)
        }),stub);
      }))).flatMap(x=>x.records);
      log('records',receipts(records));
    }finally{clients.forEach(c=>c.release(true));}
    await evidence();
    assert.equal(calls.length,2);
    assert.equal(new Set(calls.map(x=>x[0])).size,2);
    const sent=records.filter(r=>r.status===EXECUTION_RECORD_STATUS.SENT&&!r.deduplicated);
    assert.equal(sent.length,2);
    const reopened=createTrackedPostgresPool({connectionString:fixture.instance.connectionString});
    try{
      const ledger=createExternalActionLedger(reopened);
      const replay=await run(ledger,stub);
      log('restart',receipts(replay.records));
      assert.deepEqual(replay.records.map(r=>r.providerMessageId),sent.map(r=>r.providerMessageId).sort());
      assert.ok(replay.records.every(r=>r.deduplicated&&r.status===EXECUTION_RECORD_STATUS.SENT));
      const mismatch=await ledger.claim({...offers[0],requestFingerprint:'a'.repeat(64)});
      assert.equal(mismatch.code,'idempotency_key_reused');
      currentBundle=bundleFor('same','rev-2',' revised');
      const prior=await run(connected(reopened,'prior',{before(){assert.fail('must refuse before ledger');}}),stub,{existingRecords:sent});
      const found=await run(connected(reopened,'lookup'),stub);
      for(const r of [prior,found]){
        log('revision',receipts(r.records));
        assert.equal(r.records.length,2);
        assert.ok(r.records.every(x=>x.providerErrorCode===subject));
      }
      assert.equal(calls.length,2);
    }finally{await require('./helpers/closePostgresPool').closePostgresPool(reopened);}
    for(const r of records.filter(x=>x.status===EXECUTION_RECORD_STATUS.BLOCKED))
      assert.ok(['external_action_in_progress','external_action_outcome_unknown'].includes(r.providerErrorCode),r.providerErrorCode);
    assert.equal(errors.length,0);
  });
  test('revision crossing lookup, claim, dispatch and acknowledgement',{timeout:60000},async()=>{
    const [a,b]=await Promise.all([fixture.pool.connect(),fixture.pool.connect()]);
    const ready=Promise.withResolvers(),commit=Promise.withResolvers(),marked=Promise.withResolvers(),ack=Promise.withResolvers();
    const errors=[];
    let calls=0;
    const stub=async()=>{const id='barrier-'+(++calls);marked.resolve();await ack.promise;return {success:true,providerMessageId:id};};
    function single(rev){currentBundle=bundleFor('cross',rev,rev);currentBundle.sends.length=1;}
    try{
      single('revision');
      const revised=run(connected(b,'B',{before:async name=>{
        if(name==='claim'){ready.resolve();await commit.promise;}
      },error:e=>errors.push([e.code,e.constraint])}),stub);
      await Promise.race([ready.promise,revised.then(()=>assert.fail('missing lookup'))]);
      single('original');
      const first=run(connected(a,'A'),stub);
      await Promise.race([marked.promise,first.then(()=>assert.fail('missing dispatch'))]);
      commit.resolve();
      const blocked=await revised;
      ack.resolve();
      const won=await first;
      log('cross',receipts([...won.records,...blocked.records]));
      assert.deepEqual(errors,[['23505',constraint]]);
      assert.equal(blocked.records[0].providerErrorCode,subject);
      assert.equal(won.records[0].providerMessageId,'barrier-1');
      assert.equal(calls,1);
    }finally{commit.resolve();ack.resolve();a.release(true);b.release(true);}
  });
  test('uncertain attempt stays fenced after reconnect',async()=>{
    currentBundle=bundleFor('uncertain');currentBundle.sends.length=1;
    let calls=0;
    const fail=async()=>{calls++;throw Error('uncertain');};
    const c=await fixture.pool.connect();
    try{await assert.rejects(run(connected(c,'unknown'),fail),/uncertain/);}
    finally{c.release(true);}
    const repeated=await run(connected(fixture.pool,'retry'),fail);
    log('unknown',receipts(repeated.records));
    assert.equal(repeated.records[0].providerErrorCode,'external_action_outcome_unknown');
    assert.equal(calls,1);
    await evidence();
  });
}
