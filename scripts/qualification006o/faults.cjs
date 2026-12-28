'use strict';
const assert=require('node:assert/strict');
const mode=process.argv[2];
const {helper,pg,live,trace,closePostgresPool}=require('./lifecycle.cjs')(process.argv[3]);
async function probe(){
  const instance=await helper.startDisposablePostgres('006o-close-');
  const errors=[];
  try{
    const p=new pg.Pool({connectionString:instance.connectionString,max:1});
    const c=await p.connect();
    await c.query('SELECT 1');
    if(mode==='delayed'){
      const gate=Promise.withResolvers(),called=Promise.withResolvers();
      const end=c.end.bind(c);
      c.end=(...args)=>{called.resolve();return gate.promise.then(()=>end(...args));};
      // Force eviction before closing the pool. Pool.end resolves with the
      // evicted socket still held at the barrier.
      c.release();
      await called.promise;
      await p.end();
      let finished=false;
      const closing=closePostgresPool(p).then(()=>{finished=true;});
      await Promise.resolve();
      assert.equal(live.size,1);
      assert.equal(finished,false);
      gate.resolve();
      await closing;
      assert.equal(live.size,0);
    }else{
      c.release();
      if(mode==='failure'){
        const end=p.end.bind(p);
        p.end=async()=>{await end();throw Error('controlled cleanup failure');};
      }
      if(mode!=='normal')throw Error('interrupted setup');
    }
  }catch(e){errors.push(e);}
  try{await instance.stop();}catch(e){errors.push(e);}
  trace('probe ended',mode,live.size);
  if(live.size)errors.push(Error("pending physical clients"));
  if(errors.length)throw new AggregateError(errors,'fixture failures');
}
probe().catch(e=>{
  const report=err=>{console.error(err.message);for(const sub of err.errors||[])report(sub);};
  report(e);process.exitCode=1;
});
