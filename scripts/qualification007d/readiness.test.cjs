'use strict';
const assert = require('node:assert/strict');
const { fork } = require('node:child_process');
const { once } = require('node:events');
const path = require('node:path');
const { test } = require('node:test');
const root = process.env.PF_007D_TARGET || path.resolve(__dirname,'../..');
const { PHASES } = require(path.join(root,'utils/clientsStartup'));
const unavailable = [503,'startup unavailable'];
const healthy = [200,'ok'];

async function launch(t,scenario) {
  const worker=fork(path.join(__dirname,'http-worker.cjs'),[root,JSON.stringify(scenario)],
    {stdio:['ignore','inherit','inherit','ipc']});
  const events=[];
  worker.on('message',event=>events.push(event));
  const exited=once(worker,'exit');
  t.after(async()=>{
    if(worker.exitCode===null && worker.signalCode===null)worker.kill();
    await exited;
  });
  async function wait(predicate) {
    const earlier=events.find(predicate);
    if(earlier)return earlier;
    let listener;
    try {
      return await Promise.race([new Promise(resolve=>{
        listener=event=>{ if(predicate(event))resolve(event); };
        worker.on('message',listener);
      }),exited.then(([code,signal])=>{throw Error('Worker exited early '+(code??signal));})]);
    } finally { if(listener)worker.off('message',listener); }
  }
  const {port}=await wait(e=>e.port);
  let index=0;
  return {
    wait,
    release:()=>worker.send({release:true}),
    async snapshot(extra={}) {
      const snapshot=++index;
      worker.send({snapshot,...extra});
      return wait(e=>e.snapshot===snapshot);
    },
    async request() {
      const response=await fetch('http://127.0.0.1:'+port+'/healthz',{signal:AbortSignal.timeout(2500)});
      assert.equal(response.headers.get('set-cookie'),null);
      return [response.status,await response.text()];
    },
  };
}

for(const phase of [0,5]) test('concurrent probes return immediately while phase '+(phase+1)+' is pending',async t=>{
  const p=await launch(t,{hold:phase});
  await p.wait(e=>e.held);
  const probes=await Promise.all([p.request(),p.request(),p.request()]);
  const pending=await p.snapshot();
  p.release();
  await p.wait(e=>e.settled);
  assert.deepEqual(probes,[unavailable,unavailable,unavailable]);
  assert.equal(pending.sql,0);
  assert.deepEqual(await p.request(),healthy);
  assert.deepEqual(await p.request(),healthy);
  const state=await p.snapshot();
  assert.equal(state.sql,2);
  assert.equal(state.started,1);
  assert.deepEqual(state.phases,PHASES);
  console.log(JSON.stringify({heldPhase:PHASES[phase],beforeRelease:probes,afterRelease:[healthy,healthy],sql:[pending.sql,state.sql],phases:state.phases}));
});

for(const [index,phase] of PHASES.entries()) test('failure at '+phase+' stays unready',async t=>{
  const p=await launch(t,{fail:index});
  await p.wait(e=>e.settled);
  assert.deepEqual(await p.request(),unavailable);
  assert.deepEqual(await p.request(),unavailable);
  const state=await p.snapshot();
  assert.equal(state.sql,0);
  assert.equal(state.started,1);
  assert.deepEqual(state.phases,PHASES.slice(0,index+1));
  assert.deepEqual(state.logs.map(e=>e[1]),[
    ...PHASES.slice(0,index).map(phase=>({phase,outcome:'succeeded'})),
    {phase,outcome:'failed',sqlstate:'23514'},
  ]);
  assert.doesNotMatch(JSON.stringify(state.logs),/private|parameter/);
  console.log(JSON.stringify({failedPhase:phase,http:[unavailable,unavailable],sql:state.sql,phases:state.logs.map(e=>e[1])}));
});

for(const special of ['reject','true',1,null,false]) test('unready on startup result '+JSON.stringify(special),async t=>{
  const p=await launch(t,{special});
  await p.wait(e=>e.settled);
  assert.deepEqual(await p.request(),unavailable);
  const state=await p.snapshot();
  assert.equal(state.sql,0);
  assert.equal(state.started,1);
  assert.doesNotMatch(JSON.stringify(state.logs),/private|parameter/);
});

test('database recovery is probed freshly and healthy and failed processes stay independent',async t=>{
  const [good,bad]=await Promise.all([launch(t,{}),launch(t,{fail:0})]);
  await Promise.all([good.wait(e=>e.settled),bad.wait(e=>e.settled)]);
  assert.deepEqual(await Promise.all([good.request(),bad.request()]),[healthy,unavailable]);
  await good.snapshot({dbAvailable:false});
  assert.deepEqual(await good.request(),[503,'database unavailable']);
  await good.snapshot({dbAvailable:true});
  assert.deepEqual(await good.request(),healthy);
  assert.deepEqual(await bad.request(),unavailable);
  const [healthyState,failedState]=await Promise.all([good.snapshot(),bad.snapshot()]);
  assert.deepEqual([healthyState.sql,failedState.sql],[3,0]);
  assert.deepEqual([healthyState.started,failedState.started],[1,1]);
  assert.doesNotMatch(JSON.stringify([healthyState.logs,failedState.logs]),/private|parameter/);
  console.log(JSON.stringify({healthyProcess:[healthy,[503,'database unavailable'],healthy],
    failedProcess:[unavailable,unavailable],sql:[healthyState.sql,failedState.sql]}));
});
