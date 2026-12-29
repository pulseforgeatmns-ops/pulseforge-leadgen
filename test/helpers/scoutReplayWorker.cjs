'use strict';
// A fresh process, with no scheduler cache and no provider doubles. Any
// attempt to contact a provider will fail the process even if it is caught.
const guard=require('./denyExternalProviders.cjs');
const assert=require('node:assert/strict');
const {createTrackedPostgresPool,closePostgresPool}=require('./closePostgresPool');
async function run() {
  const uri=new URL(process.env.DATABASE_URL);
  assert.equal(uri.hostname,'127.0.0.1');
  assert.equal(uri.username,'pulseforge_runtime');
  assert.equal(uri.pathname,'/pulseforge_production'); // loopback containment fixture only
  assert.equal(process.env.RENDER_GIT_COMMIT,'a'.repeat(40));
  const runtime=createTrackedPostgresPool({connectionString:uri.href});
  // Only time is virtualized, as in the parent integration fixture.
  const clock=process.env.SCOUT_REPLAY_CLOCK;
  function query(c,s,args) {
    if(s.includes('FROM clock_timestamp() t'))
      return c.query(s.replace('FROM clock_timestamp() t','FROM (SELECT $1::timestamptz AS t) fixture'),[clock]);
    if(s.includes('clock_timestamp() AS instant, count'))
      return c.query(s.replace('clock_timestamp() AS instant','$1::timestamptz AS instant'),[clock]);
    return c.query(s,args);
  }
  const db={query:(...a)=>query(runtime,...a),async connect(){
    const c=await runtime.connect();
    return {release:x=>c.release(x),query:(...a)=>query(c,...a)};
  }};
  try {
    const result=await require('../../services/scoutQueueRecovery').runAutonomousScheduled(db);
    assert.equal(guard.attempts(),0);
    process.stdout.write('REPLAY '+JSON.stringify(result)+'\n');
  } finally {await closePostgresPool(runtime)}
}
run().catch(error=>{console.error(error);process.exitCode=1});
