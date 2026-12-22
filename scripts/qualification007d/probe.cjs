'use strict';

const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const { once } = require('node:events');
const { spawn } = require('node:child_process');
const root = path.join(__dirname,'C');
const evidence = path.join(__dirname,'evidence');
const trace = path.join(evidence,'health-sql.jsonl');
const fault = path.join(evidence,'inject-health-error');
const timeline = path.join(evidence,'health-timeline.jsonl');
const log = entry=>fs.appendFileSync(timeline,JSON.stringify(entry)+'\n');
const chain = require('./C/utils/clientsStartup').PHASES;
const reportPhases = body=>[...body.matchAll(/phase: '([^']+)',\s*outcome: '([^']+)'/g)].map(m=>[m[1],m[2]]);
const allPhases = [...chain,'complete'].map(phase=>[phase,'succeeded']);

module.exports = async ({owner,config,read,report}) => {
  function launch(stage, env=config, entry='scripts/database/start-runtime.cjs') {
    const child=spawn(process.execPath,[
      '-r',path.join(__dirname,'health-sql.cjs'),
      '-r',path.join(__dirname,'observe-readiness.cjs'),entry,
    ],{cwd:root,env:{...env,PF_007D_SQL_TRACE:trace,
      PF_007D_HEALTH_FAULT:fault,PF_007D_STAGE:stage},stdio:['ignore','pipe','pipe','ipc']});
    const messages=[];
    let output='';
    child.on('message',message=>messages.push(message));
    for(const stream of [child.stdout,child.stderr])stream.on('data',part=>{output+=part;});
    const exited=once(child,'exit');
    async function wait(key) {
      const seen=messages.find(m=>Object.hasOwn(m,key));
      if(seen)return seen[key];
      let listener;
      try {
        return await Promise.race([new Promise(resolve=>{
          listener=message=>{if(Object.hasOwn(message,key))resolve(message[key]);};
          child.on('message',listener);
        }),exited.then(([code])=>{throw Error(stage+' exited before '+key+' ('+code+')');})]);
      } finally { if(listener)child.off('message',listener); }
    }
    return {stage,child,exited,messages,wait,output:()=>output,async stop() {
      if(child.exitCode===null&&child.signalCode===null)child.kill('SIGTERM');
      await exited;
    }};
  }

  async function request(app) {
    const port=await app.wait('port');
    const res=await fetch('http://127.0.0.1:'+port+'/healthz',{signal:AbortSignal.timeout(3000)});
    assert.equal(res.headers.get('set-cookie'),null);
    const outcome=[res.status,await res.text()];
    log({stage:app.stage,http:outcome});
    return outcome;
  }
  async function sessions() {
    return read("SELECT count(*)::int AS n, md5(coalesce(string_agg(to_jsonb(t)::text,'' ORDER BY sid),'')) AS digest FROM session t");
  }
  const invalid=launch('invalid-binding',{...config,PF_DB_RUNTIME_ROLE:'fixture_invalid'});
  const [exit]=await invalid.exited;
  assert.equal(exit,1);
  assert.deepEqual(invalid.messages,[]);
  assert.match(invalid.output(),/database runtime policy failed/);
  log({stage:'invalid-binding',exit,listener:false});

  const [constraint]=await read("SELECT pg_get_constraintdef(oid) AS ddl FROM pg_constraint WHERE conrelid='prospects'::regclass AND conname='prospects_status_check'");
  assert.match(constraint.ddl,/^CHECK /);
  await owner.query('ALTER TABLE prospects DROP CONSTRAINT prospects_status_check');
  const failed=launch('missing-constraint');
  let restored=false;
  try {
    assert.equal(await failed.wait('completed'),false);
    const before=await sessions();
    const actual=await request(failed);
    assert.deepEqual(actual,[503,'startup unavailable']);
    assert.deepEqual(reportPhases(failed.output()),[[chain[0],'failed']]);
    log({stage:failed.stage,listener:true,phases:reportPhases(failed.output())});
    await owner.query('ALTER TABLE prospects ADD CONSTRAINT prospects_status_check '+constraint.ddl);
    restored=true;
    const healthy=launch('owner-corrected-restart');
    try {
      assert.equal(await healthy.wait('completed'),true);
      assert.deepEqual(reportPhases(healthy.output()),allPhases);
      log({stage:healthy.stage,phases:reportPhases(healthy.output())});
      assert.deepEqual(await Promise.all([request(failed),request(healthy)]),
        [[503,'startup unavailable'],[200,'ok']]);
      fs.writeFileSync(fault,'fixture');
      assert.deepEqual(await request(healthy),[503,'database unavailable']);
      fs.unlinkSync(fault);
      assert.deepEqual(await request(healthy),[200,'ok']);
      assert.deepEqual(reportPhases(healthy.output()),allPhases);
      assert.deepEqual(await sessions(),before);
      assert.deepEqual(await report.recheck(),report.history);
    } finally {
      if(fs.existsSync(fault))fs.unlinkSync(fault);
      await healthy.stop();
    }
  } finally {
    await failed.stop();
    if(!restored)await owner.query('ALTER TABLE prospects ADD CONSTRAINT prospects_status_check '+constraint.ddl);
  }
  const modes=[
    ['managed-only',{...config},'scripts/database/start-runtime.cjs'],
    ['legacy-owner',{...config,DATABASE_URL:owner.options.connectionString},'server.js'],
  ];
  for(const [name,env,entry] of modes) {
    delete env.PF_PREPARED_RUNTIME_SCHEMA;
    if(name==='legacy-owner')delete env.PF_DB_RUNTIME_ROLE;
    assert.equal(new URL(env.DATABASE_URL).hostname,'127.0.0.1');
    const app=launch(name,env,entry);
    try {
      assert.equal(await app.wait('completed'),true);
      assert.deepEqual(reportPhases(app.output()),allPhases);
      assert.deepEqual(await request(app),[200,'ok']);
      const [client]=await read('SELECT active,enabled_agents FROM clients WHERE id=2');
      // Later legacy AO phases re-enter client architecture and restore
      // its default agents. The managed path leaves the list empty.
      const agents=name==='legacy-owner'?
        ['scout','emmett','paige','faye','vera','max','rex']:[];
      assert.deepEqual(client,{active:false,enabled_agents:agents});
      log({stage:app.stage,phases:reportPhases(app.output()),client});
    } finally {await app.stop();}
  }
  const queries=fs.readFileSync(trace,'utf8').trim().split('\n').map(JSON.parse);
  assert.deepEqual(queries,[
    {stage:'owner-corrected-restart',outcome:'ok'},
    {stage:'owner-corrected-restart',outcome:'22012'},
    {stage:'owner-corrected-restart',outcome:'ok'},
    {stage:'managed-only',outcome:'ok'},
    {stage:'legacy-owner',outcome:'ok'},
  ]);
  const retirement=fs.readFileSync(trace+'.mira','utf8').trim().split('\n').map(JSON.parse);
  assert.deepEqual(retirement,[
    {stage:'owner-corrected-restart',rows:0},
    {stage:'managed-only',rows:1},
    {stage:'legacy-owner',rows:1},
  ]);
  assert.deepEqual(await report.recheck(),report.history);
};
