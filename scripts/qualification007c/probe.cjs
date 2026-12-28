'use strict';

const fs = require('node:fs');
const path = require('node:path');
const assert = require('node:assert/strict');
const { once } = require('node:events');
const { spawn, spawnSync } = require('node:child_process');
const { createHash } = require('node:crypto');
const ready = ['ensureClientArchitecture','ensureEmmettAutosendSchema','enforceMiraClientState',
  'ensureAoFieldSchema','ensureAoProspectRoutingSchema','ensureAoCrmSchema','complete'];
const hash = value => createHash('sha256').update(JSON.stringify(value)).digest('hex');

module.exports = async ({read,owner,config,report}) => {
  const root = path.join(__dirname,'C'), evidence = path.join(__dirname,'evidence');
  const mode=fs.readFileSync(path.join(__dirname,'probe-mode'),'utf8').trim();
  assert.equal(mode,'acceptance');
  const env={...config,PF_007B_EVIDENCE:evidence,
    NODE_OPTIONS:'--require='+path.join(__dirname,'client-trace.cjs')+' --require='+path.join(__dirname,'mira-trace.cjs')};
  const snapshot = async () => ({
    clients:await read('SELECT id, xmin::text AS version, to_jsonb(clients) AS fields FROM clients ORDER BY id'),
    sequence:(await read('SELECT last_value::text,is_called FROM clients_id_seq'))[0],
  });
  const versionDelta=(before,after)=>after.clients.filter((row,index)=>row.version!==before.clients[index].version);
  function summary(before,after) {
    return { sequence:[before.sequence,after.sequence],
      rows:versionDelta(before,after).map(row=>{
        const old=before.clients.find(oldRow=>oldRow.id===row.id);
        return {id:row.id, versions:[old?.version,row.version], fingerprints:[hash(old?.fields),hash(row.fields)],
          changedFields:Object.keys(row.fields).filter(key=>!require('node:util').isDeepStrictEqual(old?.fields[key],row.fields[key]))};
      }) };
  }
  function unchangedStartup(before,after) {
    assert.deepEqual(after,before);
    return summary(before,after);
  }
  const log=data=>fs.appendFileSync(path.join(evidence,'client-probe.jsonl'),JSON.stringify(data)+'\n');

  async function launch(stage, expected='success', settings=env) {
    const child=spawn(process.execPath,['-r','./test/helpers/runtimeServer.cjs','scripts/database/start-runtime.cjs'],{
      cwd:root,env:{...settings,PF_007B_STAGE:stage},stdio:['ignore','pipe','pipe','ipc'],
    });
    const output=[];
    for(const stream of [child.stdout,child.stderr]) stream.on('data',chunk=>output.push(String(chunk)));
    const exited=once(child,'exit');
    let port;
    try {
      const result=await Promise.race([once(child,'message'),exited.then(()=>null)]);
      if(result) [port]=result;
      if(expected==='success') {
        assert(Number.isInteger(port),'Expected completed restricted startup for '+stage);
        const response=await fetch('http://127.0.0.1:'+port+'/healthz');
        assert.equal(response.status,200);
        await response.arrayBuffer();
      } else assert.equal(result,null,'Failed prerequisites must not signal test readiness');
    } finally {
      if(child.exitCode===null && child.signalCode===null)child.kill('SIGTERM');
      await exited;
    }
    const body=output.join('');
    const phases=[...body.matchAll(/phase: '([^']+)',\s*outcome: '([^']+)'/g)].map(m=>[m[1],m[2]]);
    if(expected==='success') {
      assert.deepEqual(phases,ready.map(phase=>[phase,'succeeded']));
      assert.doesNotMatch(body,/Unexpected external transport/);
    } else {
      assert(phases.length===0 && body.includes('database runtime policy failed')
        || require('node:util').isDeepStrictEqual(phases,[[ready[0],'failed']]),'Expected preflight or first-phase refusal');
    }
    log({stage,expected,portSignalled:Boolean(port),phases});
  }

  async function observeRefusedPhase() {
    const stage='actual-process-missing-constraint';
    const child=spawn(process.execPath,['-r',path.join(__dirname,'observe-readiness.cjs'),
      'scripts/database/start-runtime.cjs'],{
      cwd:root,env:{...env,PF_007B_STAGE:stage},stdio:['ignore','pipe','pipe','ipc'],
    });
    let body='', port, completed;
    for(const stream of [child.stdout,child.stderr]) stream.on('data',chunk=>{body+=chunk;});
    const exited=once(child,'exit');
    const observed=new Promise(resolve=>child.on('message',event=>{
      if ('port' in event) port=event.port;
      if ('completed' in event) completed=event.completed;
      if (port && completed!==undefined) resolve();
    }));
    try {
      await Promise.race([observed,exited]);
      const phases=[...body.matchAll(/phase: '([^']+)',\s*outcome: '([^']+)'/g)].map(m=>[m[1],m[2]]);
      if (completed!==undefined) {
        assert.equal(completed,false);
        assert.deepEqual(phases,[[ready[0],'failed']]);
      } else assert.match(body,/database runtime policy failed/);
      let http=null;
      if(port) {
        const response=await fetch('http://127.0.0.1:'+port+'/healthz');
        http=response.status;
        await response.arrayBuffer();
      }
      log({stage,completed:completed??null,listening:Boolean(port),http,phases});
    } finally {
      if(child.exitCode===null && child.signalCode===null)child.kill('SIGTERM');
      await exited;
    }
  }

  for(const stage of ['initial','restart']) {
    const before=await snapshot();
    await launch(stage);
    const after=await snapshot();
    log({stage,...summary(before,after)});
    log({stage,physical:unchangedStartup(before,after)});
  }
  const helper=spawnSync(process.execPath,['-r','./test/helpers/denyExternalProviders.cjs',
    path.join(__dirname,'readonly-helper.cjs'),root],{cwd:root,env,encoding:'utf8'});
  assert.equal(helper.status,0);
  const readonly=JSON.parse(helper.stdout.trim().split('\n').at(-1));
  assert.equal(readonly.outcome,'ok');
  assert.deepEqual(readonly.statements,Array(12).fill('SELECT'));
  log({readonly});

  await owner.query(`UPDATE clients SET name='Synthetic operator name', active=false, enabled_agents='{}'
    WHERE id=11;
    UPDATE clients SET enabled_agents='{}', notes='Synthetic operator notes', sender_email=NULL,
      operator_switchable=false, autosend_enabled=false WHERE slug='studio-substral'`);
  const edited=await snapshot();
    await Promise.all([launch('concurrent-1'),launch('concurrent-2')]);
    const afterConcurrent=await snapshot();
    log({stage:'concurrent',operatorFieldsPreserved:true,physical:unchangedStartup(edited,afterConcurrent)});

    const [constraint]=await read("SELECT pg_get_constraintdef(oid) AS ddl FROM pg_constraint WHERE conrelid='prospects'::regclass AND conname='prospects_status_check'");
    assert.match(constraint.ddl,/^CHECK /);
    await owner.query('ALTER TABLE prospects DROP CONSTRAINT prospects_status_check');
    try {
      await launch('missing-status-constraint','refusal');
      await observeRefusedPhase();
      assert.deepEqual(await snapshot(),afterConcurrent);
    } finally {
      await owner.query('ALTER TABLE prospects ADD CONSTRAINT prospects_status_check '+constraint.ddl);
    }
    await launch('owner-corrected-retry');
    log({stage:'owner-corrected-retry',physical:unchangedStartup(afterConcurrent,await snapshot())});
  assert.deepEqual(await report.recheck(),report.history);
  const queries=fs.readFileSync(path.join(evidence,'client-statements.jsonl'),'utf8').trim().split('\n').map(JSON.parse);
  assert(queries.length>=5*12);
  assert(queries.every(query=>query.verb==='SELECT' && query.kind==='prerequisite' && query.outcome==='ok'));
  const retirements=fs.readFileSync(path.join(evidence,'mira-statements.jsonl'),'utf8').trim().split('\n').map(JSON.parse);
  assert.deepEqual(retirements.map(row=>row.stage).sort(),['initial','restart','concurrent-1','concurrent-2','owner-corrected-retry'].sort());
  assert(retirements.every(row=>row.role==='pulseforge_runtime' && row.verb==='UPDATE' &&
    row.affected===0 && row.outcome==='ok' && JSON.stringify(row.ids)==='[2,5]'));
  // Deliberate drift uses the same fixture only after all compliant startup
  // snapshots and independent prerequisite failure observations are saved.
  await owner.query("UPDATE clients SET active = true, enabled_agents = ARRAY['fixture'] WHERE id=2");
  const drift=await snapshot();
  await launch('deliberate-drift');
  const repaired=await snapshot();
  assert.deepEqual(repaired.sequence,drift.sequence);
  for (const row of repaired.clients) {
    const previous=drift.clients.find(item=>item.id===row.id);
    if (row.id===2) {
      assert.notEqual(row.version,previous.version);
      assert.deepEqual(row.fields,{...previous.fields,active:false,enabled_agents:[]});
    } else assert.deepEqual(row,previous);
  }
  await launch('post-drift-restart');
  unchangedStartup(repaired,await snapshot());
  const managed={...env};
  delete managed.PF_PREPARED_RUNTIME_SCHEMA;
  await launch('managed-only', 'success', managed);
  const retired=(await snapshot()).clients.find(row=>row.id===2).fields;
  assert.equal(retired.active,false);
  assert.deepEqual(retired.enabled_agents,[]);
  const modeTraces=fs.readFileSync(path.join(evidence,'mira-statements.jsonl'),'utf8').trim().split('\n').map(JSON.parse);
  for (const [stage,affected] of [['deliberate-drift',1],['post-drift-restart',0],['managed-only',1]]) {
    assert.deepEqual(modeTraces.filter(row=>row.stage===stage).map(row=>row.affected),[affected]);
  }
  const offline={...managed,DATABASE_URL:owner.options.connectionString,PF_007B_STAGE:'legacy-mode'};
  delete offline.PF_DB_RUNTIME_ROLE;
  delete offline.PF_RESTRICTED_RUNTIME;
  const legacy=spawnSync(process.execPath,['-r','./test/helpers/denyExternalProviders.cjs',
    path.join(__dirname,'legacy.cjs')],{cwd:root,env:offline,encoding:'utf8'});
  assert.equal(legacy.status,0,legacy.stderr);
  log({legacy:JSON.parse(legacy.stdout.trim().split('\n').at(-1))});
  const final=(await snapshot()).clients.find(row=>row.id===2).fields;
  assert.equal(final.active,false);
  assert.deepEqual(final.enabled_agents,[]);
  const legacyTrace=fs.readFileSync(path.join(evidence,'mira-statements.jsonl'),'utf8').trim().split('\n').map(JSON.parse);
  assert.deepEqual(legacyTrace.filter(row=>row.stage==='legacy-mode').map(row=>row.affected),[1]);
  assert.deepEqual(await report.recheck(),report.history);

};
