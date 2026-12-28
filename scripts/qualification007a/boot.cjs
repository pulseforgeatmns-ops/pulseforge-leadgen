'use strict';
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const { once } = require('node:events');
const { fork } = require('node:child_process');

module.exports = async ({ read, env, before, evidence, root, set, save }) => {
  set('mission-engine-only');
  function launch(mode) {
    const child = fork(path.join(__dirname, 'worker.cjs'), [root, mode], {
      cwd:root, env, stdio:['ignore','pipe','pipe','ipc'],
    });
    let output='';
    for (const stream of [child.stdout,child.stderr]) stream.on('data', data=>{ output+=data; });
    const messages=[];
    child.on('message', message=>messages.push(message));
    const exited=once(child,'exit').then(([code])=>({
      code,...messages.findLast(message=>!message.barrier && !message.waiting),
      fallback:/Discovery profile store failed.*using in-memory/.test(output),
      duplicate:/duplicate key value/.test(output),
    }));
    return {child,exited,first:Promise.race([once(child,'message').then(([message])=>message),exited])};
  }
  const writer=launch('boot-hold');
  let contender;
  try {
    assert.deepEqual(await writer.first,{barrier:true});
    contender=launch('boot-contender');
    const {waiting}=await contender.first;
    assert(Number.isInteger(waiting));
    let blocked=false;
    const deadline=Date.now()+5000;
    while (!blocked && Date.now()<deadline && contender.child.exitCode===null) {
      blocked=(await read('SELECT cardinality(pg_blocking_pids('+waiting+')) > 0 AS blocked'))[0].blocked;
    }
    assert(blocked,'No PostgreSQL wait observed before releasing the first initializer');
    writer.child.send('continue');
    const outcomes=await Promise.all([writer.exited,contender.exited]);
    fs.writeFileSync(path.join(evidence,'boot.json'),JSON.stringify({blocked,outcomes}));
    assert.deepEqual(outcomes.map(item=>item.code),[0,0]);
    assert.deepEqual(outcomes.map(item=>item.seeded),[8,0]);
    assert(outcomes.every(item=>!item.fallback && !item.duplicate));
    assert.deepEqual(outcomes[0].visibility,outcomes[1].visibility);
    assert(outcomes[0].visibility.every(rows=>rows.length>0));
    const state=await save('mission-engine-only');
    assert.equal(state.discovery.length,8);
    assert.deepEqual(state.priority,before.priority);
    assert.deepEqual(state.sessions,before.sessions);
    assert.deepEqual(state.users,before.users);
    assert.deepEqual(state.sequences,before.sequences);
    assert.deepEqual(Object.keys(state.tables).filter(name=>
      state.tables[name].digest!==before.tables[name].digest),['discovery_profiles']);
  } finally {
    const workers=[writer,contender].filter(Boolean);
    workers.forEach(worker=>{if(worker.child.exitCode===null)worker.child.kill();});
    await Promise.all(workers.map(worker=>worker.exited));
  }
};
