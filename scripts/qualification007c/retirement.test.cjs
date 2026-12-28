'use strict';

const assert = require('node:assert/strict');
const { test } = require('node:test');
const { once } = require('node:events');
const { fork } = require('node:child_process');
const { createRequire } = require('node:module');
const path = require('node:path');
const root = process.env.PF_007C_TARGET || path.resolve(__dirname, '../..');
const local = createRequire(path.join(root, 'package.json'));
const { Pool } = local('pg');
const { startDisposablePostgres } = local('./test/helpers/disposablePostgres');

test('Mira retirement preserves physical versions and corrects drift', async t => {
  const pg = await startDisposablePostgres('mira-startup-007c-');
  const owner = new Pool({ connectionString: pg.connectionString });
  t.after(async () => { try { await owner.end(); } finally { await pg.stop(); } });
  await owner.query('CREATE ROLE pulseforge_runtime LOGIN NOINHERIT');

  let count = 0;
  async function fixture(retired, probe) {
    const database = 'fixture_' + ++count;
    await owner.query('CREATE DATABASE ' + database);
    const url = new URL(pg.connectionString);
    assert.equal(url.hostname, '127.0.0.1');
    url.pathname = '/' + database;
    const db = new Pool({ connectionString: url.href });
    url.username = 'pulseforge_runtime';
    const children = [];
    const launch = action => {
      const child = fork(path.join(__dirname,'worker.cjs'), [root,action || 'once'], {
        cwd: root, env: { ...process.env, DATABASE_URL: url.href, DATABASE_SSL: 'false' },
        stdio: ['ignore','inherit','inherit','ipc'],
      });
      const messages = [];
      child.on('message',message=>messages.push(message));
      const done = once(child,'exit').then(([code])=>({ code, ...messages.findLast(m=>!m.attempting && !m.held) }));
      const until = key => {
        const existing=messages.find(message=>Object.hasOwn(message,key));
        if (existing) return Promise.resolve(existing);
        const arrived=new Promise(resolve=>{
          const receive=message=>{
            if(Object.hasOwn(message,key)) { child.off('message',receive); resolve(message); }
          };
          child.on('message',receive);
          void done.then(()=>child.off('message',receive));
        });
        return Promise.race([arrived,done.then(result=>{throw Error('Child exited before '+key+': '+JSON.stringify(result));})]);
      };
      const state={child,done,until};
      children.push(state);
      return state;
    };
    try {
      await db.query(`CREATE TABLE clients(
        id SERIAL PRIMARY KEY, active boolean, enabled_agents text[], label text NOT NULL,
        field_stamp timestamptz DEFAULT clock_timestamp()
      )`);
      const permissions=local('./scripts/database/runtime-policy.cjs').permissions.get('clients');
      assert(permissions.includes('UPDATE') && permissions.includes('SELECT'));
      await db.query('GRANT SELECT, UPDATE ON clients TO pulseforge_runtime');
      for (const [id,active,agents] of [...retired,[10,true,['mira']],[11,false,['scout']],[12,null,null]]) {
        await db.query("INSERT INTO clients(id,active,enabled_agents,label) VALUES($1,$2,$3,'fixture')",[id,active,agents]);
      }
      const snapshot=async()=>({
        clients:(await db.query('SELECT *,xmin::text AS version FROM clients ORDER BY id')).rows,
        sequence:(await db.query('SELECT last_value::text,is_called FROM clients_id_seq')).rows[0],
      });
      await probe({ db,launch,snapshot });
    } finally {
      for(const item of children) if(item.child.exitCode===null && item.child.signalCode===null)item.child.kill();
      await Promise.all(children.map(item=>item.done));
      await db.end();
    }
  }

  function verify(before,after,changed) {
    assert.deepEqual(after.sequence,before.sequence);
    assert.deepEqual(after.clients.map(row=>row.id),before.clients.map(row=>row.id));
    for(const [index,old] of before.clients.entries()) {
      const row=after.clients[index];
      if(changed.includes(row.id)) {
        assert.notEqual(row.version,old.version);
        assert.deepEqual(row,{...old,active:false,enabled_agents:[],version:row.version});
      } else assert.deepEqual(row,old);
    }
  }

  for (const [name, rows, changed] of [
    ['absent IDs',[],[]],
    ['compliant ID 2',[[2,false,[]]],[]],
    ['compliant ID 5',[[5,false,[]]],[]],
    ['both compliant',[[2,false,[]],[5,false,[]]],[]],
    ['active ID 2',[[2,true,[]]],[2]],
    ['active ID 5',[[5,true,[]]],[5]],
    ['NULL active and array',[[2,null,[]],[5,false,null]],[2,5]],
    ['mixed nonempty and compliant',[[2,false,['mira']],[5,false,[]]],[2]],
    ['mixed compliant and disabled-array drift',[[2,false,[]],[5,false,['mira']]],[5]],
    ['both fields NULL',[[5,null,null]],[5]],
  ]) await t.test(name,()=>fixture(rows,async({launch,snapshot})=>{
    const before=await snapshot();
    const first=launch();
    assert.deepEqual((await first.until('attempting')).params,[[2,5]]);
    assert.deepEqual(await first.done,{code:0,affected:changed.length,statements:1});
    const after=await snapshot();
    verify(before,after,changed);
    assert.deepEqual(await launch().done,{code:0,affected:0,statements:1});
    verify(after,await snapshot(),[]);
  }));

  for(const outcome of ['commit','rollback']) await t.test('concurrent callers after first writer '+outcome,
    ()=>fixture([[2,true,['mira']],[5,false,[]]],async({db,launch,snapshot})=>{
      const before=await snapshot();
      const first=launch(outcome);
      assert.equal((await first.until('held')).affected,1);
      verify(before,await snapshot(),[]);
      const second=launch();
      const pid=(await second.until('attempting')).attempting;
      const deadline=Date.now()+5000;
      let waiting=false;
      while(!waiting && Date.now()<deadline && second.child.exitCode===null) {
        waiting=(await db.query('SELECT cardinality(pg_blocking_pids($1))>0 AS blocked',[pid])).rows[0].blocked;
      }
      assert.ok(waiting,'Expected PostgreSQL row lock contention');
      first.child.send('release');
      assert.deepEqual(await first.done,{code:0,affected:1,statements:1});
      assert.deepEqual(await second.done,{code:0,affected:outcome==='commit'?0:1,statements:1});
      const after=await snapshot();
      verify(before,after,[2]);
      assert.deepEqual(await launch().done,{code:0,affected:0,statements:1});
      verify(after,await snapshot(),[]);
    }));

  await t.test('SQL failure rolls back atomically and stops phase three until explicit retry',
    ()=>fixture([[2,true,['mira']],[5,true,['mira']]],async({db,launch,snapshot})=>{
      await db.query('ALTER TABLE clients ADD CONSTRAINT synthetic_private_failure CHECK (id<>5 OR active IS TRUE)');
      const before=await snapshot();
      const failure=await launch('phase').done;
      assert.deepEqual(failure,{code:0,affected:null,statements:1,complete:false,phases:[
        {phase:'ensureClientArchitecture',outcome:'succeeded'},
        {phase:'ensureEmmettAutosendSchema',outcome:'succeeded'},
        {phase:'enforceMiraClientState',outcome:'failed',sqlstate:'23514'},
      ]});
      verify(before,await snapshot(),[]);
      await db.query('ALTER TABLE clients DROP CONSTRAINT synthetic_private_failure');
      const success=await launch('phase').done;
      assert.equal(success.complete,true);
      assert.equal(success.affected,2);
      assert.equal(success.statements,1);
      verify(before,await snapshot(),[2,5]);
    }));
});
