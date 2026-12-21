'use strict';
const assert = require('node:assert/strict');
const { test } = require('node:test');
const { once } = require('node:events');
const { fork } = require('node:child_process');
const fs = require('node:fs');
const path = require('node:path');
const root = process.env.PF_006Z_TARGET;
const localRequire = require('node:module').createRequire(path.join(root, 'package.json'));
const { Pool } = localRequire('pg');
const { startDisposablePostgres } = localRequire('./test/helpers/disposablePostgres');
const { seedDiscoveryProfiles } = localRequire('./packages/capabilities/discovery/seedProfiles');
const { initialPriorities, unchanged, seeds, domains } = require('./validator.cjs');

const emptyBands = Object.fromEntries(domains.map(domain => [domain, {state:'normal', reason:null, evidence:[]}]));
const expected = { 10: emptyBands, 1: emptyBands };
const migration = name => fs.readFileSync(path.join(root,'migrations',name + '.sql'),'utf8');

test('fresh disposable component fixtures', async t => {
  const pg = await startDisposablePostgres('writes-006z-');
  const owner = new Pool({ connectionString: pg.connectionString });
  t.after(async () => { try { await owner.end(); } finally { await pg.stop(); } });
  await owner.query('CREATE ROLE pulseforge_runtime LOGIN NOINHERIT');
  let serial = 0;
  function launch(url, mode, cut = 0, tenant = '10') {
    const child = fork(path.join(__dirname, 'worker.cjs'), [root, mode, String(cut), tenant], {
      cwd: root,
      env: { ...process.env, DATABASE_URL: url, DATABASE_SSL: 'false', PF_PREPARED_RUNTIME_SCHEMA: '1' },
      stdio: ['ignore','inherit','inherit','ipc'],
    });
    const messages = [];
    child.on('message', message => messages.push(message));
    const first = Promise.race([once(child,'message').then(([m])=>m), once(child,'exit').then(([code])=>({code}))]);
    const done = once(child,'exit').then(([code])=>({code, ...messages.findLast(m=>!m.barrier)}));
    return {child, first, done};
  }
  async function fixture(fn) {
    const name = 'synthetic_' + ++serial;
    await owner.query('CREATE DATABASE ' + name);
    const url = new URL(pg.connectionString);
    assert.equal(url.hostname,'127.0.0.1');
    url.pathname = '/' + name;
    const db = new Pool({connectionString: url.href});
    const restricted = new URL(url.href);
    restricted.username = 'pulseforge_runtime';
    try {
      await db.query(migration('2026-07-27-discovery-profiles'));
      await db.query(migration('2026-08-16-living-command-deck-priority'));
      const grants = localRequire('./scripts/database/runtime-policy.cjs').permissions;
      for (const relation of ['command_deck_domain_priority','discovery_profiles']) {
        await db.query(`GRANT ${grants.get(relation).join(',')} ON public.${relation} TO pulseforge_runtime`);
      }
      const profiles = async () => (await db.query('SELECT * FROM discovery_profiles ORDER BY id,version')).rows;
      const priorities = async () => (await db.query('SELECT * FROM command_deck_domain_priority ORDER BY tenant_id,domain_id')).rows;
      await fn({db, profiles, priorities, run: (...args) => launch(restricted.href,...args)});
    } finally { await db.end(); }
  }

  await t.test('priority baseline, restart and controlled content transition', () => fixture(async ({priorities,run}) => {
    for (const tenant of ['10','1']) assert.equal((await run('priority',0,tenant).done).code,0);
    const before = await priorities();
    initialPriorities(before,['10','1'],expected);
    assert.equal((await run('priority').done).writes,0);
    unchanged(await priorities(),before);
    const transition = await run('priority-band').done;
    assert.equal(transition.code,0);
    assert.equal(transition.writes,1);
    const after = await priorities();
    const content = after.find(r=>r.tenant_id==='10' && r.domain_id==='content');
    assert.deepEqual([content.previous_state,content.priority_state,content.transition_reason,content.evidence_refs],
      ['normal','elevated','Synthetic evidence',[{kind:'content_recommendation',id:'fixture-rec',label:'Review fixture'}]]);
    unchanged(after.filter(row=>row!==content),before.filter(row=>!(row.tenant_id==='10' && row.domain_id==='content')));
  }));

  await t.test('simultaneous priority first loads expose false stored history', () => fixture(async ({priorities,run}) => {
    const children = [run('priority-race'),run('priority-race')];
    try {
      assert.deepEqual(await Promise.all(children.map(p=>p.first)),[{barrier:true},{barrier:true}]);
      children.forEach(p=>p.child.send('continue'));
      const outcomes = await Promise.all(children.map(p=>p.done));
      assert.deepEqual(outcomes.map(r=>r.code),[0,0]);
      const rows = await priorities();
      assert.equal(rows.length,4);
      assert.equal(rows.find(r=>r.domain_id==='content').previous_state,'normal');
      console.log('Observed first-load conflict with previous_state=normal', outcomes.map(r=>r.writes));
    } finally { children.forEach(p=>{if(p.child.exitCode===null)p.child.kill();}); await Promise.all(children.map(p=>p.done)); }
  }));

  await t.test('interrupted priority reconciliation commits a prefix and fills the remainder', () => fixture(async ({priorities,run}) => {
    assert.equal((await run('priority',2).done).code,86);
    const prefix = await priorities();
    assert.equal(prefix.length,2);
    assert.equal((await run('priority').done).writes,2);
    const after = await priorities();
    initialPriorities(after,['10'],expected);
    unchanged(after.filter(row=>prefix.some(old=>old.domain_id===row.domain_id)),prefix);
  }));

  await t.test('all eight discovery definitions and tenant visibility', () => fixture(async ({profiles,run}) => {
    const start = Date.now();
    const result = await run('discovery').done;
    assert.equal(result.code,0);
    const defs = seedDiscoveryProfiles();
    const rows = await profiles();
    seeds(rows,defs,start,Date.now());
    const visible = [10,1].map(id=>defs.filter(seed=>seed.status==='active' &&
      (seed.tenantId == null || String(seed.tenantId)===String(id)) &&
      (!seed.clientIds.length || seed.clientIds.map(String).includes(String(id)))).map(seed=>seed.id).sort());
    assert.deepEqual(result.visible,visible);
    console.log('Visible seeds by tenant',visible);
    assert.equal((await run('discovery').done).writes,0);
    unchanged(await profiles(),rows);
  }));

  await t.test('simultaneous discovery initialization surfaces PostgreSQL duplicate conflict', () => fixture(async ({profiles,run}) => {
    const start = Date.now();
    const children = [run('discovery-race'),run('discovery-race')];
    try {
      assert.deepEqual(await Promise.all(children.map(p=>p.first)),[{barrier:true},{barrier:true}]);
      children.forEach(p=>p.child.send('continue'));
      const outcomes = await Promise.all(children.map(p=>p.done));
      assert.deepEqual(outcomes.map(r=>r.code).sort(),[0,1]);
      assert.equal(outcomes.find(r=>r.code===1).error,'23505');
      seeds(await profiles(),seedDiscoveryProfiles(),start,Date.now());
      console.log('Observed duplicate discovery insert',outcomes.map(r=>[r.code,r.error,r.writes]));
    } finally { children.forEach(p=>{if(p.child.exitCode===null)p.child.kill();}); await Promise.all(children.map(p=>p.done)); }
  }));

  for (let cut = 1; cut <= 7; cut++) await t.test('discovery process exit after committed insert ' + cut,
    () => fixture(async ({profiles,run}) => {
      assert.equal((await run('discovery',cut).done).code,86);
      const partial = await profiles();
      assert.equal(partial.length,cut);
      assert.equal((await run('discovery').done).writes,0);
      unchanged(await profiles(),partial);
    }));

  await t.test('existing custom and historical profiles remain byte-equivalent', () => fixture(async ({db,profiles,run}) => {
    await db.query(`INSERT INTO discovery_profiles(id,version,name,status,tenant_id,client_ids)
      VALUES ('fiction','1.0','Prior','archived','1','[1]'),('fiction','2.0','Approved','approved','1','[1]'),
      ('custom','1.0','Draft','draft','10','[10]')`);
    const before = await profiles();
    assert.equal((await run('discovery').done).writes,0);
    unchanged(await profiles(),before);
  }));
});
