'use strict';

const { test } = require('node:test');
const assert = require('node:assert/strict');
const vm = require('node:vm');
const fs = require('node:fs');
const path = require('node:path');
const root = process.env.PF_007B_TARGET || path.resolve(__dirname, '../..');
const { runClientsStartup, PHASES } = require(path.join(root, 'utils/clientsStartup'));

function fixture({managed = true, flag = '1'} = {}) {
  const events = [];
  let columns, missing, gate;
  const verified = { query: async (statement, args) => {
    const sql = statement.trim();
    events.push({sql, args});
    if (sql.includes('pg_attribute')) {
      if (gate && args[0] === 'public.clients') await gate;
      const fields = args[0] === 'public.clients' ? columns : ['client_id'];
      return { rows: fields.filter(name => missing !== args[0] + '.' + name).map(attname=>({attname})) };
    }
    if (sql.includes('pg_constraint')) return {rows:missing===args[1] ? [] : [{}]};
    if (sql === 'SELECT 1 FROM clients WHERE id = 1 LIMIT 1') return {rows:missing==='seed' ? [] : [{}]};
    return {rows:[]};
  }};
  const module = {exports:{}};
  const sandbox = vm.createContext({module, process:{env:{PF_PREPARED_RUNTIME_SCHEMA:flag}},require(name) {
    if (name==='../db') return verified;
    if (name==='./runtimeSchema') return {managedSchema:()=>managed,assertReady(db) {
      if (db !== verified) throw Error('Use the restricted database entrypoint');
    }};
    if (name==='./preparedRuntimeSchema') return require(path.join(root,'utils/preparedRuntimeSchema'));
    if (name==='./canonicalVerticals') return {ensureCanonicalVerticalConstraint:async()=>{}};
    throw Error('Unexpected import: '+name);
  }});
  vm.runInContext(fs.readFileSync(path.join(root,'utils/clientContext.js'),'utf8'),sandbox);
  columns = Array.from(vm.runInContext("['id', ...CLIENT_COLUMNS.map(([name]) => name)]",sandbox));
  return {ensure:module.exports.ensureClientArchitecture,verified,events,
    omit: name=>{missing=name;}, pause: promise=>{gate=promise;}};
}

const selectOnly = events => {
  assert.ok(events.length);
  assert(events.every(e=>/^SELECT\b/.test(e.sql) && !/pf_runtime_backfill|\bnextval\b/.test(e.sql)));
};

test('combined mode verifies every existing prerequisite with reads only', async () => {
  const f=fixture();
  await f.ensure();
  selectOnly(f.events);
  assert.equal(f.events.length,12);
  assert.deepEqual(f.events.slice(0,9).map(e=>e.args[0]),['public.clients','public.prospects',
    'public.companies','public.touchpoints','public.agent_log','public.agent_actions',
    'public.pending_comments','public.post_analytics','public.activity_log']);
});

for (const [name,message] of [
  ['public.clients.notes','clients.notes'],['public.pending_comments.client_id','pending_comments.client_id'],
  ['clients_slug_key','clients.clients_slug_key'],['prospects_status_check','prospects.prospects_status_check'],
  ['seed','clients.operator_seed'],
]) test('missing '+name+' stops at client phase and permits explicit retry',async()=>{
  const f=fixture();
  f.omit(name);
  const later=[];
  const steps=Object.fromEntries(PHASES.map(phase=>[phase,async()=>later.push(phase)]));
  steps[PHASES[0]]=f.ensure;
  const logs=[];
  assert.equal(await runClientsStartup(steps,{log:(...a)=>logs.push(a[1]),error:(...a)=>logs.push(a[1])}),false);
  assert.deepEqual(later,[]);
  assert.equal(logs.length,1);
  assert.equal(logs[0].phase,PHASES[0]);
  await assert.rejects(f.ensure(),error=>error.message.includes(message));
  selectOnly(f.events);
  f.omit(undefined);
  await f.ensure();
  selectOnly(f.events);
});

test('16 same-pool waiters share the error while a mismatched pool cannot borrow it',async()=>{
  const f=fixture();
  let fail;
  const gate=new Promise((_,reject)=>{fail=reject;});
  gate.catch(()=>{});
  f.pause(gate);
  const promises=Array.from({length:16},()=>f.ensure());
  assert(promises.every(p=>p===promises[0]));
  const outcomes=Promise.allSettled(promises);
  try {
    await assert.rejects(f.ensure({query(){throw Error('Wrong pool queried');}}),/restricted database entrypoint/);
  } finally {
    fail(Object.assign(Error('private inspection error'),{code:'42501'}));
    await outcomes;
  }
  const results=await outcomes;
  assert(results.every(o=>o.status==='rejected' && o.reason===results[0].reason && o.reason.code==='42501'));
  assert.equal(f.events.length,1);
  f.pause(undefined);
  await f.ensure();
  await f.ensure();
  assert.equal(f.events.length,25);
  selectOnly(f.events);
});

test('managed-only and nonexact flag retain backfills while standalone prepared retains reads',async()=>{
  for (const flag of ['0','true']) {
    const f=fixture({flag});
    await f.ensure();
    assert(f.events.some(e=>e.sql.includes('pf_runtime_backfill_activity_client')));
    assert(f.events.some(e=>/^UPDATE clients/.test(e.sql)));
    assert(f.events.every(e=>!/^ALTER|^CREATE/.test(e.sql)));
  }
  const standalone=fixture({managed:false});
  await standalone.ensure();
  selectOnly(standalone.events);
});
