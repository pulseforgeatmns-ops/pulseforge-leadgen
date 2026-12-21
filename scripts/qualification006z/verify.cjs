'use strict';

const assert = require('node:assert/strict');
const fs = require('node:fs');
const { createHash } = require('node:crypto');
const path = require('node:path');
const { initialPriorities, unchanged, seeds, changes, domains } = require('./validator.cjs');
const root = process.env.PF_006Z_TARGET;
const { seedDiscoveryProfiles } = require(path.join(root, 'packages/capabilities/discovery/seedProfiles'));

function jsonLines(dir, name) {
  return fs.readFileSync(path.join(dir,name),'utf8').trim().split('\n').map(line=>JSON.parse(line));
}

function sessionFields(before, after, phase) {
  const old = new Map(before.sessions.map(row=>[row.identity,row]));
  const current = new Map(after.sessions.map(row=>[row.identity,row]));
  const created = [...current.keys()].filter(key=>!old.has(key));
  const deleted = [...old.keys()].filter(key=>!current.has(key));
  assert.equal(created.length, phase === 'login' ? 1 : 0);
  assert.equal(deleted.length, phase === 'logout' ? 1 : 0);
  if (created.length) assert.deepEqual(Object.keys(current.get(created[0]).fields).sort(),
    ['active_client_id','authenticated','cookie','credentialTag','user']);
  const allowed = phase === 'switch' ? ['active_client_id','cookie'] :
    /^(first-|refresh-|return$|after-restart$)/.test(phase) ? ['commandDeckLastVisit','cookie'] : [];
  const edited = [];
  for (const [key, currentRow] of current) {
    const oldRow=old.get(key);
    if (!oldRow) continue;
    const fields = [...new Set([...Object.keys(oldRow.fields),...Object.keys(currentRow.fields)])]
      .filter(field=>oldRow.fields[field]!==currentRow.fields[field]);
    assert(fields.every(field=>allowed.includes(field)), 'Unexpected session field');
    const expiry = oldRow.expire !== currentRow.expire;
    if (expiry) assert(allowed.includes('cookie'), 'Unexpected session expiry change');
    if (fields.length || expiry) edited.push({fields,expiry});
  }
  assert(edited.length <= 1, 'More than one session changed');
  return {created:created.length,deleted:deleted.length,edited};
}

function verify(dir) {
  const states = jsonLines(dir,'stages.jsonl');
  const writes = jsonLines(dir,'writes.jsonl');
  // Match the observed statement digest against the exact pinned login SQL.
  // The original driver stack can omit the top-level server.js call site.
  const loginSql = 'UPDATE users SET last_login_at = NOW() WHERE id = $1';
  assert(fs.readFileSync(path.join(root,'server.js'),'utf8').includes("'" + loginSql + "'"));
  const loginDigest = createHash('sha256').update(loginSql).digest('hex');
  const login = writes.filter(w=>w.stage==='login' && w.statementDigest===loginDigest && w.rows===1);
  if (login.length===1 && !login[0].stack.length) {
    login[0].stack = ['Pinned server.js SQL digest match'];
  }
  const find = name => {
    const matches = states.filter(s=>s.name===name);
    assert.equal(matches.length,1,'Missing or duplicate stage '+name);
    return matches[0];
  };
  const expected = Object.fromEntries(['1','10'].map(tenant => [tenant,Object.fromEntries(domains.map(domain =>
    [domain, {state:'normal',reason:null,evidence:[]}]))]));
  // Frozen Anchor operator brief in the pinned synthetic fixture.
  expected['10'].acquisition = {state:'elevated',
    reason:'Have Mike start the Manchester direct-mail route',
    evidence:[{id:'ao',kind:'operator_brief',label:'AO Intelligence'}]};
  const before = find('before');
  assert.equal(Object.keys(before.tables).length,181);
  assert.equal(before.priority.length,0);
  assert.equal(before.discovery.length,0);
  const { name: unusedFirst, ...projection } = find('projection');
  const { name: unusedBefore, ...baseline } = before;
  unchanged(projection,baseline);
  const first = states.filter(s=>s.name.startsWith('first-'));
  assert.equal(first.length,2);
  const tenants = first.map(s=>s.name.split('-')[1]);
  assert.deepEqual([...tenants].sort(),['1','10']);
  initialPriorities(first[0].priority,[tenants[0]],expected);
  initialPriorities(first[1].priority,tenants,expected);
  seeds(first[0].discovery,seedDiscoveryProfiles(),Date.parse(find('startup').capturedAt || '2000-01-01'),Date.now());
  for (const t of tenants) unchanged(find('refresh-'+t).priority,find('first-'+t).priority);
  for (const name of ['return','restart','after-restart','logout']) unchanged(find(name).priority,first[1].priority);
  for (const state of states.slice(states.indexOf(first[0]))) unchanged(state.discovery,first[0].discovery);

  const normal = Object.fromEntries(tenants.flatMap((tenant,i)=>[
    ['first-'+tenant,['session','command_deck_domain_priority',...(i?[]:['discovery_profiles'])]],
    ['refresh-'+tenant,['session']],
  ]));
  Object.assign(normal,{login:['session','users'],switch:['session'],return:['session'],
    'after-restart':['session'],logout:['session'],projection:[]});
  const findings = [];
  const redact = [];
  for (const [i,state] of states.entries()) {
    if (!i) continue;
    const previous = states[i-1];
    const statements = writes.filter(w=>w.stage===state.name);
    const delta = Object.keys(state.tables).filter(k=>!require('node:util').isDeepStrictEqual(state.tables[k],previous.tables[k]));
    const sequences = state.sequences.filter((row, index)=>row.last_value!==previous.sequences[index].last_value);
    const byRelation = {};
    for (const w of statements) {
      if (w.relation && w.rows > 0 && w.outcome==='ok') byRelation[w.relation]=(byRelation[w.relation]||0)+w.rows;
    }
    redact.push({stage:state.name,delta,sequences,byRelation,session:sessionFields(previous,state,state.name),
      ...(state.clientVersions ? {rewrittenClientIds:state.clientVersions.filter((row,index)=>
        row.version!==previous.clientVersions?.[index]?.version).map(row=>row.id)} : {})});
    if (['startup','restart'].includes(state.name)) {
      // No permission to waive these writes. Record evidence and keep the gate red.
      assert.deepEqual(delta,[]);
      if (sequences.length || Object.keys(byRelation).length) findings.push({
        stage:state.name, sequenceChanges:sequences, rowsAffected:byRelation, reason:'startup writes outside phase contract',
      });
      continue;
    }
    assert(normal[state.name], 'Unknown phase '+state.name);
    // In the reverse-order fixture the admin starts with active tenant 10.
    // The first deck GET explicitly selects 1. Posting 10 can rewrite the
    // existing session with identical fields and unchanged expiration.
    const sameTenantPost = state.name==='switch' && tenants[0]==='1' && delta.length===0;
    if (sameTenantPost) {
      unchanged(state.sessions,previous.sessions);
      assert.equal(byRelation.session,1);
    }
    try {
      changes(previous,state,statements,sameTenantPost ? [] : normal[state.name],normal[state.name]);
    }
    catch (error) { findings.push({stage:state.name,reason:error.message.split('\n')[0]}); }
    if (normal[state.name].includes('command_deck_domain_priority')) {
      const priority = statements.filter(w=>w.relation==='command_deck_domain_priority' && w.outcome==='ok' && w.rows>0);
      assert.deepEqual(priority.map(w=>w.domain).sort(),domains);
      assert(priority.every(w=>w.tenant===state.name.slice(6)));
    }
    if (state.name==='login') {
      assert.deepEqual(state.users.filter((user,index)=>user.last_login_at!==previous.users[index].last_login_at).map(user=>user.id),[73]);
    }
    assert.deepEqual(state.users.map(u=>u.other),previous.users.map(u=>u.other));
  }
  console.log(JSON.stringify({dir, projection:'unchanged',tenants,redact,findings},null,2));
  return findings.length === 0;
}

let ok = true;
for (const dir of process.argv.slice(2)) {
  try { if (!verify(dir)) ok=false; }
  catch (error) { console.error(dir,error.message); ok=false; }
}
process.exitCode = ok ? 0 : 1;
