'use strict';
const assert = require('node:assert/strict');
const { test } = require('node:test');
const { initialPriorities, unchanged, changes, seeds, domains } = require('./validator.cjs');
const path = require('node:path');
const { seedDiscoveryProfiles } = require(path.join(process.env.PF_006Z_TARGET,
  'packages/capabilities/discovery/seedProfiles'));
const time = '2026-01-01T00:00:00.000Z';
const rows = domains.map(domain => ({
  tenant_id: '10', domain_id: domain, priority_state: 'normal', previous_state: null,
  transition_reason: null, evidence_refs: [], reviewed_at: null, updated_at: time, changed_at: time,
}));
const expected = { '10': Object.fromEntries(domains.map(domain =>
  [domain, {state:'normal',reason:null,evidence:[]}])) };

test('priority validator rejects foreign tenants, altered evidence and missing rows', () => {
  initialPriorities(rows, ['10'], expected);
  for (const patch of [{ tenant_id:'1' }, { evidence_refs:[{kind:'wrong'}] }, {previous_state:'normal'}]) {
    assert.throws(()=>initialPriorities([{...rows[0],...patch}, ...rows.slice(1)],['10'],expected));
  }
  assert.throws(()=>initialPriorities(rows.slice(1),['10'],expected));
});

test('unchanged validation rejects timestamp churn', () => {
  assert.throws(()=>unchanged([{...rows[0],updated_at:'2026-01-01T00:00:01Z'}],rows.slice(0,1)));
});

test('seed validator rejects changed content even when counts and IDs match', () => {
  const definitions = seedDiscoveryProfiles();
  const library = definitions.map(seed => ({
    id:seed.id,version:seed.version,name:seed.name,description:seed.description,tenant_id:seed.tenantId,
    client_ids:seed.clientIds,industry_targets:seed.industryTargets,geography:seed.geography,
    target_count:seed.targetCount,required_signals:seed.requiredSignals,preferred_signals:seed.preferredSignals,
    excluded_signals:seed.excludedSignals,ranking_weights:seed.rankingWeights,minimum_confidence:seed.minimumConfidence,
    deduplication_rules:seed.deduplicationRules,review_policy:seed.reviewPolicy,status:seed.status,parent_id:seed.parentId,
    created_at:time,updated_at:time,
  }));
  seeds(library,definitions,Date.parse(time),Date.parse(time));
  assert.throws(()=>seeds([{...library[0],name:'changed'},...library.slice(1)],definitions,0,Date.now()));
});

test('phase validator rejects unclassified writes, absent traces and sequence changes', () => {
  const before = {sequences:[],tables:{session:{n:1,digest:'a'},extra:{n:1,digest:'x'}}};
  const after = {...before,tables:{...before.tables,session:{n:1,digest:'b'}}};
  const event = {stage:'refresh',pid:1,connection:1,verb:'UPDATE',relation:'session',outcome:'ok',rows:1,stack:['session store']};
  changes(before,after,[event],['session']);
  assert.throws(()=>changes(before,after,[],['session']));
  assert.throws(()=>changes(before,after,[event,{...event,relation:'extra'}],['session']));
  assert.throws(()=>changes(before,{...after,sequences:[{last_value:'2'}]},[event],['session']));
  assert.throws(()=>changes(before,{...after,tables:{...after.tables,extra:{n:1,digest:'y'}}},[event],['session']));
});
