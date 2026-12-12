'use strict';

require('./helpers/denyExternalProviders.cjs');
const test = require('node:test');
const assert = require('node:assert/strict');
const { randomUUID } = require('node:crypto');
const { world } = require('./helpers/researchObjectiveCliWorld');

const TITLE = 'Anchor research: 10 net-new qualified facility prospects';

async function historical(w, { status, rootState, tenant = '10' }) {
  const id = randomUUID(), root = randomUUID();
  await w.pool.query(`INSERT INTO operator_objectives(id,tenant_id,scope,title,objective_text,status)
    VALUES($1,$2,'operator',$3,'historical research',$4)`, [id, tenant, TITLE, status]);
  await w.pool.query(`INSERT INTO max_durable_execution_tasks
    (id,tenant_id,objective_id,logical_key,input_fingerprint,specialist,execution_scope,state,
     ownership_token,lease_expires_at,escalation_reason,completed_at)
    VALUES($1,$2,$3,$4,$5,'scout',$6,$7,$8,$9,$10,$11)`, [root, tenant, id, `objective:${id}:root`, 'a'.repeat(64),
      { kind: 'objective_orchestration', role: 'root' }, rootState,
      ['claimed', 'running'].includes(rootState) ? 'fixture-owner' : null,
      ['claimed', 'running'].includes(rootState) ? new Date(Date.now() + 60000) : null,
      rootState === 'escalated' ? 'deadline_exceeded' : null,
      rootState === 'completed' ? new Date() : null]);
  return { id, root };
}

for (const [status, rootState, allowed] of [
  ['cancelled', 'escalated', true], ['cancelled', 'completed', true],
  ['active', 'escalated', false], ['active', 'queued', false],
  ['completed', 'completed', true], ['active', 'completed', true],
]) {
  test(`${status} historical objective with ${rootState} root ${allowed ? 'permits' : 'blocks'} successor`, { timeout: 300000 }, async t => {
    const w = await world(t);
    const old = await historical(w, { status, rootState });
    const first = await w.create();
    assert.equal(first.code, allowed ? 0 : 5, first.out + first.err);
    if (allowed) {
      assert.equal(first.json.admitted, true);
      const replay = await w.create();
      assert.equal(replay.code, 0, replay.out + replay.err);
      assert.equal(replay.json.status, 'replayed_existing_admitted_objective');
      assert.equal(replay.json.objectiveId, first.json.objectiveId);
    } else {
      assert.equal(first.json.reason, 'another_research_objective_exists');
      assert.deepEqual(first.json.objectiveIds, [old.id]);
    }
    const previous = (await w.pool.query(`SELECT o.status,t.state,t.escalation_reason FROM operator_objectives o
      JOIN max_durable_execution_tasks t ON t.tenant_id=o.tenant_id AND t.logical_key='objective:'||o.id::text||':root'
      WHERE o.id=$1`, [old.id])).rows[0];
    assert.equal(previous.status, status);
    assert.equal(previous.state, rootState);
    assert.equal(previous.escalation_reason, rootState === 'escalated' ? 'deadline_exceeded' : null);
    assert.equal(await w.n(`SELECT count(*)::int n FROM operator_objectives WHERE tenant_id='10' AND title=$1 AND status='active'`, [TITLE]), (status === 'active' ? 1 : 0) + (allowed ? 1 : 0));
    assert.equal(await w.n('SELECT count(*)::int n FROM scout_research_only_cycles'), 0);
    assert.equal(await w.n('SELECT count(*)::int n FROM scout_research_google_spend'), 0);
  });
}

test('an active objective cannot acquire a running root and remains blocking without a root', { timeout: 300000 }, async t => {
  const w = await world(t);
  await assert.rejects(historical(w, { status: 'active', rootState: 'running' }), /objective root is administered/);
  const blocked = await w.create();
  assert.equal(blocked.code, 5, blocked.out + blocked.err);
  assert.equal(blocked.json.reason, 'another_research_objective_exists');
  assert.equal(await w.n(`SELECT count(*)::int n FROM operator_objectives WHERE tenant_id='10' AND title=$1 AND status='active'`, [TITLE]), 1);
});

test('concurrent successor replays serialize to one objective and one admitted root', { timeout: 300000 }, async t => {
  const w = await world(t);
  await historical(w, { status: 'cancelled', rootState: 'escalated' });
  const results = await Promise.all(Array.from({ length: 5 }, () => w.create()));
  for (const r of results) assert.equal(r.code, 0, r.out + r.err);
  assert.equal(new Set(results.map(r => r.json.objectiveId)).size, 1);
  assert.equal(await w.n(`SELECT count(*)::int n FROM operator_objectives WHERE tenant_id='10' AND title=$1 AND status='active'`, [TITLE]), 1);
  assert.equal(await w.n(`SELECT count(*)::int n FROM max_durable_execution_task_events WHERE event='objective_plan_admitted'`), 1);
});

test('another tenant cannot be admitted, and its similarly named objective cannot block tenant 10', { timeout: 300000 }, async t => {
  const w = await world(t);
  await historical(w, { status: 'active', rootState: 'escalated', tenant: '11' });
  const crossTenant = await w.run(['--create', '--confirm-tenant', '11', '--operator', '33']);
  assert.equal(crossTenant.code, 2, crossTenant.out + crossTenant.err);
  const admitted = await w.create();
  assert.equal(admitted.code, 0, admitted.out + admitted.err);
  assert.equal(await w.n(`SELECT count(*)::int n FROM operator_objectives WHERE tenant_id='11' AND title=$1`, [TITLE]), 1);
});
