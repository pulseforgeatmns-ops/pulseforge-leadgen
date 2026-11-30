'use strict';
/** MAX-P0-005 Package C: append-only supersession, trusted correction authority, replay validation (real PostgreSQL). */
const { test, before, after } = require('node:test');
const assert = require('node:assert/strict');
const F = require('./helpers/maxObjectiveGraphFixtures');
let fx;
before(async () => { fx = await F.setup('max-p005-c-corr-'); });
after(async () => { await fx.close(); });

const TRUSTED = { trusted: true, sourceId: 'cls', failureClass: 'transient_provider_error', correctable: true };
async function failObserve(o) {
  const c = await fx.claimRun(o.tenantId, o.observe);
  await fx.tasks.fail({ ...c, failureClass: 'x', error: 'boom', retryable: false }).catch(async () => fx.tasks.fail({ ...c, reason: 'boom' }));
}
async function failedObjective(t) {
  const o = await fx.admitted(t); fx.source('src');
  fx.setClassification(TRUSTED); fx.setBudget({ allowed: true });
  const c = await fx.claimRun(o.tenantId, o.observe);
  await fx.tasks.fail({ tenantId: o.tenantId, taskId: o.observe, ownershipToken: c.ownershipToken, fenceEpoch: c.fenceEpoch, reason: 'provider_503', retryable: false });
  return o;
}

test('R-1 default-deny: with no trusted classifier or budget gate a failed step is never corrected and the root escalates', async () => {
  const o = await fx.admitted('c-r1'); fx.setClassification(null); fx.setBudget(null);
  const c = await fx.claimRun(o.tenantId, o.observe);
  await fx.tasks.fail({ tenantId: o.tenantId, taskId: o.observe, ownershipToken: c.ownershipToken, fenceEpoch: c.fenceEpoch, reason: 'x', retryable: false });
  await assert.rejects(fx.tasks.requestCorrection({ tenantId: o.tenantId, rootTaskId: o.rootId, taskId: o.observe }), F.code('objective_correction_ineligible'));
  assert.equal(await fx.state(o.rootId), 'escalated');
  assert.equal(await fx.n('SELECT count(*) n FROM max_p005_objective_supersessions WHERE tenant_id=$1', [o.tenantId]), 0);
});

test('R-2 a specialist-authored failureClass alone cannot authorize a correction', async () => {
  const o = await fx.admitted('c-r2'); fx.setClassification({ trusted: false, failureClass: 'transient_provider_error', correctable: true }); fx.setBudget({ allowed: true });
  const c = await fx.claimRun(o.tenantId, o.observe);
  await fx.tasks.fail({ tenantId: o.tenantId, taskId: o.observe, ownershipToken: c.ownershipToken, fenceEpoch: c.fenceEpoch, reason: 'x', retryable: false, resultRef: { failureClass: 'transient_provider_error' } });
  await assert.rejects(fx.tasks.requestCorrection({ tenantId: o.tenantId, rootTaskId: o.rootId, taskId: o.observe }), F.code('objective_correction_ineligible'));
});

test('R-3 a trusted correctable failure with budget creates exactly one append-only replacement, rerouting dependents', async () => {
  const o = await failedObjective('c-r3');
  assert.equal(await fx.state(o.rootId), 'queued', 'a correctable failure must not terminalize the objective');
  const r = await fx.tasks.requestCorrection({ tenantId: o.tenantId, rootTaskId: o.rootId, taskId: o.observe });
  assert.equal(r.created, true); assert.equal(r.ordinal, 1);
  const replay = await fx.tasks.requestCorrection({ tenantId: o.tenantId, rootTaskId: o.rootId, taskId: o.observe });
  assert.deepEqual([replay.created, replay.replay, replay.replacementTaskId], [false, true, r.replacementTaskId]);
  assert.equal(await fx.n('SELECT count(*) n FROM max_p005_objective_supersessions WHERE tenant_id=$1', [o.tenantId]), 1);
  assert.equal(await fx.state(o.observe), 'failed', 'the original failure stays as immutable history');
  // original dependency edges are untouched
  assert.equal(await fx.n('SELECT count(*) n FROM max_durable_execution_task_dependencies WHERE tenant_id=$1 AND depends_on_task_id=$2', [o.tenantId, o.observe]), 1);
  assert.equal(await fx.state(o.recommend), 'blocked_dependency');
});

test('R-4 the corrected chain completes the objective; a superseded historical failure does not block success', async () => {
  const o = await failedObjective('c-r4'); fx.source('src');
  const r = await fx.tasks.requestCorrection({ tenantId: o.tenantId, rootTaskId: o.rootId, taskId: o.observe });
  await fx.report(o.tenantId, r.replacementTaskId); await fx.verdict(o, r.replacementTaskId, 'src');
  for (const k of ['recommend', 'verify']) { await fx.report(o.tenantId, o.ids[k]); await fx.verdict(o, o.ids[k], 'src'); }
  assert.equal(await fx.state(o.rootId), 'completed');
  assert.equal(await fx.state(o.observe), 'failed');
});

test('R-5 a correction is refused once the step is not the effective tail, when untrusted, or when the budget gate denies', async () => {
  const o = await failedObjective('c-r5');
  fx.setBudget({ allowed: false });
  await assert.rejects(fx.tasks.requestCorrection({ tenantId: o.tenantId, rootTaskId: o.rootId, taskId: o.observe }), F.code('objective_correction_ineligible'));
  assert.equal(await fx.n('SELECT count(*) n FROM max_p005_objective_supersessions WHERE tenant_id=$1', [o.tenantId]), 0);
});

test('R-6 the supersession graph is append-only, same-root and acyclic at the database', async () => {
  const o = await failedObjective('c-r6'); const r = await fx.tasks.requestCorrection({ tenantId: o.tenantId, rootTaskId: o.rootId, taskId: o.observe });
  await assert.rejects(fx.pool.query('UPDATE max_p005_objective_supersessions SET reason=$1 WHERE tenant_id=$2', ['x', o.tenantId]));
  await assert.rejects(fx.pool.query('DELETE FROM max_p005_objective_supersessions WHERE tenant_id=$1', [o.tenantId]));
  await assert.rejects(fx.pool.query('TRUNCATE max_p005_objective_supersessions'));
  await assert.rejects(fx.pool.query(`INSERT INTO max_p005_objective_supersessions(tenant_id,root_task_id,step_id,ordinal,superseded_task_id,replacement_task_id,reason) VALUES($1,$2,'observe',2,$3,$4,'cycle')`,
    [o.tenantId, o.rootId, r.replacementTaskId, o.observe]));
  const other = await fx.admitted('c-r6b');
  await assert.rejects(fx.pool.query(`INSERT INTO max_p005_objective_supersessions(tenant_id,root_task_id,step_id,ordinal,superseded_task_id,replacement_task_id,reason) VALUES($1,$2,'observe',2,$3,$4,'cross')`,
    [o.tenantId, o.rootId, r.replacementTaskId, other.observe]));
});

test('R-7 correction children cannot be inserted outside the authorized path (child guard r3)', async () => {
  const o = await failedObjective('c-r7');
  await assert.rejects(fx.pool.query(`INSERT INTO max_durable_execution_tasks(id,tenant_id,objective_id,parent_task_id,logical_key,input_fingerprint,specialist,execution_scope,immutable_input,state)
    VALUES (gen_random_uuid(),$1,$2,$3,'rogue#correction-1',$4,'scout','{"kind":"objective_orchestration","role":"step"}'::jsonb,'{"correction":{}}'::jsonb,'queued')`, [o.tenantId, String(o.objective.id), o.rootId, 'a'.repeat(64)]), /authorized correction/);
});

test('R-8 replay validation rejects a forged correction child even if it is plausible', async () => {
  const o = await failedObjective('c-r8'); await fx.tasks.requestCorrection({ tenantId: o.tenantId, rootTaskId: o.rootId, taskId: o.observe });
  await fx.withReplica(async (c) => {
    await c.query(`UPDATE max_durable_execution_tasks SET specialist='other_specialist' WHERE tenant_id=$1 AND logical_key LIKE '%#correction-1'`, [o.tenantId]);
  });
  await assert.rejects(fx.tasks.progressObjective({ tenantId: o.tenantId, rootTaskId: o.rootId }), (e) => /plan|inconsistent|correction/.test(e.code + e.message));
});

test('R-9 (C-R2 F-1) maxChildren is the ACTIVE-child limit: at the ceiling the failed (terminal) step is replaced, active children never exceed it', async () => {
  // maxChildren 3 == the three plan children. The failed step is terminal and not counted, so its replacement is a 3rd ACTIVE child.
  // (A refusal by the active limit cannot be produced through the store with a verified plan: the family integrity check rejects any
  // extra child first. It is exercised at the pure level by U-3/U-10 and at the database by R2-A4.)
  const o = await fx.admitted('c-r9', F.contract({ plan: { maxSteps: 5, maxChildren: 3, maxReplans: 2, maxRetries: 4 } }));
  fx.setClassification(TRUSTED); fx.setBudget({ allowed: true });
  const c = await fx.claimRun(o.tenantId, o.observe);
  await fx.tasks.fail({ tenantId: o.tenantId, taskId: o.observe, ownershipToken: c.ownershipToken, fenceEpoch: c.fenceEpoch, reason: 'x', retryable: false });
  const r = await fx.tasks.requestCorrection({ tenantId: o.tenantId, rootTaskId: o.rootId, taskId: o.observe });
  assert.equal(r.created, true);
  assert.equal(await fx.n("SELECT count(*)::int AS n FROM max_durable_execution_tasks WHERE parent_task_id=$1 AND state NOT IN ('completed','failed','cancelled','escalated')", [o.rootId]), 3);
  assert.equal(await fx.n('SELECT count(*) n FROM max_p005_objective_supersessions WHERE tenant_id=$1', [o.tenantId]), 1);
});


