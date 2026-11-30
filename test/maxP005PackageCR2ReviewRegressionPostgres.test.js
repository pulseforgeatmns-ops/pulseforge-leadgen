'use strict';
/**
 * MAX-P0-005 Package C-R2 -- regression suite for the independent C-R1 acceptance review.
 *
 *   F-1  maxChildren is the ACTIVE (non-terminal) child limit, not a lifetime cap (probe P1).
 *   F-2  the verifier `awaiting_verification` exception is exact and ordered (probes P2, P3).
 *   V1   a verdict arriving after the task deadline never completes the task (probe3, previously never executed).
 *   P4   a throwing trusted classifier is a recorded fail-closed decision (confirmed intended behaviour).
 *
 * Real PostgreSQL. Graph shapes the reviewed plan cannot express are built only here, under
 * session_replication_role = 'replica', never through production code.
 */
const { test, before, after } = require('node:test');
const assert = require('node:assert/strict');
const crypto = require('node:crypto');
const F = require('./helpers/maxObjectiveGraphFixtures');
const A = require('../packages/max/objectiveOrchestration/ObjectiveTaskAdmission');

const TRUSTED = Object.freeze({ trusted: true, sourceId: 'cls', failureClass: 'transient_provider_error', correctable: true });
const NONCORRECTABLE = Object.freeze({ trusted: true, sourceId: 'cls', failureClass: 'permanent_failure', correctable: false });
let fx;
before(async () => { fx = await F.setup('c-r2-'); fx.source('src', 'verified'); fx.source('contra', 'contradicted'); });
after(async () => { await fx.close(); });

const failTask = async (o, id) => { const c = await fx.claimRun(o.tenantId, id); return fx.tasks.fail({ tenantId: o.tenantId, taskId: id, ownershipToken: c.ownershipToken, fenceEpoch: c.fenceEpoch, reason: 'x', retryable: false }); };
const decisions = (o) => fx.q(`SELECT e.detail->>'decision' AS decision, e.detail->>'reason' AS reason FROM max_durable_execution_task_events e
  WHERE e.tenant_id=$1 AND e.event='objective_correction_decision' AND e.task_id IN (SELECT id FROM max_durable_execution_tasks WHERE parent_task_id=$2)`, [o.tenantId, o.rootId]);
const replacementOf = async (o, id) => (await fx.q('SELECT replacement_task_id AS id FROM max_p005_objective_supersessions WHERE tenant_id=$1 AND superseded_task_id=$2', [o.tenantId, id]))[0].id;
const tryCode = async (fn) => { try { const r = await fn(); return { ok: true, r }; } catch (e) { return { ok: false, code: e.code, reason: e.reason, message: e.message }; } };
const states = async (o) => Object.fromEntries(await Promise.all([['observe', o.observe], ['recommend', o.recommend], ['verify', o.verify]].map(async ([k, id]) => [k, await fx.state(id)])));
const ceiling = (over = {}) => F.contract({ plan: { maxSteps: 3, maxChildren: 3, maxReplans: 2, maxRetries: 4, ...over } });

/** observe verified, recommend REPORTED (not verified), verifier claimed and REPORTED. */
async function verifierReported(o) {
  await fx.report(o.tenantId, o.observe); await fx.verdict(o, o.observe, 'src'); await fx.progress(o);
  await fx.report(o.tenantId, o.recommend); await fx.progress(o);
  const c = await fx.claimRun(o.tenantId, o.verify);
  await fx.tasks.reportCompletion({ ...c, resultRef: { verifierSaw: 'recommend' }, evidenceRefs: ['verifier:ref'] });
}

/* ------------------------------------------------------------------ F-1 */

test('R2-A1 (P1) a plan AT its maxChildren ceiling can use every correction maxReplans allows; the replans bound, not maxChildren, ends it', async () => {
  fx.setClassification(TRUSTED); fx.setBudget({ allowed: true });
  const o = await fx.admitted('r2a1', ceiling());
  let head = o.observe;
  for (const ordinal of [1, 2]) {
    await failTask(o, head);
    assert.notEqual(await fx.state(o.rootId), 'failed', `correction ${ordinal} must stay possible at the child ceiling`);
    const r = await fx.tasks.requestCorrection({ tenantId: o.tenantId, rootTaskId: o.rootId, taskId: head });
    assert.equal(r.created, true); assert.equal(r.ordinal, ordinal);
    head = await replacementOf(o, head);
    assert.equal(await fx.n("SELECT count(*)::int AS n FROM max_durable_execution_tasks WHERE parent_task_id=$1 AND state NOT IN ('completed','failed','cancelled','escalated')", [o.rootId]) <= 3, true, 'never more than maxChildren ACTIVE children');
  }
  await failTask(o, head);
  assert.equal(await fx.state(o.rootId), 'failed');
  assert.deepEqual(await decisions(o), [{ decision: 'ineligible', reason: 'replan_limit_reached' }], 'the bound that ends it is maxReplans');
});

test('R2-A2 the corrected objective at the child ceiling runs to a verified completion and its plan replays', async () => {
  fx.setClassification(TRUSTED); fx.setBudget({ allowed: true });
  const o = await fx.admitted('r2a2', ceiling());
  await failTask(o, o.observe);
  const rep = (await fx.tasks.requestCorrection({ tenantId: o.tenantId, rootTaskId: o.rootId, taskId: o.observe })).replacementTaskId;
  await fx.report(o.tenantId, rep); await fx.verdict(o, rep, 'src');
  await fx.report(o.tenantId, o.recommend); await fx.verdict(o, o.recommend, 'src');
  const c = await fx.claimRun(o.tenantId, o.verify);
  await fx.tasks.reportCompletion({ ...c, resultRef: { v: 1 }, evidenceRefs: ['v'] }); await fx.verdict(o, o.verify, 'src');
  assert.equal(await fx.state(o.rootId), 'completed');
  // Replay (child-ceiling plan + one correction) validates against the persisted rows without a lifetime child cap.
  const replay = await A.admitObjectiveTasks({ tenantId: o.tenantId, rootTaskId: o.rootId, actor: F.actor(o.tenantId) }, { env: process.env, pool: fx.pool });
  assert.equal(replay.admitted, true); assert.equal(replay.replay, true);
});

test('R2-A3 the lifetime bound maxSteps + maxReplans is still enforced when maxReplans is 0 (zero corrections at the ceiling)', async () => {
  fx.setClassification(TRUSTED); fx.setBudget({ allowed: true });
  const o = await fx.admitted('r2a3', ceiling({ maxReplans: 0 }));
  await failTask(o, o.observe);
  assert.equal(await fx.state(o.rootId), 'failed');
  assert.deepEqual(await decisions(o), [{ decision: 'ineligible', reason: 'replan_limit_reached' }]);
});

async function insertCorrectionChild(client, o, key, state = 'queued') {
  const row = (await client.query('SELECT objective_id FROM max_durable_execution_tasks WHERE id=$1', [o.rootId])).rows[0];
  await client.query("SELECT set_config('max_p005.objective_correction', $1, true)", [String(o.rootId)]);
  return client.query(`INSERT INTO max_durable_execution_tasks(id,tenant_id,objective_id,mission_id,parent_task_id,logical_key,input_fingerprint,specialist,execution_scope,immutable_input,dependency_refs,state)
    VALUES ($1,$2,$3,NULL,$4,$5,$6,'scout',$7::jsonb,$8::jsonb,'[]'::jsonb,$9)`,
  [crypto.randomUUID(), o.tenantId, row.objective_id, o.rootId, key, crypto.randomBytes(32).toString('hex'),
    JSON.stringify({ kind: 'objective_orchestration', role: 'step', missionOwnership: 'none', stepId: key }), JSON.stringify({ correction: { ordinal: 1 } }), state]);
}
async function guarded(o, key, state) {
  const c = await fx.pool.connect();
  try { await c.query('BEGIN'); await insertCorrectionChild(c, o, key, state); await c.query('ROLLBACK'); return { ok: true }; }
  catch (e) { await c.query('ROLLBACK').catch(() => {}); return { ok: false, message: e.message }; }
  finally { c.release(); }
}

test('R2-A4 DB child guard (r3): the ACTIVE limit counts only non-terminal children; the lifetime bound counts all', async () => {
  fx.setClassification(NONCORRECTABLE); fx.setBudget({ allowed: false });
  const o = await fx.admitted('r2a4', ceiling());
  // 3 active == maxChildren: a (capability-bearing) correction insert is refused by the ACTIVE limit.
  const full = await guarded(o, 'x1', 'queued');
  assert.equal(full.ok, false); assert.match(full.message, /objective child limit exceeded/);
  // One child terminal (failed): active = 2, so a correction insert is allowed even though 3 children already exist.
  await fx.withReplica((c) => c.query("UPDATE max_durable_execution_tasks SET state='failed' WHERE id=$1", [o.observe]));
  assert.deepEqual(await guarded(o, 'x2', 'queued'), { ok: true });
  // Lifetime: maxSteps(3) + maxReplans(2) = 5 total children, whatever their state.
  await fx.withReplica(async (c) => {
    await insertCorrectionChild(c, o, 'forged-a', 'failed'); await insertCorrectionChild(c, o, 'forged-b', 'failed');
  });
  assert.equal(await fx.n('SELECT count(*)::int AS n FROM max_durable_execution_tasks WHERE parent_task_id=$1', [o.rootId]), 5);
  const life = await guarded(o, 'x3', 'queued');
  assert.equal(life.ok, false); assert.match(life.message, /objective lifetime child limit exceeded/);
});

/* ------------------------------------------------------------------ F-2 */

test('R2-B1 (P2) the verifier cannot be verified while its predecessor is only REPORTED; it completes once the predecessor is verified', async () => {
  const o = await fx.admitted('r2b1', F.contract());
  await verifierReported(o);
  const before = await states(o);
  assert.deepEqual(before, { observe: 'completed', recommend: 'awaiting_verification', verify: 'awaiting_verification' });
  const early = await tryCode(() => fx.verdict(o, o.verify, 'src'));
  assert.equal(early.ok, false); assert.equal(early.code, 'objective_verifier_predecessor_unverified');
  assert.deepEqual(await states(o), before, 'a refused verifier verdict changes nothing');
  assert.equal(await fx.n("SELECT count(*)::int AS n FROM max_durable_execution_task_events WHERE task_id=$1 AND event='objective_verdict_applied'", [o.verify]), 0);
  await fx.verdict(o, o.recommend, 'src');
  const ok = await fx.verdict(o, o.verify, 'src');
  assert.equal(ok.applied, true); assert.equal(await fx.state(o.rootId), 'completed');
});

test('R2-B2 (P2 tail) a predecessor contradicted after the verifier reported: the verifier never completes on the stale report', async () => {
  fx.setClassification(TRUSTED); fx.setBudget({ allowed: true });
  const o = await fx.admitted('r2b2', F.contract());
  await verifierReported(o);
  await fx.verdict(o, o.recommend, 'contra');                      // contradicted -> failed
  const cor = await fx.tasks.requestCorrection({ tenantId: o.tenantId, rootTaskId: o.rootId, taskId: o.recommend });
  assert.equal(cor.created, true);
  // The verifier's effective predecessor is now the (queued) replacement: not verified.
  const waiting = await tryCode(() => fx.verdict(o, o.verify, 'src'));
  assert.equal(waiting.code, 'objective_verifier_predecessor_unverified');
  await fx.report(o.tenantId, cor.replacementTaskId); await fx.verdict(o, cor.replacementTaskId, 'src');
  // Replacement verified, but the verifier reported BEFORE the replacement existed: its evidence is stale.
  const stale = await tryCode(() => fx.verdict(o, o.verify, 'src'));
  assert.equal(stale.ok, false); assert.equal(stale.code, 'objective_verifier_stale');
  assert.notEqual(await fx.state(o.verify), 'completed');
  assert.notEqual(await fx.state(o.rootId), 'completed');
});

async function standaloneVerifierShape(tenant, scope, specialist = 'scout') {
  const a = (await fx.tasks.accept({ tenantId: tenant, logicalKey: 'a', specialist: 'scout', executionScope: { kind: 'standalone' }, immutableInput: { k: 'a' } })).task;
  const b = (await fx.tasks.accept({ tenantId: tenant, logicalKey: 'b', specialist, executionScope: scope, immutableInput: { k: 'b' }, dependencyTaskIds: [a.id] })).task;
  const ca = await fx.tasks.claimTask({ tenantId: tenant, taskId: a.id, ownerToken: 'w' });
  await fx.tasks.start({ tenantId: tenant, taskId: a.id, ownershipToken: ca.ownershipToken, fenceEpoch: ca.fenceEpoch });
  await fx.tasks.reportCompletion({ tenantId: tenant, taskId: a.id, ownershipToken: ca.ownershipToken, fenceEpoch: ca.fenceEpoch, resultRef: { ok: 1 }, evidenceRefs: ['e'] });
  await fx.withReplica((c) => c.query("UPDATE max_durable_execution_tasks SET state='queued' WHERE id=$1", [b.id]));
  return { a, b };
}

test('R2-B3 (P3) a forged verifier ROLE on a non-objective task is never claimable on a reported dependency (SQL claim predicate)', async () => {
  const { b } = await standaloneVerifierShape('r2b3', { kind: 'standalone', role: 'verifier' });
  assert.equal(await fx.tasks.claimTask({ tenantId: 'r2b3', taskId: b.id, ownerToken: 'x' }), null);
  assert.equal(await fx.tasks.claim({ tenantId: 'r2b3', ownerToken: 'y' }), null);
});

/** A real admitted objective whose verifier is queued with the recommend dependency REPORTED; then one aspect is forged. */
async function forgedVerifier(label, forge) {
  const o = await fx.admitted(label, F.contract());
  await fx.report(o.tenantId, o.observe); await fx.verdict(o, o.observe, 'src'); await fx.report(o.tenantId, o.recommend);
  await fx.withReplica(async (c) => { await forge(c, o); await c.query("UPDATE max_durable_execution_tasks SET state='queued' WHERE id=$1", [o.verify]); });
  return o;
}
const claimable = async (o) => !!(await fx.tasks.claimTask({ tenantId: o.tenantId, taskId: o.verify, ownerToken: 'x' }));

test('R2-B4 a verifier-ROLE task whose scope kind is not objective_orchestration is not claimable on a reported predecessor', async () => {
  const o = await forgedVerifier('r2b4', (c, x) => c.query("UPDATE max_durable_execution_tasks SET execution_scope=jsonb_set(execution_scope,'{kind}','\"standalone\"') WHERE id=$1", [x.verify]));
  assert.equal(await claimable(o), false);
});

test('R2-B5 the canonical verifier on its authorized REQUIRED edge IS claimable on a reported predecessor (positive control)', async () => {
  const o = await forgedVerifier('r2b5', async () => {});
  assert.equal(await claimable(o), true);
});

test('R2-B6 forged verifier identity (specialist / scope kind / plan binding) is not claimable on a reported predecessor', async () => {
  const bySpecialist = await forgedVerifier('r2b6a', (c, o) => c.query("UPDATE max_durable_execution_tasks SET specialist='scout' WHERE id=$1", [o.verify]));
  assert.equal(await claimable(bySpecialist), false);
  const byBinding = await forgedVerifier('r2b6b', (c, o) => c.query("UPDATE max_durable_execution_tasks SET immutable_input = jsonb_set(immutable_input,'{planFingerprint}','\"forged\"') WHERE id=$1", [o.verify]));
  assert.equal(await claimable(byBinding), false);
});

test('R2-B7 wrong edge: an OPTIONAL edge, or a dependency that is not an objective step of the same root, does not open the exception', async () => {
  const optional = await forgedVerifier('r2b7a', (c, o) => c.query("INSERT INTO max_p005_objective_edge_requirements(tenant_id,task_id,depends_on_task_id,requirement) VALUES ($1,$2,$3,'optional')", [o.tenantId, o.verify, o.recommend]));
  assert.equal(await claimable(optional), false);
  const wrongRole = await forgedVerifier('r2b7b', (c, o) => c.query(`UPDATE max_durable_execution_tasks SET execution_scope=jsonb_set(execution_scope,'{role}','"verifier"') WHERE id=$1`, [o.recommend]));
  assert.equal(await claimable(wrongRole), false, 'a verifier may only wait on an objective STEP');
});

test('R2-B8 an ordinary step still cannot be claimed on a reported dependency (reverse order / role-only)', async () => {
  const o = await fx.admitted('r2b8', F.contract());
  await fx.report(o.tenantId, o.observe);
  await fx.withReplica((c) => c.query("UPDATE max_durable_execution_tasks SET state='queued' WHERE id=$1", [o.recommend]));
  assert.equal(await fx.tasks.claimTask({ tenantId: o.tenantId, taskId: o.recommend, ownerToken: 'x' }), null);
});

test('R2-B9 replay: a forged verifier verdict recorded while its predecessor is unverified is objective_verdict_inconsistent', async () => {
  const o = await fx.admitted('r2b9', F.contract());
  await verifierReported(o);
  const rows = await fx.q('SELECT result_ref, evidence_refs FROM max_durable_execution_tasks WHERE id=$1', [o.verify]);
  const fp = fx.PV.resultFingerprint(rows[0].result_ref, rows[0].evidence_refs);
  await fx.withReplica(async (c) => {
    await c.query("UPDATE max_durable_execution_tasks SET state='completed', completed_at=now() WHERE id=$1", [o.verify]);
    const t = (await c.query('SELECT * FROM max_durable_execution_tasks WHERE id=$1', [o.verify])).rows[0];
    await c.query(`INSERT INTO max_durable_execution_task_events(task_id,tenant_id,fence_epoch,event,from_state,to_state,detail) VALUES ($1,$2,$3,'objective_verdict_applied','awaiting_verification','completed',$4::jsonb)`,
      [o.verify, o.tenantId, t.fence_epoch, JSON.stringify({ outcome: 'verified', sourceId: 'src', rootTaskId: String(o.rootId), evidenceRefs: t.evidence_refs, resultFingerprint: fp })]);
  });
  const replay = await tryCode(() => fx.verdict(o, o.verify, 'src'));
  assert.equal(replay.ok, false); assert.equal(replay.code, 'objective_verdict_inconsistent'); assert.equal(replay.reason, 'predecessor_unverified');
});

/* ------------------------------------------------------------------ V1 (probe3) */

test('R2-C1 (probe3 V1) a verdict arriving AFTER the task deadline but BEFORE recovery never completes the task; the source is not consulted', async () => {
  const o = await fx.admitted('r2c1', F.contract());
  await fx.report(o.tenantId, o.observe);
  await fx.withReplica((c) => c.query("UPDATE max_durable_execution_tasks SET deadline_at=clock_timestamp()-interval '1 second' WHERE id=$1", [o.observe]));
  let consulted = 0;
  fx.sources.set('counting', { id: 'counting', trusted: true, verify: async (ctx) => { consulted += 1; return fx.sources.get('src').verify(ctx).then((v) => ({ ...v, binding: { ...v.binding, sourceId: 'counting' } })); } });
  const res = await fx.verdict(o, o.observe, 'counting');
  assert.equal(res.applied, false); assert.equal(res.deadlineExceeded, true);
  assert.equal(res.taskState, 'escalated');
  assert.equal(await fx.state(o.observe), 'escalated');
  assert.equal(consulted, 0, 'a passed deadline is decided before any source runs');
  assert.equal(await fx.n("SELECT count(*)::int AS n FROM max_durable_execution_task_events WHERE task_id=$1 AND event='objective_verdict_applied'", [o.observe]), 0);
  assert.equal(await fx.state(o.rootId), 'escalated', 'an escalated required step escalates the objective, exactly as recovery would');
  const reason = await fx.q("SELECT escalation_reason FROM max_durable_execution_tasks WHERE id=$1", [o.observe]);
  assert.equal(reason[0].escalation_reason, 'verification_deadline_exceeded');
});

/* ------------------------------------------------------------------ P4 (confirmed intended) */

test('R2-C2 (P4) a throwing trusted classifier fails CLOSED: an irreversible ineligible_untrusted decision and an escalated root', async () => {
  fx.setClassification(() => { throw new Error('classifier outage'); }); fx.setBudget({ allowed: true });
  const o = await fx.admitted('r2c2', F.contract());
  const failed = await failTask(o, o.observe);
  assert.equal(failed.state, 'failed');
  assert.deepEqual(await decisions(o), [{ decision: 'ineligible_untrusted', reason: 'classification_untrusted' }]);
  assert.equal(await fx.state(o.rootId), 'escalated');
  fx.setClassification(TRUSTED);
  const later = await tryCode(() => fx.tasks.requestCorrection({ tenantId: o.tenantId, rootTaskId: o.rootId, taskId: o.observe }));
  assert.equal(later.code, 'objective_correction_ineligible');
});
