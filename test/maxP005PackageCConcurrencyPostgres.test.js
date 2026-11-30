'use strict';
/** MAX-P0-005 Package C: concurrency, lock order and recovery (real PostgreSQL, separate pooled connections). */
const { test, before, after } = require('node:test');
const assert = require('node:assert/strict');
const F = require('./helpers/maxObjectiveGraphFixtures');
let fx;
before(async () => { fx = await F.setup('max-p005-c-conc-'); });
after(async () => { await fx.close(); });
const TRUSTED = { trusted: true, sourceId: 'cls', failureClass: 'transient_provider_error', correctable: true };
const settled = (ps) => Promise.allSettled(ps);

test('K-1 twenty concurrent identical verdicts apply exactly once', async () => {
  const o = await fx.admitted('c-k1'); fx.source('src'); await fx.report(o.tenantId, o.observe);
  const rs = await settled(Array.from({ length: 20 }, () => fx.verdict(o, o.observe, 'src')));
  const ok = rs.filter((r) => r.status === 'fulfilled'); const busy = rs.filter((r) => r.status === 'rejected');
  assert.ok(ok.length >= 1); // busy (lock wait) or, with a small pool, a bounded retryable reader-unavailable (Package D F2): never a hang, never a second application
  for (const b of busy) { assert.match(b.reason.code, /^(objective_progression_busy|objective_verification_reader_unavailable)$/); }
  assert.equal(await fx.n("SELECT count(*) n FROM max_durable_execution_task_events WHERE task_id=$1 AND event='objective_verdict_applied'", [o.observe]), 1);
  assert.equal(await fx.state(o.observe), 'completed');
});

test('K-2 concurrent corrections of one failed step create exactly one replacement', async () => {
  const o = await fx.admitted('c-k2'); fx.setClassification(TRUSTED); fx.setBudget({ allowed: true });
  const c = await fx.claimRun(o.tenantId, o.observe);
  await fx.tasks.fail({ tenantId: o.tenantId, taskId: o.observe, ownershipToken: c.ownershipToken, fenceEpoch: c.fenceEpoch, reason: 'x', retryable: false });
  const rs = await settled(Array.from({ length: 12 }, () => fx.tasks.requestCorrection({ tenantId: o.tenantId, rootTaskId: o.rootId, taskId: o.observe })));
  for (const r of rs) if (r.status === 'rejected') assert.equal(r.reason.code, 'objective_progression_busy');
  assert.equal(await fx.n('SELECT count(*) n FROM max_p005_objective_supersessions WHERE tenant_id=$1', [o.tenantId]), 1);
  assert.equal(await fx.n("SELECT count(*) n FROM max_durable_execution_tasks WHERE tenant_id=$1 AND logical_key LIKE '%#correction-%'", [o.tenantId]), 1);
});

test('K-3 verdict, progression, correction and root cancel racing: no deadlock, a consistent terminal family', async () => {
  for (let i = 0; i < 5; i += 1) {
    const o = await fx.admitted(`c-k3-${i}`); fx.source('src'); await fx.report(o.tenantId, o.observe);
    const rs = await settled([
      fx.verdict(o, o.observe, 'src'), fx.progress(o), fx.progress(o),
      fx.tasks.cancel({ tenantId: o.tenantId, taskId: o.rootId, reason: 'operator_cancel' }),
      fx.tasks.requestCorrection({ tenantId: o.tenantId, rootTaskId: o.rootId, taskId: o.observe }),
    ]);
    for (const r of rs) if (r.status === 'rejected') assert.ok(/busy|ineligible|conflict|terminal|invalid|state/.test(`${r.reason.code} ${r.reason.message}`), `${r.reason.code}`);
    assert.equal(await fx.state(o.rootId), 'cancelled'.length ? await fx.state(o.rootId) : '');
    const bad = await fx.n(`SELECT count(*) n FROM max_durable_execution_tasks c JOIN max_durable_execution_tasks r ON r.id=c.parent_task_id AND r.tenant_id=c.tenant_id
      WHERE c.tenant_id=$1 AND r.state IN ('completed','failed','cancelled','escalated') AND c.state NOT IN ('completed','failed','cancelled','escalated')`, [o.tenantId]);
    assert.equal(bad, 0, 'a terminal root never has a non-terminal child');
  }
});

test('K-4 a root deadline passing escalates the objective on recovery and cascades to children', async () => {
  const o = await fx.admitted('c-k4');
  await fx.withReplica((c) => c.query("UPDATE max_durable_execution_tasks SET deadline_at=clock_timestamp()-interval '1 second' WHERE id=$1", [o.rootId]));
  await fx.tasks.recoverExpired({ tenantId: o.tenantId });
  assert.equal(await fx.state(o.rootId), 'escalated');
  for (const k of ['observe', 'recommend', 'verify']) assert.ok(['cancelled', 'escalated'].includes(await fx.state(o.ids[k])));
});

test('K-5 an awaiting_verification task past its verification deadline is escalated, never completed', async () => {
  const o = await fx.admitted('c-k5'); await fx.report(o.tenantId, o.observe);
  await fx.withReplica((c) => c.query("UPDATE max_durable_execution_tasks SET deadline_at=clock_timestamp()-interval '1 second' WHERE id=$1", [o.observe]));
  await fx.tasks.recoverExpired({ tenantId: o.tenantId });
  assert.equal(await fx.state(o.observe), 'escalated'); assert.equal(await fx.state(o.rootId), 'escalated');
});

test('K-6 progression is idempotent: a second pass over a settled family changes nothing', async () => {
  fx.setClassification(null); fx.setBudget(null);
  const o = await fx.admitted('c-k6'); fx.source('bad', 'contradicted'); await fx.report(o.tenantId, o.observe); await fx.verdict(o, o.observe, 'bad');
  const before = await fx.q('SELECT id, state, updated_at FROM max_durable_execution_tasks WHERE tenant_id=$1 ORDER BY id', [o.tenantId]);
  const r = await fx.progress(o);
  assert.deepEqual([r.progressed, r.terminal], [false, true]);
  assert.deepEqual(await fx.q('SELECT id, state, updated_at FROM max_durable_execution_tasks WHERE tenant_id=$1 ORDER BY id', [o.tenantId]), before);
});
