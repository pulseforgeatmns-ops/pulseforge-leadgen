'use strict';
/**
 * MAX-P0-005 Package G -- behavioral scenarios on real PostgreSQL: the read-only objective status over a live objective (before, during, after
 * independent verification), the operator operations (plan, resolve, apply) and tenant/flag isolation. Controlled providers only; nothing
 * here dispatches externally. The default-off driver is the same one Packages E/F test.
 */
const { test, before, after, beforeEach } = require('node:test');
const assert = require('node:assert/strict');
const F = require('./helpers/maxObjectiveGraphFixtures');
const { createTrackedPostgresPool, closePostgresPool } = require('./helpers/closePostgresPool');
const registry = require('../services/maxReliability/outcomeVerifiers/registry');
const { createMaxObjectiveDriver } = require('../services/maxReliability/maxObjectiveDriver');
const { scoutExecutors } = require('../services/maxReliability/scoutObjectiveExecutors');
const { readObjectiveStatus } = require('../services/maxReliability/objectiveStatusReader');
const { runObjectiveRecovery } = require('../services/maxReliability/objectiveRecovery');

let fx; let saved; const extraPools = [];
const pools = async () => { const mk = () => { const p = createTrackedPostgresPool({ connectionString: fx.instance.connectionString, max: 6 }); extraPools.push(p); return p; }; return { pool: mk(), reader: mk() }; };
let skew = 0; let currentTenant = '60';
const clock = () => { skew += 120_000; return Date.now() + skew; };

before(async () => {
  fx = await F.setup('g-objective-');
  await fx.pool.query(`
    CREATE TABLE prospects(id SERIAL PRIMARY KEY, client_id INTEGER NOT NULL, company_id INTEGER, email TEXT, phone TEXT, website TEXT, source TEXT, is_synthetic BOOLEAN NOT NULL DEFAULT false,
      icp_score NUMERIC, status TEXT, service_area_match TEXT, do_not_contact BOOLEAN DEFAULT false, ao_outreach_review_required BOOLEAN NOT NULL DEFAULT false,
      created_at TIMESTAMPTZ NOT NULL DEFAULT now());
    CREATE TABLE touchpoints(id SERIAL PRIMARY KEY, client_id INTEGER, action_type TEXT, outcome TEXT, external_ref TEXT, created_at TIMESTAMPTZ DEFAULT now());`);
  saved = { v: process.env.MAX_OBJECTIVE_VERIFIERS, d: process.env.MAX_OBJECTIVE_DRIVER, rv: fx.authority.resolveVerdictSource, rp: fx.authority.resolvePredicateRequirement };
  process.env.MAX_OBJECTIVE_VERIFIERS = 'true'; process.env.MAX_OBJECTIVE_DRIVER = 'true';
  fx.authority.resolveVerdictSource = (id) => registry.resolveVerdictSource(id);
  fx.authority.resolvePredicateRequirement = (p) => registry.resolvePredicateRequirement(p);
});
after(async () => {
  for (const [k, v] of [['MAX_OBJECTIVE_VERIFIERS', saved.v], ['MAX_OBJECTIVE_DRIVER', saved.d]]) { if (v === undefined) delete process.env[k]; else process.env[k] = v; }
  fx.authority.resolveVerdictSource = saved.rv; fx.authority.resolvePredicateRequirement = saved.rp;
  await Promise.all(extraPools.map((p) => closePostgresPool(p)));
  await fx.close();
});
beforeEach(() => { process.env.MAX_OBJECTIVE_DRIVER = 'true'; });

const driverFor = async (executors, options = {}) => {
  const { pool, reader } = await pools();
  return createMaxObjectiveDriver({ pool, verificationReaderPool: reader, executors, storeOptions: { verificationClock: clock },
    options: { leaseMs: 1000, backoffBaseMs: 1, backoffMaxMs: 5, tenantIds: [currentTenant], ...options } });
};
const insertProspect = (client, site) => fx.q(`INSERT INTO prospects (client_id, email, phone, website, source, icp_score, status, service_area_match, created_at)
   VALUES ($1,$2,'603-555-0100',$3,'places',84,'cold','manchester',now()) RETURNING id::text AS id`, [client, `office@${site}`, site]).then((r) => r[0].id);
const provider = (tenant, site) => async () => ({ prospectIds: [await insertProspect(tenant, site)], provenance: 'controlled' });
const rootState = async (o) => (await fx.q('SELECT state FROM max_durable_execution_tasks WHERE id=$1', [o.rootId]))[0].state;
const runUntil = async (d, pred, max = 10) => { for (let i = 0; i < max; i += 1) { await d.tick(); if (await pred()) return; } };

test('G-PG-1 status follows a live objective: not achieved before and during, achieved only after independent verification', async () => {
  currentTenant = '60';
  const o = await fx.admitted('60', F.contract({ budget: { caps: { calls: 10 } } }));
  const before = await readObjectiveStatus(fx.pool, { tenantId: '60', rootTaskId: o.rootId });
  assert.equal(before.consistent, true);
  assert.equal(before.status.achieved, false); assert.equal(before.status.steps.total, 3); assert.equal(before.status.steps.ready, 1); assert.equal(before.status.steps.verified, 0);
  assert.equal(before.status.planRevision, 1); assert.equal(before.status.intervention.required, false);
  assert.deepEqual(before.status.predicates.verified, []); assert.equal(before.status.budget.calls.remaining, '10');
  assert.ok(before.status.deadline.remainingMs > 0 && before.status.deadline.passed === false);
  const d = await driverFor(scoutExecutors({ discover: provider('60', 'g-live.test'), budget: { calls: 2 } }));
  await d.tick(); // one pass: the observe step runs, nothing is verified as a whole yet
  const mid = (await readObjectiveStatus(fx.pool, { tenantId: '60', rootTaskId: o.rootId })).status;
  assert.equal(mid.achieved, false, 'a reported or partly verified objective is never achieved');
  await runUntil(d, async () => await rootState(o) === 'completed');
  const end = (await readObjectiveStatus(fx.pool, { tenantId: '60', rootTaskId: o.rootId })).status;
  assert.equal(end.state, 'completed'); assert.equal(end.achieved, true); assert.equal(end.steps.verified, 3);
  assert.deepEqual({ verified: [...end.predicates.verified].sort(), unverified: end.predicates.unverified }, { verified: ['evidence_verified', 'lead_list_ready'], unverified: [] }); // contract order (normalized) is not the assertion
  assert.deepEqual(end.budget.calls, { cap: '10', settled: '2', reserved: '0', remaining: '8', overrun: false });
});

test('G-PG-2 an escalated step surfaces its exact reason through status and the operator plan, and the plan wrote nothing', async () => {
  currentTenant = '61';
  const o = await fx.admitted('61', F.contract({ budget: { caps: { calls: 10 } } }));
  await (await driverFor(scoutExecutors({ discover: provider('61', 'g-big.test'), budget: { calls: 5 } }))).tick(); // over the step's share -> budget_exhausted
  const eventsBefore = await fx.n('SELECT count(*) AS n FROM max_durable_execution_task_events WHERE tenant_id=$1', ['61']);
  const plan = await runObjectiveRecovery(fx.pool, { tenantId: '61', rootTaskId: o.rootId, mode: 'plan' });
  assert.equal(plan.applied, false); assert.equal(plan.interventionRequired, true);
  const reason = plan.status.intervention.reasons.find((r) => r.stepId === 'observe');
  assert.ok(reason && reason.reasonCode === 'budget_exhausted' && reason.state === 'escalated', JSON.stringify(plan.status.intervention));
  assert.equal(plan.status.achieved, false);
  assert.equal(await fx.n('SELECT count(*) AS n FROM max_durable_execution_task_events WHERE tenant_id=$1', ['61']), eventsBefore, 'plan mode is read-only');
});

test('G-PG-3 operator resolve (halt, idempotent replay, resume) is reflected in status; apply on a terminal objective changes nothing', async () => {
  currentTenant = '62';
  const o = await fx.admitted('62', F.contract());
  const ops = { tenantId: '62', rootTaskId: o.rootId, confirmTenant: '62', operator: 'jacob' };
  const halted = await runObjectiveRecovery(fx.pool, { ...ops, mode: 'resolve', action: 'halt', controlKey: 'g-1', reason: 'operator review' });
  assert.equal(halted.result.applied, true); assert.equal(halted.status.halted, true); assert.equal(halted.interventionRequired, true);
  assert.ok(halted.status.intervention.reasons.some((r) => r.reasonCode === 'objective_halted' && r.text === 'operator review'));
  assert.equal((await runObjectiveRecovery(fx.pool, { ...ops, mode: 'resolve', action: 'halt', controlKey: 'g-1' })).result.replay, true, 'the same control key is a replay, never a second control');
  const resumed = await runObjectiveRecovery(fx.pool, { ...ops, mode: 'resolve', action: 'resume', controlKey: 'g-2' });
  assert.equal(resumed.status.halted, false); assert.equal(resumed.interventionRequired, false);
  await runUntil(await driverFor(scoutExecutors({ discover: provider('62', 'g-resolve.test') })), async () => await rootState(o) === 'completed');
  const applied = await runObjectiveRecovery(fx.pool, { ...ops, mode: 'apply' });
  assert.deepEqual({ progressed: applied.result.progressed, terminal: applied.result.terminal, rootState: applied.result.rootState }, { progressed: false, terminal: true, rootState: 'completed' });
  assert.equal(applied.status.achieved, true);
  await assert.rejects(runObjectiveRecovery(fx.pool, { ...ops, operator: 'mallory', confirmTenant: '999', mode: 'apply' }), F.code('recovery_tenant_unconfirmed'));
});

test('G-PG-4 tenant isolation and flags: another tenant or a non-root id sees nothing; status stays readable and mutation is refused while the flags are off', async () => {
  currentTenant = '63';
  const o = await fx.admitted('63', F.contract());
  assert.equal(await readObjectiveStatus(fx.pool, { tenantId: '64', rootTaskId: o.rootId }), null, 'a foreign tenant cannot see this objective');
  assert.equal(await readObjectiveStatus(fx.pool, { tenantId: '63', rootTaskId: o.observe }), null, 'a step is not an objective root');
  await assert.rejects(runObjectiveRecovery(fx.pool, { tenantId: '64', rootTaskId: o.rootId, mode: 'plan' }), F.code('recovery_objective_not_found'));
  const a = process.env.MAX_AUTONOMOUS_OBJECTIVES;
  process.env.MAX_AUTONOMOUS_OBJECTIVES = 'false';
  try {
    assert.equal((await readObjectiveStatus(fx.pool, { tenantId: '63', rootTaskId: o.rootId })).status.state, 'queued', 'read-only status does not need the flags');
    await assert.rejects(runObjectiveRecovery(fx.pool, { tenantId: '63', rootTaskId: o.rootId, mode: 'apply', confirmTenant: '63', operator: 'jacob' }), F.code('objective_progression_disabled'));
  } finally { process.env.MAX_AUTONOMOUS_OBJECTIVES = a; }
});

// A fresh copy of the PRODUCTION admission authorizer (the suite fixture replaces the module export for the other tests).
const productionAuthorizer = () => {
  const file = require.resolve('../services/maxReliability/objectiveAdmissionAuthorization');
  const cached = require.cache[file]; delete require.cache[file];
  const fresh = require(file).authorizeObjectiveAdmission; require.cache[file] = cached; return fresh;
};

test('G-PG-5 CLI resolve under the empty production authorizer is refused and writes nothing (default-deny is not bypassed by the CLI)', async () => {
  currentTenant = '65';
  const o = await fx.admitted('65', F.contract());
  const policy = require('../services/maxReliability/objectiveAdmissionAuthorization');
  const fixture = policy.authorizeObjectiveAdmission;
  policy.authorizeObjectiveAdmission = productionAuthorizer();
  const events = async () => Number((await fx.q(`SELECT count(*)::int AS n FROM max_durable_execution_task_events WHERE tenant_id='65' AND task_id=$1 AND event IN ('objective_halted','objective_resumed','objective_operator_escalated')`, [o.rootId]))[0].n);
  try {
    for (const action of ['halt', 'escalate']) {
      await assert.rejects(runObjectiveRecovery(fx.pool, { tenantId: '65', rootTaskId: o.rootId, confirmTenant: '65', operator: 'jacob', mode: 'resolve', action, controlKey: `prod-${action}`, reason: 'x' }), F.code('objective_admission_unauthorized'));
    }
  } finally { policy.authorizeObjectiveAdmission = fixture; }
  assert.equal(await events(), 0, 'a refused control leaves no control event');
  assert.equal(await rootState(o), 'queued', 'a refused escalate did not change the objective');
});

test('G-PG-6 a cancelled root is not wake-eligible: the driver neither claims nor schedules it, and status never reports it achieved', async () => {
  currentTenant = '66';
  const o = await fx.admitted('66', F.contract());
  await fx.tasks.cancel({ tenantId: '66', taskId: o.rootId, reason: 'operator' });
  assert.equal(await rootState(o), 'cancelled');
  const d = await driverFor(scoutExecutors({ discover: () => { throw new Error('a cancelled objective must never reach a specialist'); } }));
  await d.tick();
  const wake = await d.nextWakeAt();
  assert.ok(wake === null || Date.parse(wake) > Date.now() + 30 * 60_000, 'a cancelled objective does not wake the driver');
  const states = (await fx.q(`SELECT state, count(*)::int AS n FROM max_durable_execution_tasks WHERE tenant_id='66' AND parent_task_id=$1 GROUP BY state`, [o.rootId]));
  assert.ok(states.every((s) => ['cancelled', 'queued', 'blocked_dependency'].includes(s.state)), `no child ran: ${JSON.stringify(states)}`);
  const claims = Number((await fx.q(`SELECT count(*)::int AS n FROM max_durable_execution_task_events WHERE tenant_id='66' AND task_id = ANY($1::uuid[]) AND event='claimed'`, [[o.observe, o.recommend, o.verify].filter(Boolean)]))[0].n);
  assert.equal(claims, 0, 'no child was claimed');
  const status = await readObjectiveStatus(fx.pool, { tenantId: '66', rootTaskId: o.rootId });
  assert.equal(status.status.state, 'cancelled'); assert.equal(status.status.achieved, false);
});
