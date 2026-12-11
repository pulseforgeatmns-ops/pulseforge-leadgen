'use strict';
/**
 * MAX-P0-005 Package C: shared PostgreSQL fixture. Applies the real migrations,
 * patches the trusted authority ports for the duration of a suite and restores
 * them afterwards (the same patch-and-restore discipline as the Package A/B
 * admission authorization). It introduces NO production admission bypass:
 * objectives are admitted through the public store with the fixture actor, and
 * graph shapes the reviewed plan cannot express are built only inside tests,
 * under session_replication_role = replica, never through production code.
 */
const fs = require('node:fs');
const path = require('node:path');
const R = (p) => require(path.join(__dirname, '..', '..', p));
const { startDisposablePostgres } = R('test/helpers/disposablePostgres');
const { createTrackedPostgresPool, closePostgresFixture } = R('test/helpers/closePostgresPool');
const { createDurableExecutionOwnership } = R('services/maxReliability/durableExecutionOwnership');
const objectives = R('services/operatorObjectives');
const policy = R('services/maxReliability/objectiveAdmissionAuthorization');
const authority = R('services/maxReliability/objectiveProgressionAuthority');
const C = R('packages/max/objectiveOrchestration/ObjectiveContract');
const A = R('packages/max/objectiveOrchestration/ObjectiveTaskAdmission');
const PV = R('packages/max/objectiveOrchestration/ObjectiveVerdict');

const MIG = (f) => fs.readFileSync(path.join(__dirname, '..', '..', 'migrations', f), 'utf8');
const BASE = ['2026-08-13-operator-objectives.sql', '2026-08-16-specialist-delegation.sql', '2026-08-17-specialist-result-payload.sql', '2026-11-25-max-p0-003-reliability-core.sql',
  '2026-11-25-max-p0-004-durable-execution-ownership.sql', '2026-11-27-max-p0-005-package-a-contract-roots.sql', '2026-11-29-max-p0-005-package-b-durable-admission.sql'];
const C1 = '2026-12-02-max-p0-005-package-c-graph-progression.sql';
const C2 = '2026-12-03-max-p0-005-package-c-corrections.sql';
const D1 = '2026-12-05-max-p0-005-package-d-verification.sql';
const HOUR = 3600 * 1000;
const COMPLETE = { geography: ['Manchester NH'], segments: ['law_firm'] };
const FIXTURE_AUTH = async (p, c, t) => (p && c && c.id && String(c.authorizedTenantId) === String(t)
  ? { authorized: true, policy: 'isolated_postgres_package_c_fixture', actorId: String(c.id) } : { authorized: false });

const contract = (over = {}) => C.validateObjectiveContract({
  successPredicates: ['lead_list_ready', 'evidence_verified'], allowedSpecialists: ['scout'], allowedProviders: ['deterministic_fixture'],
  evidenceFreshnessMs: 60_000, deadlineAt: new Date(Date.now() + HOUR).toISOString(),
  plan: { maxSteps: 5, maxChildren: 6, maxReplans: 2, maxRetries: 4 }, budget: { caps: { usd: 1, calls: 10 } }, wakeConditions: ['objective_accepted'],
  verification: { initialPollMs: 5000, maxPollMs: 60_000, maxAttempts: 3, backoffMultiplier: 2, deadlineAt: new Date(Date.now() + HOUR / 2).toISOString() },
  escalationPolicy: 'operator', ...over,
});
const actor = (t) => ({ id: `operator-${t}`, authorizedTenantId: t });


/** A trusted verdict source whose verdict is computed from the locked rows it is handed (shared with the multi-process workers). */
const makeSource = (id, outcome = 'verified', tamper = {}, { kind = 'discovery_evidence', level = 'observed', authorityOver = null } = {}) => ({ id, trusted: true,
  authority: authorityOver || { kinds: [kind], predicates: ['lead_list_ready', 'evidence_verified'] },
  verify: async (ctx) => ({
    observedAt: new Date().toISOString(),
    binding: { tenantId: ctx.tenantId, objectiveId: ctx.objectiveId, rootTaskId: ctx.rootTaskId, taskId: ctx.taskId, sourceId: id,
      resultFingerprint: PV.resultFingerprint(ctx.task.resultRef, ctx.task.evidenceRefs), contractFingerprint: ctx.contractFingerprint, effectiveFingerprint: ctx.effectiveFingerprint, ...tamper },
    predicateResults: ctx.requiredPredicates.map((p) => ({ predicateId: p, kind, outcome, level,
      evidenceRefs: outcome === 'verified' || outcome === 'contradicted' ? [`ev:${ctx.taskId.slice(0, 8)}:${p}`.slice(0, 120)] : [] })),
  }) });
/** Trusted predicate catalog used by the Package D fixtures (patched/restored like the other authority ports). */
const FIXTURE_CATALOG = { lead_list_ready: { kind: 'discovery_evidence', requiredLevel: 'observed' }, evidence_verified: { kind: 'discovery_evidence', requiredLevel: 'observed' } };

async function setup(prefix, { c2 = true, migrations = null } = {}) {
  const instance = await startDisposablePostgres(prefix);
  const pool = createTrackedPostgresPool({ connectionString: instance.connectionString, max: 16 });
  for (const f of migrations || [...BASE, C1, ...(c2 ? [C2, D1] : [])]) await pool.query(MIG(f));
  // Package D: a test clock seam for verification scheduling (production uses the database clock). Every clock READ advances 2 minutes, so
  // consecutive verification calls are always due; it only moves nextCheckAt gating, never a deadline.
  let skewMs = 0; let keySeq = 0;
  const tasks = createDurableExecutionOwnership(pool, { verificationClock: () => { skewMs += 120_000; return Date.now() + skewMs; } });
  const saved = { pred: authority.resolvePredicateRequirement, auth: policy.authorizeObjectiveAdmission, verdict: authority.resolveVerdictSource, classify: authority.classifyFailure, budget: authority.authorizeCorrection,
    a: process.env.MAX_AUTONOMOUS_OBJECTIVES, d: process.env.MAX_DURABLE_TASKS };
  process.env.MAX_AUTONOMOUS_OBJECTIVES = 'true'; process.env.MAX_DURABLE_TASKS = 'true';
  policy.authorizeObjectiveAdmission = FIXTURE_AUTH;
  const q = async (sql, params = []) => (await pool.query(sql, params)).rows;
  const n = async (sql, params = []) => Number((await q(sql, params))[0].n);
  const sources = new Map(); let classification = null; let budget = null;
  authority.resolveVerdictSource = (id) => sources.get(id) || null;
  authority.resolvePredicateRequirement = (p) => FIXTURE_CATALOG[p] || null;
  authority.classifyFailure = async (ctx) => (typeof classification === 'function' ? classification(ctx) : (classification || { trusted: false }));
  authority.authorizeCorrection = async (ctx) => (typeof budget === 'function' ? budget(ctx) : (budget || { allowed: false }));
  const fx = {
    instance, pool, tasks, q, n, authority, sources, C, PV,
    setClassification: (c) => { classification = c; }, setBudget: (b) => { budget = b; },
    /** A trusted verdict source whose result is computed from the locked rows it is handed. */
    source: (id, outcome = 'verified', tamper = {}) => {
      const s = makeSource(id, outcome, tamper);
      sources.set(id, s); return s;
    },
    async newObjective(tenantId, c = contract(), context = COMPLETE, objectiveId) {
      const objective = await objectives.createOperatorObjective({ ...(objectiveId ? { id: objectiveId } : {}), tenantId, scope: 'operator', title: `p-${tenantId}-${Math.random()}`, objectiveText: 'Find durable leads.', context }, { pool });
      const root = (await tasks.accept(C.rootTaskInput({ tenantId, objective, contract: c }))).task;
      return { objective, root, contract: c };
    },
    /** Create an objective and admit the reviewed three-step plan (observe -> recommend -> verify). */
    async admitted(tenantId, c = contract(), objectiveId) {
      const o = await fx.newObjective(tenantId, c, COMPLETE, objectiveId);
      const res = await A.admitObjectiveTasks({ tenantId, rootTaskId: o.root.id, actor: actor(tenantId) }, { env: process.env, pool });
      if (!res.admitted) throw new Error(`admission failed: ${JSON.stringify(res)}`);
      const rows = await q('SELECT id, execution_scope->>\'stepId\' AS step FROM max_durable_execution_tasks WHERE tenant_id=$1 AND parent_task_id=$2', [tenantId, o.root.id]);
      const id = Object.fromEntries(rows.map((r) => [r.step, r.id]));
      return { ...o, tenantId, rootId: o.root.id, ids: id, observe: id.observe, recommend: id.recommend, verify: id.verify };
    },
    state: async (taskId) => (await q('SELECT state FROM max_durable_execution_tasks WHERE id=$1', [taskId]))[0].state,
    /** claim -> start -> reportCompletion: the specialist reports; nothing is verified. */
    async report(tenantId, taskId, resultRef = { ok: true }) {
      const claimed = await tasks.claimTask({ tenantId, taskId, ownerToken: `w-${taskId.slice(0, 6)}` });
      if (!claimed) throw new Error(`could not claim ${taskId}: ${await fx.state(taskId)}`);
      const o = { tenantId, taskId, ownershipToken: claimed.ownershipToken, fenceEpoch: claimed.fenceEpoch };
      await tasks.start(o);
      return tasks.reportCompletion({ ...o, resultRef, evidenceRefs: ['specialist:ref'] });
    },
    async claimRun(tenantId, taskId) {
      const claimed = await tasks.claimTask({ tenantId, taskId, ownerToken: `w-${taskId.slice(0, 6)}` });
      if (!claimed) throw new Error(`could not claim ${taskId}`);
      const o = { tenantId, taskId, ownershipToken: claimed.ownershipToken, fenceEpoch: claimed.fenceEpoch };
      await tasks.start(o); return o;
    },
    /** Verify one reported task through the trusted verdict path. */
    /** Verify one reported task. Auto-generates a unique attemptKey and moves the verification clock past any `nextCheckAt` (pass attemptKey/noAdvance to control either). */
    verdict: (o, taskId, sourceId = 'src', extra = {}) => { const { noAdvance, ...rest } = extra; return tasks.applyVerdict({ tenantId: o.tenantId, rootTaskId: o.rootId, taskId, sourceId, attemptKey: `auto-${(keySeq += 1)}`, ...rest }); },
    advanceClock: (ms) => { skewMs += ms; },
    progress: (o) => tasks.progressObjective({ tenantId: o.tenantId, rootTaskId: o.rootId }),
    async withReplica(fn) { const c = await pool.connect(); try { await c.query("SET session_replication_role = 'replica'"); await fn(c); } finally { await c.query("SET session_replication_role = 'origin'").catch(() => {}); c.release(); } },
    async close() {
      policy.authorizeObjectiveAdmission = saved.auth; authority.resolvePredicateRequirement = saved.pred; authority.resolveVerdictSource = saved.verdict; authority.classifyFailure = saved.classify; authority.authorizeCorrection = saved.budget;
      for (const [k, v] of [['MAX_AUTONOMOUS_OBJECTIVES', saved.a], ['MAX_DURABLE_TASKS', saved.d]]) { if (v === undefined) delete process.env[k]; else process.env[k] = v; }
      await closePostgresFixture(pool, instance);
    },
  };
  return fx;
}
const code = (c) => (e) => { require('node:assert/strict').equal(e && e.code, c, `expected ${c} got ${e && e.code}: ${e && e.message}`); return true; };
module.exports = { setup, makeSource, FIXTURE_CATALOG, contract, actor, code, MIG, BASE, C1, C2, D1, HOUR };
