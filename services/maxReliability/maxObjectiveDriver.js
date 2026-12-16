'use strict';

/**
 * MAX-P0-005 Package E -- the default-off Max objective driver.
 *
 * ONE bounded, SQL-only tick (no model calls, no polling of a model) that moves admitted objectives forward using ONLY the existing
 * durable store: recover expired leases -> progress -> claim eligible queued steps (fenced) -> run the registered specialist executor
 * under the task fence with heartbeats -> report -> independent verdict through the trusted registry -> progress again.
 *
 *  - Default-off: needs MAX_OBJECTIVE_DRIVER=true AND the existing MAX_AUTONOMOUS_OBJECTIVES / MAX_DURABLE_TASKS. Nothing in server.js or any
 *    scheduler starts it; `start()` exists for an operator-run process only.
 *  - Default-deny: a step is claimed only when an executor is registered for its (specialist, stepId). The production registry is empty.
 *    The internal canonical verifier step is the one built-in (it reports; the verdict path decides).
 *  - Reported is not verified: the driver never completes a task; only `applyVerdict` does, with the composite source id from the registry.
 *  - Single-flight (advisory lock on one dedicated connection), finite tick/execute/claim bounds, one concurrency cap, per-tenant fairness.
 *  - A SEPARATE verification reader pool is required (the store is built here with it); reader unavailability backs off with bounded,
 *    jittered delays, consumes no verification attempt, and raises a durable operator alert + `onAlert`.
 *  - Retries are the store's own: only an expired lease of a transient, pre-effect failure is recovered, within the retry budget.
 *    Anything that may have had an effect, any authorization/fence/schema failure, and any unknown exception fails or halts - never retried.
 *  - Every decision is an append-only task event (`objective_driver_decision` / `_alert` / `_backoff`).
 */
const { createDurableExecutionOwnership } = require('./durableExecutionOwnership');
const { withWorkerAdvisoryLock } = require('../../utils/workerAdvisoryLock');
const C = require('../../packages/max/objectiveOrchestration/ObjectiveContract');
const { evaluateDispatch } = require('./objectiveGovernance');

const LOCK_KEY = 7305005005;
const VERIFIER_SPECIALIST = 'max_objective_verifier';
const COMPOSITE_SOURCE_ID = 'ovr:composite:v1';
const TERMINAL = ['completed', 'failed', 'cancelled', 'escalated'];
const HALT_CODES = new Set(['durable_task_unavailable', 'objective_progression_disabled', 'objective_admission_unauthorized', 'objective_verification_disabled',
  'durable_task_schema_missing', 'reliability_schema_missing', 'objective_plan_inconsistent']);
const MAX_RESULT_BYTES = 16 * 1024;

const enabled = (env = process.env) => String(env.MAX_OBJECTIVE_DRIVER || '').toLowerCase() === 'true' && C.enabled(env);
const withTimeout = (fn, ms, code) => new Promise((resolve, reject) => {
  const t = setTimeout(() => reject(Object.assign(new Error(code), { code })), ms); t.unref && t.unref();
  Promise.resolve().then(fn).then((v) => { clearTimeout(t); resolve(v); }, (e) => { clearTimeout(t); reject(e); });
});
const sleepDefault = (ms) => new Promise((r) => { const t = setTimeout(r, ms); t.unref && t.unref(); });

/**
 * @param {object} deps
 * @param {import('pg').Pool} deps.pool                    task store pool
 * @param {import('pg').Pool} deps.verificationReaderPool  REQUIRED, distinct from `pool`
 * @param {Object<string, Function|Object<string, Function>>} [deps.executors]  specialist -> (ctx) | { stepId: (ctx) } returning { resultRef, evidenceRefs }
 */
function createMaxObjectiveDriver(deps = {}) {
  const { pool, verificationReaderPool } = deps;
  const env = deps.env || process.env;
  if (!pool || typeof pool.connect !== 'function') throw Object.assign(new Error('A task pool is required.'), { code: 'driver_pool_required' });
  if (!verificationReaderPool || verificationReaderPool === pool || typeof verificationReaderPool.connect !== 'function') {
    throw Object.assign(new Error('A distinct verification reader pool is required.'), { code: 'driver_reader_pool_required' });
  }
  const o = Object.assign({ maxTasksPerTick: 8, perTenantMax: 4, concurrency: 2, leaseMs: 30_000, tickTimeoutMs: 30_000, executeTimeoutMs: 15_000,
    maxRefreshesPerTask: 2, maxRefusals: 3, backoffBaseMs: 1_000, backoffMaxMs: 60_000, alertAfterFailures: 3, idleMs: 5_000 }, deps.options || {});
  const tasks = deps.tasks || createDurableExecutionOwnership(pool, { verificationReaderPool, ...(deps.storeOptions || {}) });
  const executors = deps.executors || {};
  const onAlert = typeof deps.onAlert === 'function' ? deps.onAlert : () => {};
  function emitAlert(type, { tenantId, id: rootTaskId } = {}, taskId, reason) {
    try { onAlert({ type, tenantId, rootTaskId, taskId, reason }); } catch { /* Alerts never affect execution. */ }
  }
  function recordEscalation(summary, root, taskId, reason) {
    summary.escalated.push({ taskId, reason });
    emitAlert('objective_requires_intervention', root, taskId, reason);
  }
  // MAX-P0-006: an optional per-objective advance hook ({ run, nextAt }). It runs only for an un-halted objective, once per tick, and its
  // failure never breaks the tick. It owns its own due time; the driver only offers that time to nextWakeAt (no polling is introduced).
  const advancer = deps.advance && typeof deps.advance.run === 'function' ? deps.advance : null;
  const rand = deps.random || Math.random;
  const sleep = deps.sleep || sleepDefault;
  const ownerToken = `max-driver:${String(deps.instanceId || process.pid)}`;
  const served = new Map(); // tenant -> tick sequence last served (fair rotation)
  let seq = 0; let readerFailures = 0; let readerBlockedUntil = 0; let running = false; let stopped = false;

  const executorFor = (task) => {
    if (task.specialist === VERIFIER_SPECIALIST && task.executionScope && task.executionScope.role === 'verifier') return builtinVerifier;
    const e = executors[task.specialist];
    if (typeof e === 'function') return e;
    return (e && typeof e === 'object' && typeof e[task.executionScope.stepId] === 'function') ? e[task.executionScope.stepId] : null;
  };
  const isHalted = async (root) => (await tasks.getObjectiveControl({ tenantId: root.tenantId, rootTaskId: root.id })).halted;
  const contractOf = async (root) => (await tasks.get({ tenantId: root.tenantId, taskId: root.id })).immutableInput.contract;
  /** The canonical verifier step only *reports*; the independent verdict re-verifies every predicate. */
  async function builtinVerifier(ctx) { return { resultRef: { ok: true, verifier: VERIFIER_SPECIALIST }, evidenceRefs: [`verifier:${ctx.taskId}`] }; }

  // Failed driver-event persistence is never silent: it is counted, exposed through stats(), and alerted once per tick.
  const stats = { eventFailures: 0, lastEventFailure: null }; let tickEventFailures = 0;
  const note = (tenantId, taskId, event, detail, dedupeKey) => tasks.recordDriverEvent({ tenantId, taskId, event, detail, dedupeKey }).catch((err) => {
    stats.eventFailures += 1; tickEventFailures += 1; stats.lastEventFailure = { event, code: String((err && err.code) || 'error').slice(0, 80) };
    if (tickEventFailures === 1) { try { onAlert({ type: 'objective_driver_event_persist_failed', tenantId, rootTaskId: String(taskId), event, code: stats.lastEventFailure.code }); } catch { /* sink must not break the driver */ } }
    return null;
  });
  const decide = async (root, taskId, decision, detail = {}) => {
    const result = await note(root.tenantId, taskId, 'objective_driver_decision', { decision, ...detail });
    if (decision === 'budget_exhausted') {
      emitAlert('objective_budget_rejected', root, detail.taskId, decision);
      emitAlert('objective_requires_intervention', root, detail.taskId, decision);
    }
    return result;
  };

  // Operator scoping to named tenants. FAIL CLOSED: a supplied scope that is not a non-empty array of valid ids is refused, never read as "all tenants".
  let scope = null;
  if (o.tenantIds !== undefined) {
    const ok = Array.isArray(o.tenantIds) && o.tenantIds.length > 0 && o.tenantIds.length <= 100 && o.tenantIds.every((t) => (typeof t === 'string' || Number.isSafeInteger(t)) && /^[A-Za-z0-9_-]{1,64}$/.test(String(t)));
    if (!ok) throw Object.assign(new Error('tenantIds must be a non-empty array of valid tenant ids.'), { code: 'driver_tenant_scope_invalid' });
    scope = [...new Set(o.tenantIds.map(String))];
  }
  async function activeRoots(limit) {
    const r = await pool.query(`SELECT tenant_id, id::text AS id, objective_id FROM max_durable_execution_tasks
       WHERE execution_scope->>'kind'='objective_orchestration' AND execution_scope->>'role'='root' AND NOT (state = ANY($1::text[])) AND ($3::text[] IS NULL OR tenant_id::text = ANY($3::text[]))
         AND EXISTS (SELECT 1 FROM max_durable_execution_task_events e WHERE e.tenant_id=max_durable_execution_tasks.tenant_id AND e.task_id=max_durable_execution_tasks.id AND e.event='objective_plan_admitted')
       ORDER BY updated_at, id LIMIT $2`, [TERMINAL, limit, scope]);
    return r.rows.map((x) => ({ tenantId: String(x.tenant_id), id: x.id, objectiveId: x.objective_id }));
  }
  const children = async (root, states) => (await pool.query(`SELECT id::text AS id FROM max_durable_execution_tasks
       WHERE tenant_id=$1 AND parent_task_id=$2 AND state = ANY($3::text[]) ORDER BY created_at, id`, [root.tenantId, root.id, states])).rows.map((x) => x.id);

  async function wake(root) { // a persisted, deduplicated wake (no timers, no model)
    try {
      const rootTask = await tasks.get({ tenantId: root.tenantId, taskId: root.id });
      const contract = rootTask && rootTask.immutableInput && rootTask.immutableInput.contract;
      const reason = 'objective_accepted';
      if (contract && Array.isArray(contract.wakeConditions) && contract.wakeConditions.includes(reason)) {
        await tasks.registerObjectiveWake({ tenantId: root.tenantId, taskId: root.id, reason,
          wakeIdentity: C.wakeIdentity({ objectiveId: String(rootTask.objectiveId), rootTaskId: String(rootTask.id), reason, version: Number(contract.version) }) });
      }
    } catch (err) { if (HALT_CODES.has(err && err.code)) throw err; }
  }

  async function recover(tenantId, summary) {
    const recovered = await tasks.recoverExpired({ tenantId, limit: 20, actor: 'max-objective-driver' });
    const objectiveIds = recovered.filter(t => t.executionScope?.kind === 'objective_orchestration').map(t => t.id);
    const leaseLosses = new Set();
    if (objectiveIds.length) {
      try {
        const { rows } = await pool.query(`SELECT DISTINCT ON (e.task_id) e.task_id::text AS task_id, e.event
          FROM max_durable_execution_task_events e
          WHERE e.tenant_id=$1 AND e.task_id=ANY($2::uuid[]) AND e.event IN ('lease_expired','deadline_expired')
          ORDER BY e.task_id, e.id DESC`, [tenantId, objectiveIds]);
        for (const row of rows) if (row.event === 'lease_expired') leaseLosses.add(row.task_id);
      } catch {
        emitAlert('objective_driver_failed', { tenantId }, undefined, 'lease_event_read_failed');
      }
    }
    const roots = new Map(); // per-tick cache: root -> { halted, contract }
    const rootCtx = async (rootId) => {
      if (!roots.has(rootId)) { const root = { tenantId, id: String(rootId) }; roots.set(rootId, { halted: await isHalted(root), contract: await contractOf(root) }); }
      return roots.get(rootId);
    };
    for (const t of recovered) {
      const reason = t.recoveryReason || t.recovery_reason;
      const root = { tenantId, id: t.parentTaskId || t.id };
      if (t.executionScope?.kind === 'objective_orchestration') {
        if (leaseLosses.has(String(t.id)) || reason === 'lease_expired') emitAlert('objective_lease_lost', root, t.id, 'lease_expired');
        if (reason === 'verification_deadline_exceeded') emitAlert('objective_verification_delayed', root, t.id, reason);
      }
      if (t.state === 'recovery_required' && t.executionScope && t.executionScope.kind === 'objective_orchestration') {
        try {
          const rc = await rootCtx(t.parentTaskId);
          // Retry is a governed dispatch: a halted objective is not retried, and a step outside its authority or retry bound is escalated, not retried.
          if (rc.halted) { summary.waiting.push({ taskId: t.id, reason: 'objective_halted' }); continue; }
          const g = evaluateDispatch({ contract: rc.contract, task: t, executor: executorFor(t) || {}, retry: true });
          if (!g.allowed) {
            await tasks.escalateObjectiveTask({ tenantId, taskId: t.id, reason: g.reason === 'retry_not_permitted' ? 'retry_not_permitted' : 'governance_denied', detail: { why: g.reason } });
            recordEscalation(summary, root, t.id, g.reason); await note(tenantId, t.parentTaskId, 'objective_driver_decision', { decision: 'retry_denied', taskId: t.id, reason: g.reason }); continue;
          }
          const re = await tasks.revalidateDependencies({ tenantId, taskId: t.id, dependencyRefs: t.dependencyRefs || t.dependency_refs || [], actor: 'max-objective-driver' });
          summary.recovered.push({ taskId: t.id, to: re.state });
          await note(tenantId, t.parentTaskId, 'objective_driver_decision', { decision: 'recovered', taskId: t.id, reason: t.recoveryReason || t.recovery_reason, to: re.state });
        } catch (err) { if (HALT_CODES.has(err && err.code)) throw err; summary.recovered.push({ taskId: t.id, error: err.code || 'revalidate_failed' }); }
      } else if (t.state === 'escalated') {
        const escalationReason = t.escalationReason || t.escalation_reason;
        if (t.executionScope?.kind === 'objective_orchestration') recordEscalation(summary, root, t.id, escalationReason);
        else summary.escalated.push({ taskId: t.id, reason: escalationReason });
        if (t.parentTaskId) await note(tenantId, t.parentTaskId, 'objective_driver_decision', { decision: 'escalated', taskId: t.id, reason: escalationReason });
      }
    }
  }

  /** Run one claimed step under its fence. Returns { reported } or { failed|abandoned }. */
  async function execute(root, task, claimed, contract, pre) {
    const owner = { tenantId: root.tenantId, taskId: task.id, ownershipToken: claimed.ownershipToken, fenceEpoch: claimed.fenceEpoch };
    const exec = executorFor(task);
    if (pre.lost.has(task.id)) return { abandoned: 'fenced' }; // the lease was lost while this step waited its turn
    pre.started.add(task.id); // from here this step's own heartbeat covers it
    let fenced = false; let reservationId = null; const reservations = [];
    const hb = setInterval(() => { tasks.heartbeat({ ...owner, leaseMs: o.leaseMs }).catch(() => { fenced = true; }); }, Math.max(250, Math.floor(o.leaseMs / 3)));
    hb.unref && hb.unref();
    try {
      // Governance is re-evaluated immediately before dispatch: an operator halt or a changed contract state wins over a held claim.
      if (await isHalted(root)) { await decide(root, root.id, 'dispatch_halted', { taskId: task.id }); return { abandoned: 'halted' }; }
      const g = evaluateDispatch({ contract, task, executor: exec });
      if (!g.allowed) { await tasks.fail({ ...owner, reason: `governance_denied:${g.reason}` }); await decide(root, root.id, 'dispatch_denied', { taskId: task.id, reason: g.reason }); return { failed: true }; }
      await tasks.start(owner);
      // A chargeable executor declares its cost; it may run only under a current reservation (escalated `budget_exhausted` when it does not fit).
      for (const [dimension, amount] of Object.entries(exec.budget || {})) {
        const r = await tasks.reserveObjectiveBudget({ ...owner, dimension, amount });
        if (!r.reserved) { await decide(root, root.id, 'budget_exhausted', { taskId: task.id, dimension, scope: r.scope }); return { failed: true }; }
        reservationId = reservationId || r.reservationId; // one reservation per declared dimension; the first is tracked for settlement
        reservations.push(r.reservationId);
      }
      const upstream = await upstreamVerified(root, task);
      const ctx = Object.freeze({ tenantId: root.tenantId, objectiveId: String(root.objectiveId), rootTaskId: root.id, taskId: task.id, stepId: task.executionScope.stepId,
        specialist: task.specialist, input: task.immutableInput, contract, upstream, owner: Object.freeze({ ...owner }), reservationId, isFenced: () => fenced });
      let out;
      const releaseAll = async () => { for (const id of reservations) await tasks.releaseObjectiveBudget({ ...owner, reservationId: id, reason: 'step_not_completed' }).catch(() => null); };
      try { out = await withTimeout(() => exec(ctx), o.executeTimeoutMs, 'executor_timeout'); }
      catch (err) {
        if (fenced || (err && err.code === 'durable_task_fenced')) return { abandoned: 'fenced' };
        // Transient + declared pre-effect => abandon (lease expiry -> the store's own bounded recovery retries it; budget reconciliation releases the reservation).
        if (err && err.transient === true && err.effectful !== true) { await decide(root, root.id, 'retry_deferred', { taskId: task.id, reason: String(err.code || 'transient').slice(0, 80) }); return { abandoned: 'transient' }; }
        await releaseAll();
        await tasks.fail({ ...owner, reason: `executor_failed:${String((err && err.code) || 'error').slice(0, 80)}` });
        await decide(root, root.id, 'step_failed', { taskId: task.id, reason: String((err && err.code) || 'error').slice(0, 80) });
        return { failed: true };
      }
      const resultRef = out && out.resultRef; const evidenceRefs = out && out.evidenceRefs;
      const bad = !resultRef || typeof resultRef !== 'object' || Array.isArray(resultRef) || !Array.isArray(evidenceRefs)
        || evidenceRefs.some((e) => typeof e !== 'string' || e.length > 120) || JSON.stringify(out).length > MAX_RESULT_BYTES;
      if (bad) { await releaseAll(); await tasks.fail({ ...owner, reason: 'executor_result_invalid' }); await decide(root, root.id, 'step_failed', { taskId: task.id, reason: 'executor_result_invalid' }); return { failed: true }; }
      // Settle the exact reservation(s) under the fence BEFORE reporting; an overrun that breaks the cap escalates and nothing is reported.
      const costs = out.cost && typeof out.cost === 'object' ? out.cost : {};
      for (const id of reservations) {
        const s = await tasks.settleObjectiveBudget({ ...owner, reservationId: id, ...(costs.amount != null ? { amount: costs.amount } : {}) });
        if (s.exhausted) { await decide(root, root.id, 'budget_exhausted', { taskId: task.id, overrun: true }); return { failed: true }; }
      }
      await tasks.reportCompletion({ ...owner, resultRef, evidenceRefs });
      await decide(root, root.id, 'step_reported', { taskId: task.id, stepId: task.executionScope.stepId });
      return { reported: true };
    } catch (err) {
      if (err && (err.code === 'durable_task_fenced' || err.code === 'durable_task_state_conflict')) return { abandoned: 'fenced' };
      throw err;
    } finally { clearInterval(hb); }
  }

  /** Verified outputs of completed predecessor steps (the verdict event's evidence refs), never the raw report. */
  async function upstreamVerified(root, task) {
    const r = await pool.query(`SELECT c.execution_scope->>'stepId' AS step,
         (SELECT e.detail FROM max_durable_execution_task_events e WHERE e.tenant_id=c.tenant_id AND e.task_id=c.id AND e.event='objective_verdict_applied' ORDER BY e.id DESC LIMIT 1) AS verdict
       FROM max_durable_execution_tasks c WHERE c.tenant_id=$1 AND c.parent_task_id=$2 AND c.state='completed' AND c.execution_scope->>'role'='step'`, [root.tenantId, root.id]);
    const out = {};
    for (const x of r.rows) if (x.verdict && Array.isArray(x.verdict.evidenceRefs)) out[x.step] = Object.freeze({ evidenceRefs: Object.freeze([...x.verdict.evidenceRefs]) });
    return Object.freeze(out);
  }

  const attemptCount = async (root, taskId) => Number((await pool.query(`SELECT count(*)::int AS n FROM max_durable_execution_task_events WHERE tenant_id=$1 AND task_id=$2
     AND event IN ('objective_verification_error','objective_verification_pending','objective_verifier_refresh')`, [root.tenantId, taskId])).rows[0].n);

  function backoffMs() {
    const base = Math.min(o.backoffMaxMs, o.backoffBaseMs * (2 ** Math.min(readerFailures - 1, 16)));
    return Math.min(o.backoffMaxMs, Math.round(base * (0.5 + rand() * 0.5)));
  }
  async function readerUnavailable(root, taskId) {
    readerFailures += 1; const delay = backoffMs(); readerBlockedUntil = Date.now() + delay;
    await note(root.tenantId, root.id, 'objective_driver_backoff', { reason: 'objective_verification_reader_unavailable', failures: readerFailures, delayMs: delay, taskId });
    if (readerFailures >= o.alertAfterFailures) {
      const alert = { type: 'objective_verification_reader_unavailable', tenantId: root.tenantId, rootTaskId: root.id, failures: readerFailures, retryInMs: delay };
      await note(root.tenantId, root.id, 'objective_driver_alert', alert, `reader:${readerFailures}`);
      try { onAlert(alert); } catch { /* an alert sink must never break the driver */ }
    }
    return delay;
  }

  /** Independent verification of every awaiting step of one objective (steps in plan order, the verifier last). */
  async function verifyAwaiting(root, summary, deadline) {
    for (const taskId of await children(root, ['awaiting_verification'])) {
      if (Date.now() >= deadline) { summary.waiting.push({ taskId, reason: 'tick_deadline' }); break; }
      if (Date.now() < readerBlockedUntil) { summary.waiting.push({ taskId, reason: 'reader_backoff', untilMs: readerBlockedUntil }); continue; }
      let refreshes = 0;
      for (let pass = 0; pass < 3; pass += 1) {
        const attemptKey = `drv:${taskId}:${await attemptCount(root, taskId)}`;
        let res;
        try { res = await tasks.applyVerdict({ tenantId: root.tenantId, rootTaskId: root.id, taskId, sourceId: COMPOSITE_SOURCE_ID, attemptKey }); }
        catch (err) {
          const code = err && err.code;
          if (code === 'objective_verification_reader_unavailable') { await readerUnavailable(root, taskId); summary.waiting.push({ taskId, reason: 'reader_unavailable' }); break; }
          if (code === 'objective_verifier_stale') {
            if (refreshes >= o.maxRefreshesPerTask) { // refreshes are exhausted for this task: stop, escalate (bounded), never loop
              await tasks.escalateObjectiveTask({ tenantId: root.tenantId, taskId, reason: 'verifier_refresh_exhausted' });
              await decide(root, root.id, 'verifier_refresh_exhausted', { taskId }); recordEscalation(summary, root, taskId, 'verifier_refresh_exhausted'); break;
            }
            refreshes += 1;
            const rf = await tasks.refreshVerifierReport({ tenantId: root.tenantId, rootTaskId: root.id, taskId, refreshKey: `drv-refresh:${taskId}:${await attemptCount(root, taskId)}` });
            await decide(root, root.id, 'verifier_report_refreshed', { taskId, refreshes, refreshed: rf.refreshed === true });
            if (rf.refreshed === false && (rf.exhausted || rf.noWindow || rf.deadlineExceeded)) {
              if (rf.deadlineExceeded || rf.noWindow) emitAlert('objective_verification_delayed', root, taskId, 'verification_deadline_exceeded');
              recordEscalation(summary, root, taskId, rf.exhausted ? 'verification_attempts_exhausted' : rf.noWindow ? 'verification_no_window' : 'deadline_exceeded');
              break; // the store already escalated it
            }
            continue;
          }
          if (code === 'objective_verifier_predecessor_unverified') { summary.waiting.push({ taskId, reason: 'predecessor_unverified' }); break; }
          if (HALT_CODES.has(code) || code === 'durable_task_fenced') throw err;
          if (code === 'objective_progression_busy') { summary.waiting.push({ taskId, reason: 'family_busy' }); break; }
          // A refused verification attempt is bounded: it is recorded and counted durably, and escalated once the bound is spent.
          await decide(root, root.id, 'verification_refused', { taskId, reason: String(code || 'error').slice(0, 80) });
          const refused = Number((await pool.query(`SELECT count(*)::int AS n FROM max_durable_execution_task_events WHERE tenant_id=$1 AND task_id=$2 AND event='objective_driver_decision'
             AND detail->>'decision'='verification_refused' AND detail->>'taskId'=$3`, [root.tenantId, root.id, taskId])).rows[0].n);
          if (refused >= o.maxRefusals) { await tasks.escalateObjectiveTask({ tenantId: root.tenantId, taskId, reason: 'verification_refused_exhausted', detail: { refusals: refused } }); recordEscalation(summary, root, taskId, 'verification_refused_exhausted'); }
          else summary.waiting.push({ taskId, reason: String(code || 'error') });
          break;
        }
        readerFailures = 0;
        if (res.deadlineExceeded || res.noWindow || res.reasonCode === 'source_timeout') {
          emitAlert('objective_verification_delayed', root, taskId, res.reasonCode === 'source_timeout' ? 'source_timeout' : 'verification_deadline_exceeded');
        }
        if (res.applied) { summary.verified.push({ taskId, outcome: res.outcome }); await decide(root, root.id, 'verdict_applied', { taskId, outcome: res.outcome }); }
        else if (res.notDue) summary.waiting.push({ taskId, reason: 'not_due', nextCheckAt: res.nextCheckAt });
        else if (res.exhausted || res.noWindow || res.deadlineExceeded) { recordEscalation(summary, root, taskId, res.exhausted ? 'verification_attempts_exhausted' : res.noWindow ? 'verification_no_window' : 'deadline_exceeded'); await decide(root, root.id, 'verification_exhausted', { taskId, outcome: res.outcome }); }
        else summary.waiting.push({ taskId, reason: res.reasonCode || res.outcome, nextCheckAt: res.nextCheckAt || null });
        break;
      }
    }
  }

  async function runAdvance(root, summary, executeNow = null) {
    try {
      const res = await advancer.run({ tenantId: root.tenantId, rootTaskId: root.id, halted: false, contract: await contractOf(root), ...(executeNow ? { executeNow } : {}),
        escalate: async (reason, detail) => {
          for (const taskId of await children(root, ['awaiting_verification'])) {
            await tasks.escalateObjectiveTask({ tenantId: root.tenantId, taskId, reason, detail: detail || {} });
            recordEscalation(summary, root, taskId, reason);
          }
        } });
      if (res?.reason === 'daily_budget_wait') emitAlert('objective_budget_rejected', root, undefined, 'daily_budget_wait');
      const disposition = res?.disposition;
      const status = disposition?.replenishment?.status;
      if (['blocked', 'replenished', 'zero_yield'].includes(status) && disposition.objective?.rootTaskId === root.id
        && typeof disposition.taskId === 'string' && typeof disposition.cycleId === 'string') {
        await note(root.tenantId, root.id, 'objective_driver_decision', {
          decision: `research_${status}`,
          researchTaskId: disposition.taskId.slice(0, 64),
          cycleId: disposition.cycleId.slice(0, 200),
          reason: String(disposition.replenishment.stoppedBy || status).slice(0, 80),
        }, `research-${status}:${disposition.cycleId}`);
      }
      if (res && (res.ran || res.terminal)) await decide(root, root.id, 'research_advanced', { ran: res.ran === true, terminal: res.terminal === true, reason: String(res.reason || '').slice(0, 60), ...(res.accounting ? { accounting: res.accounting } : {}) });
      return res;
    } catch (err) {
      if (executeNow) {
        emitAlert('objective_advance_failed', root, undefined, err?.code);
        throw err;
      }
      if (HALT_CODES.has(err && err.code) || (err && err.code) === 'durable_task_fenced') throw err;
      try { onAlert({ type: 'objective_advance_failed', tenantId: root.tenantId, rootTaskId: root.id, code: String((err && err.code) || 'error').slice(0, 60) }); } catch { /* sink must not break the driver */ }
    }
  }

  async function serveObjective(root, budget, summary, deadline) {
    const progressed = await tasks.progressObjective({ tenantId: root.tenantId, rootTaskId: root.id });
    if (progressed.terminal) {
      summary.terminal.push({ rootTaskId: root.id, state: progressed.rootState });
      if (progressed.rootState === 'escalated') emitAlert('objective_requires_intervention', root, root.id, 'root_escalated');
      return;
    }
    const rootTask = await tasks.get({ tenantId: root.tenantId, taskId: root.id });
    const contract = rootTask.immutableInput.contract;
    await tasks.reconcileObjectiveBudget({ tenantId: root.tenantId, rootTaskId: root.id }); // settle/release reservations whose owner is gone (crash recovery)
    const halted = await isHalted(root);
    const claimedNow = [];
    if (halted) summary.waiting.push({ rootTaskId: root.id, reason: 'objective_halted' }); // an operator halt stops claims and dispatch; verification of reported work continues
    for (const taskId of halted ? [] : await children(root, ['queued'])) {
      if (budget.left <= 0 || budget.perTenant <= 0 || Date.now() >= deadline) break;
      const task = await tasks.get({ tenantId: root.tenantId, taskId });
      if (!task || !task.executionScope || !executorFor(task)) continue; // default-deny: no registered executor, never claimed
      const g = evaluateDispatch({ contract, task, executor: executorFor(task), retry: Number(task.recoveryAttempts || task.recovery_attempts || 0) > 0 });
      if (!g.allowed) { // denied BEFORE the claim: nothing runs, the step is escalated once (never re-evaluated every tick)
        await tasks.escalateObjectiveTask({ tenantId: root.tenantId, taskId, reason: g.reason === 'retry_not_permitted' ? 'retry_not_permitted' : 'governance_denied', detail: { why: g.reason } });
        await decide(root, root.id, 'dispatch_denied', { taskId, reason: g.reason }); recordEscalation(summary, root, taskId, g.reason); continue;
      }
      const claimed = await tasks.claimTask({ tenantId: root.tenantId, taskId, ownerToken, leaseMs: o.leaseMs });
      if (!claimed) continue; // not eligible (dependencies unmet, mission busy, deadline passed)
      budget.left -= 1; budget.perTenant -= 1; claimedNow.push({ task, claimed });
      await decide(root, root.id, 'step_claimed', { taskId, stepId: task.executionScope.stepId, fenceEpoch: claimed.fenceEpoch });
    }
    // A step claimed this tick keeps its lease until its own execution (and heartbeat) begins: one timer covers every claimed-but-waiting step.
    const pre = { started: new Set(), lost: new Set() };
    const waitHb = claimedNow.length ? setInterval(() => {
      for (const { task, claimed } of claimedNow) {
        if (pre.started.has(task.id) || pre.lost.has(task.id)) continue;
        tasks.heartbeat({ tenantId: root.tenantId, taskId: task.id, ownershipToken: claimed.ownershipToken, fenceEpoch: claimed.fenceEpoch, leaseMs: o.leaseMs }).catch(() => { pre.lost.add(task.id); });
      }
    }, Math.max(250, Math.floor(o.leaseMs / 3))) : null;
    if (waitHb && waitHb.unref) waitHb.unref();
    try {
      for (let i = 0; i < claimedNow.length; i += o.concurrency) {
        const results = await Promise.all(claimedNow.slice(i, i + o.concurrency).map(({ task, claimed }) => execute(root, task, claimed, contract, pre)));
        results.forEach((r, k) => {
          const id = claimedNow[i + k].task.id;
          if (r.reported) summary.reported.push(id);
          else if (r.failed) summary.failed.push(id);
          else {
            summary.abandoned.push({ taskId: id, why: r.abandoned });
            if (r.abandoned === 'fenced') emitAlert('objective_lease_lost', root, id, 'durable_task_fenced');
          }
        });
      }
    } finally { if (waitHb) clearInterval(waitHb); }
    if (advancer && !halted) await runAdvance(root, summary);
    await verifyAwaiting(root, summary, deadline);
    await tasks.progressObjective({ tenantId: root.tenantId, rootTaskId: root.id }).catch((err) => { if (HALT_CODES.has(err && err.code)) throw err; });
  }

  async function runTick() {
    const summary = { claimed: 0, reported: [], failed: [], abandoned: [], verified: [], waiting: [], recovered: [], escalated: [], terminal: [], halted: null, tenants: [] };
    const deadline = Date.now() + o.tickTimeoutMs; seq += 1; tickEventFailures = 0;
    try {
      const roots = await activeRoots(200);
      const byTenant = new Map(); for (const r of roots) { if (!byTenant.has(r.tenantId)) byTenant.set(r.tenantId, []); byTenant.get(r.tenantId).push(r); }
      const order = [...byTenant.keys()].sort((a, b) => (served.get(a) || 0) - (served.get(b) || 0) || (a < b ? -1 : 1)); // least recently served first
      const budget = { left: o.maxTasksPerTick };
      for (const tenantId of order) {
        if (Date.now() >= deadline) { summary.waiting.push({ reason: 'tick_deadline' }); break; }
        served.set(tenantId, seq); summary.tenants.push(tenantId);
        await recover(tenantId, summary);
        const tb = { get left() { return budget.left; }, set left(v) { budget.left = v; }, perTenant: o.perTenantMax };
        for (const root of byTenant.get(tenantId)) {
          if (Date.now() >= deadline) break;
          await wake(root);
          await serveObjective(root, tb, summary, deadline);
        }
      }
      summary.claimed = summary.reported.length + summary.failed.length + summary.abandoned.length; summary.eventFailures = tickEventFailures;
    } catch (err) {
      const code = err && err.code;
      emitAlert('objective_driver_failed', undefined, undefined, code);
      if (HALT_CODES.has(code) || code === 'durable_task_fenced') summary.halted = String(code); // schema/policy/fence failure: stop, never press on
      else throw err;
    }
    return summary;
  }

  /** One bounded tick. Disabled -> a no-op that reads nothing. */
  async function tick() {
    if (!enabled(env)) return { skipped: 'driver_disabled' };
    if (running) return { skipped: 'tick_in_progress' };
    running = true;
    try {
      // The lock is held until the tick's own work has settled: the tick deadline stops NEW work cooperatively, it never abandons running work.
      const out = await withWorkerAdvisoryLock(pool, LOCK_KEY, runTick, { label: 'max-objective-driver' });
      return out && out.skipped ? { skipped: out.reason } : out;
    } finally { running = false; }
  }

  /** One operator-targeted run under the SAME single-flight lock as tick; never scans or advances another objective. */
  async function executeNow({ tenantId, rootTaskId, authorize, finalize }) {
    if (!enabled(env)) return { status: 'blocked', reason: 'driver_disabled' };
    if (!advancer || typeof authorize !== 'function' || !scope?.includes(String(tenantId))) return { status: 'blocked', reason: 'execute_now_scope_invalid' };
    if (running) return { status: 'already_running' };
    running = true;
    try {
      const result = await withWorkerAdvisoryLock(pool, LOCK_KEY, async () => {
        const finish = async (value) => typeof finalize === 'function' ? finalize(value) : value;
        const row = (await pool.query(`SELECT tenant_id,id::text AS id,objective_id FROM max_durable_execution_tasks
          WHERE tenant_id=$1 AND id=$2::uuid AND parent_task_id IS NULL AND state <> ALL($3::text[])
            AND execution_scope->>'kind'='objective_orchestration' AND execution_scope->>'role'='root'
            AND EXISTS (SELECT 1 FROM max_durable_execution_task_events e WHERE e.tenant_id=max_durable_execution_tasks.tenant_id
              AND e.task_id=max_durable_execution_tasks.id AND e.event='objective_plan_admitted')`, [String(tenantId), rootTaskId, TERMINAL])).rows[0];
        if (!row) return { status: 'blocked', reason: 'objective_not_active' };
        const root = { tenantId: String(row.tenant_id), id: row.id, objectiveId: row.objective_id };
        if (await isHalted(root)) return { status: 'blocked', reason: 'objective_halted' };
        const authorization = await authorize(root);
        if (authorization.status) return finish(authorization);
        let outcome;
        try { outcome = await runAdvance(root, { escalated: [] }, authorization.executeNow); }
        catch (err) { return finish({ status: 'blocked', reason: String(err?.code || 'execute_now_failed').slice(0, 80),
          cycleId: authorization.executeNow.cycleId, cycleNumber: authorization.executeNow.cycleNumber }); }
        return finish({ status: outcome?.ran ? 'executed' : 'blocked', reason: outcome?.reason || null, outcome,
          cycleId: authorization.executeNow.cycleId, cycleNumber: authorization.executeNow.cycleNumber });
      }, { label: 'max-objective-driver' });
      return result?.skipped ? { status: 'already_running' } : result;
    } finally { running = false; }
  }

  /**
   * Earliest persisted moment ACTIONABLE work becomes due, or null when nothing is. Respects the tenant scope, executor availability,
   * dependency readiness, persisted verification due times (`nextCheckAt`), reader backoff, lease expirations and deadlines. Work that is
   * blocked or has no registered executor never wakes the driver. No model involved.
   */
  async function nextWakeAt() {
    const r = await pool.query(`SELECT t.id::text AS id, t.parent_task_id::text AS root_id, t.state, t.specialist, t.execution_scope->>'stepId' AS step, t.execution_scope->>'role' AS role,
         t.lease_expires_at, t.deadline_at,
         coalesce((SELECT h.event = 'objective_halted' FROM max_durable_execution_task_events h WHERE h.tenant_id=t.tenant_id AND h.task_id=t.parent_task_id AND h.event IN ('objective_halted','objective_resumed') ORDER BY h.id DESC LIMIT 1), false) AS halted,
         NOT EXISTS (SELECT 1 FROM max_durable_execution_task_dependencies d JOIN max_durable_execution_tasks dep ON dep.tenant_id=d.tenant_id AND dep.id=d.depends_on_task_id
                      WHERE d.tenant_id=t.tenant_id AND d.task_id=t.id AND dep.state <> 'completed') AS ready,
         (SELECT max((e.detail->>'nextCheckAt')::timestamptz) FROM max_durable_execution_task_events e WHERE e.tenant_id=t.tenant_id AND e.task_id=t.id
            AND e.event IN ('objective_verification_error','objective_verification_pending','objective_verifier_refresh') AND e.detail->>'nextCheckAt' IS NOT NULL) AS next_check, now() AS db_now
       FROM max_durable_execution_tasks t JOIN max_durable_execution_tasks p ON p.tenant_id=t.tenant_id AND p.id=t.parent_task_id
      WHERE t.execution_scope->>'kind'='objective_orchestration' AND NOT (t.state = ANY($1::text[])) AND NOT (p.state = ANY($1::text[]))
        AND ($2::text[] IS NULL OR t.tenant_id::text = ANY($2::text[])) LIMIT 1000`, [TERMINAL, scope]);
    let best = null; const dbNow = r.rows[0] ? new Date(r.rows[0].db_now).getTime() : Date.now();
    const offer = (ms) => { if (Number.isFinite(ms) && (best === null || ms < best)) best = ms; };
    for (const t of r.rows) {
      if (t.deadline_at) offer(new Date(t.deadline_at).getTime());
      if (t.state === 'claimed' || t.state === 'running') { if (t.lease_expires_at) offer(new Date(t.lease_expires_at).getTime()); continue; }
      if (t.halted && (t.state === 'recovery_required' || t.state === 'queued')) continue; // a halted objective is not woken for dispatch or retry
      if (t.state === 'recovery_required') { offer(dbNow); continue; }
      const task = { specialist: t.specialist, executionScope: { role: t.role, stepId: t.step } };
      if (t.state === 'queued' && t.ready && executorFor(task)) offer(dbNow);
      if (t.state === 'awaiting_verification' && t.ready) offer(Math.max(dbNow, t.next_check ? new Date(t.next_check).getTime() : 0, readerBlockedUntil));
    }
    if (advancer && typeof advancer.nextAt === 'function') {
      const live = [...new Set(r.rows.filter((t) => !t.halted && t.root_id).map((t) => t.root_id))];
      if (live.length) { const at = await advancer.nextAt(live).catch(() => null); if (at !== null && at !== undefined) offer(Number(at)); }
    }
    return best === null ? null : new Date(best).toISOString();
  }

  /** Operator-process loop (never started by server.js). Sleeps until the persisted next wake, capped; stops cleanly. */
  async function start() {
    stopped = false;
    while (!stopped) {
      const out = await tick();
      if (out && out.halted) return out;
      const at = await nextWakeAt().catch(() => {
        emitAlert('objective_driver_failed', undefined, undefined, 'next_wake_read_failed');
        return null;
      });
      const wait = Math.min(o.idleMs, Math.max(250, at ? Date.parse(at) - Date.now() : o.idleMs));
      await sleep(Math.max(wait, Date.now() < readerBlockedUntil ? readerBlockedUntil - Date.now() : 0));
    }
    return { stopped: true };
  }
  const stop = () => { stopped = true; };

  return Object.freeze({ tick, executeNow, start, stop, nextWakeAt, tasks, stats: () => ({ ...stats }), enabled: () => enabled(env) });
}

module.exports = { createMaxObjectiveDriver, enabled, LOCK_KEY, COMPOSITE_SOURCE_ID, VERIFIER_SPECIALIST };
