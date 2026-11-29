'use strict';

/**
 * MAX-P0-004 durable work acceptance and fenced ownership. This is a storage
 * boundary, not a worker: callers persist acceptance before acknowledging a
 * handoff; separately authorised workers may claim it later.
 *
 * Invariants (enforced here and, where possible, by the operator migration):
 *  - Every ownership-bound write is one compare-and-set on
 *    (tenant, task, ownership token, fence epoch, active state, unexpired
 *    database-clock lease, unexpired deadline). A superseded owner cannot
 *    start, heartbeat, checkpoint, complete, or pass the dispatch fence.
 *  - Every state change and its event row commit in one transaction.
 *  - Recovery, cancellation and verification lock the task row FOR UPDATE.
 *    The P0-003 dispatch marker for a task-linked claim locks the same row
 *    FOR SHARE (externalActionLedger.markDispatchAttempted with taskFence),
 *    so a dispatch either commits before them (and they see it) or is fenced.
 *  - An external action that is claimed but unresolved, or already
 *    dispatched, is never replayed: recovery escalates, cancellation after
 *    dispatch escalates, verification refuses.
 */
const { randomUUID } = require('crypto');
const { requestFingerprint } = require('./externalActionLedger');

const STATES = Object.freeze({
  REQUESTED: 'requested', QUEUED: 'queued', BLOCKED_DEPENDENCY: 'blocked_dependency',
  CLAIMED: 'claimed', RUNNING: 'running', AWAITING_VERIFICATION: 'awaiting_verification',
  RECOVERY_REQUIRED: 'recovery_required', COMPLETED: 'completed', FAILED: 'failed',
  CANCELLED: 'cancelled', ESCALATED: 'escalated',
});
const ACTIVE = [STATES.CLAIMED, STATES.RUNNING];
// recovery_required is deliberately NOT claimable: re-admission is explicit,
// through revalidateDependencies (drift → blocked_dependency, match → queued).
const CLAIMABLE = [STATES.QUEUED];
const WAITING = [STATES.REQUESTED, STATES.QUEUED, STATES.RECOVERY_REQUIRED, STATES.BLOCKED_DEPENDENCY];
const TERMINAL = [STATES.COMPLETED, STATES.FAILED, STATES.CANCELLED, STATES.ESCALATED];
/** Claim states whose external effect is undecided (never replay; reconcile). */
const UNRESOLVED_ACTION_STATES = ['claimed', 'dispatch_attempted', 'outcome_unknown'];
/** Claim states that may already have reached the provider. */
const DISPATCHED_ACTION_STATES = ['dispatch_attempted', 'outcome_unknown', 'provider_acknowledged', 'verified'];
const REQUIRED_TABLES = Object.freeze(['max_durable_execution_tasks', 'max_durable_execution_task_events', 'max_durable_execution_task_dependencies']);
const MAX_RETRY_BUDGET = 100;
const verifiedPools = new WeakSet();
const OBJECTIVE_WAKE_INDEX = 'max_durable_execution_task_events_one_objective_wake';

/** The single ownership predicate. $1 id, $2 tenant, $3 token, $4 epoch. */
const OWNER_PREDICATE = `id=$1 AND tenant_id=$2 AND ownership_token=$3 AND fence_epoch=$4
  AND state IN ('claimed','running') AND lease_expires_at > clock_timestamp()
  AND (deadline_at IS NULL OR deadline_at > clock_timestamp())`;

function error(code, message, extra = {}) { return Object.assign(new Error(message), { code, spec: 'MAX-P0-004', ...extra }); }
function text(value, name) { const out = value == null ? '' : String(value).trim(); if (!out) throw error('durable_task_invalid', `${name} is required.`); return out; }
function json(value, fallback) { return value == null ? fallback : value; }
function iso(value) { return value ? new Date(value).toISOString() : null; }
function row(task) {
  if (!task) return null;
  const { prior_state: _prior, deadline_passed: _deadline, ...rest } = task;
  return { ...rest, id: String(task.id), tenantId: String(task.tenant_id), objectiveId: task.objective_id,
    missionId: task.mission_id, parentTaskId: task.parent_task_id && String(task.parent_task_id), logicalKey: task.logical_key,
    specialist: task.specialist, state: task.state, ownershipToken: task.ownership_token, fenceEpoch: Number(task.fence_epoch),
    executionScope: task.execution_scope, immutableInput: task.immutable_input,
    leaseExpiresAt: iso(task.lease_expires_at), heartbeatAt: iso(task.heartbeat_at), deadlineAt: iso(task.deadline_at),
    retryBudget: Number(task.retry_budget), recoveryAttempts: Number(task.recovery_attempts),
    recoveryReason: task.recovery_reason || null, cancellationReason: task.cancellation_reason || null,
    escalationReason: task.escalation_reason || null };
}
async function assertSchema(pool) {
  if (verifiedPools.has(pool)) return;
  let r;
  try { r = await pool.query('SELECT t AS name, to_regclass(t) IS NOT NULL AS installed FROM unnest($1::text[]) AS t', [REQUIRED_TABLES]); }
  catch (cause) { throw error('durable_task_schema_unavailable', 'Durable task schema could not be verified.', { cause }); }
  const missing = r.rows.filter(x => x.installed !== true).map(x => x.name);
  if (missing.length) throw error('durable_task_schema_missing', `Durable task schema missing: ${missing.join(', ')}.`, { missing });
  verifiedPools.add(pool);
}
function validOwner(input = {}) {
  const o = { tenantId: text(input.tenantId, 'tenantId'), taskId: text(input.taskId, 'taskId'),
    ownershipToken: text(input.ownershipToken, 'ownershipToken'), fenceEpoch: Number(input.fenceEpoch) };
  if (!Number.isSafeInteger(o.fenceEpoch) || o.fenceEpoch < 1) throw error('durable_task_invalid', 'fenceEpoch must be a positive integer.');
  return o;
}
function leaseOf(input) {
  const leaseMs = input.leaseMs == null ? 30000 : Number(input.leaseMs);
  if (!Number.isFinite(leaseMs) || leaseMs < 1000 || leaseMs > 300000) throw error('durable_task_invalid', 'leaseMs must be 1,000–300,000.');
  return leaseMs;
}
function deadlineOf(value) {
  if (value == null) return null;
  const at = new Date(value);
  if (Number.isNaN(at.getTime())) throw error('durable_task_invalid', 'deadlineAt must be a valid timestamp.');
  return at.toISOString();
}
function retryBudgetOf(value) {
  if (value == null) return 0;
  if (!Number.isSafeInteger(value) || value < 0 || value > MAX_RETRY_BUDGET) throw error('durable_task_invalid', `retryBudget must be an integer 0–${MAX_RETRY_BUDGET}.`);
  return value;
}
/** Deterministic RFC-4122-shaped id (for specialist_delegations.id, a UUID column) from ordered text parts. */
function deterministicUuid(...parts) {
  const h = require('crypto').createHash('sha256').update(parts.map((p) => `${String(p).length}:${p}`).join('|')).digest('hex');
  return `${h.slice(0, 8)}-${h.slice(8, 12)}-5${h.slice(13, 16)}-${((parseInt(h.slice(16, 18), 16) & 0x3f) | 0x80).toString(16)}${h.slice(18, 20)}-${h.slice(20, 32)}`;
}
function canonicalCatalogExpression(value) {
  return String(value || '').toLowerCase().replace(/::text/g, '').replace(/[^a-z0-9_]/g, '');
}

/**
 * Read catalog evidence for the Package A wake uniqueness invariant.  A named
 * index alone is not evidence: it must be a valid, ready UNIQUE partial index
 * over exactly (tenant_id, task_id, detail->>'wakeIdentity').
 */
async function inspectObjectiveWakeInvariant(db) {
  const r = await db.query(`SELECT i.indisunique, i.indisvalid, i.indisready,
      i.indnkeyatts::int AS key_arity, i.indkey::text AS key_vector,
      i.indrelid = 'max_durable_execution_task_events'::regclass AS correct_table,
      pg_get_expr(i.indexprs, i.indrelid) AS expressions,
      pg_get_expr(i.indpred, i.indrelid) AS predicate,
      (SELECT attnum::text FROM pg_attribute WHERE attrelid='max_durable_execution_task_events'::regclass
        AND attname='tenant_id' AND NOT attisdropped) AS tenant_attnum,
      (SELECT attnum::text FROM pg_attribute WHERE attrelid='max_durable_execution_task_events'::regclass
        AND attname='task_id' AND NOT attisdropped) AS task_attnum
    FROM pg_index i WHERE i.indexrelid=to_regclass($1)`, [OBJECTIVE_WAKE_INDEX]);
  const index = r.rows[0] || null;
  const expectedKeys = index && `${index.tenant_attnum} ${index.task_attnum} 0`;
  const ok = Boolean(index && index.indisunique === true && index.indisvalid === true && index.indisready === true
    && index.correct_table === true && Number(index.key_arity) === 3
    && String(index.key_vector).trim() === expectedKeys
    && canonicalCatalogExpression(index.expressions) === 'detailwakeidentity'
    && canonicalCatalogExpression(index.predicate) === 'eventobjective_wakeanddetailwakeidentity');
  return { ok, index: index && {
    unique: index.indisunique === true, valid: index.indisvalid === true, ready: index.indisready === true,
    correctTable: index.correct_table === true, keyArity: Number(index.key_arity), keyVector: index.key_vector,
    expressions: index.expressions, predicate: index.predicate,
  } };
}
async function assertObjectiveWakeInvariant(db) {
  let invariant;
  try { invariant = await inspectObjectiveWakeInvariant(db); } catch (cause) {
    throw error('durable_objective_wake_schema_invalid', 'Objective wake deduplication invariant could not be verified.', { cause });
  }
  if (!invariant.ok) throw error('durable_objective_wake_schema_invalid', 'Objective wake deduplication invariant is missing or invalid.', { invariant });
}
function assertCanonicalObjectiveWake(task, tenantId, input) {
  const scope = task.execution_scope || {};
  const contract = task.immutable_input && task.immutable_input.contract;
  const reason = text(input.reason, 'reason');
  if (task.mission_id !== null || !task.objective_id || task.specialist !== 'max_objective'
    || scope.kind !== 'objective_orchestration' || scope.role !== 'root' || scope.missionOwnership !== 'none'
    || !task.immutable_input || String(task.immutable_input.objectiveId) !== String(task.objective_id)
    || !contract || !Number.isSafeInteger(Number(contract.version)) || Number(contract.version) < 1
    || !Array.isArray(contract.wakeConditions) || !contract.wakeConditions.includes(reason)) {
    throw error('durable_objective_wake_invalid', 'Objective wakes require a canonical root and an approved contract wake reason.');
  }
  const expected = require('../../packages/max/objectiveOrchestration/ObjectiveContract').wakeIdentity({
    objectiveId: String(task.objective_id), rootTaskId: String(task.id), reason, version: Number(contract.version),
  });
  if (String(input.wakeIdentity) !== expected) {
    throw error('durable_objective_wake_invalid', 'Objective wake identity does not match the authoritative root contract.', { expectedWakeIdentity: expected });
  }
  if (String(task.tenant_id) !== tenantId) throw error('durable_objective_wake_invalid', 'Objective wake tenant does not match the authoritative root.');
  return { reason, wakeIdentity: expected };
}

function createDurableExecutionOwnership(pool, options = {}) {
  if (!pool || typeof pool.query !== 'function' || typeof pool.connect !== 'function') throw error('durable_task_unavailable', 'A PostgreSQL pool is required.');
  const uuid = options.uuid || randomUUID;

  async function tx(work) {
    await assertSchema(pool);
    const client = await pool.connect();
    try {
      await client.query('BEGIN');
      const out = await work(client);
      await client.query('COMMIT');
      return out;
    } catch (err) {
      await client.query('ROLLBACK').catch(() => {});
      throw err;
    } finally {
      client.release();
    }
  }
  async function event(db, task, eventName, from, to, detail = {}) {
    await db.query('INSERT INTO max_durable_execution_task_events(task_id,tenant_id,fence_epoch,event,from_state,to_state,detail) VALUES($1,$2,$3,$4,$5,$6,$7::jsonb)',
      [task.id, task.tenant_id, task.fence_epoch, eventName, from, to, JSON.stringify(detail)]);
  }
  async function lockTask(db, tenantId, taskId) {
    return (await db.query('SELECT * FROM max_durable_execution_tasks WHERE id=$1 AND tenant_id=$2 FOR UPDATE', [taskId, tenantId])).rows[0] || null;
  }
  async function actionStates(db, tenantId, taskId) {
    const r = await db.query('SELECT state, count(*)::int AS n FROM max_external_action_claims WHERE tenant_id=$1 AND task_id=$2 GROUP BY state ORDER BY state', [tenantId, taskId]);
    return Object.fromEntries(r.rows.map(x => [x.state, x.n]));
  }
  async function dependencyStatus(db, tenantId, taskId) {
    const r = await db.query(`SELECT d.depends_on_task_id, t.state
      FROM max_durable_execution_task_dependencies d
      JOIN max_durable_execution_tasks t ON t.id=d.depends_on_task_id AND t.tenant_id=d.tenant_id
      WHERE d.tenant_id=$1 AND d.task_id=$2 FOR UPDATE`, [tenantId, taskId]);
    const failed = r.rows.find(x => [STATES.FAILED, STATES.CANCELLED, STATES.ESCALATED].includes(x.state));
    return { rows: r.rows, failed: failed && String(failed.depends_on_task_id), pending: r.rows.some(x => x.state !== STATES.COMPLETED) };
  }
  async function propagateDependencyFailure(db, tenantId, dependencyTaskId, reason) {
    const blocked = await db.query(`WITH RECURSIVE descendants(id) AS (
        SELECT task_id FROM max_durable_execution_task_dependencies WHERE tenant_id=$1 AND depends_on_task_id=$2
        UNION
        SELECT d.task_id FROM max_durable_execution_task_dependencies d JOIN descendants x ON x.id=d.depends_on_task_id WHERE d.tenant_id=$1
      ), changed AS (
        UPDATE max_durable_execution_tasks t SET state='blocked_dependency', recovery_reason=$3,
          ownership_token=NULL, lease_expires_at=NULL, updated_at=clock_timestamp()
        FROM (SELECT id, state AS prior_state FROM max_durable_execution_tasks
          WHERE tenant_id=$1 AND id IN (SELECT id FROM descendants)
            AND state NOT IN ('completed','failed','cancelled','escalated')
            AND (state <> 'blocked_dependency' OR recovery_reason IS DISTINCT FROM $3)) prior
        WHERE t.id=prior.id RETURNING t.*, prior.prior_state)
      SELECT * FROM changed`, [tenantId, dependencyTaskId, reason]);
    for (const task of blocked.rows) await event(db, task, 'dependency_failed', task.prior_state, STATES.BLOCKED_DEPENDENCY, { dependencyTaskId, reason });
  }
  const anyIn = (states, set) => set.some(s => states[s] > 0);

  // Internal form deliberately takes the caller's transaction client.  B2
  // admission uses it to ensure children, edges, delegation rows and the root
  // event are one atomic durable operation; the public API below remains the
  // P0-004 transaction boundary.
  async function acceptOn(db, input = {}) {
    const tenantId = text(input.tenantId, 'tenantId'); const logicalKey = text(input.logicalKey, 'logicalKey'); const specialist = text(input.specialist, 'specialist');
    const executionScope = json(input.executionScope, {}); const immutableInput = json(input.immutableInput, {}); const dependencyRefs = json(input.dependencyRefs, []);
    if (!Array.isArray(dependencyRefs)) throw error('durable_task_invalid', 'dependencyRefs must be an array.');
    const deadlineAt = deadlineOf(input.deadlineAt); const retryBudget = retryBudgetOf(input.retryBudget);
    const parentTaskId = input.parentTaskId || null;
    if (!Array.isArray(input.dependencyTaskIds || [])) throw error('durable_task_invalid', 'dependencyTaskIds must be an array.');
    const dependencyTaskIds = [...new Set((input.dependencyTaskIds || []).map(String))];
    // Deadline and retry budget are part of the accepted contract: a replay
    // that changes them is a different request.
    const fingerprint = requestFingerprint({ tenantId, objectiveId: input.objectiveId || null, missionId: input.missionId || null, parentTaskId,
      specialist, executionScope, immutableInput, dependencyRefs, dependencyTaskIds, deadlineAt, retryBudget });
    const taskId = input.taskId || uuid();
    if (parentTaskId && String(parentTaskId) === String(taskId)) throw error('durable_task_invalid', 'A task cannot be its own parent.');
    {
      if (dependencyTaskIds.includes(String(taskId))) throw error('durable_task_invalid', 'A task cannot depend on itself.');
      if (dependencyTaskIds.length) {
        const dependencies = await db.query('SELECT id,state FROM max_durable_execution_tasks WHERE tenant_id=$1 AND id=ANY($2::uuid[]) FOR UPDATE', [tenantId, dependencyTaskIds]);
        if (dependencies.rows.length !== dependencyTaskIds.length) throw error('durable_task_dependency_unavailable', 'Every dependency must be an accepted task of this tenant.');
      }
      const inserted = await db.query(`INSERT INTO max_durable_execution_tasks(id,tenant_id,objective_id,mission_id,parent_task_id,logical_key,input_fingerprint,specialist,execution_scope,immutable_input,dependency_refs,state,deadline_at,retry_budget)
        VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9::jsonb,$10::jsonb,$11::jsonb,'queued',$12,$13)
        ON CONFLICT DO NOTHING RETURNING *`, [taskId, tenantId, input.objectiveId || null, input.missionId || null, parentTaskId, logicalKey, fingerprint, specialist,
        JSON.stringify(executionScope), JSON.stringify(immutableInput), JSON.stringify(dependencyRefs), deadlineAt, retryBudget]);
      if (inserted.rows[0]) {
        if (dependencyTaskIds.length) await db.query('INSERT INTO max_durable_execution_task_dependencies(tenant_id,task_id,depends_on_task_id) SELECT $1,$2,unnest($3::uuid[])', [tenantId, taskId, dependencyTaskIds]);
        const status = await dependencyStatus(db, tenantId, taskId);
        let accepted = inserted.rows[0];
        if (status.pending) accepted = (await db.query(`UPDATE max_durable_execution_tasks SET state='blocked_dependency', recovery_reason=$3, updated_at=clock_timestamp() WHERE id=$1 AND tenant_id=$2 RETURNING *`, [taskId, tenantId, status.failed ? 'dependency_failed' : 'dependency_pending'])).rows[0];
        await event(db, accepted, 'accepted', null, accepted.state, { dependencyTaskIds, ...(input.acceptedEventDetail || {}) }); return { accepted: true, replay: false, task: row(accepted) };
      }
      const existing = (await db.query('SELECT * FROM max_durable_execution_tasks WHERE tenant_id=$1 AND logical_key=$2', [tenantId, logicalKey])).rows[0];
      // No row for this key: either a concurrent writer, or a caller-supplied
      // taskId that already exists (possibly in another tenant). Never say which.
      if (!existing) throw error('durable_task_conflict', 'Task could not be accepted with this identity; retry with the same key or without a taskId.');
      if (existing.input_fingerprint !== fingerprint) throw error('durable_task_key_reused', 'logicalKey was already accepted with different immutable input.');
      return { accepted: true, replay: true, task: row(existing) };
    }
  }

  async function accept(input = {}) {
    return tx((db) => acceptOn(db, input));
  }

  async function claim(input = {}) {
    const tenantId = text(input.tenantId, 'tenantId'); const ownerToken = text(input.ownerToken, 'ownerToken'); const leaseMs = leaseOf(input);
    return tx(async (db) => {
      // A concurrent claimer may activate another task of the same mission
      // between our check and update; the unique index decides, and the loser
      // simply claims nothing this round.
      const claimed = await db.query(`WITH candidate AS (
          SELECT id, state AS prior_state FROM max_durable_execution_tasks
           WHERE tenant_id=$1 AND state=ANY($2::text[]) AND (deadline_at IS NULL OR deadline_at>clock_timestamp())
             AND NOT EXISTS (SELECT 1 FROM max_durable_execution_task_dependencies d JOIN max_durable_execution_tasks dep ON dep.id=d.depends_on_task_id AND dep.tenant_id=d.tenant_id WHERE d.tenant_id=max_durable_execution_tasks.tenant_id AND d.task_id=max_durable_execution_tasks.id AND dep.state <> 'completed')
             AND (mission_id IS NULL OR NOT EXISTS (SELECT 1 FROM max_durable_execution_tasks active
                   WHERE active.tenant_id=max_durable_execution_tasks.tenant_id AND active.mission_id=max_durable_execution_tasks.mission_id
                     AND active.state IN ('claimed','running')))
           ORDER BY accepted_at, id FOR UPDATE SKIP LOCKED LIMIT 1)
        UPDATE max_durable_execution_tasks t SET state='claimed', ownership_token=$3, fence_epoch=t.fence_epoch+1,
               lease_expires_at=clock_timestamp()+($4 * interval '1 millisecond'), heartbeat_at=clock_timestamp(), updated_at=clock_timestamp()
          FROM candidate WHERE t.id=candidate.id RETURNING t.*, candidate.prior_state`, [tenantId, CLAIMABLE, ownerToken, leaseMs])
        .catch((err) => { if (err && err.code === '23505' && err.constraint === 'max_durable_execution_tasks_one_active_per_mission') return { rows: [], missionBusy: true }; throw err; });
      const task = claimed.rows[0]; if (!task) return null;
      await event(db, task, 'claimed', task.prior_state, STATES.CLAIMED, { ownerToken });
      return row(task);
    });
  }

  /**
   * Claim one specific queued task (the inline owner of a request it just
   * accepted). Same CAS as claim(): new token, fence epoch + 1, DB-clock lease,
   * unexpired deadline, at most one active task per mission. Returns null when
   * the task is not claimable or its mission already has an active task.
   */
  async function claimTask(input = {}) {
    const tenantId = text(input.tenantId, 'tenantId'); const taskId = text(input.taskId, 'taskId');
    const ownerToken = text(input.ownerToken, 'ownerToken'); const leaseMs = leaseOf(input);
    return tx(async (db) => {
      const claimed = await db.query(`WITH candidate AS (
          SELECT id, state AS prior_state FROM max_durable_execution_tasks
           WHERE id=$1 AND tenant_id=$2 AND state=ANY($3::text[]) AND (deadline_at IS NULL OR deadline_at>clock_timestamp())
             AND NOT EXISTS (SELECT 1 FROM max_durable_execution_task_dependencies d JOIN max_durable_execution_tasks dep ON dep.id=d.depends_on_task_id AND dep.tenant_id=d.tenant_id WHERE d.tenant_id=max_durable_execution_tasks.tenant_id AND d.task_id=max_durable_execution_tasks.id AND dep.state <> 'completed')
             AND (mission_id IS NULL OR NOT EXISTS (SELECT 1 FROM max_durable_execution_tasks active
                   WHERE active.tenant_id=max_durable_execution_tasks.tenant_id AND active.mission_id=max_durable_execution_tasks.mission_id
                     AND active.state IN ('claimed','running')))
           FOR UPDATE)
        UPDATE max_durable_execution_tasks t SET state='claimed', ownership_token=$4, fence_epoch=t.fence_epoch+1,
               lease_expires_at=clock_timestamp()+($5 * interval '1 millisecond'), heartbeat_at=clock_timestamp(), updated_at=clock_timestamp()
          FROM candidate WHERE t.id=candidate.id RETURNING t.*, candidate.prior_state`, [taskId, tenantId, CLAIMABLE, ownerToken, leaseMs])
        .catch((err) => { if (err && err.code === '23505' && err.constraint === 'max_durable_execution_tasks_one_active_per_mission') return { rows: [] }; throw err; });
      const task = claimed.rows[0]; if (!task) return null;
      await event(db, task, 'claimed', task.prior_state, STATES.CLAIMED, { ownerToken });
      return row(task);
    });
  }

  /**
   * The current owner reports a definitive failure (nothing in doubt). If a
   * task-linked external action is unresolved or already reached a provider,
   * the task is escalated instead: a failure must never hide an effect that
   * may have happened.
   */
  async function fail(input = {}) {
    const o = validOwner(input); const reason = String(input.reason || 'failed').slice(0, 200);
    return tx(async (db) => {
      const task = (await db.query(`SELECT * FROM max_durable_execution_tasks WHERE ${OWNER_PREDICATE} FOR UPDATE`,
        [o.taskId, o.tenantId, o.ownershipToken, o.fenceEpoch])).rows[0];
      if (!task) throw error('durable_task_fenced', 'Failure rejected for stale owner.');
      const actions = await actionStates(db, o.tenantId, o.taskId);
      // An unresolved action, or one that already reached the provider (e.g. a
      // send acknowledged before the mission commit rolled back), means
      // something may have happened: never report that as a clean failure.
      const unresolved = anyIn(actions, UNRESOLVED_ACTION_STATES);
      const dispatched = anyIn(actions, DISPATCHED_ACTION_STATES);
      const escalationReason = unresolved ? 'external_action_unresolved' : dispatched ? 'failed_after_dispatch' : null;
      const r = await db.query(`UPDATE max_durable_execution_tasks SET state=$3, recovery_reason=$4, escalation_reason=$5,
           result_ref=$6::jsonb, ownership_token=NULL, lease_expires_at=NULL, updated_at=clock_timestamp()
         WHERE id=$1 AND tenant_id=$2 RETURNING *`,
      [o.taskId, o.tenantId, escalationReason ? STATES.ESCALATED : STATES.FAILED, reason,
        escalationReason, JSON.stringify(json(input.resultRef, {}))]);
      await event(db, r.rows[0], escalationReason ? 'failure_escalated' : 'failed', task.state, r.rows[0].state, { reason, actionStates: actions });
      if (escalationReason || r.rows[0].state === STATES.FAILED) await propagateDependencyFailure(db, o.tenantId, o.taskId, escalationReason || 'dependency_failed');
      return row(r.rows[0]);
    });
  }

  /**
   * Read-only recovery plan for one tenant: what recoverExpired would decide
   * now, without changing anything (used by the operator CLI's plan mode).
   */
  async function planRecovery(input = {}) {
    await assertSchema(pool);
    const tenantId = text(input.tenantId, 'tenantId'); const limit = Math.min(500, Math.max(1, Number(input.limit) || 100));
    const r = await pool.query(`SELECT t.*, (t.deadline_at IS NOT NULL AND t.deadline_at<=clock_timestamp()) AS deadline_passed,
         EXISTS (SELECT 1 FROM max_external_action_claims c WHERE c.tenant_id=t.tenant_id AND c.task_id=t.id
                  AND c.state = ANY($4::text[])) AS action_unresolved
       FROM max_durable_execution_tasks t
      WHERE t.tenant_id=$1 AND ((t.state=ANY($2::text[]) AND t.lease_expires_at<=clock_timestamp())
         OR (t.state=ANY($3::text[]) AND t.deadline_at IS NOT NULL AND t.deadline_at<=clock_timestamp()))
      ORDER BY t.updated_at, t.id LIMIT $5`, [tenantId, ACTIVE, WAITING, UNRESOLVED_ACTION_STATES, limit]);
    return r.rows.map((task) => {
      let decision = 'recovery_required'; let reason = 'lease_expired';
      if (task.action_unresolved) { decision = 'escalated'; reason = 'external_action_unresolved'; }
      else if (task.deadline_passed) { decision = 'escalated'; reason = 'deadline_exceeded'; }
      else if (Number(task.recovery_attempts) >= Number(task.retry_budget)) { decision = 'escalated'; reason = 'retry_budget_exhausted'; }
      const { action_unresolved: _a, ...rest } = task;
      return { task: row(rest), decision, reason };
    });
  }

  async function requireOwner(input) {
    await assertSchema(pool); const o = validOwner(input);
    const r = await pool.query(`SELECT * FROM max_durable_execution_tasks WHERE ${OWNER_PREDICATE}`, [o.taskId, o.tenantId, o.ownershipToken, o.fenceEpoch]);
    if (!r.rows[0]) throw error('durable_task_fenced', 'Task ownership is stale, expired, cancelled, past its deadline, or unavailable.');
    return row(r.rows[0]);
  }

  /** One fenced compare-and-set plus its event, in one transaction. */
  async function ownedUpdate(input, { set, params = [], fromStates = ACTIVE, eventName, toState, detail, message }) {
    const o = validOwner(input);
    return tx(async (db) => {
      const r = await db.query(`WITH prior AS (SELECT id, state AS prior_state FROM max_durable_execution_tasks WHERE ${OWNER_PREDICATE} AND state=ANY($5::text[]) FOR UPDATE)
        UPDATE max_durable_execution_tasks t SET ${set}, updated_at=clock_timestamp() FROM prior WHERE t.id=prior.id RETURNING t.*, prior.prior_state`,
      [o.taskId, o.tenantId, o.ownershipToken, o.fenceEpoch, fromStates, ...params]);
      const task = r.rows[0];
      if (!task) throw error('durable_task_fenced', message);
      if (eventName) await event(db, task, eventName, task.prior_state, toState || task.state, detail);
      return row(task);
    });
  }
  function start(input) {
    return ownedUpdate(input, { set: "state='running'", fromStates: [STATES.CLAIMED], eventName: 'started', toState: STATES.RUNNING, message: 'Task cannot be started by this owner.' });
  }
  function heartbeat(input = {}) {
    const leaseMs = leaseOf(input);
    return ownedUpdate(input, { set: "heartbeat_at=clock_timestamp(), lease_expires_at=clock_timestamp()+($6 * interval '1 millisecond')", params: [leaseMs], message: 'Task lease cannot be renewed by this owner.' });
  }
  function checkpoint(input = {}) {
    return ownedUpdate(input, { set: 'progress_checkpoint=$6::jsonb', params: [JSON.stringify(json(input.checkpoint, {}))], eventName: 'checkpointed', message: 'Checkpoint rejected for stale owner.' });
  }
  /**
   * Specialist completion moves to awaiting_verification. If the task still
   * has an unresolved external action, it cannot be verified and nobody owns
   * it any more, so it is escalated in the same transaction instead of
   * waiting indefinitely.
   */
  async function reportCompletion(input = {}) {
    const o = validOwner(input);
    return tx(async (db) => {
      const r = await db.query(`WITH prior AS (SELECT id FROM max_durable_execution_tasks WHERE ${OWNER_PREDICATE} AND state='running' FOR UPDATE)
        UPDATE max_durable_execution_tasks t SET state='awaiting_verification', result_ref=$5::jsonb, evidence_refs=$6::jsonb,
               ownership_token=NULL, lease_expires_at=NULL, updated_at=clock_timestamp() FROM prior WHERE t.id=prior.id RETURNING t.*`,
      [o.taskId, o.tenantId, o.ownershipToken, o.fenceEpoch, JSON.stringify(json(input.resultRef, {})), JSON.stringify(json(input.evidenceRefs, []))]);
      let task = r.rows[0];
      if (!task) throw error('durable_task_fenced', 'Completion rejected for stale owner or a task that was never started.');
      await event(db, task, 'specialist_completed', STATES.RUNNING, STATES.AWAITING_VERIFICATION);
      const actions = await actionStates(db, o.tenantId, o.taskId);
      if (anyIn(actions, UNRESOLVED_ACTION_STATES)) {
        task = (await db.query(`UPDATE max_durable_execution_tasks SET state='escalated', escalation_reason='external_action_unresolved', updated_at=clock_timestamp()
          WHERE id=$1 AND tenant_id=$2 RETURNING *`, [o.taskId, o.tenantId])).rows[0];
        await event(db, task, 'completion_escalated', STATES.AWAITING_VERIFICATION, STATES.ESCALATED, { reason: 'external_action_unresolved', actionStates: actions });
        await propagateDependencyFailure(db, o.tenantId, o.taskId, 'dependency_escalated');
      }
      return row(task);
    });
  }

  async function verify(input = {}) {
    const tenantId = text(input.tenantId, 'tenantId'); const taskId = text(input.taskId, 'taskId');
    if (!Array.isArray(input.evidenceRefs) || !input.evidenceRefs.length) throw error('durable_task_invalid', 'Verification requires evidenceRefs.');
    return tx(async (db) => {
      const task = await lockTask(db, tenantId, taskId);
      if (!task || task.state !== STATES.AWAITING_VERIFICATION) throw error('durable_task_state_conflict', 'Task is not awaiting verification.');
      const actions = await actionStates(db, tenantId, taskId);
      if (anyIn(actions, UNRESOLVED_ACTION_STATES)) throw error('durable_task_external_action_unresolved', 'Task has an external action requiring reconciliation.', { actionStates: actions });
      const r = await db.query(`UPDATE max_durable_execution_tasks SET state='completed', evidence_refs=$3::jsonb, completed_at=clock_timestamp(), updated_at=clock_timestamp()
        WHERE id=$1 AND tenant_id=$2 RETURNING *`, [taskId, tenantId, JSON.stringify(input.evidenceRefs)]);
      await event(db, r.rows[0], 'verified', STATES.AWAITING_VERIFICATION, STATES.COMPLETED, { evidenceCount: input.evidenceRefs.length });
      return row(r.rows[0]);
    });
  }

  /**
   * Bounded recovery sweep for one tenant. Active tasks whose lease expired,
   * and waiting tasks whose deadline passed, are decided under a row lock:
   *   external action unresolved → escalated (never replayed)
   *   deadline passed            → escalated
   *   retry budget exhausted     → escalated
   *   otherwise                  → recovery_required (checkpoint preserved)
   * recovery_attempts counts lease-expiry recoveries; it is incremented here,
   * so revalidation or requeueing can never reset the budget.
   */
  async function recoverExpired(input = {}) {
    const tenantId = text(input.tenantId, 'tenantId'); const limit = Math.min(100, Math.max(1, Number(input.limit) || 100));
    return tx(async (db) => {
      const due = await db.query(`SELECT *, (deadline_at IS NOT NULL AND deadline_at<=clock_timestamp()) AS deadline_passed FROM max_durable_execution_tasks
         WHERE tenant_id=$1 AND ((state=ANY($2::text[]) AND lease_expires_at<=clock_timestamp())
            OR (state=ANY($3::text[]) AND deadline_at IS NOT NULL AND deadline_at<=clock_timestamp()))
         ORDER BY updated_at, id FOR UPDATE SKIP LOCKED LIMIT $4`, [tenantId, ACTIVE, WAITING, limit]);
      const out = [];
      for (const task of due.rows) {
        const actions = await actionStates(db, tenantId, task.id);
        const wasActive = ACTIVE.includes(task.state);
        let reason; let escalate = true;
        if (anyIn(actions, UNRESOLVED_ACTION_STATES)) reason = 'external_action_unresolved';
        else if (task.deadline_passed) reason = 'deadline_exceeded';
        else if (Number(task.recovery_attempts) >= Number(task.retry_budget)) reason = 'retry_budget_exhausted';
        else { reason = 'lease_expired'; escalate = false; }
        const r = await db.query(`UPDATE max_durable_execution_tasks SET state=$3, recovery_reason=$4, escalation_reason=$5,
             recovery_attempts=recovery_attempts+$6, ownership_token=NULL, lease_expires_at=NULL, updated_at=clock_timestamp()
           WHERE id=$1 AND tenant_id=$2 RETURNING *`,
        [task.id, tenantId, escalate ? STATES.ESCALATED : STATES.RECOVERY_REQUIRED, reason, escalate ? reason : null, escalate ? 0 : 1]);
        await event(db, r.rows[0], wasActive ? 'lease_expired' : 'deadline_expired', task.state, r.rows[0].state,
          { reason, actionStates: actions, ...(input.actor ? { actor: String(input.actor).slice(0, 120) } : {}) });
        if (escalate) await propagateDependencyFailure(db, tenantId, task.id, 'dependency_escalated');
        out.push(row(r.rows[0]));
      }
      return out;
    });
  }

  async function revalidateDependencies(input = {}) {
    const tenantId = text(input.tenantId, 'tenantId'); const taskId = text(input.taskId, 'taskId');
    const current = json(input.dependencyRefs, []);
    if (!Array.isArray(current)) throw error('durable_task_invalid', 'dependencyRefs must be an array.');
    return tx(async (db) => {
      const task = await lockTask(db, tenantId, taskId);
      if (!task || ![STATES.RECOVERY_REQUIRED, STATES.BLOCKED_DEPENDENCY].includes(task.state)) throw error('durable_task_state_conflict', 'Task cannot be revalidated in its current state.');
      const status = await dependencyStatus(db, tenantId, taskId);
      const ready = !status.pending && JSON.stringify(task.dependency_refs) === JSON.stringify(current);
      const reason = ready ? null : (status.failed ? 'dependency_failed' : status.pending ? 'dependency_pending' : 'dependency_drift');
      const r = await db.query(`UPDATE max_durable_execution_tasks SET state=$3, recovery_reason=$4, updated_at=clock_timestamp()
        WHERE id=$1 AND tenant_id=$2 RETURNING *`, [taskId, tenantId, ready ? STATES.QUEUED : STATES.BLOCKED_DEPENDENCY, reason]);
      await event(db, r.rows[0], 'dependencies_revalidated', task.state, r.rows[0].state,
        { drift: r.rows[0].state === STATES.BLOCKED_DEPENDENCY, dependencyState: reason, ...(input.actor ? { actor: String(input.actor).slice(0, 120) } : {}) });
      return row(r.rows[0]);
    });
  }

  /**
   * Cancellation clears ownership and the lease. If an external action of
   * this task may already have reached a provider, the effect cannot be
   * recalled: the task ends `escalated` (cancelled_after_dispatch) with the
   * claim states attached, never `cancelled`.
   */
  async function cancel(input = {}) {
    const tenantId = text(input.tenantId, 'tenantId'); const taskId = text(input.taskId, 'taskId');
    const reason = String(input.reason || 'operator_cancelled').slice(0, 200);
    return tx(async (db) => {
      const task = await lockTask(db, tenantId, taskId);
      if (!task || TERMINAL.includes(task.state)) throw error('durable_task_state_conflict', 'Task is terminal or unavailable.');
      const actions = await actionStates(db, tenantId, taskId);
      const afterDispatch = anyIn(actions, DISPATCHED_ACTION_STATES);
      const r = await db.query(`UPDATE max_durable_execution_tasks SET state=$3, cancellation_reason=$4, escalation_reason=$5,
           ownership_token=NULL, lease_expires_at=NULL, updated_at=clock_timestamp() WHERE id=$1 AND tenant_id=$2 RETURNING *`,
      [taskId, tenantId, afterDispatch ? STATES.ESCALATED : STATES.CANCELLED, reason, afterDispatch ? 'cancelled_after_dispatch' : null]);
      await event(db, r.rows[0], afterDispatch ? 'cancel_escalated' : 'cancelled', task.state, r.rows[0].state,
        { reason, actionStates: actions, ...(input.actor ? { actor: String(input.actor).slice(0, 120) } : {}) });
      await propagateDependencyFailure(db, tenantId, taskId, afterDispatch ? 'dependency_escalated' : 'dependency_cancelled');
      return row(r.rows[0]);
    });
  }

  /**
   * Cancel a task only if it is still `queued`, in one conditional UPDATE (no
   * read-then-write window). Returns the cancelled task, or null if anyone has
   * claimed, started or finished it meanwhile — a caller that never owned the
   * task can therefore never cancel someone else's running work.
   */
  async function cancelIfQueued(input = {}) {
    const tenantId = text(input.tenantId, 'tenantId'); const taskId = text(input.taskId, 'taskId');
    const reason = String(input.reason || 'cancelled_before_claim').slice(0, 200);
    return tx(async (db) => {
      const r = await db.query(`UPDATE max_durable_execution_tasks SET state='cancelled', cancellation_reason=$3, updated_at=clock_timestamp()
         WHERE id=$1 AND tenant_id=$2 AND state='queued' RETURNING *`, [taskId, tenantId, reason]);
      if (!r.rows[0]) return null;
      await event(db, r.rows[0], 'cancelled', STATES.QUEUED, STATES.CANCELLED, { reason });
      await propagateDependencyFailure(db, tenantId, taskId, 'dependency_cancelled');
      return row(r.rows[0]);
    });
  }

  async function get(input = {}) { await assertSchema(pool); const r = await pool.query('SELECT * FROM max_durable_execution_tasks WHERE id=$1 AND tenant_id=$2', [text(input.taskId, 'taskId'), text(input.tenantId, 'tenantId')]); return row(r.rows[0]); }
  /**
   * The current attempt of a stable logical key: the key itself, or its latest
   * `<key>#attempt-N`. Prefix matched without LIKE (keys may contain '_' / '%').
   */
  async function latestAttempt(input = {}) {
    await assertSchema(pool); const tenantId = text(input.tenantId, 'tenantId'); const logicalKey = text(input.logicalKey, 'logicalKey');
    const r = await pool.query(`SELECT * FROM max_durable_execution_tasks
       WHERE tenant_id=$1 AND (logical_key=$2 OR (left(logical_key, length($2) + 9) = $2 || '#attempt-'))
       ORDER BY created_at DESC, accepted_at DESC, id DESC LIMIT 1`, [tenantId, logicalKey]);
    const count = (await pool.query(`SELECT count(*)::int AS n FROM max_durable_execution_tasks
       WHERE tenant_id=$1 AND (logical_key=$2 OR (left(logical_key, length($2) + 9) = $2 || '#attempt-'))`, [tenantId, logicalKey])).rows[0].n;
    return { task: row(r.rows[0]), attempts: count };
  }
  async function getByLogicalKey(input = {}) { await assertSchema(pool); const r = await pool.query('SELECT * FROM max_durable_execution_tasks WHERE tenant_id=$1 AND logical_key=$2', [text(input.tenantId, 'tenantId'), text(input.logicalKey, 'logicalKey')]); return row(r.rows[0]); }
  async function list(input = {}) {
    await assertSchema(pool); const tenantId = text(input.tenantId, 'tenantId'); const limit = Math.min(100, Math.max(1, Number(input.limit) || 50));
    const missionId = input.missionId == null ? null : String(input.missionId);
    const r = missionId
      ? await pool.query('SELECT * FROM max_durable_execution_tasks WHERE tenant_id=$1 AND mission_id=$2 ORDER BY updated_at DESC, id LIMIT $3', [tenantId, missionId, limit])
      : await pool.query('SELECT * FROM max_durable_execution_tasks WHERE tenant_id=$1 ORDER BY updated_at DESC, id LIMIT $2', [tenantId, limit]);
    return r.rows.map(row);
  }
  async function listEvents(input = {}) { await assertSchema(pool); const tenantId = text(input.tenantId, 'tenantId'); const taskId = text(input.taskId, 'taskId'); const r = await pool.query('SELECT id,fence_epoch,event,from_state,to_state,detail,at FROM max_durable_execution_task_events WHERE tenant_id=$1 AND task_id=$2 ORDER BY id', [tenantId, taskId]); return r.rows; }
  async function registerObjectiveWake(input = {}) {
    const tenantId = text(input.tenantId, 'tenantId'); const taskId = text(input.taskId, 'taskId'); const wakeIdentity = text(input.wakeIdentity, 'wakeIdentity');
    return tx(async db => {
      await assertObjectiveWakeInvariant(db);
      const task = await lockTask(db, tenantId, taskId);
      if (!task) throw error('durable_task_not_found', 'Task not found.');
      const canonicalWake = assertCanonicalObjectiveWake(task, tenantId, { ...input, wakeIdentity });
      const r = await db.query(`INSERT INTO max_durable_execution_task_events(task_id,tenant_id,fence_epoch,event,detail)
        VALUES($1,$2,$3,'objective_wake',$4::jsonb) ON CONFLICT DO NOTHING RETURNING id,at`, [taskId, tenantId, task.fence_epoch, JSON.stringify(canonicalWake)]);
      return { registered: Boolean(r.rows[0]), replay: !r.rows[0], wakeIdentity: canonicalWake.wakeIdentity, event: r.rows[0] || null };
    });
  }
  async function getObjectivePlan(input = {}) {
    await assertSchema(pool);
    const tenantId = text(input.tenantId, 'tenantId'); const taskId = text(input.rootTaskId, 'rootTaskId');
    const r = await pool.query(`SELECT detail, at FROM max_durable_execution_task_events
      WHERE tenant_id=$1 AND task_id=$2 AND event='objective_plan_admitted' ORDER BY id`, [tenantId, taskId]);
    if (r.rows.length > 1) throw error('objective_plan_schema_invalid', 'More than one admitted plan exists for this root.');
    return r.rows[0] ? { ...r.rows[0].detail, admittedAt: iso(r.rows[0].at) } : null;
  }
  async function recordObjectiveIntervention(input = {}) {
    const tenantId = text(input.tenantId, 'tenantId'); const taskId = text(input.rootTaskId, 'rootTaskId');
    const reason = text(input.reason, 'reason'); const identity = text(input.interventionIdentity, 'interventionIdentity');
    return tx(async (db) => {
      const root = await lockTask(db, tenantId, taskId);
      if (!root) throw error('durable_task_not_found', 'Objective root not found.');
      if (root.state !== STATES.QUEUED || root.mission_id !== null || !root.objective_id
        || root.specialist !== 'max_objective' || !root.execution_scope || root.execution_scope.role !== 'root') {
        throw error('objective_intervention_invalid', 'Interventions require an unowned queued canonical root.');
      }
      const admitted = await db.query(`SELECT 1 FROM max_durable_execution_task_events
        WHERE tenant_id=$1 AND task_id=$2 AND event='objective_plan_admitted'`, [tenantId, taskId]);
      if (admitted.rows[0]) throw error('objective_plan_already_admitted', 'A successful admission cannot receive a stale refusal.');
      const max = Math.min(8, Number(root.immutable_input && root.immutable_input.contract && root.immutable_input.contract.plan && root.immutable_input.contract.plan.maxReplans) + 1);
      const count = await db.query(`SELECT count(*)::int AS n FROM max_durable_execution_task_events
        WHERE tenant_id=$1 AND task_id=$2 AND event='objective_intervention'`, [tenantId, taskId]);
      const existing = await db.query(`SELECT id, at FROM max_durable_execution_task_events
        WHERE tenant_id=$1 AND task_id=$2 AND event='objective_intervention' AND detail->>'interventionIdentity'=$3`, [tenantId, taskId, identity]);
      if (existing.rows[0]) return { recorded: false, replay: true, event: existing.rows[0] };
      if (!Number.isSafeInteger(max) || max < 1 || count.rows[0].n >= max) throw error('planning_attempts_exhausted', 'Objective refusal limit is exhausted.');
      const inserted = await db.query(`INSERT INTO max_durable_execution_task_events(task_id,tenant_id,fence_epoch,event,detail)
        VALUES($1,$2,$3,'objective_intervention',$4::jsonb) RETURNING id, at`, [taskId, tenantId, root.fence_epoch,
        JSON.stringify({ interventionIdentity: identity, reason, ...(input.detail || {}) })]);
      return { recorded: true, replay: false, event: inserted.rows[0] };
    });
  }
  /**
   * MAX-P0-005 Package B2: admit the one revision-one plan of an objective root.
   *
   * One transaction: lock the root, re-derive everything from the locked row
   * (contract, fingerprint, DB clock) and from the plan alone, then insert the
   * child tasks, their dependency edges, one authorized delegation per
   * specialist step and the append-only `objective_plan_admitted` root event.
   * Nothing is claimed, started or executed, and the root row is never changed.
   * The caller's validation is not trusted: the plan is re-validated here.
   */
  async function admitObjectivePlan(input = {}) {
    const tenantId = text(input.tenantId, 'tenantId'); const rootTaskId = text(input.rootTaskId, 'rootTaskId');
    const actor = input.actor; const authorization = input.authorization;
    if (!actor || !actor.id || String(actor.authorizedTenantId) !== tenantId) {
      throw error('objective_admission_unauthorized', 'A tenant-bound actor is required to admit an objective plan.');
    }
    if (!authorization || authorization.authorized !== true || typeof authorization.policy !== 'string' || !authorization.policy.trim()
      || String(authorization.tenantId) !== tenantId) {
      throw error('objective_admission_unauthorized', 'A trusted admission authorization decision is required.');
    }
    const C = require('../../packages/max/objectiveOrchestration/ObjectiveContract');
    const P = require('../../packages/max/objectiveOrchestration/ObjectivePlan');
    return tx(async (db) => {
      const root = await lockTask(db, tenantId, rootTaskId);
      if (!root) throw error('durable_task_not_found', 'Objective root not found.');
      const scope = root.execution_scope || {};
      if (root.mission_id !== null || !root.objective_id || root.specialist !== 'max_objective'
        || scope.kind !== 'objective_orchestration' || scope.role !== 'root' || scope.missionOwnership !== 'none'
        || !root.immutable_input || String(root.immutable_input.objectiveId) !== String(root.objective_id) || !root.immutable_input.contract) {
        throw error('objective_plan_root_invalid', 'Plans are admitted only onto a canonical objective root.');
      }
      let contract;
      try { contract = C.validateObjectiveContract(root.immutable_input.contract, { allowExpired: true }); }
      catch (cause) { throw error('objective_plan_root_invalid', 'The persisted root contract failed validation.', { cause }); }
      const contractFingerprint = C.fingerprint(contract);
      const objectiveId = String(root.objective_id);

      const stored = await db.query(`SELECT detail FROM max_durable_execution_task_events
        WHERE tenant_id=$1 AND task_id=$2 AND event='objective_plan_admitted' ORDER BY id`, [tenantId, rootTaskId]);
      if (stored.rows.length > 1) throw error('objective_plan_schema_invalid', 'More than one admitted plan exists for this root.');
      if (stored.rows[0]) {
        // Truthful replay: the persisted acceptance stays authoritative even after the contract deadline.
        let offered;
        try { offered = P.reconstructObjectivePlan(input.plan, contract, { tenantId, objectiveId }); }
        catch (cause) { throw error('objective_plan_conflict', 'The offered plan is not the admitted plan.', { cause }); }
        const detail = stored.rows[0].detail;
        if (offered.fingerprint !== detail.planFingerprint || contractFingerprint !== detail.contractFingerprint) {
          throw error('objective_plan_conflict', 'A different plan is already admitted for this objective root.');
        }
        return { admitted: true, replay: true, rootTaskId, planIdentity: detail.planIdentity, planFingerprint: detail.planFingerprint, children: detail.children };
      }
      if (root.state !== STATES.QUEUED || root.ownership_token !== null) {
        throw error('objective_plan_root_not_queued', 'Plans are admitted only onto an unowned queued root.');
      }
      const now = (await db.query('SELECT clock_timestamp() AS now')).rows[0].now;
      // Fresh admission: server-side re-validation against the locked contract and the database clock.
      const derived = P.deriveChildTaskInputs({ plan: input.plan, contract, tenantId, objectiveId, rootTaskId, now });
      P.assertAdmissionValidated(derived);
      const validated = P.validateObjectivePlan(input.plan, contract, { now, tenantId, objectiveId });
      if (validated.contractFingerprint !== contractFingerprint) {
        throw error('objective_plan_conflict', 'The plan is bound to a different contract than the locked root.');
      }
      const planIdentity = validated.fingerprint;
      const { createDelegation } = require('../../packages/max/specialistDelegation');
      const { createPostgresStore } = require('../../packages/max/specialistDelegation/Store');
      const delegationStore = createPostgresStore(db);
      const taskIdByKey = new Map(); const children = [];
      for (const child of derived) {
        const isVerifier = child.executionScope.role === P.VERIFIER_SCOPE_ROLE;
        const delegationId = isVerifier ? null : deterministicUuid('objective-step-delegation:v1', tenantId, rootTaskId, String(validated.revision), child.executionScope.stepId);
        const dependencyTaskIds = child.dependencyRefs.map((ref) => {
          const id = taskIdByKey.get(ref.logicalKey);
          if (!id) throw error('objective_plan_conflict', 'A step dependency was not admitted before its dependent.');
          return id;
        });
        const accepted = await acceptOn(db, {
          ...child,
          immutableInput: delegationId ? { ...child.immutableInput, delegationId,
            delegationFingerprint: requestFingerprint({ tenantId, rootTaskId, planIdentity, stepId: child.executionScope.stepId,
              specialist: child.specialist, capability: child.executionScope.capability, authority: child.immutableInput.authority }) } : child.immutableInput,
          dependencyTaskIds,
          acceptedEventDetail: { ...child.acceptedEventDetail, rootTaskId, planIdentity, ...(delegationId ? { delegationId } : {}) },
        });
        if (accepted.replay) throw error('objective_plan_conflict', 'A step task already exists for this plan.');
        taskIdByKey.set(child.logicalKey, accepted.task.id);
        if (delegationId) {
          try {
            await createDelegation({
              id: delegationId, tenantId, authorizedTenantId: tenantId, specialist: child.specialist, capability: child.executionScope.capability,
              objective: `Objective ${objectiveId} step ${child.executionScope.stepId}`,
              reason: 'Admitted objective plan step; execution requires the step task ownership fence.',
              authority: child.immutableInput.authority, requestedBy: 'max_objective',
              businessContext: { objectiveStep: { rootTaskId, stepId: child.executionScope.stepId, planIdentity, taskLogicalKey: child.logicalKey } },
            }, { store: delegationStore });
          } catch (cause) {
            throw error('objective_plan_delegation_refused', 'A step delegation was refused; the plan was not admitted.', { cause });
          }
        }
        children.push({ stepId: child.executionScope.stepId, taskId: accepted.task.id, logicalKey: child.logicalKey, delegationId });
      }
      await db.query(`INSERT INTO max_durable_execution_task_events(task_id,tenant_id,fence_epoch,event,detail)
        VALUES($1,$2,$3,'objective_plan_admitted',$4::jsonb)`, [rootTaskId, tenantId, root.fence_epoch, JSON.stringify({
        planIdentity, planFingerprint: validated.fingerprint, contractFingerprint, revision: validated.revision, plan: validated,
        children, childTaskIds: children.map((c) => c.taskId), actor: { id: String(actor.id), tenantId },
        authorization: { policy: authorization.policy, actorId: String(authorization.actorId || actor.id) },
      })]);
      return { admitted: true, replay: false, rootTaskId, planIdentity, planFingerprint: validated.fingerprint, children };
    });
  }
  return { accept, acceptOn, claim, claimTask, fail, planRecovery, requireOwner, start, heartbeat, checkpoint, reportCompletion, verify, recoverExpired, revalidateDependencies, cancel, cancelIfQueued, get, getByLogicalKey, latestAttempt, list, listEvents, registerObjectiveWake, getObjectivePlan, recordObjectiveIntervention, admitObjectivePlan };
}
module.exports = {
  STATES, REQUIRED_TABLES, UNRESOLVED_ACTION_STATES, DISPATCHED_ACTION_STATES,
  assertDurableExecutionSchema: assertSchema, inspectObjectiveWakeInvariant, createDurableExecutionOwnership, deterministicUuid,
};
