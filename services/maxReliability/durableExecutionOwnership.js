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
const V = require('../../packages/max/objectiveOrchestration/ObjectiveVerification');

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
const packageCPools = new WeakSet();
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
/** Package C objects present? Cached once true; re-checked while false (a migration may be applied later). */
async function hasPackageC(db, cacheKey = db) {
  if (cacheKey && packageCPools.has(cacheKey)) return true;
  const r = await db.query(`SELECT to_regclass('max_p005_objective_supersessions') IS NOT NULL
      AND to_regclass('max_p005_objective_edge_requirements') IS NOT NULL
      AND to_regprocedure('max_p005_effective_task_id(text,uuid)') IS NOT NULL AS ok`);
  const ok = r.rows[0].ok === true;
  if (ok && cacheKey && typeof cacheKey.connect === 'function') packageCPools.add(cacheKey);
  return ok;
}
const isObjectiveScoped = (task) => !!task && !!task.execution_scope && task.execution_scope.kind === 'objective_orchestration';
const isObjectiveRoot = (task) => isObjectiveScoped(task) && task.execution_scope.role === 'root';
/** The canonical Package A root predicate, as SQL on alias `t`. Roots are administered: never claimable. */
const NOT_ROOT_SQL = (t) => `NOT (${t}.mission_id IS NULL AND ${t}.objective_id IS NOT NULL AND (${t}.specialist='max_objective' OR coalesce(${t}.execution_scope->>'role','')='root'))`;
const NOT_UNDER_TERMINAL_ROOT_SQL = (t) => `NOT (coalesce(${t}.execution_scope->>'kind','')='objective_orchestration' AND EXISTS (SELECT 1 FROM max_durable_execution_tasks r WHERE r.tenant_id=${t}.tenant_id AND r.id=${t}.parent_task_id AND r.state IN ('completed','failed','cancelled','escalated')))`;
/** Dependency readiness for a claim: legacy (all completed) or Package C (effective, requirement- and role-aware). */
const READY_LEGACY_SQL = (t) => `NOT EXISTS (SELECT 1 FROM max_durable_execution_task_dependencies d JOIN max_durable_execution_tasks dep ON dep.id=d.depends_on_task_id AND dep.tenant_id=d.tenant_id WHERE d.tenant_id=${t}.tenant_id AND d.task_id=${t}.id AND dep.state <> 'completed')`;
/** C-R2 F-2: the canonical verifier = this root's internal verifier specialist, objective scope, bound to the plan the root admitted (SQL twin of ObjectiveProgression.isCanonicalVerifier). */
const CANONICAL_VERIFIER_SQL = (t) => `(coalesce(${t}.execution_scope->>'kind','')='objective_orchestration' AND coalesce(${t}.execution_scope->>'role','')='verifier'
      AND ${t}.specialist='max_objective_verifier' AND ${t}.parent_task_id IS NOT NULL
      AND ${t}.immutable_input->>'planFingerprint' IS NOT NULL
      AND ${t}.immutable_input->>'planFingerprint' = (SELECT ev.detail->>'planFingerprint' FROM max_durable_execution_task_events ev
          WHERE ev.tenant_id=${t}.tenant_id AND ev.task_id=${t}.parent_task_id AND ev.event='objective_plan_admitted' ORDER BY ev.id LIMIT 1))`;
const READY_C_SQL = (t) => `NOT EXISTS (SELECT 1 FROM max_durable_execution_task_dependencies d
  JOIN max_durable_execution_tasks dep ON dep.tenant_id=d.tenant_id AND dep.id=max_p005_effective_task_id(d.tenant_id, d.depends_on_task_id)
  LEFT JOIN max_p005_objective_edge_requirements q ON q.tenant_id=d.tenant_id AND q.task_id=d.task_id AND q.depends_on_task_id=d.depends_on_task_id
  WHERE d.tenant_id=${t}.tenant_id AND d.task_id=${t}.id
    AND (dep.state='completed'
      OR (dep.state='awaiting_verification' AND coalesce(q.requirement,'required')='required' AND ${CANONICAL_VERIFIER_SQL(t)}
          AND dep.parent_task_id=${t}.parent_task_id AND coalesce(dep.execution_scope->>'kind','')='objective_orchestration' AND coalesce(dep.execution_scope->>'role','')='step')
      OR (coalesce(q.requirement,'required')='optional' AND dep.state IN ('failed','cancelled','escalated'))) IS NOT TRUE)`;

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

/* ------------------------------------------------------------------------
 * MAX-P0-005 PR-B2-R1 module-level helpers
 * --------------------------------------------------------------------- */
const PLAN_INVARIANT_VERSION = 'r1';
const PLAN_ADMISSION_INPUT_KEYS = Object.freeze(['tenantId', 'rootTaskId', 'plan', 'actor', 'evidenceNeeds']);
const PLAN_INTERVENTION_INPUT_KEYS = Object.freeze(['tenantId', 'rootTaskId', 'reason', 'interventionIdentity', 'detail', 'actor']);
const PLAN_INDEXES = Object.freeze([
  { name: 'max_durable_execution_task_events_one_objective_plan', table: 'max_durable_execution_task_events', cols: ['tenant_id', 'task_id'], expr: '', pred: 'eventobjective_plan_admitted' },
  { name: 'max_durable_execution_task_events_plan_identity', table: 'max_durable_execution_task_events', cols: ['tenant_id', 'task_id'], expr: 'detailplanidentity', pred: 'eventobjective_plan_admittedanddetailplanidentity' },
  { name: 'max_durable_execution_task_events_intervention_identity', table: 'max_durable_execution_task_events', cols: ['tenant_id', 'task_id'], expr: 'detailinterventionidentity', pred: 'eventobjective_interventionanddetailinterventionidentity' },
  { name: 'max_durable_execution_tasks_objective_step_delegation', table: 'max_durable_execution_tasks', cols: ['tenant_id'], expr: 'immutable_inputdelegationid', pred: 'parent_task_idisnotnullandimmutable_inputdelegationid' },
]);
// BEFORE (2) | ROW (1) | INSERT (4) | UPDATE (16)
const PLAN_TRIGGERS = Object.freeze([
  { name: 'max_p005_objective_child_guard', table: 'max_durable_execution_tasks', fn: 'max_p005_objective_child_guard', type: 7, version: 'r3' },
  { name: 'max_p005_objective_dispatch_guard', table: 'max_external_action_claims', fn: 'max_p005_objective_dispatch_guard', type: 23, version: 'r1' },
  { name: 'max_p005_delegation_marker_guard', table: 'specialist_delegations', fn: 'max_p005_delegation_marker_guard', type: 23, version: 'r1' },
]);

function canonicalPlanExpression(value) {
  return String(value || '').toLowerCase().replace(/::[a-z_ ]+/g, '').replace(/[^a-z0-9_]/g, '');
}

/**
 * Read catalog evidence for the Package B2 invariants: four valid UNIQUE partial
 * indexes with exactly the expected keys/expressions/predicates, three enabled
 * guard triggers of the current guard version bound to the right tables and
 * events, and the prerequisite tables/columns the guards protect. A missing,
 * malformed, disabled, stale or partially applied object is a problem.
 */
async function inspectObjectivePlanInvariant(db) {
  const problems = [];
  const indexes = await db.query(`SELECT n.name,
      (SELECT relname FROM pg_class WHERE oid=i.indrelid) AS tbl,
      i.indisunique, i.indisvalid, i.indisready, i.indnkeyatts::int AS arity,
      coalesce((SELECT array_agg(a.attname::text ORDER BY k.ord) FROM unnest(i.indkey::int2[]) WITH ORDINALITY k(attnum, ord)
        JOIN pg_attribute a ON a.attrelid=i.indrelid AND a.attnum=k.attnum WHERE k.attnum > 0), ARRAY[]::text[]) AS cols,
      pg_get_expr(i.indexprs, i.indrelid) AS exprs, pg_get_expr(i.indpred, i.indrelid) AS pred
    FROM unnest($1::text[]) AS n(name) LEFT JOIN pg_index i ON i.indexrelid = to_regclass(n.name)`, [PLAN_INDEXES.map((x) => x.name)]);
  for (const expected of PLAN_INDEXES) {
    const got = indexes.rows.find((r) => r.name === expected.name);
    if (!got || got.tbl === null) { problems.push(`index_missing:${expected.name}`); continue; }
    const arity = expected.cols.length + (expected.expr ? 1 : 0);
    const ok = got.indisunique === true && got.indisvalid === true && got.indisready === true && got.tbl === expected.table
      && Number(got.arity) === arity && JSON.stringify(got.cols) === JSON.stringify(expected.cols)
      && canonicalPlanExpression(got.exprs) === expected.expr && canonicalPlanExpression(got.pred) === expected.pred;
    if (!ok) problems.push(`index_invalid:${expected.name}`);
  }
  const triggers = await db.query(`SELECT t.tgname, c.relname AS tbl, t.tgenabled, t.tgtype::int AS tgtype, p.proname, p.prosrc
    FROM pg_trigger t JOIN pg_class c ON c.oid=t.tgrelid JOIN pg_proc p ON p.oid=t.tgfoid
    WHERE NOT t.tgisinternal AND t.tgname = ANY($1::text[])`, [PLAN_TRIGGERS.map((x) => x.name)]);
  for (const expected of PLAN_TRIGGERS) {
    const got = triggers.rows.filter((r) => r.tgname === expected.name && r.tbl === expected.table);
    if (got.length !== 1) { problems.push(`trigger_missing:${expected.name}`); continue; }
    const t = got[0];
    if (t.tgenabled !== 'O') problems.push(`trigger_disabled:${expected.name}`);
    else if (t.proname !== expected.fn || Number(t.tgtype) !== expected.type) problems.push(`trigger_invalid:${expected.name}`);
    else if (!String(t.prosrc).includes(`guard-version: ${expected.version}`)) problems.push(`trigger_stale:${expected.name}`);
  }
  const pre = (await db.query(`SELECT to_regclass('max_external_action_claims') IS NOT NULL AS claims,
      EXISTS (SELECT 1 FROM pg_attribute WHERE attrelid=to_regclass('max_external_action_claims') AND attname='task_id' AND NOT attisdropped) AS claim_task,
      to_regclass('specialist_delegations') IS NOT NULL AS delegations, to_regclass('operator_objectives') IS NOT NULL AS objectives`)).rows[0];
  if (!pre.claims) problems.push('prerequisite_missing:max_external_action_claims');
  else if (!pre.claim_task) problems.push('prerequisite_missing:max_external_action_claims.task_id');
  if (!pre.delegations) problems.push('prerequisite_missing:specialist_delegations');
  if (!pre.objectives) problems.push('prerequisite_missing:operator_objectives');
  return { ok: problems.length === 0, problems };
}
async function assertObjectivePlanInvariant(db) {
  let report;
  try { report = await inspectObjectivePlanInvariant(db); } catch (cause) {
    throw error('objective_plan_schema_invalid', 'Objective plan invariants could not be verified.', { cause, retryable: true });
  }
  if (!report.ok) throw error('objective_plan_schema_invalid', `Objective plan invariants are missing or invalid: ${report.problems.join(', ')}.`, { problems: report.problems });
}


/* ------------------------------------------------------------------------
 * MAX-P0-005 Package C catalog invariant (graph progression + corrections).
 * Same discipline as the Package B2 inspector: a name alone is not evidence.
 * --------------------------------------------------------------------- */
const GRAPH_INVARIANT_VERSION = 'c1';
const GRAPH_INDEXES = Object.freeze([
  { name: 'max_durable_execution_task_events_one_correction_decision', table: 'max_durable_execution_task_events', cols: ['tenant_id', 'task_id'], pred: 'eventobjective_correction_decision' },
  { name: 'max_durable_execution_task_events_one_verdict', table: 'max_durable_execution_task_events', cols: ['tenant_id', 'task_id'], pred: 'eventobjective_verdict_applied' },
]);
const GRAPH_CONSTRAINTS = Object.freeze([
  { table: 'max_p005_objective_supersessions', type: 'p', cols: ['tenant_id', 'replacement_task_id'] },
  { table: 'max_p005_objective_supersessions', type: 'u', cols: ['tenant_id', 'superseded_task_id'] },
  { table: 'max_p005_objective_supersessions', type: 'u', cols: ['tenant_id', 'root_task_id', 'step_id', 'ordinal'] },
  { table: 'max_p005_objective_edge_requirements', type: 'p', cols: ['tenant_id', 'task_id', 'depends_on_task_id'] },
  { table: 'max_p005_objective_edge_requirements', type: 'f', cols: ['tenant_id', 'task_id', 'depends_on_task_id'] },
]);
// BEFORE(2)|ROW(1)|INSERT(4)|DELETE(8)|UPDATE(16)|TRUNCATE(32)
const GRAPH_TRIGGERS = Object.freeze([
  { name: 'max_p005_objective_progression_guard', table: 'max_durable_execution_tasks', fn: 'max_p005_objective_progression_guard', type: 23, version: 'c1' },
  { name: 'max_p005_supersession_guard', table: 'max_p005_objective_supersessions', fn: 'max_p005_supersession_guard', type: 7, version: 'c1' },
  { name: 'max_p005_edge_requirement_guard', table: 'max_p005_objective_edge_requirements', fn: 'max_p005_edge_requirement_guard', type: 7, version: 'c1' },
  { name: 'max_p005_edge_requirements_no_update', table: 'max_p005_objective_edge_requirements', fn: 'max_p005_objective_evidence_immutable', type: 27 },
  { name: 'max_p005_edge_requirements_no_truncate', table: 'max_p005_objective_edge_requirements', fn: 'max_reliability_forbid_delete', type: 34 },
  { name: 'max_p005_supersessions_no_update', table: 'max_p005_objective_supersessions', fn: 'max_p005_objective_evidence_immutable', type: 27 },
  { name: 'max_p005_supersessions_no_truncate', table: 'max_p005_objective_supersessions', fn: 'max_reliability_forbid_delete', type: 34 },
]);
async function inspectObjectiveGraphInvariant(db) {
  const problems = [];
  const tables = (await db.query(`SELECT to_regclass('max_p005_objective_supersessions') IS NOT NULL AS sup, to_regclass('max_p005_objective_edge_requirements') IS NOT NULL AS req,
      to_regprocedure('max_p005_effective_task_id(text,uuid)') IS NOT NULL AS fn`)).rows[0];
  if (!tables.sup) problems.push('table_missing:max_p005_objective_supersessions');
  if (!tables.req) problems.push('table_missing:max_p005_objective_edge_requirements');
  if (!tables.fn) problems.push('function_missing:max_p005_effective_task_id');
  else {
    const f = (await db.query(`SELECT p.provolatile, position('guard-version: ${GRAPH_INVARIANT_VERSION}' in p.prosrc) > 0 AS cur FROM pg_proc p WHERE p.oid = to_regprocedure('max_p005_effective_task_id(text,uuid)')`)).rows[0];
    if (f.cur !== true) problems.push('function_stale:max_p005_effective_task_id');
  }
  const idx = await db.query(`SELECT n.name, (SELECT relname FROM pg_class WHERE oid=i.indrelid) AS tbl, i.indisunique, i.indisvalid, i.indisready,
      coalesce((SELECT array_agg(a.attname::text ORDER BY k.ord) FROM unnest(i.indkey::int2[]) WITH ORDINALITY k(attnum, ord) JOIN pg_attribute a ON a.attrelid=i.indrelid AND a.attnum=k.attnum WHERE k.attnum > 0), ARRAY[]::text[]) AS cols,
      pg_get_expr(i.indpred, i.indrelid) AS pred
    FROM unnest($1::text[]) AS n(name) LEFT JOIN pg_index i ON i.indexrelid = to_regclass(n.name)`, [GRAPH_INDEXES.map((x) => x.name)]);
  for (const e of GRAPH_INDEXES) {
    const g = idx.rows.find((r) => r.name === e.name);
    if (!g || g.tbl === null) { problems.push(`index_missing:${e.name}`); continue; }
    const ok = g.indisunique === true && g.indisvalid === true && g.indisready === true && g.tbl === e.table
      && JSON.stringify(g.cols) === JSON.stringify(e.cols) && canonicalPlanExpression(g.pred) === e.pred;
    if (!ok) problems.push(`index_invalid:${e.name}`);
  }
  if (tables.sup && tables.req) {
    const cons = await db.query(`SELECT c.conrelid::regclass::text AS tbl, c.contype,
        (SELECT array_agg(a.attname::text ORDER BY k.ord) FROM unnest(c.conkey) WITH ORDINALITY k(attnum, ord) JOIN pg_attribute a ON a.attrelid=c.conrelid AND a.attnum=k.attnum) AS cols
      FROM pg_constraint c WHERE c.conrelid = ANY(ARRAY['max_p005_objective_supersessions'::regclass, 'max_p005_objective_edge_requirements'::regclass]) AND c.contype IN ('p','u','f')`);
    for (const e of GRAPH_CONSTRAINTS) {
      if (!cons.rows.some((r) => r.tbl === e.table && r.contype === e.type && JSON.stringify(r.cols) === JSON.stringify(e.cols))) problems.push(`constraint_missing:${e.table}:${e.type}:${e.cols.join('+')}`);
    }
  }
  const trg = await db.query(`SELECT t.tgname, c.relname AS tbl, t.tgenabled, t.tgtype::int AS tgtype, p.proname, p.prosrc
    FROM pg_trigger t JOIN pg_class c ON c.oid=t.tgrelid JOIN pg_proc p ON p.oid=t.tgfoid WHERE NOT t.tgisinternal AND t.tgname = ANY($1::text[])`, [GRAPH_TRIGGERS.map((x) => x.name)]);
  for (const e of GRAPH_TRIGGERS) {
    const got = trg.rows.filter((r) => r.tgname === e.name && r.tbl === e.table);
    if (got.length !== 1) { problems.push(`trigger_missing:${e.name}`); continue; }
    const t = got[0];
    if (t.tgenabled !== 'O') problems.push(`trigger_disabled:${e.name}`);
    else if (t.proname !== e.fn || Number(t.tgtype) !== e.type) problems.push(`trigger_invalid:${e.name}`);
    else if (e.version && !String(t.prosrc).includes(`guard-version: ${e.version}`)) problems.push(`trigger_stale:${e.name}`);
  }
  // The B2 child guard must be at the r3 level (corrections-only after admission; ACTIVE-child limit + lifetime bound).
  try { const plan = await inspectObjectivePlanInvariant(db); for (const pr of plan.problems) if (!problems.includes(pr)) problems.push(pr); } catch (_) { problems.push('plan_invariant_unreadable'); }
  return { ok: problems.length === 0, problems };
}
/**
 * Package D (D1) invariants: the attempt-key / decision uniqueness indexes and the deadline guard trigger (guard-version d1).
 * Fail-closed: verification refuses to run (and cannot silently lose a deadline or attempt guarantee) without them.
 */
const VERIFICATION_INVARIANT_VERSION = 'd1';
const VERIFICATION_INDEXES = Object.freeze([
  { name: 'max_p005_d_one_attempt_key', predicate: ['objective_verification_error', 'objective_verification_pending', 'objective_verifier_refresh', 'attemptKey'] },
  { name: 'max_p005_d_one_deadline_decision', predicate: ['objective_verification_deadline_exceeded'] },
  { name: 'max_p005_d_one_exhaustion_decision', predicate: ['objective_verification_exhausted'] },
]);
async function inspectObjectiveVerificationInvariant(db) {
  const problems = [];
  const idx = await db.query(`SELECT n.name, (SELECT relname FROM pg_class WHERE oid=i.indrelid) AS tbl, i.indisunique, i.indisvalid, i.indisready, pg_get_expr(i.indpred, i.indrelid) AS pred
    FROM unnest($1::text[]) AS n(name) LEFT JOIN pg_index i ON i.indexrelid = to_regclass(n.name)`, [VERIFICATION_INDEXES.map((x) => x.name)]);
  for (const e of VERIFICATION_INDEXES) {
    const g = idx.rows.find((r) => r.name === e.name);
    if (!g || g.tbl === null) { problems.push(`index_missing:${e.name}`); continue; }
    const ok = g.indisunique === true && g.indisvalid === true && g.indisready === true && g.tbl === 'max_durable_execution_task_events' && e.predicate.every((frag) => String(g.pred || '').includes(frag));
    if (!ok) problems.push(`index_invalid:${e.name}`);
  }
  const trg = await db.query(`SELECT t.tgenabled, t.tgtype::int AS tgtype, p.proname, p.prosrc FROM pg_trigger t JOIN pg_class c ON c.oid=t.tgrelid JOIN pg_proc p ON p.oid=t.tgfoid
    WHERE NOT t.tgisinternal AND t.tgname='max_p005_objective_verification_guard' AND c.relname='max_durable_execution_tasks'`);
  if (trg.rows.length !== 1) problems.push('trigger_missing:max_p005_objective_verification_guard');
  else if (trg.rows[0].tgenabled !== 'O') problems.push('trigger_disabled:max_p005_objective_verification_guard');
  else if (trg.rows[0].proname !== 'max_p005_objective_verification_guard' || (Number(trg.rows[0].tgtype) & 2) !== 2 || (Number(trg.rows[0].tgtype) & 16) !== 16) problems.push('trigger_invalid:max_p005_objective_verification_guard');
  else if (!String(trg.rows[0].prosrc).includes(`guard-version: ${VERIFICATION_INVARIANT_VERSION}`)) problems.push('trigger_stale:max_p005_objective_verification_guard');
  // C2 r3 readiness: Package D relies on the r3 child guard (active-child limit, corrections-only after admission).
  const cg = await db.query("SELECT prosrc FROM pg_proc WHERE proname='max_p005_objective_child_guard'");
  if (cg.rows.length !== 1) problems.push('child_guard_missing:max_p005_objective_child_guard');
  else if (!String(cg.rows[0].prosrc).includes('guard-version: r3')) problems.push('child_guard_not_r3:max_p005_objective_child_guard');
  return { ok: problems.length === 0, problems };
}
async function assertObjectiveVerificationInvariant(db) {
  let report;
  try { report = await inspectObjectiveVerificationInvariant(db); } catch (cause) {
    throw error('objective_verification_schema_invalid', 'Objective verification invariants could not be verified.', { cause, retryable: true });
  }
  if (!report.ok) throw error('objective_verification_schema_invalid', `Objective verification invariants are missing or invalid: ${report.problems.join(', ')}.`, { problems: report.problems });
}
async function assertObjectiveGraphInvariant(db) {
  let report;
  try { report = await inspectObjectiveGraphInvariant(db); } catch (cause) {
    throw error('objective_graph_schema_invalid', 'Objective graph invariants could not be verified.', { cause, retryable: true });
  }
  if (!report.ok) throw error('objective_graph_schema_invalid', `Objective graph invariants are missing or invalid: ${report.problems.join(', ')}.`, { problems: report.problems });
}

/** SQLSTATE classes and driver errors that mean the infrastructure failed, not that the request was refused. */
function isInfrastructureFailure(err) {
  if (!err || err.spec === 'MAX-P0-004') return false;
  const code = String(err.code || '');
  if (/^(08|53|57|58|40|XX)[0-9A-Z]{3}$/.test(code)) return true;
  if (/^(ECONNRESET|ECONNREFUSED|ETIMEDOUT|EPIPE|ENOTFOUND)$/.test(code)) return true;
  return /connection terminated|terminating connection|connection error|timeout exceeded when trying to connect/i.test(String(err.message || ''));
}
function classifyFailure(err) {
  if (isInfrastructureFailure(err)) {
    return error('objective_admission_infrastructure_failure', 'The database failed during objective admission; nothing was admitted. The request may be retried.', { cause: err, retryable: true });
  }
  return err;
}
function rejectUnknownKeys(input, allowed, what) {
  if (!input || typeof input !== 'object' || Array.isArray(input)) throw error('objective_admission_invalid', `${what} requires an input object.`);
  for (const key of Reflect.ownKeys(input)) {
    if (typeof key !== 'string' || !allowed.includes(key)) {
      throw error('objective_admission_untrusted_input', `${what} does not accept caller-asserted field: ${String(key)}.`, { field: String(key) });
    }
  }
}
function requireFlags() {
  const C = require('../../packages/max/objectiveOrchestration/ObjectiveContract');
  if (!C.enabled(process.env)) throw error('objective_admission_disabled', 'Objective admission is disabled (MAX_AUTONOMOUS_OBJECTIVES and MAX_DURABLE_TASKS must both be enabled).');
}
/**
 * The trusted authorization decision is resolved HERE, at call time, from the
 * policy module, inside the caller's transaction. It is never accepted from the
 * caller, and only the facts this function itself verified are persisted.
 */
async function trustedAuthorization(db, actor, tenantId) {
  if (!actor || !actor.id || !actor.authorizedTenantId || String(actor.authorizedTenantId) !== tenantId) {
    throw error('objective_admission_unauthorized', 'A tenant-bound actor is required.');
  }
  let decision = null;
  try {
    decision = await require('./objectiveAdmissionAuthorization').authorizeObjectiveAdmission(db, { id: actor.id, authorizedTenantId: actor.authorizedTenantId }, tenantId);
  } catch (_) { decision = null; }
  if (!decision || decision.authorized !== true || typeof decision.policy !== 'string' || !decision.policy.trim()) {
    throw error('objective_admission_unauthorized', 'The actor is not authorized for objective admission.');
  }
  if (decision.tenantId !== undefined && String(decision.tenantId) !== tenantId) throw error('objective_admission_unauthorized', 'The authorization decision belongs to another tenant.');
  return { policy: decision.policy.trim(), actorId: String(decision.actorId || actor.id), verified: true, verifiedBy: 'objectiveAdmissionAuthorization' };
}

function createDurableExecutionOwnership(pool, options = {}) {
  if (!pool || typeof pool.query !== 'function' || typeof pool.connect !== 'function') throw error('durable_task_unavailable', 'A PostgreSQL pool is required.');
  const uuid = options.uuid || randomUUID;

  async function tx(work) {
    await assertSchema(pool);
    const client = await pool.connect();
    // A backend terminated mid-transaction emits 'error' on the checked-out client; with no listener Node would
    // crash the process. The in-flight query still rejects (and is classified); the broken connection is evicted.
    let broken = null;
    const onClientError = (cause) => { broken = cause || new Error('connection terminated'); };
    client.on('error', onClientError);
    try {
      await client.query('BEGIN');
      const out = await work(client);
      await client.query('COMMIT');
      return out;
    } catch (err) {
      await client.query('ROLLBACK').catch(() => {});
      throw err;
    } finally {
      client.removeListener('error', onClientError);
      client.release(broken || undefined);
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

  /* ----------------------------------------------------------------------
   * MAX-P0-005 Package C: objective family locking and progression.
   * Lock order, everywhere: objective root -> its children by id. A path that
   * starts from a child resolves the (immutable) parent first and locks the
   * root before the child, so no two family operations can deadlock.
   * Safety rules (cascade, terminal invariants, dead-branch terminalization)
   * are keyed on the objective scope, never on the feature flags.
   * -------------------------------------------------------------------- */
  const PR = require('../../packages/max/objectiveOrchestration/ObjectiveProgression');
  const PV = require('../../packages/max/objectiveOrchestration/ObjectiveVerdict');
  const PC = require('../../packages/max/objectiveOrchestration/ObjectiveCorrection');
  const { VERIFIER_SCOPE_ROLE } = require('../../packages/max/objectiveOrchestration/ObjectivePlan');
  const authority = require('./objectiveProgressionAuthority');
  const TERMINAL_STATES = TERMINAL;

  function requireProgressionFlags() {
    const C = require('../../packages/max/objectiveOrchestration/ObjectiveContract');
    if (!C.enabled(process.env)) throw error('objective_progression_disabled', 'Objective progression is disabled (MAX_AUTONOMOUS_OBJECTIVES and MAX_DURABLE_TASKS must both be enabled).');
  }
  /** A family transaction: bounded lock wait; lock/deadlock failures are retryable, never a silent partial result. */
  async function familyTx(work) {
    try {
      return await tx(async (db) => { await db.query("SET LOCAL lock_timeout = '5000ms'"); return work(db); });
    } catch (err) {
      if (err && (err.code === '55P03' || err.code === '40P01')) {
        throw error('objective_progression_busy', 'The objective is busy; nothing was changed. Retry.', { cause: err, retryable: true });
      }
      throw err;
    }
  }
  /**
   * Resolve and lock the family of an objective-scoped task (null for any other task).
   * skipLocked: do not wait for the root; { busy: true } when somebody holds it.
   */
  async function enterFamily(db, tenantId, taskId, { skipLocked = false } = {}) {
    const pre = (await db.query('SELECT id, parent_task_id, execution_scope FROM max_durable_execution_tasks WHERE id=$1 AND tenant_id=$2', [taskId, tenantId])).rows[0];
    if (!pre || !isObjectiveScoped(pre)) return null;
    if (!(await hasPackageC(db, pool))) throw error('objective_progression_schema_missing', 'Objective graph progression requires the Package C migrations.');
    const rootId = pre.execution_scope.role === 'root' ? String(pre.id) : (pre.parent_task_id ? String(pre.parent_task_id) : null);
    if (!rootId) throw error('objective_family_inconsistent', 'An objective child has no root.');
    await db.query("SET LOCAL lock_timeout = '5000ms'");
    const root = (await db.query(`SELECT * FROM max_durable_execution_tasks WHERE id=$1 AND tenant_id=$2 FOR UPDATE ${skipLocked ? 'SKIP LOCKED' : ''}`, [rootId, tenantId])).rows[0];
    if (!root) { if (skipLocked) return { busy: true }; throw error('objective_family_inconsistent', 'The objective root is missing.'); }
    if (!isObjectiveRoot(root)) throw error('objective_family_inconsistent', 'The parent of an objective child is not an objective root.');
    const children = (await db.query('SELECT * FROM max_durable_execution_tasks WHERE tenant_id=$1 AND parent_task_id=$2 ORDER BY id FOR UPDATE', [tenantId, rootId])).rows;
    return { rootId, root, children, tenantId };
  }
  async function loadFamily(db, fam) {
    const ids = fam.children.map((c) => c.id);
    const edges = await db.query('SELECT task_id, depends_on_task_id FROM max_durable_execution_task_dependencies WHERE tenant_id=$1 AND task_id = ANY($2::uuid[])', [fam.tenantId, ids]);
    const reqs = await db.query('SELECT task_id, depends_on_task_id, requirement FROM max_p005_objective_edge_requirements WHERE tenant_id=$1 AND task_id = ANY($2::uuid[])', [fam.tenantId, ids]);
    const sups = await db.query('SELECT superseded_task_id, replacement_task_id, step_id, ordinal FROM max_p005_objective_supersessions WHERE tenant_id=$1 AND root_task_id=$2', [fam.tenantId, fam.rootId]);
    const admitted = await db.query("SELECT detail->>'planFingerprint' AS fp FROM max_durable_execution_task_events WHERE tenant_id=$1 AND task_id=$2 AND event='objective_plan_admitted' ORDER BY id LIMIT 1", [fam.tenantId, fam.rootId]);
    const planFp = (admitted.rows[0] && admitted.rows[0].fp) || null;
    const decisions = await db.query("SELECT task_id, detail->>'decision' AS decision FROM max_durable_execution_task_events WHERE tenant_id=$1 AND event='objective_correction_decision' AND task_id = ANY($2::uuid[])", [fam.tenantId, ids]);
    const sketchMode = fam.root.immutable_input && fam.root.immutable_input.sketchObjectiveMode;
    const windowRow = sketchMode ? (await db.query('SELECT state FROM sketch_objective_turn_windows WHERE tenant_id=$1 AND root_task_id=$2', [fam.tenantId,fam.rootId])).rows[0] : null;
    if (sketchMode && !windowRow) throw error('objective_family_inconsistent','The Sketch turn window is missing.');
    const turnWindow = windowRow?.state || null;
    const turnIds = sketchMode ? new Set((await db.query('SELECT child_task_id::text AS id FROM sketch_objective_turns WHERE tenant_id=$1 AND root_task_id=$2',
      [fam.tenantId,fam.rootId])).rows.map((r)=>r.id)) : new Set();
    if (fam.children.some((r)=>r.execution_scope?.sketchTurn === true ? !turnIds.has(String(r.id)) : turnIds.has(String(r.id))))
      throw error('objective_family_inconsistent','An unclassified Sketch turn child is present.');
    return PR.buildFamily({
      root: { id: String(fam.root.id), state: fam.root.state, planFingerprint: planFp },
      turnWindow,
      children: fam.children.map((r) => ({ id: String(r.id), logicalKey: r.logical_key, state: r.state, executionScope: r.execution_scope, parentTaskId: String(r.parent_task_id), specialist: r.specialist, immutableInput: r.immutable_input })),
      edges: edges.rows.map((e) => ({ taskId: String(e.task_id), dependsOnTaskId: String(e.depends_on_task_id) })),
      requirements: reqs.rows.map((e) => ({ taskId: String(e.task_id), dependsOnTaskId: String(e.depends_on_task_id), requirement: e.requirement })),
      supersessions: sups.rows.map((s) => ({ supersededTaskId: String(s.superseded_task_id), replacementTaskId: String(s.replacement_task_id), stepId: s.step_id, ordinal: Number(s.ordinal) })),
      decisions: decisions.rows.map((d) => ({ taskId: String(d.task_id), decision: d.decision })),
    });
  }
  const rowOf = (fam, id) => (String(fam.root.id) === String(id) ? fam.root : fam.children.find((c) => String(c.id) === String(id)));

  /** End one locked task (cancellation semantics of cancel()): after a possible dispatch it is escalated, never `cancelled`. */
  async function endLockedTask(db, tenantId, task, { to = STATES.CANCELLED, reason, eventName, detail = {} }) {
    const actions = await actionStates(db, tenantId, task.id);
    const afterDispatch = anyIn(actions, DISPATCHED_ACTION_STATES);
    const finalState = afterDispatch ? STATES.ESCALATED : to;
    const r = await db.query(`UPDATE max_durable_execution_tasks SET state=$3, cancellation_reason=$4, escalation_reason=$5,
         ownership_token=NULL, lease_expires_at=NULL, updated_at=clock_timestamp() WHERE id=$1 AND tenant_id=$2 AND state=$6 RETURNING *`,
    [task.id, tenantId, finalState, finalState === STATES.CANCELLED ? reason : null, afterDispatch ? 'cancelled_after_dispatch' : (finalState === STATES.ESCALATED ? reason : null), task.state]);
    if (!r.rows[0]) throw error('objective_family_inconsistent', 'A locked task changed state underneath its family transaction.');
    await event(db, r.rows[0], eventName, task.state, finalState, { reason, actionStates: actions, ...detail });
    return r.rows[0];
  }

  /** Terminal root => terminal children: cancel every live child, then end the root. */
  async function terminateObjective(db, fam, { to, reason, eventName, detail = {} }) {
    for (const child of fam.children) {
      if (TERMINAL_STATES.includes(child.state)) continue;
      const ended = await endLockedTask(db, fam.tenantId, child, { reason: `root_${to}`, eventName: 'objective_cascade_cancelled', detail: { rootTaskId: fam.rootId, rootReason: reason } });
      Object.assign(child, ended);
    }
    const root = fam.root;
    const r = await db.query(`UPDATE max_durable_execution_tasks SET state=$3, cancellation_reason=$4, escalation_reason=$5, recovery_reason=$6,
         ownership_token=NULL, lease_expires_at=NULL, updated_at=clock_timestamp() WHERE id=$1 AND tenant_id=$2 AND state=$7 RETURNING *`,
    [root.id, fam.tenantId, to, to === STATES.CANCELLED ? reason : null, to === STATES.ESCALATED ? reason : null, to === STATES.FAILED ? reason : null, root.state]);
    if (!r.rows[0]) throw error('objective_family_inconsistent', 'The objective root changed state underneath its family transaction.');
    await event(db, r.rows[0], eventName || 'objective_root_terminal', root.state, to, { reason, ...detail });
    Object.assign(fam.root, r.rows[0]);
    return r.rows[0];
  }

  /**
   * The facts correction eligibility is decided on, all read from the locked family. maxChildren is the ACTIVE-child limit
   * (children in a non-terminal state); the lifetime bound is maxSteps + maxReplans (the verifier counts inside maxSteps).
   */
  function correctionLimits(fam, family, contract) {
    return { activeChildren: fam.children.filter((c) => !TERMINAL_STATES.includes(c.state)).length, lifetimeChildren: fam.children.length,
      maxChildren: Number(contract.plan.maxChildren), maxRetries: Number(contract.plan.maxRetries), maxSteps: Number(contract.plan.maxSteps),
      maxReplans: Number(contract.plan.maxReplans), replansUsed: family.next.size };
  }

  /**
   * Resolve correction eligibility for every failed effective step that has no
   * persisted decision, BEFORE any downstream terminalization. Only an
   * INELIGIBLE decision is persisted (irreversible and idempotent); an eligible
   * step simply holds its branch. Authority errors fail closed.
   */
  async function resolveCorrectionDecisions(db, fam, family, contract) {
    const correctable = new Set();
    for (const id of PR.needsDecision(family)) {
      const task = rowOf(fam, id);
      const actions = await actionStates(db, fam.tenantId, task.id);
      let classification; let budget = { allowed: false };
      try { classification = await authority.classifyFailure({ tenantId: fam.tenantId, rootTaskId: fam.rootId, taskId: String(task.id), stepId: task.execution_scope.stepId, state: task.state, reason: task.recovery_reason || null }); }
      catch (_) { classification = null; }
      const norm = PC.normalizeClassification(classification);
      const head = (() => { let cur = String(task.id); for (const [a, b] of family.next) if (b === cur) { cur = a; } return cur; })();
      const chain = PC.chainOrdinalOf({ headId: head, supersessions: [...family.next].map(([a, b]) => ({ supersededTaskId: a, replacementTaskId: b })) });
      const limits = correctionLimits(fam, family, contract);
      if (norm.trusted && norm.correctable) {
        try { budget = await authority.authorizeCorrection({ tenantId: fam.tenantId, rootTaskId: fam.rootId, taskId: String(task.id), stepId: task.execution_scope.stepId, ordinal: chain.ordinal + 1, classification: norm }); }
        catch (_) { budget = { allowed: false }; }
      }
      const verdict = PC.evaluateEligibility({ task: { state: task.state }, classification: norm, budget, chain: { ordinal: chain.ordinal }, family: limits, actions });
      if (verdict.eligible) { correctable.add(String(task.id)); continue; }
      await event(db, task, 'objective_correction_decision', task.state, task.state,
        { decision: verdict.decision, reason: verdict.reason, rootTaskId: fam.rootId, classification: { trusted: norm.trusted, failureClass: norm.failureClass, sourceId: norm.sourceId } });
      family.decided.set(String(task.id), verdict.decision);
    }
    return correctable;
  }

  /**
   * One deterministic progression pass over a locked family. mode 'safety' only
   * ever ends things; 'full' also promotes ready work and completes the root.
   * Idempotent: a settled family yields no actions and writes nothing.
   */
  async function settle(db, fam, { mode = 'safety', origin = null } = {}) {
    let family;
    try { family = await loadFamily(db, fam); }
    catch (cause) {
      // A structurally inconsistent family never blocks a safety action: fall back to the P0-004 propagation.
      if (origin) await propagateDependencyFailure(db, fam.tenantId, origin, 'dependency_failed');
      return { settled: false, inconsistent: true, cause: cause && cause.code };
    }
    let contract = null;
    try { contract = require('../../packages/max/objectiveOrchestration/ObjectiveContract').validateObjectiveContract(fam.root.immutable_input && fam.root.immutable_input.contract, { allowExpired: true }); } catch (_) { contract = null; }
    const correctable = contract && !TERMINAL_STATES.includes(fam.root.state) ? await resolveCorrectionDecisions(db, fam, family, contract) : new Set();
    const plan = PR.computeProgression(family, { mode, correctable: (t) => correctable.has(String(t.id)) });
    const applied = [];
    for (const a of plan.actions) {
      if (a.kind === 'terminalize' || a.kind === 'cascade_cancel') {
        const task = rowOf(fam, a.taskId);
        if (TERMINAL_STATES.includes(task.state)) continue;
        const ended = await endLockedTask(db, fam.tenantId, task, { reason: a.reason, eventName: a.kind === 'terminalize' ? 'objective_branch_terminalized' : 'objective_cascade_cancelled', detail: { rootTaskId: fam.rootId, ...a.detail } });
        Object.assign(task, ended);
      } else if (a.kind === 'promote') {
        const task = rowOf(fam, a.taskId);
        const r = await db.query(`UPDATE max_durable_execution_tasks SET state='queued', recovery_reason=NULL, updated_at=clock_timestamp() WHERE id=$1 AND tenant_id=$2 AND state=$3 RETURNING *`, [task.id, fam.tenantId, task.state]);
        if (!r.rows[0]) throw error('objective_family_inconsistent', 'A locked task changed state underneath its family transaction.');
        await event(db, r.rows[0], 'objective_promoted', task.state, STATES.QUEUED, { rootTaskId: fam.rootId, reason: a.reason });
        Object.assign(task, r.rows[0]);
      } else if (a.kind === 'root_terminal') {
        await terminateObjective(db, fam, { to: a.to, reason: a.reason, eventName: 'objective_root_terminal', detail: { rootTaskId: fam.rootId, steps: a.detail.steps } });
      } else if (a.kind === 'root_complete') {
        await db.query("SELECT set_config('max_p005.objective_root_aggregation', $1, true)", [String(fam.root.id)]);
        const r = await db.query(`UPDATE max_durable_execution_tasks SET state='completed', completed_at=clock_timestamp(), updated_at=clock_timestamp() WHERE id=$1 AND tenant_id=$2 AND state=$3 RETURNING *`, [fam.root.id, fam.tenantId, fam.root.state]);
        if (!r.rows[0]) throw error('objective_family_inconsistent', 'The objective root changed state underneath its family transaction.');
        await event(db, r.rows[0], 'objective_root_completed', fam.root.state, STATES.COMPLETED, { rootTaskId: fam.rootId, steps: a.detail.steps });
        Object.assign(fam.root, r.rows[0]);
      }
      applied.push({ kind: a.kind, taskId: a.taskId, to: a.to, reason: a.reason });
    }
    return { settled: true, mode, actions: applied, rootState: fam.root.state, held: [...correctable] };
  }

  // Internal form deliberately takes the caller's transaction client.  B2
  // admission uses it to ensure children, edges, delegation rows and the root
  // event are one atomic durable operation; the public API below remains the
  // P0-004 transaction boundary.
  async function acceptOn(db, input = {}) {
    const tenantId = text(input.tenantId, 'tenantId'); const logicalKey = text(input.logicalKey, 'logicalKey'); const specialist = text(input.specialist, 'specialist');
    const executionScope = json(input.executionScope, {}); const immutableInput = json(input.immutableInput, {}); const dependencyRefs = json(input.dependencyRefs, []);
    const sketchRootPolicy = executionScope.kind === 'objective_orchestration' && executionScope.role === 'root'
      && immutableInput.sketchObjectiveMode
      ? require('../../packages/max/sketch/StageBTurn').validateSketchTurnPolicyV1(immutableInput.sketchObjectiveMode)
      : null;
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
        if (sketchRootPolicy) {
          const B = require('../../packages/max/sketch/StageBTurn');
          await db.query(`INSERT INTO sketch_objective_turn_windows
            (tenant_id,root_task_id,objective_id,mode,policy_hash,policy,state,synthetic)
            VALUES($1,$2,$3,'sketch_turns_v1',$4,$5::jsonb,'open',TRUE)`,
          [tenantId,taskId,input.objectiveId,B.fingerprint(sketchRootPolicy),JSON.stringify(sketchRootPolicy)]);
          await db.query(`INSERT INTO sketch_objective_window_events
            (tenant_id,root_task_id,event_type,detail) VALUES($1,$2,'open',$3::jsonb)`,
          [tenantId,taskId,JSON.stringify({policyHash:B.fingerprint(sketchRootPolicy)})]);
        }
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
    await assertSchema(pool);
    const ready = (await hasPackageC(pool)) ? READY_C_SQL('max_durable_execution_tasks') : READY_LEGACY_SQL('max_durable_execution_tasks');
    return tx(async (db) => {
      // A concurrent claimer may activate another task of the same mission
      // between our check and update; the unique index decides, and the loser
      // simply claims nothing this round.
      const claimed = await db.query(`WITH candidate AS (
          SELECT id, state AS prior_state FROM max_durable_execution_tasks
           WHERE tenant_id=$1 AND state=ANY($2::text[]) AND (deadline_at IS NULL OR deadline_at>clock_timestamp())
             AND ${ready} AND ${NOT_ROOT_SQL('max_durable_execution_tasks')} AND ${NOT_UNDER_TERMINAL_ROOT_SQL('max_durable_execution_tasks')}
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
    await assertSchema(pool);
    const ready = (await hasPackageC(pool)) ? READY_C_SQL('max_durable_execution_tasks') : READY_LEGACY_SQL('max_durable_execution_tasks');
    return tx(async (db) => {
      const claimed = await db.query(`WITH candidate AS (
          SELECT id, state AS prior_state FROM max_durable_execution_tasks
           WHERE id=$1 AND tenant_id=$2 AND state=ANY($3::text[]) AND (deadline_at IS NULL OR deadline_at>clock_timestamp())
             AND ${ready} AND ${NOT_ROOT_SQL('max_durable_execution_tasks')} AND ${NOT_UNDER_TERMINAL_ROOT_SQL('max_durable_execution_tasks')}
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
    return familyTx(async (db) => {
      const fam = await enterFamily(db, o.tenantId, o.taskId);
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
      if (fam) { Object.assign(rowOf(fam, o.taskId), r.rows[0]); await settle(db, fam, { mode: 'safety', origin: o.taskId }); }
      else if (escalationReason || r.rows[0].state === STATES.FAILED) await propagateDependencyFailure(db, o.tenantId, o.taskId, escalationReason || 'dependency_failed');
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
         OR (t.state=ANY($3::text[]) AND t.deadline_at IS NOT NULL AND t.deadline_at<=clock_timestamp())
         OR (t.state='awaiting_verification' AND t.execution_scope->>'kind'='objective_orchestration' AND t.deadline_at IS NOT NULL AND t.deadline_at<=clock_timestamp()))
      ORDER BY t.updated_at, t.id LIMIT $5`, [tenantId, ACTIVE, WAITING, UNRESOLVED_ACTION_STATES, limit]);
    return r.rows.map((task) => {
      let decision = 'recovery_required'; let reason = 'lease_expired';
      if (task.action_unresolved) { decision = 'escalated'; reason = 'external_action_unresolved'; }
      else if (task.state === STATES.AWAITING_VERIFICATION) { decision = 'escalated'; reason = 'verification_deadline_exceeded'; }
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
  async function ownedUpdate(input, { set, params = [], fromStates = ACTIVE, eventName, toState, detail, message, guard = '' }) {
    const o = validOwner(input);
    return tx(async (db) => {
      const r = await db.query(`WITH prior AS (SELECT id, state AS prior_state FROM max_durable_execution_tasks WHERE ${OWNER_PREDICATE} AND state=ANY($5::text[]) ${guard} FOR UPDATE)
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
    const compare = Object.hasOwn(input, 'expectedCheckpoint');
    const params = [JSON.stringify(json(input.checkpoint, {}))];
    if (compare) params.push(JSON.stringify(json(input.expectedCheckpoint, {})));
    return ownedUpdate(input, {
      set: 'progress_checkpoint=$6::jsonb', params,
      guard: compare ? "AND COALESCE(progress_checkpoint, '{}'::jsonb) = $7::jsonb" : '',
      eventName: 'checkpointed', message: 'Checkpoint rejected for stale owner or changed progress.',
    });
  }
  /**
   * Specialist completion moves to awaiting_verification. If the task still
   * has an unresolved external action, it cannot be verified and nobody owns
   * it any more, so it is escalated in the same transaction instead of
   * waiting indefinitely.
   */
  async function reportCompletion(input = {}) {
    const o = validOwner(input);
    return familyTx(async (db) => {
      const fam = await enterFamily(db, o.tenantId, o.taskId);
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
        if (fam) { Object.assign(rowOf(fam, o.taskId), task); await settle(db, fam, { mode: 'safety', origin: o.taskId }); }
        else await propagateDependencyFailure(db, o.tenantId, o.taskId, 'dependency_escalated');
      }
      return row(task);
    });
  }

  async function verify(input = {}) {
    const tenantId = text(input.tenantId, 'tenantId'); const taskId = text(input.taskId, 'taskId');
    if (!Array.isArray(input.evidenceRefs) || !input.evidenceRefs.length) throw error('durable_task_invalid', 'Verification requires evidenceRefs.');
    return tx(async (db) => {
      const scoped = (await db.query('SELECT execution_scope FROM max_durable_execution_tasks WHERE id=$1 AND tenant_id=$2', [taskId, tenantId])).rows[0];
      if (scoped && isObjectiveScoped(scoped)) throw error('objective_verification_requires_verdict', 'Objective tasks are verified only through a trusted verdict (applyVerdict).');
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
    const nonObjectiveTaskId = input.nonObjectiveTaskId == null ? null : text(input.nonObjectiveTaskId, 'nonObjectiveTaskId');
    return familyTx(async (db) => {
      const NOT_OBJ = "execution_scope->>'kind' IS DISTINCT FROM 'objective_orchestration'";
      const decide = async (task) => {
        const actions = await actionStates(db, tenantId, task.id);
        const wasActive = ACTIVE.includes(task.state);
        let reason; let escalate = true;
        if (anyIn(actions, UNRESOLVED_ACTION_STATES)) reason = 'external_action_unresolved';
        else if (task.state === STATES.AWAITING_VERIFICATION) reason = 'verification_deadline_exceeded';
        else if (task.deadline_passed) reason = 'deadline_exceeded';
        else if (Number(task.recovery_attempts) >= Number(task.retry_budget)) reason = 'retry_budget_exhausted';
        else { reason = 'lease_expired'; escalate = false; }
        return { actions, wasActive, reason, escalate };
      };
      const finish = async (task, d) => {
        const r = await db.query(`UPDATE max_durable_execution_tasks SET state=$3, recovery_reason=$4, escalation_reason=$5,
             recovery_attempts=recovery_attempts+$6, ownership_token=NULL, lease_expires_at=NULL, updated_at=clock_timestamp()
           WHERE id=$1 AND tenant_id=$2 RETURNING *`,
        [task.id, tenantId, d.escalate ? STATES.ESCALATED : STATES.RECOVERY_REQUIRED, d.reason, d.escalate ? d.reason : null, d.escalate ? 0 : 1]);
        await event(db, r.rows[0], d.wasActive ? 'lease_expired' : 'deadline_expired', task.state, r.rows[0].state,
          { reason: d.reason, actionStates: d.actions, ...(input.actor ? { actor: String(input.actor).slice(0, 120) } : {}) });
        return r.rows[0];
      };
      const out = [];
      // Preserve the legacy statement and bindings unless Scout requests one task.
      const taskFilter = nonObjectiveTaskId === null ? '' : ' AND id=$5::uuid';
      const recoveryArgs = [tenantId, ACTIVE, WAITING, limit];
      if (nonObjectiveTaskId !== null) recoveryArgs.push(nonObjectiveTaskId);
      const due = await db.query(`SELECT *, (deadline_at IS NOT NULL AND deadline_at<=clock_timestamp()) AS deadline_passed FROM max_durable_execution_tasks
         WHERE tenant_id=$1 AND ${NOT_OBJ}${taskFilter} AND ((state=ANY($2::text[]) AND lease_expires_at<=clock_timestamp())
            OR (state=ANY($3::text[]) AND deadline_at IS NOT NULL AND deadline_at<=clock_timestamp()))
         ORDER BY updated_at, id FOR UPDATE SKIP LOCKED LIMIT $4`, recoveryArgs);
      for (const task of due.rows) {
        const d = await decide(task);
        const updated = await finish(task, d);
        if (d.escalate) await propagateDependencyFailure(db, tenantId, task.id, 'dependency_escalated');
        out.push(row(updated));
      }
      if (nonObjectiveTaskId || out.length >= limit) return out;
      // 2. Objective-scoped: candidates are read WITHOUT locks, then each family is locked root-first (skipping a busy
      // one) and the candidate re-validated under the lock. Awaiting-verification tasks have a deadline path too.
      const cand = await db.query(`SELECT id FROM max_durable_execution_tasks
         WHERE tenant_id=$1 AND execution_scope->>'kind'='objective_orchestration' AND deadline_at IS NOT NULL AND deadline_at<=clock_timestamp()
           AND state = ANY($2::text[]) ORDER BY updated_at, id LIMIT $3`, [tenantId, [...WAITING, STATES.AWAITING_VERIFICATION], limit - out.length]);
      const cand2 = await db.query(`SELECT id FROM max_durable_execution_tasks
         WHERE tenant_id=$1 AND execution_scope->>'kind'='objective_orchestration' AND state=ANY($2::text[]) AND lease_expires_at<=clock_timestamp()
         ORDER BY updated_at, id LIMIT $3`, [tenantId, ACTIVE, limit - out.length]);
      const seen = new Set();
      for (const c of [...cand.rows, ...cand2.rows]) {
        if (seen.has(String(c.id)) || out.length >= limit) continue; seen.add(String(c.id));
        await db.query('SAVEPOINT recover_family');
        try {
          const fam = await enterFamily(db, tenantId, c.id, { skipLocked: true });
          if (!fam || fam.busy) { await db.query('RELEASE SAVEPOINT recover_family'); continue; }
          const task = (await db.query(`SELECT *, (deadline_at IS NOT NULL AND deadline_at<=clock_timestamp()) AS deadline_passed FROM max_durable_execution_tasks
             WHERE id=$1 AND tenant_id=$2 AND ((state=ANY($3::text[]) AND lease_expires_at<=clock_timestamp())
               OR (state=ANY($4::text[]) AND deadline_at IS NOT NULL AND deadline_at<=clock_timestamp()))`, [c.id, tenantId, ACTIVE, [...WAITING, STATES.AWAITING_VERIFICATION]])).rows[0];
          if (!task) { await db.query('RELEASE SAVEPOINT recover_family'); continue; }
          const d = await decide(task);
          if (String(task.id) === fam.rootId) {
            // The administered root has no lease; a passed objective deadline ends the whole objective (children first).
            const ended = await terminateObjective(db, fam, { to: STATES.ESCALATED, reason: d.reason, eventName: 'deadline_expired', detail: { actionStates: d.actions } });
            out.push(row(ended));
          } else {
            const updated = await finish(task, d);
            Object.assign(rowOf(fam, task.id), updated);
            if (d.escalate) await settle(db, fam, { mode: 'safety', origin: String(task.id) });
            out.push(row(updated));
          }
          await db.query('RELEASE SAVEPOINT recover_family');
        } catch (err) { await db.query('ROLLBACK TO SAVEPOINT recover_family'); throw err; }
      }
      return out;
    });
  }

  async function revalidateDependencies(input = {}) {
    const tenantId = text(input.tenantId, 'tenantId'); const taskId = text(input.taskId, 'taskId');
    const current = json(input.dependencyRefs, []);
    if (!Array.isArray(current)) throw error('durable_task_invalid', 'dependencyRefs must be an array.');
    return familyTx(async (db) => {
      const fam = await enterFamily(db, tenantId, taskId);
      const task = fam ? rowOf(fam, taskId) : await lockTask(db, tenantId, taskId);
      if (!task || ![STATES.RECOVERY_REQUIRED, STATES.BLOCKED_DEPENDENCY].includes(task.state)) throw error('durable_task_state_conflict', 'Task cannot be revalidated in its current state.');
      let status;
      if (fam) {
        // Objective graphs use the shared effective, requirement-aware evaluation (never the raw edge states).
        const family = await loadFamily(db, fam);
        const ev = PR.evaluateDependencies(family, family.byId.get(String(taskId)), (t) => t.state, () => false);
        status = { pending: ev.status !== 'eligible', failed: ev.status === 'dead' ? ev.dead.dependency : null };
      } else status = await dependencyStatus(db, tenantId, taskId);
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
    return familyTx(async (db) => {
      const fam = await enterFamily(db, tenantId, taskId);
      const task = fam ? rowOf(fam, taskId) : await lockTask(db, tenantId, taskId);
      if (!task || TERMINAL.includes(task.state)) throw error('durable_task_state_conflict', 'Task is terminal or unavailable.');
      if (fam && String(task.id) === fam.rootId) {
        // Safety, not autonomy: works with the flags off. Children end first, then the root.
        const ended = await terminateObjective(db, fam, { to: STATES.CANCELLED, reason, eventName: 'cancelled', detail: input.actor ? { actor: String(input.actor).slice(0, 120) } : {} });
        return row(ended);
      }
      const actions = await actionStates(db, tenantId, taskId);
      const afterDispatch = anyIn(actions, DISPATCHED_ACTION_STATES);
      const r = await db.query(`UPDATE max_durable_execution_tasks SET state=$3, cancellation_reason=$4, escalation_reason=$5,
           ownership_token=NULL, lease_expires_at=NULL, updated_at=clock_timestamp() WHERE id=$1 AND tenant_id=$2 RETURNING *`,
      [taskId, tenantId, afterDispatch ? STATES.ESCALATED : STATES.CANCELLED, reason, afterDispatch ? 'cancelled_after_dispatch' : null]);
      await event(db, r.rows[0], afterDispatch ? 'cancel_escalated' : 'cancelled', task.state, r.rows[0].state,
        { reason, actionStates: actions, ...(input.actor ? { actor: String(input.actor).slice(0, 120) } : {}) });
      if (fam) { Object.assign(task, r.rows[0]); await settle(db, fam, { mode: 'safety', origin: taskId }); }
      else await propagateDependencyFailure(db, tenantId, taskId, afterDispatch ? 'dependency_escalated' : 'dependency_cancelled');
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
    return familyTx(async (db) => {
      const fam = await enterFamily(db, tenantId, taskId);
      if (fam && String(rowOf(fam, taskId).id) === fam.rootId) {
        if (fam.root.state !== STATES.QUEUED) return null;
        return row(await terminateObjective(db, fam, { to: STATES.CANCELLED, reason, eventName: 'cancelled' }));
      }
      const r = await db.query(`UPDATE max_durable_execution_tasks SET state='cancelled', cancellation_reason=$3, updated_at=clock_timestamp()
         WHERE id=$1 AND tenant_id=$2 AND state='queued' RETURNING *`, [taskId, tenantId, reason]);
      if (!r.rows[0]) return null;
      await event(db, r.rows[0], 'cancelled', STATES.QUEUED, STATES.CANCELLED, { reason });
      if (fam) { Object.assign(rowOf(fam, taskId), r.rows[0]); await settle(db, fam, { mode: 'safety', origin: taskId }); }
      else await propagateDependencyFailure(db, tenantId, taskId, 'dependency_cancelled');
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
  /* ----------------------------------------------------------------------
   * MAX-P0-005 Package F: governance completion. Atomic aggregate budget reservation/settlement/recovery and operator controls.
   * Reservations are append-only events on the objective ROOT, decided under the family lock (compare-and-set: settled + reserved +
   * requested <= cap), keyed by root and dimension. No table, no migration. Exhaustion escalates (`budget_exhausted`); it never downgrades.
   * -------------------------------------------------------------------- */
  const { toMicro } = require('../../packages/max/objectiveOrchestration/ObjectiveBudget');
  const BUDGET_EVENTS = ['objective_budget_reserved', 'objective_budget_settled', 'objective_budget_released'];
  const microOf = (value, name) => { try { return toMicro(Number(value)); } catch (cause) { throw error('objective_budget_invalid', `${name} is not a valid budget amount.`, { cause }); } };
  /** Per-dimension ledger of one root, derived from its events (the only source of truth). */
  async function budgetLedger(db, tenantId, rootId) {
    const evs = (await db.query(`SELECT event, detail FROM max_durable_execution_task_events WHERE tenant_id=$1 AND task_id=$2 AND event = ANY($3::text[]) ORDER BY id`, [tenantId, rootId, BUDGET_EVENTS])).rows;
    const res = new Map(); const settled = {}; const reserved = {};
    for (const e of evs) {
      const d = e.detail || {};
      if (e.event === 'objective_budget_reserved') res.set(d.reservationId, { id: d.reservationId, taskId: String(d.taskId), dimension: d.dimension, micro: BigInt(d.micro), fenceEpoch: Number(d.fenceEpoch), open: true });
      else if (res.has(d.reservationId)) { const r = res.get(d.reservationId); r.open = false; if (e.event === 'objective_budget_settled') { r.settledMicro = BigInt(d.micro); settled[r.dimension] = (settled[r.dimension] || 0n) + BigInt(d.micro); } }
    }
    for (const r of res.values()) if (r.open) reserved[r.dimension] = (reserved[r.dimension] || 0n) + r.micro;
    return { res, settled, reserved };
  }
  const budgetEvent = (db, root, name, detail) => event(db, root, name, root.state, root.state, detail);
  async function ownedChild(db, fam, input) {
    const task = (await db.query(`SELECT * FROM max_durable_execution_tasks WHERE ${OWNER_PREDICATE} FOR UPDATE`, [input.taskId, input.tenantId, input.ownershipToken, input.fenceEpoch])).rows[0];
    if (!task || String(task.parent_task_id) !== fam.rootId) throw error('durable_task_fenced', 'Budget operation rejected for a stale or foreign owner.');
    return task;
  }
  async function escalateOwned(db, fam, task, reason, eventName, detail) {
    const r = await db.query(`UPDATE max_durable_execution_tasks SET state='escalated', recovery_reason=$3, escalation_reason=$3, ownership_token=NULL, lease_expires_at=NULL, updated_at=clock_timestamp()
      WHERE id=$1 AND tenant_id=$2 AND state IN ('claimed','running') RETURNING *`, [task.id, fam.tenantId, reason]);
    await event(db, r.rows[0], eventName, task.state, STATES.ESCALATED, detail);
    Object.assign(rowOf(fam, String(task.id)), r.rows[0]);
    await settle(db, fam, { mode: 'safety', origin: String(task.id) });
    return r.rows[0];
  }
  function budgetInput(input) {
    return { tenantId: text(input.tenantId, 'tenantId'), taskId: text(input.taskId, 'taskId'), ownershipToken: text(input.ownershipToken, 'ownershipToken'), fenceEpoch: Number(input.fenceEpoch) };
  }
  /** Reserve `amount` of one dimension for the current owner of a child step. A chargeable call may be made only under a current reservation. */
  async function reserveObjectiveBudget(input = {}) {
    requireProgressionFlags();
    const o = budgetInput(input); const dimension = text(input.dimension, 'dimension'); const want = microOf(input.amount, 'amount');
    if (want <= 0n) throw error('objective_budget_invalid', 'A reservation must be positive.');
    return familyTx(async (db) => {
      const fam = await enterFamily(db, o.tenantId, o.taskId);
      if (!fam) throw error('objective_family_inconsistent', 'Budget applies to objective steps only.');
      const task = await ownedChild(db, fam, o);
      const contract = require('../../packages/max/objectiveOrchestration/ObjectiveContract').validateObjectiveContract(fam.root.immutable_input && fam.root.immutable_input.contract, { allowExpired: true });
      if (!Object.prototype.hasOwnProperty.call(contract.budget.caps, dimension)) throw error('objective_budget_dimension_unknown', 'The objective has no such budget dimension.');
      const cap = microOf(contract.budget.caps[dimension], 'cap');
      const share = microOf((task.immutable_input && task.immutable_input.budget && task.immutable_input.budget[dimension]) || 0, 'step share');
      const L = await budgetLedger(db, o.tenantId, fam.rootId);
      for (const r of L.res.values()) if (r.open && r.taskId === String(task.id) && r.dimension === dimension && r.fenceEpoch === o.fenceEpoch) return { reserved: true, replay: true, reservationId: r.id };
      let mine = 0n; for (const r of L.res.values()) if (r.taskId === String(task.id) && r.dimension === dimension) mine += r.open ? r.micro : (r.settledMicro || 0n);
      const total = (L.settled[dimension] || 0n) + (L.reserved[dimension] || 0n);
      const over = mine + want > share ? 'step' : total + want > cap ? 'objective' : null;
      if (over) {
        await escalateOwned(db, fam, task, 'budget_exhausted', 'objective_budget_exhausted', { dimension, scope: over, requestedMicro: String(want) });
        return { reserved: false, exhausted: true, scope: over };
      }
      const reservationId = uuid();
      await budgetEvent(db, fam.root, 'objective_budget_reserved', { reservationId, taskId: String(task.id), dimension, micro: String(want), fenceEpoch: o.fenceEpoch });
      return { reserved: true, replay: false, reservationId };
    });
  }
  /** Convert the exact reservation once, under the task fence. Actual above the reservation is recorded honestly and escalates if it breaks the cap. */
  async function settleObjectiveBudget(input = {}) {
    requireProgressionFlags();
    const o = budgetInput(input); const reservationId = text(input.reservationId, 'reservationId');
    return familyTx(async (db) => {
      const fam = await enterFamily(db, o.tenantId, o.taskId);
      if (!fam) throw error('objective_family_inconsistent', 'Budget applies to objective steps only.');
      const task = await ownedChild(db, fam, o);
      const L = await budgetLedger(db, o.tenantId, fam.rootId); const r = L.res.get(reservationId);
      if (!r || r.taskId !== String(task.id)) throw error('objective_budget_reservation_unknown', 'No such reservation for this task.');
      if (!r.open) return { settled: false, replay: true };
      const actual = input.amount == null ? r.micro : microOf(input.amount, 'amount');
      await budgetEvent(db, fam.root, 'objective_budget_settled', { reservationId, taskId: r.taskId, dimension: r.dimension, micro: String(actual), reservedMicro: String(r.micro), overrun: actual > r.micro });
      const contract = require('../../packages/max/objectiveOrchestration/ObjectiveContract').validateObjectiveContract(fam.root.immutable_input && fam.root.immutable_input.contract, { allowExpired: true });
      const cap = microOf(contract.budget.caps[r.dimension], 'cap');
      const after = (L.settled[r.dimension] || 0n) + actual + ((L.reserved[r.dimension] || 0n) - r.micro);
      if (actual > r.micro && after > cap) { await escalateOwned(db, fam, task, 'budget_exhausted', 'objective_budget_exhausted', { dimension: r.dimension, scope: 'objective', overrun: true }); return { settled: true, exhausted: true }; }
      return { settled: true, overrun: actual > r.micro };
    });
  }
  /** Release only when no external effect is possible; otherwise the caller must settle (the spend may have happened). */
  async function releaseObjectiveBudget(input = {}) {
    requireProgressionFlags();
    const o = budgetInput(input); const reservationId = text(input.reservationId, 'reservationId');
    return familyTx(async (db) => {
      const fam = await enterFamily(db, o.tenantId, o.taskId);
      if (!fam) throw error('objective_family_inconsistent', 'Budget applies to objective steps only.');
      const task = await ownedChild(db, fam, o);
      const L = await budgetLedger(db, o.tenantId, fam.rootId); const r = L.res.get(reservationId);
      if (!r || r.taskId !== String(task.id)) throw error('objective_budget_reservation_unknown', 'No such reservation for this task.');
      if (!r.open) return { released: false, replay: true };
      const actions = await actionStates(db, o.tenantId, String(task.id));
      if (anyIn(actions, UNRESOLVED_ACTION_STATES) || anyIn(actions, DISPATCHED_ACTION_STATES)) return { released: false, effectPossible: true };
      await budgetEvent(db, fam.root, 'objective_budget_released', { reservationId, taskId: r.taskId, dimension: r.dimension, micro: String(r.micro), reason: String(input.reason || 'released').slice(0, 80) });
      return { released: true };
    });
  }
  /** Crash recovery: every open reservation whose owner is gone is settled (effect possible / reported) or released (no effect possible). */
  async function reconcileObjectiveBudget(input = {}) {
    const tenantId = text(input.tenantId, 'tenantId'); const rootTaskId = text(input.rootTaskId, 'rootTaskId');
    return familyTx(async (db) => {
      const fam = await enterFamily(db, tenantId, rootTaskId);
      if (!fam) throw error('objective_family_inconsistent', 'Budget applies to objective roots only.');
      const L = await budgetLedger(db, tenantId, fam.rootId); const out = { released: 0, settled: 0, live: 0 };
      for (const r of L.res.values()) {
        if (!r.open) continue;
        const task = fam.children.find((c) => String(c.id) === r.taskId);
        const live = task && ACTIVE.includes(task.state) && Number(task.fence_epoch) === r.fenceEpoch && task.lease_expires_at && new Date(task.lease_expires_at).getTime() > Date.now();
        if (live) { out.live += 1; continue; }
        const actions = task ? await actionStates(db, tenantId, String(task.id)) : {};
        const effect = anyIn(actions, UNRESOLVED_ACTION_STATES) || anyIn(actions, DISPATCHED_ACTION_STATES);
        const reported = task && [STATES.AWAITING_VERIFICATION, STATES.COMPLETED].includes(task.state) && Number(task.fence_epoch) === r.fenceEpoch;
        if (effect || reported) { await budgetEvent(db, fam.root, 'objective_budget_settled', { reservationId: r.id, taskId: r.taskId, dimension: r.dimension, micro: String(r.micro), reservedMicro: String(r.micro), overrun: false, recovered: true }); out.settled += 1; }
        else { await budgetEvent(db, fam.root, 'objective_budget_released', { reservationId: r.id, taskId: r.taskId, dimension: r.dimension, micro: String(r.micro), reason: 'crash_recovery' }); out.released += 1; }
      }
      return out;
    });
  }
  /** Read-only budget view of one objective root (per dimension, decimal strings of micro-units). */
  async function getObjectiveBudget(input = {}) {
    await assertSchema(pool);
    const tenantId = text(input.tenantId, 'tenantId'); const rootTaskId = text(input.rootTaskId, 'rootTaskId');
    const L = await budgetLedger(pool, tenantId, rootTaskId);
    const dims = new Set([...Object.keys(L.settled), ...Object.keys(L.reserved)]);
    return Object.fromEntries([...dims].map((d) => [d, { settledMicro: String(L.settled[d] || 0n), reservedMicro: String(L.reserved[d] || 0n) }]));
  }

  /** The latest operator control state of one objective root. */
  async function getObjectiveControl(input = {}) {
    await assertSchema(pool);
    const r = await pool.query(`SELECT event, detail, at FROM max_durable_execution_task_events WHERE tenant_id=$1 AND task_id=$2 AND event IN ('objective_halted','objective_resumed') ORDER BY id DESC LIMIT 1`,
      [text(input.tenantId, 'tenantId'), text(input.rootTaskId, 'rootTaskId')]);
    const e = r.rows[0];
    return { halted: Boolean(e && e.event === 'objective_halted'), reason: e ? (e.detail && e.detail.reason) || null : null, at: e ? e.at : null };
  }
  /**
   * Operator intervention: halt / resume / escalate one objective. A tenant-bound, trusted-policy-authorized actor is required (same
   * authority as admission, default-deny); every control is idempotent by `controlKey`. Halt stops new dispatch, retry and claims; it never
   * cancels running work. Escalate terminates the objective (children first) as `escalated: operator_escalated`.
   */
  async function controlObjective(input = {}) {
    const action = text(input.action, 'action');
    // An authorized HALT is an emergency stop: it only ever stops work, so it stays available while the progression/admission flags are off
    // (MAX-P0-006 review B1). Tenant binding, the trusted operator authorization, the idempotent durable event and the root lock below are
    // unchanged. Resume and escalate can restart or terminate work and keep the flag requirement.
    if (action !== 'halt') requireProgressionFlags();
    const tenantId = text(input.tenantId, 'tenantId'); const rootTaskId = text(input.rootTaskId, 'rootTaskId');
    const controlKey = text(input.controlKey, 'controlKey').slice(0, 128);
    if (!['halt', 'resume', 'escalate'].includes(action)) throw error('objective_control_invalid', 'Unknown control action.');
    if (!input.actor || !input.actor.id || String(input.actor.authorizedTenantId) !== tenantId) throw error('objective_admission_unauthorized', 'A tenant-bound operator is required.');
    const reason = String(input.reason || action).slice(0, 200);
    return familyTx(async (db) => {
      await trustedAuthorization(db, input.actor, tenantId);
      const fam = await enterFamily(db, tenantId, rootTaskId);
      if (!fam || String(fam.rootId) !== rootTaskId) throw error('objective_family_inconsistent', 'Controls apply to an objective root.');
      const names = { halt: 'objective_halted', resume: 'objective_resumed', escalate: 'objective_operator_escalated' };
      const seen = (await db.query(`SELECT 1 FROM max_durable_execution_task_events WHERE tenant_id=$1 AND task_id=$2 AND event=$3 AND detail->>'controlKey'=$4`, [tenantId, rootTaskId, names[action], controlKey])).rows[0];
      if (seen) return { applied: false, replay: true, action };
      if (TERMINAL_STATES.includes(fam.root.state)) throw error('durable_task_state_conflict', 'The objective is terminal.');
      const detail = { controlKey, reason, actorId: String(input.actor.id) };
      if (action === 'escalate') await terminateObjective(db, fam, { to: STATES.ESCALATED, reason: 'operator_escalated', eventName: names.escalate, detail });
      else await event(db, fam.root, names[action], fam.root.state, fam.root.state, detail);
      return { applied: true, replay: false, action };
    });
  }
  /**
   * The driver's own SAFETY escalation of a non-owned child (a governance denial, exhausted refused verifications or refreshes). It can only
   * stop work, never start or complete it, so it needs no operator; reasons are a closed list and every use is an event.
   */
  const GOVERNANCE_ESCALATIONS = Object.freeze(['governance_denied', 'verification_refused_exhausted', 'verifier_refresh_exhausted', 'retry_not_permitted']);
  async function escalateObjectiveTask(input = {}) {
    requireProgressionFlags();
    const tenantId = text(input.tenantId, 'tenantId'); const taskId = text(input.taskId, 'taskId'); const reason = text(input.reason, 'reason');
    if (!GOVERNANCE_ESCALATIONS.includes(reason)) throw error('objective_control_invalid', 'Unknown governance escalation reason.');
    return familyTx(async (db) => {
      const fam = await enterFamily(db, tenantId, taskId);
      if (!fam || String(fam.rootId) === taskId) throw error('objective_family_inconsistent', 'Governance escalation applies to an objective step.');
      const task = rowOf(fam, taskId);
      if (!task || ![STATES.AWAITING_VERIFICATION, STATES.RECOVERY_REQUIRED, STATES.QUEUED, STATES.BLOCKED_DEPENDENCY].includes(task.state)) return { escalated: false, state: task && task.state };
      const r = await db.query(`UPDATE max_durable_execution_tasks SET state='escalated', recovery_reason=$3, escalation_reason=$3, ownership_token=NULL, lease_expires_at=NULL, updated_at=clock_timestamp()
        WHERE id=$1 AND tenant_id=$2 RETURNING *`, [taskId, tenantId, reason]);
      await event(db, r.rows[0], 'objective_governance_escalated', task.state, STATES.ESCALATED, { reason, ...(input.detail ? { detail: json(input.detail, {}) } : {}) });
      Object.assign(task, r.rows[0]);
      await settle(db, fam, { mode: 'safety', origin: taskId });
      return { escalated: true, state: STATES.ESCALATED };
    });
  }

  /**
   * MAX-P0-005 Package E: the Max objective driver records every decision it takes as an append-only task event. Closed event names,
   * objective-scoped tasks of this tenant only, bounded detail, one insert (no row lock, no state change); a repeated `dedupeKey` is a no-op.
   */
  const DRIVER_EVENTS = Object.freeze(['objective_driver_decision', 'objective_driver_alert', 'objective_driver_backoff']);
  async function recordDriverEvent(input = {}) {
    const tenantId = text(input.tenantId, 'tenantId'); const taskId = text(input.taskId, 'taskId'); const name = text(input.event, 'event');
    if (!DRIVER_EVENTS.includes(name)) throw error('durable_task_invalid', 'Unknown driver event.');
    const detail = json(input.detail, {}); const encoded = JSON.stringify(detail);
    if (encoded.length > 2048) throw error('durable_task_invalid', 'Driver event detail is too large.');
    const dedupeKey = input.dedupeKey == null ? null : text(input.dedupeKey, 'dedupeKey').slice(0, 160);
    await assertSchema(pool);
    const r = await pool.query(`INSERT INTO max_durable_execution_task_events(task_id,tenant_id,fence_epoch,event,detail)
      SELECT t.id, t.tenant_id, t.fence_epoch, $3, $4::jsonb FROM max_durable_execution_tasks t
       WHERE t.tenant_id=$1 AND t.id=$2 AND t.execution_scope->>'kind'='objective_orchestration'
         AND ($5::text IS NULL OR NOT EXISTS (SELECT 1 FROM max_durable_execution_task_events e WHERE e.tenant_id=t.tenant_id AND e.task_id=t.id AND e.event=$3 AND e.detail->>'dedupeKey'=$5))
      RETURNING id`, [tenantId, taskId, name, JSON.stringify({ ...detail, ...(dedupeKey ? { dedupeKey } : {}) }), dedupeKey]);
    return { recorded: Boolean(r.rows[0]) };
  }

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
  /**
   * Verify one persisted admission end to end against authoritative rows
   * (PR-B2-R1, F-07): the event, the plan, the contract, every child row, the
   * dependency edges, every delegation binding, the context snapshot and the
   * recorded selection explanation must agree. A forged or partially persisted
   * event is never replayed as an acceptance.
   */
  async function verifyAdmittedPlan(db, tenantId, root, contract, detail) {
    const C = require('../../packages/max/objectiveOrchestration/ObjectiveContract');
    const P = require('../../packages/max/objectiveOrchestration/ObjectivePlan');
    const X = require('../../packages/max/objectiveOrchestration/ObjectiveContextAssembler');
    const S = require('../../packages/max/objectiveOrchestration/SpecialistSelection');
    const bad = (problem) => { throw error('objective_plan_inconsistent', `The persisted objective plan is inconsistent: ${problem}.`, { problem }); };
    const plain = (v) => v && typeof v === 'object' && !Array.isArray(v);
    if (!plain(detail)) bad('event_shape');
    const objectiveId = String(root.objective_id); const rootTaskId = String(root.id);
    let plan;
    try { plan = P.reconstructObjectivePlan(detail.plan, contract, { tenantId, objectiveId }); } catch (_) { bad('plan_invalid'); }
    if (plan.fingerprint !== detail.planFingerprint || detail.planIdentity !== detail.planFingerprint) bad('plan_fingerprint');
    if (C.fingerprint(contract) !== detail.contractFingerprint) bad('contract_fingerprint');
    if (typeof detail.contextFingerprint !== 'string' || !detail.contextFingerprint) bad('context_fingerprint_missing');
    if (!plain(detail.authorization) || detail.authorization.verified !== true || typeof detail.authorization.policy !== 'string') bad('authorization_unverified');
    const derived = P.reconstructChildTaskInputs({ plan: detail.plan, contract, tenantId, objectiveId, rootTaskId });
    const allRows = (await db.query('SELECT * FROM max_durable_execution_tasks WHERE tenant_id=$1 AND parent_task_id=$2 ORDER BY logical_key', [tenantId, rootTaskId])).rows;
    const packageC = await hasPackageC(db, pool);
    const sups = packageC ? (await db.query('SELECT * FROM max_p005_objective_supersessions WHERE tenant_id=$1 AND root_task_id=$2 ORDER BY step_id, ordinal', [tenantId, rootTaskId])).rows : [];
    const replacementIds = new Set(sups.map((x) => String(x.replacement_task_id)));
    // Correction children are NOT merely excluded: they are validated independently below.
    const sketchMode = root.immutable_input && root.immutable_input.sketchObjectiveMode;
    const turnRows = sketchMode ? (await db.query('SELECT * FROM sketch_objective_turns WHERE tenant_id=$1 AND root_task_id=$2 ORDER BY ordinal', [tenantId,rootTaskId])).rows : [];
    const turnIds = new Set(turnRows.map((t) => String(t.child_task_id)));
    if (sketchMode) {
      const B = require('../../packages/max/sketch/StageBTurn');
      let policy;
      try { policy = B.validateSketchTurnPolicyV1(sketchMode); } catch (_) { bad('sketch_mode_invalid'); }
      const window = (await db.query('SELECT * FROM sketch_objective_turn_windows WHERE tenant_id=$1 AND root_task_id=$2', [tenantId,rootTaskId])).rows[0];
      if (!window || window.policy_hash !== B.fingerprint(policy) || window.objective_id !== objectiveId) bad('sketch_window');
      if (turnRows.length > policy.maxTurns || turnIds.size !== turnRows.length) bad('sketch_turn_count');
      for (let i=0;i<turnRows.length;i++) {
        const t=turnRows[i];
        if (Number(t.ordinal)!==i+1 || t.objective_id!==objectiveId || t.tenant_id!==tenantId) bad('sketch_turn_ordinal');
        const task=allRows.find((r)=>String(r.id)===String(t.child_task_id));
        const delegation=(await db.query('SELECT * FROM specialist_delegations WHERE tenant_id=$1 AND id=$2',[tenantId,t.delegation_id])).rows[0];
        const identity=(await db.query('SELECT * FROM sketch_cer_admission_identities WHERE tenant_id=$1 AND logical_request_key=$2',[tenantId,t.logical_request_key])).rows[0];
        const snap=identity && (await db.query('SELECT snapshot FROM sketch_admission_context_snapshots WHERE tenant_id=$1 AND snapshot_hash=$2',[tenantId,identity.snapshot_hash])).rows[0];
        if (!task || !delegation || !identity || !snap || identity.cer_id!==t.cer_id || identity.admission_fingerprint!==t.admission_fingerprint
          || task.specialist!=='sketch' || task.execution_scope?.sketchTurn!==true || task.immutable_input?.executionFingerprint!==t.execution_fingerprint
          || task.immutable_input?.delegationId!==String(t.delegation_id) || task.immutable_input?.snapshotHash!==t.snapshot_hash
          || String(task.parent_task_id)!==rootTaskId || String(task.objective_id)!==objectiveId
          || delegation.specialist!=='sketch' || delegation.capability!==t.capability || delegation.authority!==t.authority
          || delegation.business_context?.objectiveStep?.rootTaskId!==rootTaskId) bad('sketch_turn_binding');
        try { B.validateSketchObjectiveTurnV1(t,snap.snapshot); } catch (_) { bad('sketch_turn_integrity'); }
        const admitted=(await db.query("SELECT count(*)::int AS n FROM sketch_objective_turn_events WHERE tenant_id=$1 AND logical_request_key=$2 AND event_type='admitted'",[tenantId,t.logical_request_key])).rows[0].n;
        if (admitted!==1) bad('sketch_turn_event');
      }
    }
    const rows = allRows.filter((r) => !replacementIds.has(String(r.id)) && !turnIds.has(String(r.id)));
    if (allRows.some((r) => r.immutable_input && r.immutable_input.correction !== undefined && !replacementIds.has(String(r.id)))) bad('correction_without_supersession');
    if (!Array.isArray(detail.children) || !Array.isArray(detail.childTaskIds) || rows.length !== derived.length
      || detail.children.length !== derived.length || detail.childTaskIds.length !== derived.length) bad('child_count');
    if (JSON.stringify([...detail.childTaskIds].map(String).sort()) !== JSON.stringify(rows.map((r) => String(r.id)).sort())) bad('child_ids');
    const byKey = new Map(rows.map((r) => [r.logical_key, r]));
    const expectedDelegations = [];
    for (const child of derived) {
      const row = byKey.get(child.logicalKey);
      if (!row) bad('child_missing');
      const stepId = child.executionScope.stepId;
      const listed = detail.children.find((c) => c && c.logicalKey === child.logicalKey && c.stepId === stepId);
      if (!listed || String(listed.taskId) !== String(row.id)) bad('child_event_mismatch');
      if (row.specialist !== child.specialist || row.mission_id !== null || String(row.objective_id) !== objectiveId
        || String(row.parent_task_id) !== rootTaskId) bad('child_binding');
      if (C.canonical(row.execution_scope) !== C.canonical(child.executionScope)) bad('child_scope');
      const input = row.immutable_input || {};
      for (const key of ['planFingerprint', 'contractFingerprint', 'planRevision', 'stepId', 'kind', 'capability', 'authority', 'provider']) {
        if (C.canonical(input[key]) !== C.canonical(child.immutableInput[key])) bad(`child_input_${key}`);
      }
      if (input.contextFingerprint !== detail.contextFingerprint || !plain(input.contextSnapshot) || input.contextSnapshot.fingerprint !== detail.contextFingerprint) bad('child_context');
      try { X.verifyContextResult({ status: 'sufficient', admissible: true, snapshot: input.contextSnapshot }, { tenantId, objectiveId, rootTaskId, contract }); } catch (_) { bad('child_context_integrity'); }
      const isVerifier = child.executionScope.role === P.VERIFIER_SCOPE_ROLE;
      const want = isVerifier ? null : deterministicUuid('objective-step-delegation:v1', tenantId, rootTaskId, String(plan.revision), stepId);
      if ((input.delegationId || null) !== want || String((listed.delegationId || null)) !== String(want)) bad('child_delegation_binding');
      if (want) expectedDelegations.push({ id: want, child, stepId });
      const accepted = (await db.query("SELECT detail FROM max_durable_execution_task_events WHERE tenant_id=$1 AND task_id=$2 AND event='accepted' ORDER BY id LIMIT 1", [tenantId, row.id])).rows[0];
      const selection = accepted && accepted.detail && accepted.detail.selection;
      if (!plain(selection) || accepted.detail.planIdentity !== detail.planIdentity) bad('child_acceptance_event');
      if (isVerifier) { if (selection.internal !== true) bad('child_selection'); }
      else {
        const rederived = S.selectSpecialist({ tenantId, objectiveId, contract, capability: child.executionScope.capability, authority: child.immutableInput.authority, provider: child.immutableInput.provider });
        if (rederived.decision !== 'selected' || selection.fingerprint !== rederived.fingerprint || rederived.selection.specialist !== child.specialist) bad('child_selection');
      }
    }
    const edgeRows = (await db.query(`SELECT t.logical_key AS task, d.logical_key AS depends FROM max_durable_execution_task_dependencies e
      JOIN max_durable_execution_tasks t ON t.id=e.task_id AND t.tenant_id=e.tenant_id JOIN max_durable_execution_tasks d ON d.id=e.depends_on_task_id AND d.tenant_id=e.tenant_id
      WHERE e.tenant_id=$1 AND t.parent_task_id=$2 AND NOT (t.id = ANY($3::uuid[]))`, [tenantId, rootTaskId, [...replacementIds]])).rows;
    const wantEdges = derived.flatMap((c) => c.dependencyRefs.map((r) => `${c.logicalKey}>${r.logicalKey}`)).sort();
    if (JSON.stringify(edgeRows.map((e) => `${e.task}>${e.depends}`).sort()) !== JSON.stringify(wantEdges)) bad('dependency_edges');
    if (expectedDelegations.length) {
      const found = (await db.query(`SELECT id, specialist, capability, authority, status, business_context FROM specialist_delegations
        WHERE tenant_id=$1 AND id = ANY($2::uuid[])`, [tenantId, expectedDelegations.map((d) => d.id)])).rows;
      for (const want of expectedDelegations) {
        const d = found.find((x) => x.id === want.id);
        const marker = d && d.business_context && d.business_context.objectiveStep;
        if (!d || d.specialist !== want.child.specialist || d.capability !== want.child.executionScope.capability || d.authority !== want.child.immutableInput.authority
          || !marker || marker.rootTaskId !== rootTaskId || marker.stepId !== want.stepId || marker.planIdentity !== detail.planIdentity || marker.taskLogicalKey !== want.child.logicalKey) bad('delegation_binding');
      }
    }
    if (packageC) {
      const optional = (await db.query(`SELECT 1 FROM max_p005_objective_edge_requirements q JOIN max_durable_execution_tasks t ON t.id=q.task_id AND t.tenant_id=q.tenant_id
        WHERE q.tenant_id=$1 AND t.parent_task_id=$2 AND q.requirement='optional' AND NOT (t.id = ANY($3::uuid[])) LIMIT 1`, [tenantId, rootTaskId, [...replacementIds]])).rows[0];
      // The reviewed plan schema expresses only required edges; an optional edge on an admitted plan edge is not part of the plan.
      if (optional) bad('edge_requirement');
      await verifyCorrections(db, tenantId, root, contract, detail, derived, rows, allRows.filter((r) => replacementIds.has(String(r.id))), sups, bad);
    }
    return plan;
  }

  /**
   * Package C: every correction child is validated independently against the admitted head of its step: complete
   * immutable binding, same root and tenant, linear acyclic chain with contiguous ordinals, deterministic identity,
   * unchanged authority/scope/specialist/edges/budget, and explicit active and lifetime child limits (the verifier included).
   */
  async function verifyCorrections(db, tenantId, root, contract, detail, derived, planRows, correctionRows, sups, bad) {
    const C = require('../../packages/max/objectiveOrchestration/ObjectiveContract');
    const S = require('../../packages/max/objectiveOrchestration/SpecialistSelection');
    const rootTaskId = String(root.id); const objectiveId = String(root.objective_id);
    // C-R2 F-1: maxChildren bounds ACTIVE (non-terminal) children only. The lifetime bound is maxSteps + maxReplans (verifier
    // included) and corrections are bounded by maxReplans; historical child counts are never compared with maxChildren.
    const everyChild = [...planRows, ...correctionRows];
    if (everyChild.length > Number(contract.plan.maxSteps) + Number(contract.plan.maxReplans)) bad('child_lifetime_limit');
    if (correctionRows.length > Number(contract.plan.maxReplans)) bad('correction_replan_limit');
    if (everyChild.filter((r) => !TERMINAL_STATES.includes(r.state)).length > Number(contract.plan.maxChildren)) bad('child_active_limit');
    if (planRows.length !== derived.length) bad('child_active_count');
    const byId = new Map([...planRows, ...correctionRows].map((r) => [String(r.id), r]));
    const headByStep = new Map(planRows.map((r) => [r.execution_scope.stepId, r]));
    const edgesOf = async (id) => (await db.query('SELECT depends_on_task_id::text AS d FROM max_durable_execution_task_dependencies WHERE tenant_id=$1 AND task_id=$2 ORDER BY 1', [tenantId, id])).rows.map((x) => x.d);
    const reqsOf = async (id) => (await db.query('SELECT depends_on_task_id::text AS d, requirement FROM max_p005_objective_edge_requirements WHERE tenant_id=$1 AND task_id=$2 ORDER BY 1', [tenantId, id])).rows;
    const seen = new Set();
    const byStep = new Map();
    for (const sp of sups) { if (!byStep.has(sp.step_id)) byStep.set(sp.step_id, []); byStep.get(sp.step_id).push(sp); }
    for (const [stepId, chain] of byStep) {
      const head = headByStep.get(stepId);
      if (!head) bad('correction_step_unknown');
      let prev = head; let n = 0;
      for (const sp of chain.sort((a, b) => Number(a.ordinal) - Number(b.ordinal))) {
        n += 1;
        const rep = byId.get(String(sp.replacement_task_id));
        if (String(sp.root_task_id) !== rootTaskId || Number(sp.ordinal) !== n || String(sp.superseded_task_id) !== String(prev.id) || !rep || seen.has(String(rep.id))) bad('correction_chain');
        seen.add(String(rep.id));
        if (prev.state !== 'failed') bad('correction_superseded_not_failed');
        if (n > Math.min(PC.MAX_CORRECTIONS_PER_STEP, Number(contract.plan.maxRetries))) bad('correction_limit');
        if (rep.logical_key !== PC.correctionIdentity({ originalLogicalKey: head.logical_key, ordinal: n }).logicalKey) bad('correction_identity');
        if (rep.specialist !== head.specialist || rep.mission_id !== null || String(rep.objective_id) !== objectiveId || String(rep.parent_task_id) !== rootTaskId) bad('correction_binding');
        if (C.canonical(rep.execution_scope) !== C.canonical(head.execution_scope)) bad('correction_scope');
        if (String(rep.deadline_at && new Date(rep.deadline_at).toISOString()) !== String(head.deadline_at && new Date(head.deadline_at).toISOString()) || Number(rep.retry_budget) !== Number(head.retry_budget)) bad('correction_budget');
        const hi = head.immutable_input || {}; const ri = rep.immutable_input || {};
        const IGN = new Set(['delegationId', 'delegationFingerprint', 'correction']);
        const keys = new Set([...Object.keys(hi), ...Object.keys(ri)].filter((k) => !IGN.has(k)));
        for (const k of keys) if (C.canonical(hi[k]) !== C.canonical(ri[k])) bad(`correction_input_${k}`);
        const marker = ri.correction;
        if (!marker || Number(marker.ordinal) !== n || String(marker.supersedesTaskId) !== String(prev.id) || marker.supersedesLogicalKey !== prev.logical_key
          || String(marker.rootTaskId) !== rootTaskId || marker.planIdentity !== detail.planIdentity) bad('correction_marker');
        const isVerifier = head.execution_scope.role === 'verifier';
        const wantDelegation = isVerifier ? null : PC.correctionDelegationId({ deterministicUuid, tenantId, rootTaskId, planRevision: detail.revision, stepId, ordinal: n });
        if ((ri.delegationId || null) !== wantDelegation) bad('correction_delegation_binding');
        if (wantDelegation) {
          const d = (await db.query('SELECT specialist, capability, authority, business_context FROM specialist_delegations WHERE tenant_id=$1 AND id=$2', [tenantId, wantDelegation])).rows[0];
          const m = d && d.business_context && d.business_context.objectiveStep;
          if (!d || d.specialist !== head.specialist || d.capability !== head.execution_scope.capability || d.authority !== hi.authority
            || !m || m.rootTaskId !== rootTaskId || m.stepId !== stepId || m.planIdentity !== detail.planIdentity || m.taskLogicalKey !== rep.logical_key) bad('correction_delegation');
        }
        if (JSON.stringify(await edgesOf(rep.id)) !== JSON.stringify(await edgesOf(head.id))) bad('correction_edges');
        if (JSON.stringify(await reqsOf(rep.id)) !== JSON.stringify(await reqsOf(head.id).then((x) => x))) bad('correction_edge_requirements');
        const accepted = (await db.query("SELECT detail FROM max_durable_execution_task_events WHERE tenant_id=$1 AND task_id=$2 AND event='accepted' ORDER BY id LIMIT 1", [tenantId, rep.id])).rows[0];
        const selection = accepted && accepted.detail && accepted.detail.selection;
        if (!selection || accepted.detail.planIdentity !== detail.planIdentity) bad('correction_acceptance_event');
        if (isVerifier) { if (selection.internal !== true) bad('correction_selection'); }
        else {
          const again = S.selectSpecialist({ tenantId, objectiveId, contract, capability: head.execution_scope.capability, authority: hi.authority, provider: hi.provider });
          if (again.decision !== 'selected' || selection.fingerprint !== again.fingerprint || again.selection.specialist !== head.specialist) bad('correction_selection');
        }
        prev = rep;
      }
    }
    if (seen.size !== correctionRows.length) bad('correction_orphan');
  }

  async function readRootForVerification(db, tenantId, taskId) {
    const root = (await db.query('SELECT * FROM max_durable_execution_tasks WHERE id=$1 AND tenant_id=$2', [taskId, tenantId])).rows[0];
    if (!root) throw error('objective_plan_inconsistent', 'The objective root of an admitted plan is missing.', { problem: 'root_missing' });
    const scope = root.execution_scope || {};
    if (root.mission_id !== null || !root.objective_id || root.specialist !== 'max_objective' || scope.kind !== 'objective_orchestration' || scope.role !== 'root') {
      throw error('objective_plan_inconsistent', 'The root of an admitted plan is not a canonical objective root.', { problem: 'root_shape' });
    }
    let contract;
    try { contract = require('../../packages/max/objectiveOrchestration/ObjectiveContract').validateObjectiveContract(root.immutable_input && root.immutable_input.contract, { allowExpired: true }); }
    catch (cause) { throw error('objective_plan_inconsistent', 'The persisted root contract failed validation.', { problem: 'root_contract', cause }); }
    return { root, contract };
  }

  async function getObjectivePlan(input = {}) {
    await assertSchema(pool);
    const tenantId = text(input.tenantId, 'tenantId'); const taskId = text(input.rootTaskId, 'rootTaskId');
    const r = await pool.query(`SELECT detail, at FROM max_durable_execution_task_events
      WHERE tenant_id=$1 AND task_id=$2 AND event='objective_plan_admitted' ORDER BY id`, [tenantId, taskId]);
    if (r.rows.length > 1) throw error('objective_plan_schema_invalid', 'More than one admitted plan exists for this root.');
    if (!r.rows[0]) return null;
    // A replay is only as trustworthy as the rows behind it: verify before returning.
    const { root, contract } = await readRootForVerification(pool, tenantId, taskId);
    await verifyAdmittedPlan(pool, tenantId, root, contract, r.rows[0].detail);
    return { ...r.rows[0].detail, admittedAt: iso(r.rows[0].at) };
  }

  async function recordObjectiveIntervention(input = {}) {
    rejectUnknownKeys(input, PLAN_INTERVENTION_INPUT_KEYS, 'recordObjectiveIntervention');
    requireFlags();
    const tenantId = text(input.tenantId, 'tenantId'); const taskId = text(input.rootTaskId, 'rootTaskId');
    const reason = text(input.reason, 'reason'); const identity = text(input.interventionIdentity, 'interventionIdentity');
    // A foreign, malformed or anonymous actor is refused before any connection is taken; the trusted policy is still re-derived below.
    if (!input.actor || !input.actor.id || String(input.actor.authorizedTenantId) !== tenantId) {
      throw error('objective_admission_unauthorized', 'A tenant-bound actor is required to record an objective intervention.');
    }
    const P = require('../../packages/max/objectiveOrchestration/ObjectivePlan');
    try {
      return await tx(async (db) => {
        await assertObjectivePlanInvariant(db);
        await trustedAuthorization(db, input.actor, tenantId);
        const root = await lockTask(db, tenantId, taskId);
        if (!root) throw error('durable_task_not_found', 'Objective root not found.');
        if (root.state !== STATES.QUEUED || root.mission_id !== null || !root.objective_id
          || root.specialist !== 'max_objective' || !root.execution_scope || root.execution_scope.role !== 'root') {
          throw error('objective_intervention_invalid', 'Interventions require an unowned queued canonical root.');
        }
        const admitted = await db.query(`SELECT 1 FROM max_durable_execution_task_events
          WHERE tenant_id=$1 AND task_id=$2 AND event='objective_plan_admitted'`, [tenantId, taskId]);
        if (admitted.rows[0]) throw error('objective_plan_already_admitted', 'A successful admission cannot receive a stale refusal.');
        let limits;
        try { limits = P.planningLimits(require('../../packages/max/objectiveOrchestration/ObjectiveContract').validateObjectiveContract(root.immutable_input && root.immutable_input.contract, { allowExpired: true })); }
        catch (cause) { throw error('objective_plan_root_invalid', 'The persisted root contract failed validation.', { cause }); }
        const count = await db.query(`SELECT count(*)::int AS n FROM max_durable_execution_task_events
          WHERE tenant_id=$1 AND task_id=$2 AND event='objective_intervention'`, [tenantId, taskId]);
        const existing = await db.query(`SELECT id, at FROM max_durable_execution_task_events
          WHERE tenant_id=$1 AND task_id=$2 AND event='objective_intervention' AND detail->>'interventionIdentity'=$3`, [tenantId, taskId, identity]);
        if (existing.rows[0]) return { recorded: false, replay: true, event: existing.rows[0] };
        if (count.rows[0].n >= limits.maxRefusals) throw error('planning_attempts_exhausted', 'Objective refusal limit is exhausted.');
        const inserted = await db.query(`INSERT INTO max_durable_execution_task_events(task_id,tenant_id,fence_epoch,event,detail)
          VALUES($1,$2,$3,'objective_intervention',$4::jsonb) RETURNING id, at`, [taskId, tenantId, root.fence_epoch,
          JSON.stringify({ interventionIdentity: identity, reason, ...(input.detail || {}) })]);
        return { recorded: true, replay: false, event: inserted.rows[0] };
      });
    } catch (err) { throw classifyFailure(err); }
  }

  /**
   * MAX-P0-005 Package B2: admit the one revision-one plan of an objective root.
   *
   * One transaction. Everything that decides admission is re-derived HERE, under
   * the root and objective row locks, from authoritative rows and the database
   * clock; nothing the caller asserts is trusted:
   *  - the flags, the schema invariants, and the trusted authorization decision
   *    (resolved from the policy module, never accepted from the caller);
   *  - the locked canonical root and its persisted contract, the locked and
   *    active objective of the same tenant, and the refusal budget;
   *  - the context snapshot, assembled from the locked rows and a READ ONLY
   *    evidence retrieval, which the offered plan must match;
   *  - the specialist selection explanation for every child.
   * It then inserts the children (with the immutable context snapshot), their
   * dependency edges, one authorized delegation per specialist step and the
   * append-only `objective_plan_admitted` root event. Nothing is claimed,
   * started or executed, and the root row is never changed.
   */
  async function admitObjectivePlan(input = {}) {
    rejectUnknownKeys(input, PLAN_ADMISSION_INPUT_KEYS, 'admitObjectivePlan');
    requireFlags();
    const tenantId = text(input.tenantId, 'tenantId'); const rootTaskId = text(input.rootTaskId, 'rootTaskId');
    const actor = input.actor;
    if (!actor || !actor.id || String(actor.authorizedTenantId) !== tenantId) {
      throw error('objective_admission_unauthorized', 'A tenant-bound actor is required to admit an objective plan.');
    }
    const evidenceNeeds = input.evidenceNeeds === undefined ? { domains: [], minItems: 0 } : input.evidenceNeeds;
    const C = require('../../packages/max/objectiveOrchestration/ObjectiveContract');
    const P = require('../../packages/max/objectiveOrchestration/ObjectivePlan');
    const X = require('../../packages/max/objectiveOrchestration/ObjectiveContextAssembler');
    const S = require('../../packages/max/objectiveOrchestration/SpecialistSelection');
    const { assembleAuthoritativeContext, CONTEXT_STEP } = require('./objectiveAdmissionContext');
    try {
      return await tx(async (db) => {
        await assertObjectivePlanInvariant(db);
        const authorization = await trustedAuthorization(db, actor, tenantId);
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
          // Truthful replay: the persisted acceptance stays authoritative even after the contract deadline,
          // and consumes no planning attempt. It is verified against the rows behind it before it is returned.
          const detail = stored.rows[0].detail;
          await verifyAdmittedPlan(db, tenantId, root, contract, detail);
          let offered;
          try { offered = P.reconstructObjectivePlan(input.plan, contract, { tenantId, objectiveId }); }
          catch (cause) { throw error('objective_plan_conflict', 'The offered plan is not the admitted plan.', { cause }); }
          if (offered.fingerprint !== detail.planFingerprint || contractFingerprint !== detail.contractFingerprint) {
            throw error('objective_plan_conflict', 'A different plan is already admitted for this objective root.');
          }
          return { admitted: true, replay: true, rootTaskId, planIdentity: detail.planIdentity, planFingerprint: detail.planFingerprint, children: detail.children };
        }
        if (root.state !== STATES.QUEUED || root.ownership_token !== null) {
          throw error('objective_plan_root_not_queued', 'Plans are admitted only onto an unowned queued root.');
        }
        // The authoritative objective, locked for the rest of the transaction: it cannot be cancelled underneath the admission.
        const objectiveRow = (await db.query(`SELECT id::text AS id, tenant_id, status, updated_at, context FROM operator_objectives
          WHERE id::text=$1 AND tenant_id=$2 FOR SHARE`, [objectiveId, tenantId])).rows[0];
        if (!objectiveRow) throw error('objective_admission_objective_unavailable', 'The objective of this root was not found for this tenant.');
        if (objectiveRow.status !== 'active') throw error('objective_admission_objective_not_active', 'The objective is not active; nothing was admitted.', { status: objectiveRow.status });
        // Durable planning budget (existing planningBudget/planningLimits, authoritative counters).
        const counters = (await db.query(`SELECT count(*) FILTER (WHERE event='objective_intervention')::int AS refusals,
            count(*) FILTER (WHERE event='objective_plan_admitted')::int AS attempts
          FROM max_durable_execution_task_events WHERE tenant_id=$1 AND task_id=$2`, [tenantId, rootTaskId])).rows[0];
        const budget = P.planningBudget(contract, { attempts: counters.attempts, refusals: counters.refusals }, 'initial');
        if (!budget.allowed) throw error('planning_attempts_exhausted', 'The planning budget of this objective is exhausted; nothing was admitted.', { reason: budget.reason });

        const now = (await db.query('SELECT clock_timestamp() AS now')).rows[0].now;
        const expected = { tenantId, objectiveId, rootTaskId, contract };
        const context = await assembleAuthoritativeContext({ db, tenantId, rootTaskId, objectiveId, contract: root.immutable_input.contract,
          objective: { id: objectiveRow.id, tenantId: objectiveRow.tenant_id, status: objectiveRow.status, updatedAt: objectiveRow.updated_at, context: objectiveRow.context },
          now, evidenceNeeds });
        if (!context.admissible) {
          const step = context.snapshot.steps.find((x) => x.stepId === CONTEXT_STEP) || { reasons: [] };
          throw error('objective_admission_context_insufficient', 'The authoritative context is insufficient; nothing was admitted.', { reasons: [...(step.reasons || [])].sort(), candidateStatus: step.candidateStatus || null });
        }
        X.assertAdmissible(context, expected);
        const planContext = X.stepPlanContext(context, CONTEXT_STEP, expected);

        // Fresh admission: server-side re-validation against the locked contract and the database clock.
        const derived = P.deriveChildTaskInputs({ plan: input.plan, contract, tenantId, objectiveId, rootTaskId, now });
        P.assertAdmissionValidated(derived);
        const validated = P.validateObjectivePlan(input.plan, contract, { now, tenantId, objectiveId });
        if (validated.contractFingerprint !== contractFingerprint) {
          throw error('objective_plan_conflict', 'The plan is bound to a different contract than the locked root.');
        }
        // The offered plan may only carry the evidence this transaction itself observed.
        const observe = validated.steps.find((x) => x.stepId === CONTEXT_STEP);
        const offeredEvidence = { evidenceRefs: observe && observe.input && observe.input.evidenceRefs, capturedAt: observe && observe.input && observe.input.capturedAt };
        if (C.canonical(offeredEvidence) !== C.canonical({ evidenceRefs: planContext.evidenceRefs, capturedAt: planContext.capturedAt })) {
          throw error('objective_plan_context_mismatch', 'The offered plan does not match the evidence observed under the admission lock.');
        }
        const planIdentity = validated.fingerprint;
        const contextFingerprint = context.snapshot.fingerprint;
        const { createDelegation, OBJECTIVE_ADMISSION } = require('../../packages/max/specialistDelegation');
        const { createPostgresStore } = require('../../packages/max/specialistDelegation/Store');
        const delegationStore = createPostgresStore(db);
        // Transaction-local capability for the delegation marker guard trigger: only this admission may create objective-step delegations.
        await db.query("SELECT set_config('max_p005.objective_admission', $1, true)", [rootTaskId]);
        const taskIdByKey = new Map(); const children = [];
        for (const child of derived) {
          const isVerifier = child.executionScope.role === P.VERIFIER_SCOPE_ROLE;
          const delegationId = isVerifier ? null : deterministicUuid('objective-step-delegation:v1', tenantId, rootTaskId, String(validated.revision), child.executionScope.stepId);
          const dependencyTaskIds = child.dependencyRefs.map((ref) => {
            const id = taskIdByKey.get(ref.logicalKey);
            if (!id) throw error('objective_plan_conflict', 'A step dependency was not admitted before its dependent.');
            return id;
          });
          let selection;
          if (isVerifier) selection = { internal: true, specialist: child.specialist };
          else {
            const picked = S.selectSpecialist({ tenantId, objectiveId, contract, capability: child.executionScope.capability, authority: child.immutableInput.authority, provider: child.immutableInput.provider });
            if (picked.decision !== 'selected' || picked.selection.specialist !== child.specialist) {
              throw error('objective_admission_no_eligible_specialist', 'No eligible specialist for an admitted step; nothing was admitted.', { stepId: child.executionScope.stepId, reason: picked.reason });
            }
            S.assertSelectionBinding(picked, { tenantId, objectiveId, contract, tenantPolicy: null });
            selection = { fingerprint: picked.fingerprint, decision: picked.decision, selection: picked.selection,
              constraintOrder: picked.explanation.constraintOrder, candidates: picked.explanation.candidates };
          }
          const accepted = await acceptOn(db, {
            ...child,
            immutableInput: { ...child.immutableInput, contextFingerprint, contextSnapshot: context.snapshot,
              ...(delegationId ? { delegationId,
                delegationFingerprint: requestFingerprint({ tenantId, rootTaskId, planIdentity, stepId: child.executionScope.stepId,
                  specialist: child.specialist, capability: child.executionScope.capability, authority: child.immutableInput.authority }) } : {}) },
            dependencyTaskIds,
            acceptedEventDetail: { ...child.acceptedEventDetail, rootTaskId, planIdentity, contextFingerprint, selection, ...(delegationId ? { delegationId } : {}) },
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
              }, { store: delegationStore, objectiveAdmission: OBJECTIVE_ADMISSION });
            } catch (cause) {
              // Only a delegation-policy refusal is a business refusal; a database failure stays an infrastructure failure.
              if (cause && cause.name === 'SpecialistDelegationError') throw error('objective_plan_delegation_refused', 'A step delegation was refused; the plan was not admitted.', { cause });
              // A row already holds this deterministic id (pre-planted outside the public API): a distinct, non-retryable conflict.
              if (cause && cause.code === '23505') throw error('objective_plan_delegation_conflict', 'A delegation with this admission identity already exists; the plan was not admitted.', { cause, stepId: child.executionScope.stepId });
              throw cause;
            }
          }
          children.push({ stepId: child.executionScope.stepId, taskId: accepted.task.id, logicalKey: child.logicalKey, delegationId });
        }
        await db.query(`INSERT INTO max_durable_execution_task_events(task_id,tenant_id,fence_epoch,event,detail)
          VALUES($1,$2,$3,'objective_plan_admitted',$4::jsonb)`, [rootTaskId, tenantId, root.fence_epoch, JSON.stringify({
          planIdentity, planFingerprint: validated.fingerprint, contractFingerprint, contextFingerprint, evidenceNeeds, revision: validated.revision, plan: validated,
          children, childTaskIds: children.map((c) => c.taskId), actor: { id: String(actor.id), tenantId },
          authorization,
        })]);
        return { admitted: true, replay: false, rootTaskId, planIdentity, planFingerprint: validated.fingerprint, children };
      });
    } catch (err) { throw classifyFailure(err); }
  }

  /** Sketch Stage B: one fixture-confined, non-claimable turn in this store's transaction. */
  async function admitSketchObjectiveTurn(input = {}) {
    if (!process.env.NODE_TEST_CONTEXT || input.fixtureOnly !== true
        || typeof options.sketchStageBFixtureAuthority !== 'function') {
      throw error('sketch_stage_b_authority_unavailable', 'Approved Sketch role, root and resource policy is unavailable.');
    }
    const tenantId = text(input.tenantId, 'tenantId');
    const rootTaskId = text(input.rootTaskId, 'rootTaskId');
    const logicalRequestKey = text(input.logicalRequestKey, 'logicalRequestKey');
    const actor = input.actor;
    if (!actor || !actor.id || String(actor.authorizedTenantId) !== tenantId) throw error('sketch_stage_b_unauthorized', 'Tenant-bound actor required.');
    const B = require('../../packages/max/sketch/StageBTurn');
    const A = require('../../packages/max/sketch/StageAContracts');
    const C = require('../../packages/max/objectiveOrchestration/ObjectiveContract');
    const { createDelegation, OBJECTIVE_ADMISSION } = require('../../packages/max/specialistDelegation');
    const { createPostgresStore } = require('../../packages/max/specialistDelegation/Store');
    return tx(async (db) => {
      await db.query("SET LOCAL lock_timeout = '5000ms'");
      const identity = (await db.query(`SELECT * FROM sketch_cer_admission_identities
        WHERE tenant_id=$1 AND logical_request_key=$2 FOR UPDATE`, [tenantId, logicalRequestKey])).rows[0];
      if (!identity || identity.state !== 'proposal_recorded' || identity.synthetic !== true)
        throw error('sketch_stage_b_stage_a_missing', 'A synthetic, recorded Stage A identity is required.');
      const saved = (await db.query(`SELECT * FROM sketch_admission_context_snapshots
        WHERE tenant_id=$1 AND snapshot_hash=$2`, [tenantId, identity.snapshot_hash])).rows[0];
      if (!saved) throw error('sketch_stage_b_snapshot_invalid', 'Admission snapshot is missing.');
      let snapshot;
      try { snapshot = A.validateSketchAdmissionContextSnapshotV1(saved.snapshot); }
      catch (cause) { throw error('sketch_stage_b_snapshot_invalid', 'Admission snapshot failed integrity validation.', { cause }); }
      const { canonicalHash: _hash, synthetic: _synthetic, ...fields } = snapshot;
      const proposal = A.createSketchAdmissionProposalV1(fields);
      if (snapshot.synthetic !== true || saved.synthetic !== true || snapshot.canonicalHash !== identity.snapshot_hash
          || proposal.admissionFingerprint !== identity.admission_fingerprint || identity.objective_id !== snapshot.objective.id
          || String(actor.id) !== snapshot.actor.id || snapshot.tenantId !== tenantId)
        throw error('sketch_stage_b_identity_conflict', 'Stage A identity and authoritative snapshot disagree.');
      const root = await lockTask(db, tenantId, rootTaskId);
      if (!root || !isObjectiveRoot(root) || root.specialist !== 'max_objective' || root.mission_id !== null
          || String(root.objective_id) !== snapshot.objective.id || !root.immutable_input?.sketchObjectiveMode)
        throw error('sketch_stage_b_root_invalid', 'Sketch turns require an explicitly opted-in canonical root.');
      const policy = B.validateSketchTurnPolicyV1(root.immutable_input.sketchObjectiveMode);
      const contract = C.validateObjectiveContract(root.immutable_input.contract, { allowExpired:true });
      if (Number(root.immutable_input.objectiveRevision) !== snapshot.objective.contractVersion)
        throw error('sketch_stage_b_objective_stale', 'Objective contract revision changed.');
      const plan = (await db.query(`SELECT detail FROM max_durable_execution_task_events
        WHERE tenant_id=$1 AND task_id=$2 AND event='objective_plan_admitted'`, [tenantId, rootTaskId])).rows;
      if (plan.length !== 1) throw error('sketch_stage_b_plan_missing', 'The root requires one immutable initial plan.');
      await verifyAdmittedPlan(db, tenantId, root, contract, plan[0].detail);
      const prior = (await db.query(`SELECT * FROM sketch_objective_turns
        WHERE tenant_id=$1 AND logical_request_key=$2`, [tenantId, logicalRequestKey])).rows[0];
      if (prior) {
        if (String(prior.root_task_id) !== rootTaskId || prior.cer_id !== identity.cer_id || prior.admission_fingerprint !== identity.admission_fingerprint)
          throw error('sketch_stage_b_replay_conflict', 'Turn identity was previously bound to another root or CER.');
        try { B.validateSketchObjectiveTurnV1(prior, snapshot); }
        catch (cause) { throw error('sketch_stage_b_replay_conflict', 'Persisted turn failed integrity validation.', { cause }); }
        const task = (await db.query('SELECT * FROM max_durable_execution_tasks WHERE tenant_id=$1 AND id=$2', [tenantId, prior.child_task_id])).rows[0];
        const delegation = (await db.query('SELECT * FROM specialist_delegations WHERE tenant_id=$1 AND id=$2', [tenantId, prior.delegation_id])).rows[0];
        if (!task || !delegation || task.immutable_input?.executionFingerprint !== prior.execution_fingerprint
            || task.immutable_input?.delegationId !== String(prior.delegation_id) || task.immutable_input?.snapshotHash !== snapshot.canonicalHash
            || delegation.specialist !== 'sketch' || delegation.capability !== prior.capability || delegation.authority !== prior.authority)
          throw error('sketch_stage_b_replay_conflict', 'Persisted task or delegation binding is inconsistent.');
        return { admitted:true, replay:true, executable:false, cerId:identity.cer_id, turnId:String(prior.turn_id), ordinal:prior.ordinal,
          taskId:String(prior.child_task_id), delegationId:String(prior.delegation_id), executionFingerprint:prior.execution_fingerprint };
      }
      const now=(await db.query('SELECT clock_timestamp() AS now')).rows[0].now;
      if (Date.parse(snapshot.limits.deadlineAt)>Date.parse(contract.deadlineAt)
          || Date.parse(snapshot.limits.deadlineAt)<=now.getTime())
        throw error('sketch_stage_b_deadline_invalid','The turn deadline exceeds or outlives the root contract.');
      if (TERMINAL.includes(root.state)) throw error('sketch_stage_b_root_terminal', 'A terminal root cannot admit turns.');
      const objective = (await db.query(`SELECT id::text,tenant_id,status,updated_at FROM operator_objectives
        WHERE id::text=$1 AND tenant_id=$2 FOR SHARE`, [snapshot.objective.id, tenantId])).rows[0];
      if (!objective || objective.status !== 'active') throw error('sketch_stage_b_objective_stale', 'Objective is unavailable or inactive.');
      const site = (await db.query(`SELECT * FROM sketch_sites WHERE tenant_id=$1 AND site_id=$2 FOR SHARE`,
        [tenantId, snapshot.target.siteId])).rows[0];
      if (!site || site.objective_id !== snapshot.objective.id
          || (options.sketchStageBRequireAuthoritativeGrants === true
            ? ![(site.current_revision_id||null),(site.approved_revision_id||null)].includes(snapshot.baseline.siteRevisionId)
            : (site.current_revision_id || null) !== snapshot.baseline.siteRevisionId))
        throw error('sketch_stage_b_revision_stale', 'Site or source revision changed.');
      if (snapshot.baseline.parentArtifactId) {
        const source = (await db.query(`SELECT a.artifact_id FROM sketch_artifacts a
          JOIN sketch_blob_refs b ON b.tenant_id=a.tenant_id AND b.blob_id=a.blob_id
          WHERE a.tenant_id=$1 AND a.site_id=$2 AND a.revision_id=$3 AND a.artifact_id=$4
            AND a.kind='source_bundle' AND b.sha256=$5 AND b.state='committed'`,
        [tenantId,snapshot.target.siteId,snapshot.baseline.siteRevisionId,snapshot.baseline.parentArtifactId,snapshot.baseline.contentHash])).rows[0];
        if (!source) throw error('sketch_stage_b_revision_stale', 'Parent source artifact is unavailable or changed.');
      }
      // Package 3's opt-in fixture exercises the same locked authority reads
      // that a separately approved production policy would require. Legacy
      // Package 2 fixtures remain synthetic and non-executing.
      const contextAuthority = options.sketchStageBRequireAuthoritativeGrants === true
        ? await require('../../packages/max/sketch/ContextAuthority').revalidateStageB({db,snapshot,actor}) : null;
      const grant = await options.sketchStageBFixtureAuthority({db,tenantId,actor,root,objective,site,snapshot,policy});
      if (!grant || grant.synthetic !== true || grant.authorized !== true || grant.role !== snapshot.actor.role
          || grant.budgetAuthorizationRef !== snapshot.limits.budgetAuthorizationRef
          || grant.siteId !== snapshot.target.siteId || grant.snapshotHash !== snapshot.canonicalHash
          || typeof grant.remainingChargeMicros !== 'string' || !/^(0|[1-9]\d*)$/.test(grant.remainingChargeMicros)
          || BigInt(grant.remainingChargeMicros)<BigInt(snapshot.limits.maximumChargeMicros)
          || !Number.isSafeInteger(grant.remainingProviderCalls)
          || grant.remainingProviderCalls<snapshot.limits.maximumProviderCalls)
        throw error('sketch_stage_b_unauthorized', 'Fixture role or resource authorization is missing.');
      if (contextAuthority && (contextAuthority.snapshot.canonicalHash!==snapshot.canonicalHash
          || BigInt(contextAuthority.remainingChargeMicros)<BigInt(snapshot.limits.maximumChargeMicros)
          || contextAuthority.remainingProviderCalls<snapshot.limits.maximumProviderCalls))
        throw error('sketch_stage_b_context_stale','Authoritative context or resource grant changed.');
      const window = (await db.query(`INSERT INTO sketch_objective_turn_windows
        (tenant_id,root_task_id,objective_id,mode,policy_hash,policy,state,synthetic)
        VALUES($1,$2,$3,'sketch_turns_v1',$4,$5::jsonb,'open',TRUE)
        ON CONFLICT(tenant_id,root_task_id) DO NOTHING RETURNING *`,
        [tenantId,rootTaskId,snapshot.objective.id,B.fingerprint(policy),JSON.stringify(policy)])).rows[0]
        || (await db.query('SELECT * FROM sketch_objective_turn_windows WHERE tenant_id=$1 AND root_task_id=$2', [tenantId,rootTaskId])).rows[0];
      if (!window || window.state !== 'open' || window.policy_hash !== B.fingerprint(policy))
        throw error('sketch_stage_b_window_closed', 'The creative turn window is not open.');
      const turns = (await db.query('SELECT count(*)::int AS n,coalesce(max(ordinal),0)::int AS ordinal FROM sketch_objective_turns WHERE tenant_id=$1 AND root_task_id=$2', [tenantId,rootTaskId])).rows[0];
      const active = (await db.query(`SELECT count(*)::int AS n FROM sketch_objective_turns t
        JOIN max_durable_execution_tasks d ON d.tenant_id=t.tenant_id AND d.id=t.child_task_id
        WHERE t.tenant_id=$1 AND t.root_task_id=$2 AND d.state NOT IN ('completed','failed','cancelled','escalated')`, [tenantId,rootTaskId])).rows[0].n;
      const children = (await db.query('SELECT count(*)::int AS n FROM max_durable_execution_tasks WHERE tenant_id=$1 AND parent_task_id=$2', [tenantId,rootTaskId])).rows[0].n;
      if (turns.n >= policy.maxTurns || active >= policy.maxActiveTurns || children >= contract.plan.maxChildren
          || children >= contract.plan.maxSteps + contract.plan.maxReplans)
        throw error('sketch_stage_b_limit', 'Approved root or turn limit reached.');
      const ordinal = turns.ordinal + 1;
      const turnId = deterministicUuid('sketch-objective-turn:v1',tenantId,identity.cer_id);
      const taskId = deterministicUuid('sketch-turn-task:v1',tenantId,rootTaskId,identity.cer_id);
      const delegationId = deterministicUuid('sketch-turn-delegation:v1',tenantId,rootTaskId,identity.cer_id);
      const request = B.createSketchTurnRequest(snapshot,{cerId:identity.cer_id,taskId,delegationId});
      const executionFingerprint = request.idempotency.requestFingerprint;
      const stepId = `sketch_turn_${ordinal}`;
      await db.query("SELECT set_config('max_p005.objective_admission', $1, true)", [rootTaskId]);
      await db.query("SELECT set_config('sketch_stage_b.admission', $1, true)", [rootTaskId]);
      const accepted = await acceptOn(db,{tenantId,objectiveId:snapshot.objective.id,missionId:null,parentTaskId:rootTaskId,
        taskId,logicalKey:`sketch:turn:${identity.cer_id}`,specialist:'sketch',
        executionScope:{kind:'objective_orchestration',role:'step',stepId,sketchTurn:true},
        immutableInput:{sketchTurn:true,cerId:identity.cer_id,snapshotHash:snapshot.canonicalHash,
          executionFingerprint,delegationId,finalizedRequest:request,authority:request.authority},
        dependencyRefs:[],dependencyTaskIds:[],deadlineAt:request.limits.deadlineAt,retryBudget:0,
        acceptedEventDetail:{admission:'sketch_turn',rootTaskId,cerId:identity.cer_id,executionFingerprint}});
      if (accepted.replay) throw error('sketch_stage_b_replay_conflict', 'An orphan turn task already exists.');
      const parked = (await db.query(`UPDATE max_durable_execution_tasks SET state='requested',updated_at=clock_timestamp()
        WHERE tenant_id=$1 AND id=$2 AND state='queued' RETURNING *`, [tenantId,taskId])).rows[0];
      if (!parked) throw error('sketch_stage_b_task_conflict', 'Turn task could not be parked.');
      await event(db,parked,'sketch_turn_parked','queued','requested',{rootTaskId,cerId:identity.cer_id});
      await createDelegation({id:delegationId,tenantId,authorizedTenantId:tenantId,specialist:'sketch',
        capability:request.capability,authority:request.authority,objective:`Objective ${snapshot.objective.id} Sketch turn ${ordinal}`,
        reason:'Non-executing Sketch turn; callable adapter remains disabled.',requestedBy:'max_objective',
        businessContext:{objectiveStep:{rootTaskId,stepId,planIdentity:plan[0].detail.planIdentity,taskLogicalKey:accepted.task.logicalKey}}},
      {store:createPostgresStore(db),objectiveAdmission:OBJECTIVE_ADMISSION});
      await db.query(`INSERT INTO sketch_objective_turns
        (tenant_id,root_task_id,logical_request_key,turn_id,ordinal,cer_id,objective_id,site_id,capability,authority,
          parent_revision_id,source_hash,snapshot_hash,admission_fingerprint,execution_fingerprint,child_task_id,delegation_id,finalized_request,synthetic)
        VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18::jsonb,TRUE)`,
        [tenantId,rootTaskId,logicalRequestKey,turnId,ordinal,identity.cer_id,snapshot.objective.id,snapshot.target.siteId,
          request.capability,request.authority,snapshot.baseline.siteRevisionId,snapshot.baseline.contentHash,
          snapshot.canonicalHash,identity.admission_fingerprint,executionFingerprint,taskId,delegationId,JSON.stringify(request)]);
      await db.query(`INSERT INTO sketch_objective_turn_events
        (tenant_id,logical_request_key,event_key,event_type,detail) VALUES($1,$2,$3,'admitted',$4::jsonb)`,
        [tenantId,logicalRequestKey,`admitted:${executionFingerprint}`,JSON.stringify({rootTaskId,turnId,ordinal,cerId:identity.cer_id,taskId,delegationId,executionFingerprint})]);
      return {admitted:true,replay:false,executable:false,cerId:identity.cer_id,turnId,ordinal,taskId,delegationId,executionFingerprint};
    });
  }

  async function closeSketchTurnWindow(input = {}) {
    if (!process.env.NODE_TEST_CONTEXT || input.fixtureOnly !== true) throw error('sketch_stage_b_authority_unavailable', 'Turn-window policy is unavailable.');
    const tenantId=text(input.tenantId,'tenantId'); const rootTaskId=text(input.rootTaskId,'rootTaskId');
    if (!input.actor?.id || String(input.actor.authorizedTenantId)!==tenantId) throw error('sketch_stage_b_unauthorized','Tenant-bound actor required.');
    return tx(async (db) => {
      const root=await lockTask(db,tenantId,rootTaskId);
      if (!root || !isObjectiveRoot(root) || !root.immutable_input?.sketchObjectiveMode) throw error('sketch_stage_b_root_invalid','Root unavailable.');
      if (options.sketchStageBRequireAuthoritativeGrants === true) {
        if (!input.siteId || !input.actor.role) throw error('sketch_role_unauthorized','Site and role are required.');
        const sites=(await db.query('SELECT DISTINCT site_id FROM sketch_objective_turns WHERE tenant_id=$1 AND root_task_id=$2',
          [tenantId,rootTaskId])).rows;
        if (sites.length!==1 || sites[0].site_id!==String(input.siteId))
          throw error('sketch_role_unauthorized','The creative window is not bound to this site.');
        await require('../../packages/max/sketch/ContextAuthority').authorizeSketchRole(db,{
          tenantId,siteId:String(input.siteId),objectiveId:String(root.objective_id),actorId:String(input.actor.id),
          actorRole:String(input.actor.role),operation:'creative_window_closure'});
      }
      const window=(await db.query('SELECT * FROM sketch_objective_turn_windows WHERE tenant_id=$1 AND root_task_id=$2 FOR UPDATE',[tenantId,rootTaskId])).rows[0];
      if (!window) throw error('sketch_stage_b_window_missing','Turn window unavailable.');
      if (window.state==='closed') return {state:'closed',replay:true};
      if (window.state==='open') {
        await db.query("UPDATE sketch_objective_turn_windows SET state='closing',updated_at=clock_timestamp() WHERE tenant_id=$1 AND root_task_id=$2",[tenantId,rootTaskId]);
        await db.query("INSERT INTO sketch_objective_window_events(tenant_id,root_task_id,event_type,detail) VALUES($1,$2,'closing',$3::jsonb)",
          [tenantId,rootTaskId,JSON.stringify({actorId:String(input.actor.id)})]);
        return {state:'closing',replay:false};
      }
      const unresolved=(await db.query(`SELECT count(*)::int AS n FROM sketch_objective_turns t
        JOIN max_durable_execution_tasks d ON d.tenant_id=t.tenant_id AND d.id=t.child_task_id
        WHERE t.tenant_id=$1 AND t.root_task_id=$2 AND (d.state<>'completed' OR NOT EXISTS
          (SELECT 1 FROM max_durable_execution_task_events e WHERE e.tenant_id=d.tenant_id AND e.task_id=d.id
             AND e.event='objective_verdict_applied' AND e.detail->>'outcome'='verified'))`,[tenantId,rootTaskId])).rows[0].n;
      if (unresolved) throw error('sketch_stage_b_turns_unresolved','Independent verification is required before closure.');
      await db.query("UPDATE sketch_objective_turn_windows SET state='closed',updated_at=clock_timestamp() WHERE tenant_id=$1 AND root_task_id=$2",[tenantId,rootTaskId]);
      await db.query("INSERT INTO sketch_objective_window_events(tenant_id,root_task_id,event_type,detail) VALUES($1,$2,'closed',$3::jsonb)",
        [tenantId,rootTaskId,JSON.stringify({actorId:String(input.actor.id)})]);
      return {state:'closed',replay:false};
    });
  }
  /** Isolated Package 5 bridge: authorize a parked turn for the existing driver.
   * No production caller can satisfy the test context and explicit fixture policy. */
  async function promoteSketchTurnFixture(input = {}) {
    if (!process.env.NODE_TEST_CONTEXT || input.fixtureOnly !== true
        || options.sketchStageBRequireAuthoritativeGrants !== true)
      throw error('sketch_executor_authority_unavailable','Sketch execution authority is unavailable.');
    const tenantId=text(input.tenantId,'tenantId'),rootTaskId=text(input.rootTaskId,'rootTaskId');
    const taskId=text(input.taskId,'taskId');
    if (!input.actor?.id || String(input.actor.authorizedTenantId)!==tenantId)
      throw error('sketch_executor_unauthorized','Tenant-bound actor required.');
    return tx(async db=>{
      const root=await lockTask(db,tenantId,rootTaskId);
      const task=await lockTask(db,tenantId,taskId);
      const turn=(await db.query(`SELECT * FROM sketch_objective_turns WHERE tenant_id=$1
        AND root_task_id=$2 AND child_task_id=$3`,[tenantId,rootTaskId,taskId])).rows[0];
      const window=(await db.query('SELECT state FROM sketch_objective_turn_windows WHERE tenant_id=$1 AND root_task_id=$2',
        [tenantId,rootTaskId])).rows[0];
      if (!root||!isObjectiveRoot(root)||!task||!turn||!turn.synthetic||task.specialist!=='sketch'
          ||window?.state!=='open'||TERMINAL.includes(root.state))
        throw error('sketch_executor_turn_invalid','Admitted turn is unavailable.');
      const saved=(await db.query(`SELECT snapshot FROM sketch_admission_context_snapshots
        WHERE tenant_id=$1 AND snapshot_hash=$2`,[tenantId,turn.snapshot_hash])).rows[0];
      if (!saved) throw error('sketch_executor_context_missing','Stage A snapshot is missing.');
      await require('../../packages/max/sketch/ContextAuthority').revalidateStageB({db,snapshot:saved.snapshot,actor:input.actor});
      require('../../packages/max/sketch/StageBTurn').validateSketchObjectiveTurnV1(turn,saved.snapshot);
      if (task.state==='queued') return {queued:true,replay:true};
      if (task.state!=='requested'||Number(task.fence_epoch)!==0)
        throw error('sketch_executor_turn_invalid','Turn is not parked.');
      const updated=(await db.query(`UPDATE max_durable_execution_tasks SET state='queued',updated_at=clock_timestamp()
        WHERE tenant_id=$1 AND id=$2 AND state='requested' RETURNING *`,[tenantId,taskId])).rows[0];
      if (!updated) throw error('sketch_executor_turn_invalid','Turn could not be queued.');
      await event(db,updated,'sketch_fixture_queued','requested','queued',{rootTaskId,turnId:turn.turn_id});
      return {queued:true,replay:false};
    });
  }
  /* ----------------------------------------------------------------------
   * Package C public operations (autonomous activity: flag-gated).
   * -------------------------------------------------------------------- */
  async function admittedFamily(db, tenantId, rootTaskId) {
    await assertObjectiveGraphInvariant(db);
    const fam = await enterFamily(db, tenantId, rootTaskId);
    if (!fam || String(fam.rootId) !== String(rootTaskId)) throw error('objective_progress_root_invalid', 'The task is not a canonical objective root.');
    let contract;
    try { contract = require('../../packages/max/objectiveOrchestration/ObjectiveContract').validateObjectiveContract(fam.root.immutable_input && fam.root.immutable_input.contract, { allowExpired: true }); }
    catch (cause) { throw error('objective_progress_root_invalid', 'The persisted root contract failed validation.', { cause }); }
    const stored = await db.query(`SELECT detail FROM max_durable_execution_task_events WHERE tenant_id=$1 AND task_id=$2 AND event='objective_plan_admitted' ORDER BY id`, [tenantId, rootTaskId]);
    if (stored.rows.length !== 1) throw error('objective_progress_no_plan', 'The objective has no admitted plan to progress.');
    // Progression trusts only a plan verified end to end against the rows behind it (Package B integrity + correction children).
    await verifyAdmittedPlan(db, tenantId, fam.root, contract, stored.rows[0].detail);
    return { fam, contract, detail: stored.rows[0].detail };
  }

  /** Advance one objective by one deterministic, idempotent, transactional pass. Never dispatches, claims or runs anything. */
  async function progressObjective(input = {}) {
    requireProgressionFlags();
    const tenantId = text(input.tenantId, 'tenantId'); const rootTaskId = text(input.rootTaskId, 'rootTaskId');
    try {
      return await familyTx(async (db) => {
        const { fam } = await admittedFamily(db, tenantId, rootTaskId);
        if (TERMINAL.includes(fam.root.state)) return { progressed: false, terminal: true, rootState: fam.root.state, actions: [] };
        const overdue = (await db.query('SELECT (deadline_at IS NOT NULL AND deadline_at<=clock_timestamp()) AS d FROM max_durable_execution_tasks WHERE id=$1 AND tenant_id=$2', [rootTaskId, tenantId])).rows[0].d;
        if (overdue) {
          await terminateObjective(db, fam, { to: STATES.ESCALATED, reason: 'deadline_exceeded', eventName: 'objective_root_terminal', detail: { rootTaskId } });
          return { progressed: true, terminal: true, rootState: STATES.ESCALATED, actions: [{ kind: 'root_terminal', reason: 'deadline_exceeded' }] };
        }
        const result = await settle(db, fam, { mode: 'full' });
        return { progressed: result.actions.length > 0, terminal: TERMINAL.includes(fam.root.state), rootState: fam.root.state, actions: result.actions };
      });
    } catch (err) { throw classifyFailure(err); }
  }

  /**
   * Apply a verdict from a TRUSTED source. The caller names a source id only; the store resolves the source itself,
   * runs it inside this transaction over a read-only reread, and refuses any verdict not bound to exactly this tenant,
   * objective, root, task, reported result and source. A fabricated event, evidence class or verifier name is never authority.
   */
  /**
   * C-R2 F-2: a canonical verifier is verified only against VERIFIED required predecessors, and only on evidence at least as new as
   * theirs. Returns null when fine, else { code, reason }.
   */
  async function verifierOrdering(db, fam, task) {
    const family = await loadFamily(db, fam);
    const node = family.byId.get(String(task.id));
    if (!node || !PR.isCanonicalVerifier(family, node)) return null;
    const required = (family.deps.get(String(task.id)) || []).filter((d) => (family.requirement.get(`${task.id}>${d}`) || 'required') === 'required')
      .map((d) => PR.effectiveTaskId(family, d));
    if (required.some((id) => family.byId.get(id).state !== STATES.COMPLETED)) return { code: 'objective_verifier_predecessor_unverified', reason: 'predecessor_unverified' };
    if (!required.length) return null;
    const last = async (id) => Number((await db.query("SELECT coalesce(max(id),0) AS m FROM max_durable_execution_task_events WHERE tenant_id=$1 AND task_id=$2 AND event='specialist_completed'", [fam.tenantId, id])).rows[0].m);
    const mine = await last(task.id);
    const stale = [];
    for (const id of required) { if ((await last(id)) > mine) stale.push(id); }
    if (!stale.length) return null;
    // D-5: a durable refresh bound to the EXACT current effective predecessors (identity, result fingerprint, completion event) lifts the refusal;
    // it is not evidence and not a success: applyVerdict still needs a fresh independent evaluation.
    const refresh = (await db.query("SELECT detail FROM max_durable_execution_task_events WHERE tenant_id=$1 AND task_id=$2 AND event='objective_verifier_refresh' ORDER BY id DESC LIMIT 1", [fam.tenantId, task.id])).rows[0];
    if (refresh && refresh.detail && Array.isArray(refresh.detail.predecessors)) {
      const now = []; for (const id of required) { const r = fam.children.find((c) => String(c.id) === id); now.push({ taskId: id, resultFingerprint: PV.resultFingerprint(r.result_ref, r.evidence_refs), completedEventId: await last(id) }); }
      const key = (x) => `${x.taskId}|${x.resultFingerprint}|${x.completedEventId}`;
      const got = refresh.detail.predecessors.map(key).sort(); const want = now.map(key).sort();
      if (JSON.stringify(got) === JSON.stringify(want)) return null;
    }
    return { code: 'objective_verifier_stale', reason: 'verifier_report_predates_predecessor' };
  }
  /** Effective REQUIRED predecessors of a task (after supersession) with the exact result each one reported. */
  async function effectiveInputs(db, fam, task) {
    const family = await loadFamily(db, fam);
    const ids = (family.deps.get(String(task.id)) || []).filter((d) => (family.requirement.get(`${task.id}>${d}`) || 'required') === 'required').map((d) => PR.effectiveTaskId(family, d));
    return [...new Set(ids)].map((id) => { const r = fam.children.find((c) => String(c.id) === id); return { stepId: r.execution_scope.stepId, taskId: id, resultFingerprint: PV.resultFingerprint(r.result_ref, r.evidence_refs) }; });
  }
  /** D-B: every EFFECTIVE (non-superseded) objective step of the family, as the store sees it under the family locks. Identity and fingerprints only. */
  async function effectiveFamily(db, fam) {
    const family = await loadFamily(db, fam);
    return fam.children.filter((c) => PR.effectiveTaskId(family, String(c.id)) === String(c.id))
      .map((c) => ({ stepId: c.execution_scope.stepId, taskId: String(c.id), role: c.execution_scope.role, state: c.state, resultFingerprint: PV.resultFingerprint(c.result_ref, c.evidence_refs) }));
  }
  /** The database clock, in epoch ms. Scheduling (nextCheckAt, windows) always uses it. */
  const verificationNowMs = async (db) => Number((await db.query('SELECT (extract(epoch from clock_timestamp())*1000)::float8 AS ms')).rows[0].ms);
  /** Test seam ONLY for the "is this check due yet" gate; it can never move a deadline or a schedule. Production: the database clock. */
  const verificationGateMs = async (db, dbNowMs) => (typeof options.verificationClock === 'function' ? Number(options.verificationClock()) : dbNowMs);
  const ATTEMPT_EVENTS = ['objective_verification_error', 'objective_verification_pending', 'objective_verifier_refresh'];
  const loadAttempts = async (db, tenantId, taskId) => (await db.query(
    'SELECT id, event, from_state, to_state, detail FROM max_durable_execution_task_events WHERE tenant_id=$1 AND task_id=$2 AND event = ANY($3::text[]) ORDER BY id', [tenantId, taskId, ATTEMPT_EVENTS])).rows;
  /** The task's own deadline and the contract's verification deadline, as epoch ms (earliest wins). */
  const verificationDeadlineMs = (task, contract) => {
    const c = [Date.parse(contract.verification.deadlineAt)];
    if (task.deadline_at) c.push(new Date(task.deadline_at).getTime());
    return Math.min(...c.filter((n) => Number.isFinite(n)));
  };
  /** D-2/N-1: the deadline decision, taken in-statement. Escalates an awaiting task whose deadline has passed; null if it has not. */
  async function escalateIfLate(db, fam, task, { sourceId, rootTaskId, phase, attemptKey = null }) {
    const esc = (await db.query(`UPDATE max_durable_execution_tasks SET state='escalated', recovery_reason='verification_deadline_exceeded', escalation_reason='verification_deadline_exceeded', ownership_token=NULL, lease_expires_at=NULL, updated_at=clock_timestamp()
      WHERE id=$1 AND tenant_id=$2 AND state='awaiting_verification' AND deadline_at IS NOT NULL AND deadline_at <= clock_timestamp() RETURNING *`, [task.id, fam.tenantId])).rows[0];
    if (!esc) return null;
    await event(db, esc, 'objective_verification_deadline_exceeded', STATES.AWAITING_VERIFICATION, STATES.ESCALATED, { sourceId, rootTaskId, phase, attemptKey });
    Object.assign(task, esc);
    const settled = await settle(db, fam, { mode: 'full', origin: String(task.id) });
    return { applied: false, deadlineExceeded: true, outcome: 'deadline_exceeded', taskState: esc.state, rootState: fam.root.state, actions: settled.actions };
  }
  async function escalateTask(db, fam, task, { reason, eventName, detail }) {
    const esc = (await db.query(`UPDATE max_durable_execution_tasks SET state='escalated', recovery_reason=$3, escalation_reason=$3, ownership_token=NULL, lease_expires_at=NULL, updated_at=clock_timestamp()
      WHERE id=$1 AND tenant_id=$2 AND state='awaiting_verification' RETURNING *`, [task.id, fam.tenantId, reason])).rows[0];
    if (!esc) throw error('objective_family_inconsistent', 'The task changed state underneath its verification decision.');
    await event(db, esc, eventName, STATES.AWAITING_VERIFICATION, STATES.ESCALATED, detail);
    Object.assign(task, esc);
    return settle(db, fam, { mode: 'full', origin: String(task.id) });
  }

  const compactDetail = (detail) => V.boundDetail(detail);
  const inconsistentReplay = (why) => error('objective_verdict_inconsistent', `The recorded verification event does not match the persisted task (${why}).`, { reason: why });
  /**
   * D-11/N-2/F3: a decision already taken for this task is replayed, never re-decided.
   *   deadline: task-wide and path-independent (this module's decision event OR recoverExpired's), so any later call replays it;
   *   exhaustion / no-window: key-specific (only the call that took the decision replays it; any other call is a state conflict).
   * A decision event that disagrees with the persisted task is `objective_verdict_inconsistent`, never an apparently valid replay.
   */
  async function decisionReplay(db, fam, task, attemptKey) {
    const tenantId = fam.tenantId;
    const evs = (await db.query("SELECT event, from_state, to_state, detail FROM max_durable_execution_task_events WHERE tenant_id=$1 AND task_id=$2 AND event = ANY($3::text[]) ORDER BY id",
      [tenantId, task.id, ['objective_verification_deadline_exceeded', 'deadline_expired', 'objective_verification_exhausted', 'objective_verification_no_window']])).rows;
    const own = evs.filter((e) => e.event === 'objective_verification_deadline_exceeded');
    const recovered = evs.filter((e) => e.event === 'deadline_expired' && e.from_state === STATES.AWAITING_VERIFICATION);
    const deadlineState = task.state === STATES.ESCALATED && task.escalation_reason === 'verification_deadline_exceeded';
    if (own.length && !(deadlineState && own.every((e) => e.from_state === STATES.AWAITING_VERIFICATION && e.to_state === STATES.ESCALATED))) throw inconsistentReplay('decision_state_mismatch');
    if (deadlineState) {
      if (!own.length && !recovered.some((e) => e.to_state === STATES.ESCALATED)) throw inconsistentReplay('decision_event_missing');
      return { applied: false, replay: true, deadlineExceeded: true, outcome: 'deadline_exceeded', taskState: task.state, rootState: fam.root.state };
    }
    for (const [evName, reason, shape] of [['objective_verification_exhausted', 'verification_attempts_exhausted', { exhausted: true, outcome: 'error' }], ['objective_verification_no_window', 'verification_no_reobservation_window', { noWindow: true, outcome: 'error' }]]) {
      for (const ev of evs.filter((e) => e.event === evName)) {
        if (!ev.detail || ev.detail.attemptKey !== attemptKey) continue;
        if (ev.to_state !== STATES.ESCALATED || ev.from_state !== STATES.AWAITING_VERIFICATION || task.state !== STATES.ESCALATED || task.escalation_reason !== reason) throw inconsistentReplay('decision_state_mismatch');
        return { applied: false, replay: true, ...shape, taskState: task.state, rootState: fam.root.state };
      }
    }
    return null;
  }
  /** F4: a same-key replay of an attempt event is validated against the persisted task, contract and sequence; a forged event is refused. */
  function validateAttemptReplay(rows, row, { sourceId, rootTaskId, maxAttempts, task, cFp, refresh }) {
    const d = row.detail || {};
    const isRefresh = row.event === 'objective_verifier_refresh';
    if (isRefresh !== !!refresh) throw error('objective_attempt_key_conflict', 'That attempt key was used by a different kind of verification call.');
    if (!refresh && d.sourceId !== sourceId) throw error('objective_verdict_conflict', 'That attempt key was used with a different source.');
    if (row.from_state !== STATES.AWAITING_VERIFICATION || row.to_state !== STATES.AWAITING_VERIFICATION) throw inconsistentReplay('transition_mismatch');
    if (d.rootTaskId !== rootTaskId) throw inconsistentReplay('root_mismatch');
    if (Number(d.attempt) !== rows.indexOf(row) + 1) throw inconsistentReplay('attempt_sequence_mismatch');
    if (Number(d.maxAttempts) !== maxAttempts) throw inconsistentReplay('max_attempts_mismatch');
    if (d.nextCheckAt != null && Number.isNaN(Date.parse(d.nextCheckAt))) throw inconsistentReplay('next_check_invalid');
    if (isRefresh) {
      if (!Array.isArray(d.predecessors) || typeof d.effectiveFingerprint !== 'string' || d.sourceId != null) throw inconsistentReplay('refresh_shape_invalid');
    } else {
      if (row.event === 'objective_verification_pending' ? d.outcome !== 'pending' : d.outcome !== 'error') throw inconsistentReplay('outcome_mismatch');
      if (d.resultFingerprint !== PV.resultFingerprint(task.result_ref, task.evidence_refs)) throw inconsistentReplay('result_mismatch');
      if (d.contractFingerprint !== cFp) throw inconsistentReplay('contract_mismatch');
      if (typeof d.effectiveFingerprint !== 'string') throw inconsistentReplay('effective_missing');
    }
  }

  /**
   * Apply an independent verification outcome. The caller names a SOURCE id and a stable attemptKey only.
   *   - the store resolves the trusted source, checks it is authorized for every required predicate's kind and for the predicate itself
   *     (registration alone authorizes nothing), runs it with a closed named-read interface under one absolute deadline, and DERIVES the
   *     one task outcome from per-predicate observations (contradicted > unverifiable > error > pending > verified);
   *   - every non-final observation (error, pending, verifier refresh) is a durable attempt against the contract's cumulative limit, with a
   *     bounded `nextCheckAt` (clamped to the polling policy and the remaining deadline); replays never consume attempts or re-run a source;
   *   - the deadline outranks every late outcome (D-2), decided in-statement and by trigger (N-1).
   */
  async function applyVerdict(input = {}) {
    requireProgressionFlags();
    const tenantId = text(input.tenantId, 'tenantId'); const rootTaskId = text(input.rootTaskId, 'rootTaskId');
    const taskId = text(input.taskId, 'taskId'); const sourceId = text(input.sourceId, 'sourceId');
    if (input.attemptKey == null) throw error('objective_attempt_key_required', 'A stable attemptKey is required for every verification call.');
    const attemptKey = text(input.attemptKey, 'attemptKey');
    if (attemptKey.length > 128) throw error('objective_verdict_invalid', 'attemptKey is too long.');
    const { openVerificationReader, runWithDeadline, frozenCopy } = require('./objectiveVerificationReader');
    const readerPool = options.verificationReaderPool || pool;
    try {
      return await familyTx(async (db) => {
        const { fam, contract } = await admittedFamily(db, tenantId, rootTaskId);
        await assertObjectiveVerificationInvariant(db);
        const task = fam.children.find((c) => String(c.id) === taskId);
        if (!task) throw error('objective_verdict_task_invalid', 'The task is not a child of this objective root.');
        const maxAttempts = Number(contract.verification && contract.verification.maxAttempts);
        if (!Number.isSafeInteger(maxAttempts) || maxAttempts < 1) throw error('objective_family_inconsistent', 'The objective contract has no valid verification.maxAttempts.');
        const trustedSource = () => {
          const src = authority.resolveVerdictSource(sourceId);
          if (!src || src.trusted !== true || String(src.id) !== sourceId || typeof src.verify !== 'function') throw error('objective_verdict_source_untrusted', 'No trusted verdict source is registered under that id.');
          return src;
        };
        const prior = (await db.query("SELECT from_state, to_state, detail FROM max_durable_execution_task_events WHERE tenant_id=$1 AND task_id=$2 AND event='objective_verdict_applied'", [tenantId, taskId])).rows[0];
        if (prior) {
          // A replay is validated against the persisted task, never trusted from the event alone.
          const d = prior.detail || {};
          if (d.sourceId !== sourceId) throw error('objective_verdict_conflict', 'A verdict from a different source was already applied.');
          let expectTo = null;
          try { expectTo = PV.transitionFor(d.outcome).to; } catch (_) { expectTo = null; }
          const inconsistent = (why) => error('objective_verdict_inconsistent', `The recorded verdict does not match the persisted task (${why}).`, { reason: why });
          if (!expectTo) throw inconsistent('outcome_invalid');
          if (d.rootTaskId !== rootTaskId) throw inconsistent('root_mismatch');
          if (prior.from_state !== STATES.AWAITING_VERIFICATION || prior.to_state !== expectTo) throw inconsistent('transition_mismatch');
          if (task.state !== expectTo) throw inconsistent('task_state_mismatch');
          if (expectTo === STATES.COMPLETED) {
            const ord = await verifierOrdering(db, fam, task);
            if (ord && ord.code === 'objective_verifier_predecessor_unverified') throw inconsistent(ord.reason);
            if (JSON.stringify(task.evidence_refs) !== JSON.stringify(d.evidenceRefs)) throw inconsistent('evidence_mismatch');
          } else if (d.resultFingerprint !== PV.resultFingerprint(task.result_ref, task.evidence_refs)) throw inconsistent('result_mismatch');
          trustedSource();
          return { applied: true, replay: true, outcome: d.outcome, taskState: task.state };
        }
        // N-2/F3: replay of a decision already taken (deadline from any path; exhaustion / no-window for the same call).
        const decided = await decisionReplay(db, fam, task, attemptKey);
        if (decided) return decided;
        const cFp = V.contractFingerprint(contract);
        const attemptRows = await loadAttempts(db, tenantId, taskId);
        const sameKey = attemptRows.find((r) => r.detail && r.detail.attemptKey === attemptKey);
        if (sameKey) { // the same attempt identity never consumes a second attempt and never re-runs a source
          validateAttemptReplay(attemptRows, sameKey, { sourceId, rootTaskId, maxAttempts, task, cFp, refresh: false });
          const d = sameKey.detail;
          return { applied: false, replay: true, outcome: d.outcome || 'error', reasonCode: d.reasonCode || null, taskState: task.state, attempts: attemptRows.length, maxAttempts, nextCheckAt: d.nextCheckAt || null };
        }
        if (task.state !== STATES.AWAITING_VERIFICATION) throw error('durable_task_state_conflict', 'Task is not awaiting verification.');
        if (TERMINAL.includes(fam.root.state)) throw error('durable_task_state_conflict', 'The objective is terminal.');
        const actions = await actionStates(db, tenantId, taskId);
        if (anyIn(actions, UNRESOLVED_ACTION_STATES)) throw error('durable_task_external_action_unresolved', 'Task has an external action requiring reconciliation.', { actionStates: actions });
        // C-R2 V1: a passed deadline is decided before any verdict source runs, exactly as recovery would decide it.
        const lateFirst = await escalateIfLate(db, fam, task, { sourceId, rootTaskId, phase: 'before_source', attemptKey });
        if (lateFirst) return lateFirst;
        const ordering = await verifierOrdering(db, fam, task);
        if (ordering) throw error(ordering.code, 'The verifier cannot be verified against its predecessors.', { reason: ordering.reason });
        if (attemptRows.length >= maxAttempts) {
          const x = await escalateTask(db, fam, task, { reason: 'verification_attempts_exhausted', eventName: 'objective_verification_exhausted', detail: { sourceId, rootTaskId, attempts: attemptRows.length, maxAttempts, attemptKey } });
          return { applied: false, outcome: 'error', exhausted: true, attempts: attemptRows.length, maxAttempts, taskState: task.state, rootState: fam.root.state, actions: x.actions };
        }
        // Not due: a previous non-final observation scheduled the next check; an early call neither runs a source nor consumes an attempt.
        const nowMs = await verificationNowMs(db);
        const gateMs = await verificationGateMs(db, nowMs);
        const lastNext = attemptRows.map((r) => r.detail && r.detail.nextCheckAt).filter(Boolean).map((s) => Date.parse(s)).filter(Number.isFinite).sort((a, b) => b - a)[0];
        if (lastNext && gateMs < lastNext) return { applied: false, outcome: 'not_due', notDue: true, nextCheckAt: new Date(lastNext).toISOString(), taskState: task.state, attempts: attemptRows.length, maxAttempts };

        const source = trustedSource();
        const requirementOf = (p) => { try { return authority.resolvePredicateRequirement(p) || null; } catch (_) { return null; } };
        // D-B: a specialist step is verified against the predicates whose trusted catalog entry names THAT step as the subject; the canonical
        // verifier re-verifies every contract predicate. A catalog entry without `subjectStep` applies to every task (D-A behavior, unchanged).
        // An unknown predicate stays required everywhere, so it can only ever resolve to `unverifiable`.
        const isVerifierTask = task.execution_scope.role === VERIFIER_SCOPE_ROLE;
        const required = contract.successPredicates.filter((p) => { const r = requirementOf(p); return isVerifierTask || !r || r.subjectStep === undefined || r.subjectStep === task.execution_scope.stepId; });
        if (!required.length) throw error('objective_verdict_no_applicable_predicate', 'No contract predicate names this step as its subject.');
        const auth = V.checkAuthority(source, required, requirementOf);
        if (!auth.ok && auth.code === 'source_not_authorized') throw error('objective_verdict_source_unauthorized', 'The source is not authorized for this task\'s verification kind and predicates.', { predicateId: auth.predicateId });
        if (auth.ok && Array.isArray(source.authority.roles) && !source.authority.roles.includes(task.execution_scope.role)) throw error('objective_verdict_source_unauthorized', 'The source is not authorized for this task\'s role.');

        const resultFingerprint = PV.resultFingerprint(task.result_ref, task.evidence_refs);
        const inputs = await effectiveInputs(db, fam, task);
        const eFp = V.effectiveFingerprint(inputs);
        const familyEff = await effectiveFamily(db, fam);
        const expected = { tenantId, objectiveId: String(fam.root.objective_id), rootTaskId, taskId, sourceId, resultFingerprint, contractFingerprint: cFp, effectiveFingerprint: eFp };
        let agg; let fault = null;
        // F1: an observed source fault (throw, timeout, malformed output, binding mismatch, stale inputs) is a durable `error` attempt, never a rolled-back
        // non-event: it consumes an attempt, schedules a bounded retry, and exhausts the budget like any other non-final observation.
        const faultAgg = (code) => ({ outcome: 'error', predicates: required.map((p) => ({ predicateId: p, kind: null, outcome: 'error', level: null, requiredLevel: null, reasonCode: code, evidenceRefs: [], nextCheckAt: null })), evidenceRefs: [], hintNextCheckAt: null });
        if (!auth.ok) { // predicate_not_in_catalog: nothing can verify it; derived by the store, the source never runs
          agg = { outcome: 'unverifiable', predicates: required.map((p) => ({ predicateId: p, kind: null, outcome: 'unverifiable', level: null, requiredLevel: null, reasonCode: 'predicate_not_in_catalog', evidenceRefs: [], nextCheckAt: null })), evidenceRefs: [], hintNextCheckAt: null };
        } else {
          let out; let opened = null; let timedOut = false;
          try {
            opened = await openVerificationReader(readerPool, { tenantId, rootTaskId, timeoutMs: options.verificationTimeoutMs, acquireMs: options.verificationAcquireMs, extraReads: source.reads || null });
          } catch (cause) { // infrastructure, not a source observation: nothing ran, nothing is consumed, the caller may retry
            throw error('objective_verification_reader_unavailable', 'A read-only verification connection was not available; nothing was changed.', { cause, retryable: true });
          }
          try {
            const ctx = Object.freeze({
              tenantId, objectiveId: expected.objectiveId, rootTaskId, taskId, requiredPredicates: Object.freeze([...required]),
              contractFingerprint: cFp, effectiveFingerprint: eFp, evidenceFreshnessMs: contract.evidenceFreshnessMs, effective: frozenCopy(inputs), effectiveFamily: frozenCopy(familyEff),
              task: frozenCopy({ id: String(task.id), stepId: task.execution_scope.stepId, role: task.execution_scope.role, resultRef: task.result_ref, evidenceRefs: task.evidence_refs }),
              read: opened.reader.read, deadlineMs: opened.deadlineMs,
            });
            out = await runWithDeadline(() => source.verify(ctx), opened.deadlineMs, () => { timedOut = true; });
          } catch (cause) { fault = cause && cause.code === 'verification_source_timeout' ? 'source_timeout' : 'source_failed'; }
          await opened.close();
          if (timedOut && !fault) fault = 'source_timeout';
          if (!fault) {
            try {
              V.validateSourceOutput(out);
              PV.assertBinding({ outcome: 'error', binding: out.binding, evidenceRefs: [], observedAt: out.observedAt }, expected);
              agg = V.aggregate(required, out.predicateResults, requirementOf);
            } catch (cause) { fault = /binding/i.test(String(cause && cause.code)) ? 'binding_invalid' : 'source_output_invalid'; }
          }
          if (fault) agg = faultAgg(fault);
        }
        // Final transactional revalidation: the family and inputs the source observed are still the effective ones.
        const inputsAfter = await effectiveInputs(db, fam, task);
        if (V.effectiveFingerprint(inputsAfter) !== eFp) { fault = 'stale_inputs'; agg = faultAgg(fault); }
        // D-2: the deadline outranks every outcome that arrives late, including a verified one.
        const lateAfter = await escalateIfLate(db, fam, task, { sourceId, rootTaskId, phase: 'after_source', attemptKey });
        if (lateAfter) return lateAfter;

        const summary = V.summarize(agg.predicates);
        const base = { sourceId, rootTaskId, attemptKey, outcome: agg.outcome, reasonCode: fault, resultFingerprint, contractFingerprint: cFp, effectiveFingerprint: eFp, predicates: summary };
        if (agg.outcome === 'error' || agg.outcome === 'pending') {
          const attempt = attemptRows.length + 1;
          const evName = agg.outcome === 'pending' ? 'objective_verification_pending' : 'objective_verification_error';
          const hint = agg.hintNextCheckAt ? Date.parse(agg.hintNextCheckAt) : null;
          const sched = V.scheduleNext({ nowMs, attempt, policy: contract.verification, hintMs: hint, deadlineMs: verificationDeadlineMs(task, contract), key: `${taskId}:${attemptKey}` });
          if (attempt >= maxAttempts) {
            await event(db, task, evName, task.state, task.state, compactDetail({ ...base, attempt, maxAttempts, nextCheckAt: null }));
            const x = await escalateTask(db, fam, task, { reason: 'verification_attempts_exhausted', eventName: 'objective_verification_exhausted', detail: { sourceId, rootTaskId, attempts: attempt, maxAttempts, attemptKey } });
            return { applied: false, outcome: agg.outcome, reasonCode: fault, exhausted: true, attempts: attempt, maxAttempts, taskState: task.state, rootState: fam.root.state, actions: x.actions };
          }
          if (!sched.window) { // D-6: pending/error is meaningful only where a re-observation can still happen before the deadline
            await event(db, task, evName, task.state, task.state, compactDetail({ ...base, attempt, maxAttempts, nextCheckAt: null }));
            const x = await escalateTask(db, fam, task, { reason: 'verification_no_reobservation_window', eventName: 'objective_verification_no_window', detail: { sourceId, rootTaskId, attempts: attempt, maxAttempts, attemptKey } });
            return { applied: false, outcome: agg.outcome, reasonCode: fault, noWindow: true, attempts: attempt, maxAttempts, taskState: task.state, rootState: fam.root.state, actions: x.actions };
          }
          const nextCheckAt = new Date(sched.nextCheckMs).toISOString();
          await event(db, task, evName, task.state, task.state, compactDetail({ ...base, attempt, maxAttempts, nextCheckAt }));
          return { applied: false, outcome: agg.outcome, reasonCode: fault, retryable: !!fault, taskState: task.state, attempts: attempt, maxAttempts, nextCheckAt };
        }
        const t = PV.transitionFor(agg.outcome);
        let updated;
        if (t.to === STATES.COMPLETED) {
          await db.query("SELECT set_config('max_p005.objective_verdict', $1, true)", [taskId]);
          // N-1: the deadline predicate is in the statement itself, and the D1 trigger refuses it again.
          updated = (await db.query(`UPDATE max_durable_execution_tasks SET state='completed', evidence_refs=$3::jsonb, completed_at=clock_timestamp(), updated_at=clock_timestamp()
            WHERE id=$1 AND tenant_id=$2 AND state='awaiting_verification' AND (deadline_at IS NULL OR deadline_at > clock_timestamp()) RETURNING *`, [taskId, tenantId, JSON.stringify(agg.evidenceRefs)])).rows[0];
          await db.query("SELECT set_config('max_p005.objective_verdict', '', true)");
        } else {
          updated = (await db.query(`UPDATE max_durable_execution_tasks SET state=$3, recovery_reason=$4, escalation_reason=$5, updated_at=clock_timestamp()
            WHERE id=$1 AND tenant_id=$2 AND state='awaiting_verification' AND (deadline_at IS NULL OR deadline_at > clock_timestamp()) RETURNING *`, [taskId, tenantId, t.to, t.event, t.to === STATES.ESCALATED ? t.event : null])).rows[0];
        }
        if (!updated) {
          const late = await escalateIfLate(db, fam, task, { sourceId, rootTaskId, phase: 'at_commit', attemptKey });
          if (late) return late;
          throw error('objective_family_inconsistent', 'The task changed state underneath its verdict.');
        }
        await event(db, updated, 'objective_verdict_applied', STATES.AWAITING_VERIFICATION, updated.state, compactDetail({ ...base, evidenceRefs: agg.evidenceRefs, observedAt: new Date(await verificationNowMs(db)).toISOString(), transition: t.event }));
        Object.assign(task, updated);
        const settled = await settle(db, fam, { mode: 'full', origin: taskId });
        return { applied: true, replay: false, outcome: agg.outcome, taskState: updated.state, rootState: fam.root.state, actions: settled.actions };
      });
    } catch (err) { throw classifyFailure(err); }
  }

  /**
   * D-5: bounded in-band refresh for the CANONICAL VERIFIER only. When a predecessor completed after the verifier's report, the report is
   * stale. A refresh does not complete, verify or re-report anything: it durably records (as one attempt against the cumulative limit) the
   * exact effective predecessor identities, result fingerprints and verification event ids the next independent evaluation must cover, and
   * only then does applyVerdict stop refusing with `objective_verifier_stale`. Success still needs a fresh, independent applyVerdict.
   */
  async function refreshVerifierReport(input = {}) {
    requireProgressionFlags();
    const tenantId = text(input.tenantId, 'tenantId'); const rootTaskId = text(input.rootTaskId, 'rootTaskId'); const taskId = text(input.taskId, 'taskId');
    const refreshKey = text(input.refreshKey, 'refreshKey');
    if (refreshKey.length > 128) throw error('objective_verdict_invalid', 'refreshKey is too long.');
    try {
      return await familyTx(async (db) => {
        const { fam, contract } = await admittedFamily(db, tenantId, rootTaskId);
        await assertObjectiveVerificationInvariant(db);
        const task = fam.children.find((c) => String(c.id) === taskId);
        if (!task) throw error('objective_verdict_task_invalid', 'The task is not a child of this objective root.');
        const family = await loadFamily(db, fam);
        const node = family.byId.get(String(task.id));
        if (!node || !PR.isCanonicalVerifier(family, node)) throw error('objective_refresh_not_verifier', 'Only the canonical verifier can be refreshed.');
        const maxAttempts = Number(contract.verification.maxAttempts);
        // F3: a decision this very call (or the deadline, from any path) already took is replayed, never answered with a state conflict.
        const decided = await decisionReplay(db, fam, task, refreshKey);
        if (decided) return { refreshed: false, ...decided };
        const attemptRows = await loadAttempts(db, tenantId, taskId);
        const same = attemptRows.find((r) => r.detail && r.detail.attemptKey === refreshKey);
        if (same) { // F4: validated against the persisted task and sequence; a forged event is refused
          validateAttemptReplay(attemptRows, same, { sourceId: null, rootTaskId, maxAttempts, task, cFp: null, refresh: true });
          return { refreshed: false, replay: true, attempts: attemptRows.length, nextCheckAt: same.detail.nextCheckAt || null };
        }
        if (task.state !== STATES.AWAITING_VERIFICATION) throw error('durable_task_state_conflict', 'Task is not awaiting verification.');
        if (TERMINAL.includes(fam.root.state)) throw error('durable_task_state_conflict', 'The objective is terminal.');
        const late = await escalateIfLate(db, fam, task, { sourceId: null, rootTaskId, phase: 'refresh', attemptKey: refreshKey });
        if (late) return { refreshed: false, ...late };
        if (attemptRows.length >= maxAttempts) {
          const x = await escalateTask(db, fam, task, { reason: 'verification_attempts_exhausted', eventName: 'objective_verification_exhausted', detail: { sourceId: null, rootTaskId, attempts: attemptRows.length, maxAttempts, attemptKey: refreshKey } });
          return { refreshed: false, exhausted: true, taskState: task.state, rootState: fam.root.state, actions: x.actions };
        }
        const ord = await verifierOrdering(db, fam, task);
        if (!ord) return { refreshed: false, notStale: true, attempts: attemptRows.length };
        if (ord.code !== 'objective_verifier_stale') throw error(ord.code, 'The verifier cannot be refreshed against unverified predecessors.', { reason: ord.reason });
        const inputs = await effectiveInputs(db, fam, task);
        const lastEv = async (id) => Number((await db.query("SELECT coalesce(max(id),0) AS m FROM max_durable_execution_task_events WHERE tenant_id=$1 AND task_id=$2 AND event='specialist_completed'", [tenantId, id])).rows[0].m);
        const predecessors = []; for (const i of inputs) predecessors.push({ ...i, completedEventId: await lastEv(i.taskId) });
        const verifierReportEventId = await lastEv(taskId);
        const nowMs = await verificationNowMs(db);
        const attempt = attemptRows.length + 1;
        const sched = V.scheduleNext({ nowMs, attempt, policy: contract.verification, deadlineMs: verificationDeadlineMs(task, contract), key: `${taskId}:${refreshKey}` });
        if (!sched.window) {
          const x = await escalateTask(db, fam, task, { reason: 'verification_no_reobservation_window', eventName: 'objective_verification_no_window', detail: { sourceId: null, rootTaskId, attempts: attempt, maxAttempts, attemptKey: refreshKey } });
          return { refreshed: false, noWindow: true, taskState: task.state, rootState: fam.root.state, actions: x.actions };
        }
        const nextCheckAt = new Date(sched.nextCheckMs).toISOString();
        await event(db, task, 'objective_verifier_refresh', task.state, task.state, compactDetail({ attemptKey: refreshKey, attempt, maxAttempts, nextCheckAt, rootTaskId, verifierReportEventId, effectiveFingerprint: V.effectiveFingerprint(inputs), predecessors }));
        return { refreshed: true, attempts: attempt, maxAttempts, nextCheckAt, predecessors };
      });
    } catch (err) { throw classifyFailure(err); }
  }

  /**
   * Create the replacement for a failed effective step. Eligibility is re-derived HERE under the family lock from a
   * trusted classification and a trusted budget gate (both default-deny); the replacement carries the same authority,
   * scope, specialist, budget and edges as the admitted head, with a deterministic identity, and supersedes the failure
   * append-only. The dependents' edges are untouched: the shared effective resolution reroutes them.
   */
  async function requestCorrection(input = {}) {
    requireProgressionFlags();
    const tenantId = text(input.tenantId, 'tenantId'); const rootTaskId = text(input.rootTaskId, 'rootTaskId'); const taskId = text(input.taskId, 'taskId');
    const S = require('../../packages/max/objectiveOrchestration/SpecialistSelection');
    try {
      return await familyTx(async (db) => {
        const { fam, contract, detail } = await admittedFamily(db, tenantId, rootTaskId);
        const family = await loadFamily(db, fam);
        const tail = fam.children.find((c) => String(c.id) === taskId);
        if (!tail) throw error('objective_correction_task_invalid', 'The task is not a child of this objective root.');
        const already = family.next.get(taskId);
        if (already) return { created: false, replay: true, replacementTaskId: already };
        if (TERMINAL.includes(fam.root.state)) throw error('objective_correction_ineligible', 'The objective is terminal.', { reason: 'objective_terminal' });
        if (family.decided.has(taskId)) throw error('objective_correction_ineligible', 'An irreversible ineligible decision exists for this step.', { reason: family.decided.get(taskId) });
        const actions = await actionStates(db, tenantId, taskId);
        let classification; let budget = { allowed: false };
        try { classification = await authority.classifyFailure({ tenantId, rootTaskId, taskId, stepId: tail.execution_scope.stepId, state: tail.state, reason: tail.recovery_reason || null }); } catch (_) { classification = null; }
        const norm = PC.normalizeClassification(classification);
        const supList = [...family.next].map(([a, b]) => ({ supersededTaskId: a, replacementTaskId: b }));
        let headId = taskId; for (let i = 0; i < 64; i += 1) { const prev = [...family.next].find(([, b]) => b === headId); if (!prev) break; headId = prev[0]; }
        const chain = PC.chainOrdinalOf({ headId, supersessions: supList });
        if (chain.tailId !== taskId) throw error('objective_correction_ineligible', 'Only the effective step can be corrected.', { reason: 'not_effective' });
        if (norm.trusted && norm.correctable) {
          try { budget = await authority.authorizeCorrection({ tenantId, rootTaskId, taskId, stepId: tail.execution_scope.stepId, ordinal: chain.ordinal + 1, classification: norm }); } catch (_) { budget = { allowed: false }; }
        }
        const verdict = PC.evaluateEligibility({ task: { state: tail.state }, classification: norm, budget, chain: { ordinal: chain.ordinal },
          family: correctionLimits(fam, family, contract), actions });
        if (!verdict.eligible) throw error('objective_correction_ineligible', `The step is not eligible for correction: ${verdict.reason}.`, { reason: verdict.reason, decision: verdict.decision });
        const head = fam.children.find((c) => String(c.id) === headId);
        const ordinal = chain.ordinal + 1; const stepId = head.execution_scope.stepId; const isVerifier = head.execution_scope.role === 'verifier';
        const planIdentity = detail.planIdentity;
        const headEdges = (await db.query('SELECT depends_on_task_id::text AS d FROM max_durable_execution_task_dependencies WHERE tenant_id=$1 AND task_id=$2 ORDER BY 1', [tenantId, headId])).rows.map((x) => x.d);
        const derived = PC.deriveCorrectionInput({ original: { id: head.id, logicalKey: head.logical_key, specialist: head.specialist, executionScope: head.execution_scope, immutableInput: head.immutable_input,
          deadlineAt: head.deadline_at && new Date(head.deadline_at).toISOString(), retryBudget: head.retry_budget }, tail: { id: tail.id, logicalKey: tail.logical_key },
        rootTaskId, planIdentity, ordinal, deterministicUuid, tenantId, planRevision: detail.revision });
        const headAccepted = (await db.query("SELECT detail FROM max_durable_execution_task_events WHERE tenant_id=$1 AND task_id=$2 AND event='accepted' ORDER BY id LIMIT 1", [tenantId, headId])).rows[0];
        let selection = headAccepted && headAccepted.detail && headAccepted.detail.selection;
        if (!isVerifier) {
          const picked = S.selectSpecialist({ tenantId, objectiveId: String(fam.root.objective_id), contract, capability: head.execution_scope.capability, authority: head.immutable_input.authority, provider: head.immutable_input.provider });
          if (picked.decision !== 'selected' || picked.selection.specialist !== head.specialist) throw error('objective_correction_ineligible', 'The step specialist is no longer eligible.', { reason: 'specialist_ineligible' });
          selection = { fingerprint: picked.fingerprint, decision: picked.decision, selection: picked.selection, constraintOrder: picked.explanation.constraintOrder, candidates: picked.explanation.candidates };
        }
        await db.query("SELECT set_config('max_p005.objective_admission', $1, true)", [rootTaskId]);
        await db.query("SELECT set_config('max_p005.objective_correction', $1, true)", [rootTaskId]);
        const accepted = await acceptOn(db, {
          tenantId, objectiveId: String(fam.root.objective_id), missionId: null, parentTaskId: rootTaskId, logicalKey: derived.logicalKey, specialist: derived.specialist,
          executionScope: derived.executionScope,
          immutableInput: { ...derived.immutableInput, ...(derived.delegationId ? { delegationFingerprint: requestFingerprint({ tenantId, rootTaskId, planIdentity, stepId, specialist: head.specialist, capability: head.execution_scope.capability, authority: head.immutable_input.authority, ordinal }) } : {}) },
          dependencyRefs: head.dependency_refs, dependencyTaskIds: headEdges, deadlineAt: derived.deadlineAt, retryBudget: derived.retryBudget,
          acceptedEventDetail: { admission: 'objective_plan_step', planFingerprint: head.immutable_input.planFingerprint, stepId, rootTaskId, planIdentity, contextFingerprint: head.immutable_input.contextFingerprint,
            selection, correction: { ordinal, supersedes: taskId }, ...(derived.delegationId ? { delegationId: derived.delegationId } : {}) },
        });
        if (accepted.replay) throw error('objective_plan_conflict', 'A correction task already exists for this step.');
        if (derived.delegationId) {
          const { createDelegation, OBJECTIVE_ADMISSION } = require('../../packages/max/specialistDelegation');
          const { createPostgresStore } = require('../../packages/max/specialistDelegation/Store');
          try {
            await createDelegation({ id: derived.delegationId, tenantId, authorizedTenantId: tenantId, specialist: head.specialist, capability: head.execution_scope.capability,
              objective: `Objective ${fam.root.objective_id} step ${stepId} correction ${ordinal}`, reason: 'Admitted objective plan step correction; execution requires the step task ownership fence.',
              authority: head.immutable_input.authority, requestedBy: 'max_objective',
              businessContext: { objectiveStep: { rootTaskId, stepId, planIdentity, taskLogicalKey: derived.logicalKey } } }, { store: createPostgresStore(db), objectiveAdmission: OBJECTIVE_ADMISSION });
          } catch (cause) {
            if (cause && cause.name === 'SpecialistDelegationError') throw error('objective_plan_delegation_refused', 'A correction delegation was refused.', { cause });
            if (cause && cause.code === '23505') throw error('objective_plan_delegation_conflict', 'A delegation with this correction identity already exists.', { cause });
            throw cause;
          }
        }
        await db.query(`INSERT INTO max_p005_objective_edge_requirements(tenant_id, task_id, depends_on_task_id, requirement)
          SELECT tenant_id, $3::uuid, depends_on_task_id, requirement FROM max_p005_objective_edge_requirements WHERE tenant_id=$1 AND task_id=$2`, [tenantId, headId, accepted.task.id]);
        await db.query(`INSERT INTO max_p005_objective_supersessions(tenant_id, root_task_id, step_id, ordinal, superseded_task_id, replacement_task_id, reason) VALUES($1,$2,$3,$4,$5,$6,$7)`,
          [tenantId, rootTaskId, stepId, ordinal, taskId, accepted.task.id, verdict.classification.failureClass || 'correctable']);
        await event(db, tail, 'objective_superseded', tail.state, tail.state, { rootTaskId, replacementTaskId: accepted.task.id, ordinal, failureClass: verdict.classification.failureClass });
        fam.children.push((await db.query('SELECT * FROM max_durable_execution_tasks WHERE id=$1 AND tenant_id=$2', [accepted.task.id, tenantId])).rows[0]);
        const settled = await settle(db, fam, { mode: 'full', origin: taskId });
        return { created: true, replay: false, replacementTaskId: accepted.task.id, ordinal, actions: settled.actions };
      });
    } catch (err) { throw classifyFailure(err); }
  }

  /** Read-only progress snapshot: effective steps, per-step dependency evaluation and what a full pass would do. */
  async function getObjectiveProgress(input = {}) {
    await assertSchema(pool);
    const tenantId = text(input.tenantId, 'tenantId'); const rootTaskId = text(input.rootTaskId, 'rootTaskId');
    const client = await pool.connect();
    try {
      await client.query('BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY');
      const pre = (await client.query('SELECT * FROM max_durable_execution_tasks WHERE id=$1 AND tenant_id=$2', [rootTaskId, tenantId])).rows[0];
      if (!pre || !isObjectiveRoot(pre)) return null;
      const children = (await client.query('SELECT * FROM max_durable_execution_tasks WHERE tenant_id=$1 AND parent_task_id=$2 ORDER BY id', [tenantId, rootTaskId])).rows;
      const family = await loadFamily(client, { tenantId, rootId: rootTaskId, root: pre, children });
      const plan = PR.computeProgression(family, { mode: 'full' });
      return { rootTaskId, rootState: pre.state, effectiveStepIds: plan.effectiveStepIds, pendingActions: plan.actions, outcome: plan.outcome,
        steps: PR.effectiveSteps(family).map((t) => ({ taskId: t.id, stepId: t.executionScope.stepId, state: t.state, dependencies: PR.evaluateDependencies(family, t, (x) => x.state, () => false).status })) };
    } finally { await client.query('ROLLBACK').catch(() => {}); client.release(); }
  }

  /** Frozen public surface. `acceptOn` stays internal: it bypasses the public transaction boundary and must not be reachable by callers. */
  const sketchResources = require('../../packages/max/sketch/ResourceAccounting').createSketchResourceAccounting(pool,
    {fixtureReconciler:options.sketchResourceFixtureReconciler});
  return { accept, claim, claimTask, fail, planRecovery, requireOwner, start, heartbeat, checkpoint, reportCompletion, verify, recoverExpired, revalidateDependencies, cancel, cancelIfQueued, get, getByLogicalKey, latestAttempt, list, listEvents, registerObjectiveWake, recordDriverEvent, reserveObjectiveBudget, settleObjectiveBudget, releaseObjectiveBudget, reconcileObjectiveBudget, getObjectiveBudget, getObjectiveControl, controlObjective, escalateObjectiveTask, getObjectivePlan, recordObjectiveIntervention, admitObjectivePlan, admitSketchObjectiveTurn, closeSketchTurnWindow, promoteSketchTurnFixture, sketchResources, progressObjective, applyVerdict, refreshVerifierReport, requestCorrection, getObjectiveProgress };
}
module.exports = {
  STATES, REQUIRED_TABLES, UNRESOLVED_ACTION_STATES, DISPATCHED_ACTION_STATES,
  assertDurableExecutionSchema: assertSchema, inspectObjectiveWakeInvariant, inspectObjectivePlanInvariant, assertObjectivePlanInvariant, PLAN_INVARIANT_VERSION, inspectObjectiveGraphInvariant, assertObjectiveGraphInvariant, GRAPH_INVARIANT_VERSION, inspectObjectiveVerificationInvariant, assertObjectiveVerificationInvariant, VERIFICATION_INVARIANT_VERSION, createDurableExecutionOwnership, deterministicUuid,
};
