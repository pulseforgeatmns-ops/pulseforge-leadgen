'use strict';

/**
 * MAX-P0-005 Package B2 -- ObjectiveTaskAdmission (spec section 3.2).
 *
 * Orchestration only. Order is fixed and every step fails closed:
 *   flags -> tenant-bound actor -> TRUSTED authorization -> persisted-replay check
 *   -> authoritative reads (root + contract, objective, evidence; one DB clock)
 *   -> bounded context assembly -> deterministic specialist selection
 *   -> reviewed Scout plan -> ONE atomic store admission.
 *
 * It never claims, starts, polls or executes a task, never calls a specialist,
 * provider or model, and never changes authorization. Insufficient context or an
 * ineligible specialist is recorded as a bounded, idempotent `objective_intervention`
 * event and creates no child, edge or delegation. Production authorization is
 * default-deny (objectiveAdmissionAuthorization.js), so this module is inert there.
 */
const C = require('./ObjectiveContract');
const P = require('./ObjectivePlan');
const S = require('./SpecialistSelection');
const X = require('./ObjectiveContextAssembler');

class ObjectiveAdmissionError extends Error {
  constructor(code, message, status = 400, details = null) {
    super(message);
    this.name = 'ObjectiveAdmissionError';
    this.code = code;
    this.status = status;
    this.details = details;
  }
}

const SCOUT_NEED = 'acquisition_intelligence';
const CONTEXT_STEP = 'observe';
const SELECTION_PROVIDER = 'deterministic_fixture';

const text = (v, name) => {
  const out = v == null ? '' : String(v).trim();
  if (!out) throw new ObjectiveAdmissionError('objective_admission_invalid', `${name} is required`);
  return out;
};

/** A pool wrapper that can only read: anything that is not SELECT/WITH is refused before it reaches PostgreSQL. */
function readOnlyPool(pool) {
  if (!pool || typeof pool.query !== 'function') throw new ObjectiveAdmissionError('objective_admission_unavailable', 'A PostgreSQL pool is required', 503);
  return Object.freeze({
    query(sql, params) {
      if (typeof sql !== 'string' || !/^\s*(select|with)\b/i.test(sql) || /\b(insert|update|delete|alter|drop|create|truncate)\b/i.test(sql.replace(/'[^']*'/g, ''))) {
        return Promise.reject(new ObjectiveAdmissionError('objective_admission_read_only', 'Objective context assembly is read-only', 500));
      }
      return pool.query(sql, params);
    },
  });
}

/** One database-clock instant per admission attempt. */
async function databaseNow(pool) {
  const r = await pool.query('SELECT clock_timestamp() AS now');
  const now = r.rows[0] && r.rows[0].now;
  if (!(now instanceof Date) || Number.isNaN(now.getTime())) throw new ObjectiveAdmissionError('objective_admission_unavailable', 'The database clock could not be read', 503);
  return now;
}

/** The trusted policy module is resolved at call time and never accepted from the caller. */
async function authorize(pool, actor, tenantId) {
  if (!actor || !actor.id || !actor.authorizedTenantId || String(actor.authorizedTenantId) !== tenantId) {
    throw new ObjectiveAdmissionError('objective_admission_unauthorized', 'authenticated tenant-bound actor is required', 403);
  }
  let decision = null;
  try {
    decision = await require('../../../services/maxReliability/objectiveAdmissionAuthorization').authorizeObjectiveAdmission(pool, actor, tenantId);
  } catch (_) { decision = null; }
  if (!decision || decision.authorized !== true || typeof decision.policy !== 'string' || !decision.policy.trim()) {
    throw new ObjectiveAdmissionError('objective_admission_unauthorized', 'actor is not authorized for objective admission', 403);
  }
  return decision;
}

/** Authoritative readers over PostgreSQL. Evidence is injectable and FAILS CLOSED (unavailable) by default. */
function createReaders({ pool, store, now, objectiveService, evidenceReaders }) {
  const retrievedAt = now.toISOString();
  const rd = {
    async root({ tenantId, rootTaskId }) {
      const task = await store.get({ tenantId, taskId: rootTaskId });
      if (!task) return null;
      const scope = task.executionScope || {};
      return { tenantId: task.tenantId, objectiveId: task.objectiveId, rootTaskId: task.id, role: scope.role,
        contract: task.immutableInput && task.immutableInput.contract, retrievedAt };
    },
    async objective({ tenantId, objectiveId }) {
      const o = await objectiveService.getObjectiveById(objectiveId, { pool, tenantId });
      if (!o) return null;
      return { id: o.id, tenantId: o.tenantId, status: o.status, updatedAt: o.updatedAt, context: o.context, retrievedAt };
    },
    async evidence() { return { status: 'unavailable' }; },
  };
  if (evidenceReaders) {
    if (typeof evidenceReaders.evidence === 'function') rd.evidence = evidenceReaders.evidence;
    if (typeof evidenceReaders.evidenceByRef === 'function') rd.evidenceByRef = evidenceReaders.evidenceByRef;
  }
  return rd;
}

function deps(opts) {
  const pool = opts.pool;
  if (!pool || typeof pool.query !== 'function' || typeof pool.connect !== 'function') {
    throw new ObjectiveAdmissionError('objective_admission_unavailable', 'A PostgreSQL pool is required', 503);
  }
  const store = opts.taskStore || require('../../../services/maxReliability/durableExecutionOwnership').createDurableExecutionOwnership(pool);
  for (const fn of ['get', 'getObjectivePlan', 'recordObjectiveIntervention', 'admitObjectivePlan']) {
    if (typeof store[fn] !== 'function') throw new ObjectiveAdmissionError('objective_admission_unavailable', `task store lacks ${fn}`, 503);
  }
  return { pool, store, objectiveService: opts.objectiveService || require('../../../services/operatorObjectives') };
}

/**
 * Plan (and optionally admit) the reviewed Scout plan for one objective root.
 * `mode: 'preview'` reads and plans only: it writes nothing.
 */
async function run(input, opts, mode) {
  const env = opts.env || process.env;
  if (!C.enabled(env)) return { enabled: false, admitted: false, reason: 'max_p0_005_disabled' };
  const tenantId = text(input.tenantId, 'tenantId');
  const rootTaskId = text(input.rootTaskId, 'rootTaskId');
  const { pool, store, objectiveService } = deps(opts);
  const authorization = await authorize(pool, input.actor, tenantId);

  // A persisted acceptance stays authoritative (truthful replay, even after the contract deadline).
  const existing = await store.getObjectivePlan({ tenantId, rootTaskId });
  if (existing) {
    return { enabled: true, admitted: true, replay: true, outcome: 'replay', rootTaskId, planIdentity: existing.planIdentity, plan: existing.plan, children: existing.children };
  }

  const root = await store.get({ tenantId, taskId: rootTaskId });
  const scope = root && root.executionScope;
  if (!root || !scope || scope.role !== 'root' || root.specialist !== 'max_objective' || !root.objectiveId || root.missionId) {
    throw new ObjectiveAdmissionError('objective_admission_not_found', 'objective root not found', 404);
  }
  const objectiveId = String(root.objectiveId);
  let contract;
  try { contract = C.validateObjectiveContract(root.immutableInput && root.immutableInput.contract, { allowExpired: true }); }
  catch (_) { throw new ObjectiveAdmissionError('objective_admission_not_found', 'objective root not found', 404); }
  const contractFingerprint = C.fingerprint(contract);

  const now = await databaseNow(pool);
  const readers = createReaders({ pool: readOnlyPool(pool), store, now, objectiveService, evidenceReaders: opts.evidenceReaders });
  const needs = input.evidenceNeeds === undefined ? { domains: [], minItems: 0 } : input.evidenceNeeds;

  const refuse = async (reason, detail) => {
    const identity = C.fingerprint({ reason, contractFingerprint, detail });
    if (mode === 'preview') return { enabled: true, admitted: false, outcome: 'refused', reason, detail };
    const recorded = await store.recordObjectiveIntervention({ tenantId, rootTaskId, reason, interventionIdentity: identity, detail: { detail, contractFingerprint } });
    return { enabled: true, admitted: false, outcome: 'refused', reason, detail, intervention: recorded };
  };

  // 1. Bounded context assembly. Any thrown ObjectiveContextError (not found, malformed reader) propagates unchanged.
  const expected = { tenantId, objectiveId, rootTaskId, contract };
  const context = await X.assembleObjectiveContext({
    tenantId, objectiveId, rootTaskId, now,
    steps: [{ stepId: CONTEXT_STEP, capabilityNeed: SCOUT_NEED, evidenceNeeds: needs }],
  }, readers);
  if (!context.admissible) {
    const step = context.snapshot.steps.find((s) => s.stepId === CONTEXT_STEP) || { reasons: [] };
    return refuse('insufficient_context', { reasons: [...(step.reasons || [])].sort(), candidateStatus: step.candidateStatus || null });
  }
  X.assertAdmissible(context, expected);

  // 2. Deterministic, explainable selection for every specialist authority the template uses.
  for (const authority of ['observe', 'recommend']) {
    const selection = S.selectSpecialist({ tenantId, objectiveId, contract, capability: SCOUT_NEED, authority, provider: SELECTION_PROVIDER });
    if (selection.decision !== 'selected') {
      return refuse('no_eligible_specialist', { authority, reason: selection.reason, reasons: selection.reasons, explanationFingerprint: selection.fingerprint });
    }
    S.assertSelectionBinding(selection, { tenantId, objectiveId, contract, tenantPolicy: null });
  }

  // 3. The reviewed template, validated against the same database clock the store will re-check.
  const planContext = X.stepPlanContext(context, CONTEXT_STEP, expected);
  const plan = P.buildScoutPlan({ tenantId, objectiveId, contract, context: planContext, now });
  P.assertAdmissionValidated(plan);
  if (mode === 'preview') {
    return { enabled: true, admitted: false, outcome: 'preview', rootTaskId, planIdentity: plan.fingerprint, plan };
  }

  // 4. One atomic admission. The store re-validates everything against the locked root.
  const admitted = await store.admitObjectivePlan({
    tenantId, rootTaskId, plan, actor: { id: input.actor.id, authorizedTenantId: input.actor.authorizedTenantId },
    authorization: { authorized: true, policy: authorization.policy, actorId: authorization.actorId || String(input.actor.id), tenantId },
  });
  return { enabled: true, ...admitted, outcome: admitted.replay ? 'replay' : 'admitted', plan };
}

/** Read-only: what would be admitted for this root. Writes nothing (no intervention event either). */
function previewObjectivePlan(input = {}, opts = {}) { return run(input, opts, 'preview'); }

/** Admit the reviewed plan: children, edges, delegations and the root plan event, atomically. Executes nothing. */
function admitObjectiveTasks(input = {}, opts = {}) { return run(input, opts, 'admit'); }

module.exports = { ObjectiveAdmissionError, admitObjectiveTasks, previewObjectivePlan, readOnlyPool };
