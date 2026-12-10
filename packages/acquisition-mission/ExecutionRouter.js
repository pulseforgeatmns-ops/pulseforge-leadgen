'use strict';

/**
 * ADR-090 / SPEC-171 — Canonical Execution Router.
 *
 * Only this module may dispatch specialists or TME for execution-capable surfaces.
 * Surfaces produce a frozen ExecutionRequest and render the result.
 */

const { asText, nowIso, amoError, clone } = require('./types');
const { SPECIALISTS, CONTRIBUTION_KINDS } = require('./types');
const {
  RUNTIME_OWNERS,
  MISSION_RUNTIME_BOUNDARY_VIOLATION,
  resolveMissionRuntimeOwner,
} = require('./MissionRuntimeOwnership');
const { isRolledBackExecution } = require('./ExecutionErrors');
const { shouldAutoConsumeDiscoveryApproval } = require('./OperatorDecisionPolicy');
const { AUTONOMOUS_OPERATOR_ID } = require('./MissionProgression');
const {
  EXECUTION_INTENTS,
  EXECUTION_SOURCES,
  createExecutionRequest,
  isCanonicalExecutionRequest,
  isDiscoveryIntent,
  actionFromIntent,
  specialistForIntent,
} = require('./ExecutionRequest');

const READ_ONLY_MODES = new Set(['read_only', 'execution_disabled']);

/** @type {object[]} */
const _routerAudit = [];

const { classifyExecutionEvidence } = require('./ExecutionEvidence');
const {
  AUTHORIZATION_CONSTRAINT_BLOCKED,
  assertActionAuthorized,
  evaluateAction,
  intentActionClass,
  missionHasSyntheticEvidence,
  assertNotSyntheticForAction,
} = require('./AuthorizationConstraints');
const { assertResearchPlanningComplete } = require('./ResearchPlanning');

const { beginDurableTask } = require('./DurableTaskRouting');
const { ownershipEnforced, ownershipError, isOfflineEvaluation } = require('../../services/maxReliability/executionOwnershipPolicy');

function cerError(code, message, extras = {}) {
  const err = amoError(code, message);
  err.spec = 'SPEC-171';
  Object.assign(err, extras);
  return err;
}

function recordRouterAudit(entry = {}) {
  const row = {
    spec: 'SPEC-171',
    id: entry.id || entry.requestId || null,
    requestId: entry.requestId || null,
    source: entry.source || null,
    intent: entry.intent || null,
    missionId: entry.missionId || null,
    operatorId: entry.operatorId || null,
    runtimeOwner: entry.runtimeOwner || null,
    specialist: entry.specialist || null,
    action: entry.action || null,
    outcome: entry.outcome || null,
    replay: entry.replay === true,
    parentRequestId: entry.parentRequestId || null,
    transactionId: entry.transactionId || null,
    errorCode: entry.errorCode || null,
    executionState: entry.executionState || null,
    at: entry.at || nowIso(),
    request: entry.request && typeof entry.request === 'object' ? clone(entry.request) : null,
  };
  _routerAudit.push(row);
  if (typeof process !== 'undefined' && process.env.NODE_ENV !== 'test' && !process.env.NODE_TEST_CONTEXT) {
    console.info('[CER_EXECUTION_AUDIT]', JSON.stringify({
      requestId: row.requestId,
      intent: row.intent,
      source: row.source,
      outcome: row.outcome,
      missionId: row.missionId,
    }));
  }
  return clone(row);
}

function listExecutionRouterAudit(filter = {}) {
  return _routerAudit
    .filter((row) => {
      if (filter.requestId && row.requestId !== filter.requestId) return false;
      if (filter.missionId && row.missionId !== filter.missionId) return false;
      if (filter.intent && row.intent !== filter.intent) return false;
      return true;
    })
    .map(clone);
}

function clearExecutionRouterAudit() {
  _routerAudit.length = 0;
}

function getExecutionRequestAudit(requestId) {
  return listExecutionRouterAudit({ requestId });
}

function defaultHandlers() {
  const approval = require('../max/workspace/AmoOperatorApproval');
  const { runAutonomousProgression } = require('./MissionProgression');
  return {
    [EXECUTION_INTENTS.APPROVE_PLAN]: (ctx) => approval.advancePlanAfterApproval(ctx),
    [EXECUTION_INTENTS.APPROVE_DISCOVERY]: (ctx) => approval.advanceDiscoveryAfterApproval(ctx),
    [EXECUTION_INTENTS.START_DISCOVERY]: (ctx) => approval.advanceDiscoveryAfterApproval(ctx),
    [EXECUTION_INTENTS.CONTINUE_INVESTIGATION]: (ctx) =>
      approval.advanceDiscoveryInvestigationAfterApproval(ctx),
    [EXECUTION_INTENTS.APPROVE_PRIORITIZATION]: (ctx) => approval.advancePrioritizationAfterApproval(ctx),
    [EXECUTION_INTENTS.CLARIFY_PLAN]: (ctx) => approval.advancePlanClarification(ctx),
    [EXECUTION_INTENTS.CANCEL_PLAN]: (ctx) => approval.cancelMissionPlan(ctx),
    [EXECUTION_INTENTS.EDIT_PLAN]: (ctx) => approval.beginPlanEdit(ctx),
    [EXECUTION_INTENTS.APPLY_PLAN_EDITS]: (ctx) => approval.applyPlanEdits(ctx),
    [EXECUTION_INTENTS.AUTONOMOUS_PROGRESSION]: (ctx) => runAutonomousProgression({
      engine: ctx.engine,
      missionId: ctx.mission.id,
      tenantId: ctx.tenantId,
      operatorId: ctx.operatorId,
      allowFixtureFallback: ctx.allowFixtureFallback,
      persist: ctx.persist,
      pool: ctx.pool,
      persistStage: ctx.persistStage,
      runPaige: ctx.runPaige,
      runMax: ctx.runMax,
      runEmmett: ctx.runEmmett,
      infrastructureSnapshot: ctx.infrastructureSnapshot,
    }),
    [EXECUTION_INTENTS.MISSION_CONTINUATION]: (ctx) => runAutonomousProgression({
      engine: ctx.engine,
      missionId: ctx.mission.id,
      tenantId: ctx.tenantId,
      operatorId: ctx.operatorId,
      allowFixtureFallback: ctx.allowFixtureFallback,
      maxSteps: 1,
      persist: ctx.persist,
      pool: ctx.pool,
      persistStage: ctx.persistStage,
      runPaige: ctx.runPaige,
      runMax: ctx.runMax,
      runEmmett: ctx.runEmmett,
      infrastructureSnapshot: ctx.infrastructureSnapshot,
    }),
    [EXECUTION_INTENTS.DECIDE_ACQUISITION_APPROACH]: (ctx) =>
      approval.advanceAcquisitionApproach(ctx),
    [EXECUTION_INTENTS.RECONCILE_ACQUISITION_APPROACH]: (ctx) =>
      approval.reconcileLegacyAcquisitionApproach(ctx),
    [EXECUTION_INTENTS.ASSESS_PAID_ACQUISITION]: (ctx) =>
      approval.advancePennyPaidAcquisition(ctx),
    [EXECUTION_INTENTS.GENERATE_VARIANTS]: (ctx) => approval.advancePaigeVariants(ctx),
    [EXECUTION_INTENTS.GENERATE_CAPACITY]: (ctx) => approval.advanceEmmettCapacity(ctx),
    [EXECUTION_INTENTS.REVISE_PREPARED_OUTREACH]: (ctx) => approval.advancePreparedOutreachRevision(ctx),
    [EXECUTION_INTENTS.APPROVE_EXECUTION]: (ctx) => approval.advanceExecutionAfterApproval(ctx),
    [EXECUTION_INTENTS.EXECUTE_OUTBOUND]: (ctx) => {
      const { advanceExecuteOutbound } = require('../max/workspace/EmmettOutboundExecution');
      return advanceExecuteOutbound(ctx);
    },
    [EXECUTION_INTENTS.OPERATOR_APPROVED]: async (ctx) => {
      const question = (ctx.executionRequest.payload && ctx.executionRequest.payload.question) || '';
      try {
        ctx.engine.contribute(
          ctx.mission.id,
          {
            specialist: SPECIALISTS.OPERATOR,
            kind: CONTRIBUTION_KINDS.APPROVAL,
            payload: {
              approved: true,
              command: question,
              action: 'operator_approved',
              executionRequestId: ctx.executionRequest.id,
            },
          },
          { tenantId: ctx.tenantId }
        );
      } catch (_) {
        /* approval may already exist — mission still owns the turn */
      }
      return {
        snapshot: ctx.engine.inspect(ctx.mission.id, { tenantId: ctx.tenantId }),
        executionRequestId: ctx.executionRequest.id,
      };
    },
  };
}

function assertRequest(request) {
  if (!isCanonicalExecutionRequest(request)) {
    throw cerError('cer_invalid', 'Execution Router requires a frozen Canonical Execution Request.');
  }
}

function assertPermissions(request) {
  const permissions = request.permissions || {};
  if (permissions.canExecute === false) {
    throw cerError(
      'cer_permission_denied',
      'Execution is not permitted for this request.',
      { requestId: request.id }
    );
  }
  const mutating = request.intent !== EXECUTION_INTENTS.OPERATOR_APPROVED;
  const autonomous = request.executionMode === 'autonomous'
    || request.operatorId === AUTONOMOUS_OPERATOR_ID;
  if (mutating && !request.operatorId && !autonomous) {
    throw cerError(
      'cer_permission_denied',
      'Mutating execution requires an operatorId.',
      { requestId: request.id, intent: request.intent }
    );
  }
}

function assertExecutionPolicy(request) {
  const mode = asText(request.executionMode);
  if (READ_ONLY_MODES.has(mode)) {
    throw cerError(
      'cer_policy_blocked',
      `Execution policy '${mode}' forbids dispatch.`,
      { requestId: request.id, executionMode: mode }
    );
  }
}

function assertRuntimeOwnership(request, mission) {
  const owner = resolveMissionRuntimeOwner(mission || request.missionId);
  if (!owner) {
    throw cerError(
      'cer_runtime_owner_required',
      'Execution Router could not resolve mission runtime ownership.',
      { requestId: request.id, missionId: request.missionId }
    );
  }
  if (request.runtimeOwner && owner !== request.runtimeOwner) {
    throw cerError(
      MISSION_RUNTIME_BOUNDARY_VIOLATION,
      `Execution Request runtimeOwner '${request.runtimeOwner}' does not match mission owner '${owner}'.`,
      {
        requestId: request.id,
        missionId: request.missionId,
        owner,
        attemptedRuntime: request.runtimeOwner,
      }
    );
  }
  return owner;
}

function handlerContext(request, context, mission, runtimeOwner) {
  const question = (request.payload && request.payload.question)
    || context.question
    || request.intent;
  const payload = request.payload || {};
  const owner = runtimeOwner || request.runtimeOwner || resolveMissionRuntimeOwner(mission);
  return {
    engine: context.engine,
    mission,
    tenantId: context.tenantId,
    question,
    operatorId: request.operatorId || context.operatorId || null,
    runScout: context.runScout,
    runPaige: context.runPaige,
    runMax: context.runMax,
    runMaxApproach: context.runMaxApproach,
    runPenny: context.runPenny,
    runEmmett: context.runEmmett,
    infrastructureSnapshot: context.infrastructureSnapshot,
    acquisitionEvidence: context.acquisitionEvidence || payload.acquisitionEvidence,
    knownAcquisitionHistory: context.knownAcquisitionHistory || payload.knownAcquisitionHistory,
    conversionReadiness: context.conversionReadiness || payload.conversionReadiness,
    measurementReadiness: context.measurementReadiness || payload.measurementReadiness,
    candidatePaidChannels: context.candidatePaidChannels || payload.candidatePaidChannels,
    platformEvidence: context.platformEvidence || payload.platformEvidence,
    resolveAccounts: context.resolveAccounts || payload.resolveAccounts,
    observationWindow: context.observationWindow || payload.observationWindow,
    http: context.http || payload.http,
    skipPlatformEvidenceCollection: context.skipPlatformEvidenceCollection
      ?? payload.skipPlatformEvidenceCollection,
    availableBudget: context.availableBudget || payload.availableBudget,
    scoutCompanies: context.scoutCompanies,
    scoutPeople: context.scoutPeople,
    allowFixtureFallback: context.allowFixtureFallback,
    sendEmail: context.sendEmail,
    governedApproval: context.governedApproval,
    governedEnvelopeId: context.governedEnvelopeId,
    governedManifestCandidateIds: context.governedManifestCandidateIds,
    governedRefillItem: context.governedRefillItem,
    resolveProspectAttributes: context.resolveProspectAttributes,
    senderIdentity: context.senderIdentity,
    canonicalSender: context.canonicalSender,
    client: context.client,
    loadClient: context.loadClient,
    brevoState: context.brevoState,
    senderReadiness: context.senderReadiness,
    requireProviderReadiness: context.requireProviderReadiness,
    audit: context.audit,
    persist: context.persist,
    pool: context.pool,
    persistStage: context.persistStage,
    preinitializedSchema: context.preinitializedSchema === true,
    maxSends: context.maxSends || payload.maxSends,
    returnToStage: context.returnToStage || payload.returnToStage || null,
    prospectId: context.prospectId || payload.prospectId || null,
    prospectIds: context.prospectIds || payload.prospectIds || null,
    context: context.planningContext || context.context,
    executionRequest: request,
    // ADR-089 / SPEC-170 — AMO-owned missions never receive Mission Engine.
    missionEngine: owner === RUNTIME_OWNERS.AMO ? null : (context.missionEngine || null),
    executionContext: {
      spec: 'SPEC-171',
      request,
      runtimeOwner: owner,
    },
  };
}

function resolveMission(request, context) {
  const engine = context.engine;
  if (!engine) {
    throw cerError('cer_invalid', 'Execution Router requires a mission engine.');
  }
  if (!request.missionId) {
    throw cerError('cer_invalid', 'Execution Request is missing missionId.');
  }
  const mission = typeof engine.get === 'function'
    ? engine.get(request.missionId, context.tenantId)
    : null;
  if (!mission) {
    throw amoError('amo_mission_not_found', `Unknown mission: ${request.missionId}`);
  }
  return mission;
}

function persistOpts(context = {}) {
  if (context.persist === false) {
    return { persist: false, pool: context.pool, persistStage: context.persistStage };
  }
  if (typeof context.persistStage === 'function') {
    return { persistStage: context.persistStage, pool: context.pool, persist: context.persist };
  }
  if (context.pool) {
    return { persist: true, pool: context.pool };
  }
  if (context.persist === true) {
    return { persist: true, pool: context.pool || null };
  }
  return {};
}

async function dispatch(request, context, mission, handlers, runtimeOwner) {
  const intent = isDiscoveryIntent(request.intent)
    ? EXECUTION_INTENTS.APPROVE_DISCOVERY
    : request.intent;
  const handler = handlers[request.intent] || handlers[intent];
  if (typeof handler !== 'function') {
    throw cerError('cer_unknown_intent', `No router handler for intent ${request.intent}.`);
  }
  const ctx = {
    ...handlerContext(request, context, mission, runtimeOwner),
    ...persistOpts(context),
  };
  try {
    const executionResult = await handler(ctx);
    return { executionResult, rolledBack: false };
  } catch (err) {
    if (isRolledBackExecution(err)) {
      const snapshot = context.engine.inspect(mission.id, { tenantId: context.tenantId });
      return {
        executionResult: {
          rolledBack: true,
          rollbackReason: err.rollbackReason || err.message || null,
          error: err,
          snapshot,
          transactionId: err.transactionId,
        },
        rolledBack: true,
      };
    }
    throw err;
  }
}

async function maybeChainAutonomousDiscovery(request, context, dispatched, handlers) {
  if (request.intent !== EXECUTION_INTENTS.APPROVE_PLAN) return dispatched;
  const executionResult = dispatched.executionResult;
  if (!executionResult || executionResult.rolledBack || executionResult.alreadyExecuted) {
    return dispatched;
  }
  const snapshot = executionResult.snapshot
    || (context.engine && context.engine.inspect(request.missionId, { tenantId: context.tenantId }));
  const executionPolicy = request.executionMode || context.executionPolicy || null;
  if (!shouldAutoConsumeDiscoveryApproval(snapshot, executionPolicy)) {
    return dispatched;
  }

  const child = createExecutionRequest({
    source: request.source,
    missionId: request.missionId,
    operatorId: request.operatorId || AUTONOMOUS_OPERATOR_ID,
    intent: EXECUTION_INTENTS.APPROVE_DISCOVERY,
    stage: 'discover',
    executionMode: request.executionMode,
    permissions: request.permissions,
    runtimeOwner: request.runtimeOwner,
    objective: request.objective,
    payload: {
      question: 'Autonomous execution policy. Discovery approval auto-consumed.',
    },
    metadata: {
      autoConsumed: true,
      parentRequestId: request.id,
    },
  });

  const childRouted = await routeExecutionRequest(child, {
    ...context,
    handlers,
    question: child.payload.question,
    afterDispatch: undefined,
    // MAX-P0-004 — the chained step runs under the parent's task and fence;
    // a second task for the same mission could never be claimed alongside it.
    durableTasks: null,
  });
  return {
    ...childRouted,
    parentRequest: request,
    autoConsumedDiscoveryApproval: true,
    planResult: executionResult,
  };
}

/**
 * Dispatch a frozen Canonical Execution Request.
 * @param {object} request
 * @param {object} [context]
 * @returns {Promise<object>}
 */
function assertTenantPilotPolicy(request, mission, context = {}) {
  const policy = require('../../utils/tenantPilotPolicy');
  const tenants = [request.tenantId, request.metadata && request.metadata.tenantId, context.tenantId,
    mission && (mission.tenantId ?? mission.clientId)];
  for (const tenant of tenants) {
    const decision = policy.decide(tenant, policy.CAPABILITY.MISSION_EXECUTION, { intent: request.intent });
    if (!decision.allowed) {
      recordRouterAudit({ requestId: request.id, source: request.source, intent: request.intent,
        operatorId: request.operatorId, runtimeOwner: 'tenant_pilot_policy', specialist: 'none',
        action: 'execution_denied', outcome: policy.CODE, request });
      throw cerError(policy.CODE, 'This workspace is a prospecting-only pilot: mission execution is not permitted.', {
        requestId: request.id, intent: request.intent, tenantId: decision.tenantId, statusCode: 403,
      });
    }
  }
}

async function routeExecutionRequest(request, context = {}) {
  assertRequest(request);
  assertPermissions(request);
  assertExecutionPolicy(request);
  // Prospecting-only pilot tenants: no specialist-dispatching intent runs,
  // whichever surface (Max, workspace button, REST, autonomy) produced it.
  assertTenantPilotPolicy(request, null, context);

  // PF-CLARITY-001: a review-only resource intent, never a synthetic mission.
  // This fixed handler cannot dispatch specialists, TME, publishing or deployment.
  // All existing mission intents continue through ownership resolution below.
  if (request.intent === EXECUTION_INTENTS.REVIEW_CLARITY_RECOMMENDATION) {
    const executionResult = await require('../../services/clarityRecommendations')
      .routeClarityDecision(request, context);
    const audit = recordRouterAudit({ requestId: request.id, source: request.source,
      intent: request.intent, operatorId: request.operatorId, runtimeOwner: 'clarity_review',
      specialist: 'operator', action: 'clarity_recommendation_reviewed',
      outcome: executionResult.replay ? 'already_executed' : 'review_recorded', request });
    return { spec: 'SPEC-171', request, executionResult, audit, routed: true,
      runtimeOwner: 'clarity_review', specialist: 'operator', action: 'clarity_recommendation_reviewed' };
  }

  // Sketch site objectives are Max-owned, not acquisition missions. This is
  // the sole canonical ingress for the Phase 1 admission contract. It is
  // deliberately non-dispatching until objective policy, durable admission,
  // artifact storage and an adapter receive separate reviewed authorization.
  if (request.intent === EXECUTION_INTENTS.SKETCH_ADMISSION) {
    const proposal = request.payload && Object.keys(request.payload).length === 1 && request.payload.sketchProposal;
    const executionResult = proposal
      ? await require('../max/sketch/StageAAdmission').reviewSketchStageA(request, context)
      : require('../max/sketch/Admission').reviewSketchAdmission(request, context);
    const audit = recordRouterAudit({ requestId: request.id, source: request.source,
      intent: request.intent, operatorId: request.operatorId, runtimeOwner: 'max_objective',
      specialist: 'sketch', action: 'sketch_admission_reviewed', outcome: executionResult.reason,
      executionState: 'blocked', request });
    return { spec: 'SPEC-171', request, executionResult, audit, routed: true,
      runtimeOwner: 'max_objective', specialist: 'sketch', action: 'sketch_admission_reviewed' };
  }

  const mission = resolveMission(request, context);
  assertTenantPilotPolicy(request, mission, context);
  const runtimeOwner = assertRuntimeOwnership(request, mission);
  const handlers = context.handlers || defaultHandlers();
  const specialist = specialistForIntent(request.intent);
  const action = actionFromIntent(request.intent);
  const replay = context.replay === true;

  // P0 — durable mission restrictions are checked before any handler runs.
  // TME re-checks per stage, so autonomous chains are covered as well.
  const actionClass = intentActionClass(request.intent);
  const verdict = evaluateAction(mission, actionClass);
  if (!verdict.allowed) {
    recordRouterAudit({
      requestId: request.id,
      source: request.source,
      intent: request.intent,
      missionId: request.missionId,
      operatorId: request.operatorId,
      runtimeOwner,
      specialist,
      action,
      outcome: 'blocked_by_constraint',
      executionState: 'blocked',
      errorCode: AUTHORIZATION_CONSTRAINT_BLOCKED,
      replay,
      request,
    });
    assertActionAuthorized(mission, actionClass, { requestId: request.id, intent: request.intent });
  }
  // P0 — discovery never runs on a plan whose research planning was deferred
  // (review-only). Collecting and approving it is required first.
  try {
    assertResearchPlanningComplete(mission, actionClass, { requestId: request.id, intent: request.intent });
  } catch (err) {
    recordRouterAudit({
      requestId: request.id, source: request.source, intent: request.intent, missionId: request.missionId,
      operatorId: request.operatorId, runtimeOwner, specialist, action,
      outcome: 'blocked_research_planning', executionState: 'blocked',
      errorCode: err.code, replay, request,
    });
    throw err;
  }
  if (missionHasSyntheticEvidence(mission)) {
    try {
      assertNotSyntheticForAction(mission, actionClass, { requestId: request.id, intent: request.intent });
    } catch (err) {
      recordRouterAudit({
        requestId: request.id, source: request.source, intent: request.intent, missionId: request.missionId,
        operatorId: request.operatorId, runtimeOwner, specialist, action,
        outcome: 'blocked_synthetic_evidence', executionState: 'blocked',
        errorCode: err.code, replay, request,
      });
      throw err;
    }
  }

  // MAX-P0-004 P2 — opt-in durable task ownership (context.durableTasks). The
  // task is accepted before any specialist code runs; a replay of an accepted
  // key returns the recorded task and never dispatches again.
  // MAX-P0-004 criterion 1 — with durable tasks enabled, every routed execution
  // is task-owned. The only alternative is non-durable offline evaluation: no
  // pool, nothing persisted, and discovery only with an injected Scout runner.
  if (ownershipEnforced() && !context.durableTasks) {
    const offlineOk = isOfflineEvaluation() && !context.pool && context.persist !== true
      && (!isDiscoveryIntent(request.intent)
        || (typeof context.runScout === 'function' && context.runScout.offlineFixture === true));
    if (!offlineOk) {
      recordRouterAudit({ requestId: request.id, source: request.source, intent: request.intent, missionId: request.missionId,
        operatorId: request.operatorId, runtimeOwner, specialist, action, outcome: 'blocked_no_task_owner',
        executionState: 'blocked', errorCode: 'durable_task_owner_required', replay, request });
      throw ownershipError('durable_task_owner_required',
        'Execution requires durable task ownership (MAX_DURABLE_TASKS is enabled); nothing ran.', { requestId: request.id });
    }
  }
  const taskRun = await beginDurableTask(request, context, mission, { specialist });
  if (taskRun && taskRun.replay) {
    const audit = recordRouterAudit({
      requestId: request.id, source: request.source, intent: request.intent, missionId: request.missionId,
      operatorId: request.operatorId, runtimeOwner, specialist, action,
      outcome: 'durable_task_replay', executionState: taskRun.replay.state, replay: true, request,
    });
    return {
      spec: 'SPEC-171', request, action, specialist, runtimeOwner,
      executionResult: { alreadyExecuted: taskRun.replay.state === 'completed', durableTaskReplay: true },
      snapshot: context.engine && context.engine.inspect(mission.id, { tenantId: context.tenantId }),
      audit, replay: true, autoConsumedDiscoveryApproval: false, planResult: null,
      execution: { state: replayExecutionState(taskRun.replay.state), reason: `durable_task_${taskRun.replay.state}` },
      durableTask: taskRun.replay,
      routed: true,
    };
  }

  let dispatched;
  let chained;
  try {
    const runDispatch = async () => {
      const first = await dispatch(request, context, mission, handlers, runtimeOwner);
      // A caller's follow-on durable write for this request (e.g. persisting a
      // cancellation) runs here, inside the same task and fence.
      if (typeof context.afterDispatch === 'function' && !(first.executionResult && first.executionResult.rolledBack)) {
        await context.afterDispatch(first);
      }
      return { first, chainedResult: await maybeChainAutonomousDiscovery(request, context, first, handlers) };
    };
    const out = taskRun ? await taskRun.run(runDispatch) : await runDispatch();
    dispatched = out.first;
    chained = out.chainedResult;
  } catch (err) {
    if (taskRun) err.durableTask = await taskRun.failed(err);
    throw err;
  }

  let snapshot;
  let outcome;
  let execution;
  let durableTask;
  try {
  snapshot = (chained.executionResult && chained.executionResult.snapshot)
    || (context.engine && context.engine.inspect(mission.id, { tenantId: context.tenantId }));

  outcome = chained.executionResult && chained.executionResult.rolledBack
    ? 'rolled_back'
    : chained.executionResult && chained.executionResult.alreadyExecuted
      ? 'already_executed'
      : chained.autoConsumedDiscoveryApproval
        ? 'auto_consumed_discovery'
        : 'dispatched';

  // P0 — dispatch is not completion. Classify the result against structural
  // commit/rollback evidence; only verified states may be reported as done.
  execution = classifyExecutionEvidence({
    request: chained.autoConsumedDiscoveryApproval && chained.request ? chained.request : request,
    executionResult: chained.executionResult,
    specialist: chained.specialist || specialist,
    runtimeOwner,
    tenantId: context.tenantId,
  });

  durableTask = taskRun ? await taskRun.finish(execution) : null;
  } catch (err) {
    // Never leave a task's lease heartbeat running: any failure after dispatch
    // still ends ownership. If the stage already committed, mission state did
    // change: record it as unverified (awaiting_verification), never as a
    // clean failure. Otherwise fail (which escalates if an effect may have
    // happened).
    if (taskRun) {
      const result = chained && chained.executionResult;
      const committed = Boolean(result && !result.rolledBack && (result.committed === true || result.transactionId));
      err.durableTask = committed
        ? await taskRun.finish({ state: 'outcome_unknown', reason: 'post_dispatch_error' })
        : await taskRun.failed(err);
    }
    throw err;
  }

  const audit = recordRouterAudit({
    requestId: request.id,
    source: request.source,
    intent: request.intent,
    missionId: request.missionId,
    executionState: execution.state,
    operatorId: request.operatorId,
    runtimeOwner,
    specialist,
    action: chained.action || action,
    outcome,
    replay,
    parentRequestId: request.metadata && request.metadata.parentRequestId,
    transactionId: chained.executionResult && chained.executionResult.transactionId,
    request,
  });

  return {
    spec: 'SPEC-171',
    request,
    action: chained.autoConsumedDiscoveryApproval
      ? 'discovery_approved'
      : (chained.action || action),
    specialist,
    runtimeOwner,
    executionResult: chained.executionResult,
    snapshot,
    audit,
    replay,
    autoConsumedDiscoveryApproval: chained.autoConsumedDiscoveryApproval === true,
    planResult: chained.planResult || null,
    execution,
    // Present only for task-owned requests: the default (disabled) result is unchanged.
    ...(durableTask ? { durableTask } : {}),
    routed: true,
  };
}

/** MAX-P0-004 — honest execution state for a replayed task (never "unknown" when it is known). */
function replayExecutionState(taskState) {
  if (taskState === 'completed') return 'already_executed';
  if (taskState === 'failed') return 'failed';
  if (taskState === 'cancelled') return 'blocked';
  return 'outcome_unknown';
}

/**
 * Replay a previously created CER. Same id, same contract, new audit row.
 * @param {object} request
 * @param {object} [context]
 */
async function replayExecutionRequest(request, context = {}) {
  return routeExecutionRequest(request, { ...context, replay: true });
}

module.exports = {
  EXECUTION_INTENTS,
  EXECUTION_SOURCES,
  routeExecutionRequest,
  replayExecutionRequest,
  recordRouterAudit,
  listExecutionRouterAudit,
  clearExecutionRouterAudit,
  getExecutionRequestAudit,
  defaultHandlers,
};
