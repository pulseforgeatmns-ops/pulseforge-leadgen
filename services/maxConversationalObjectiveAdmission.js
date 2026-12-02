'use strict';

const operatorObjectives = require('./operatorObjectives');
const ObjectiveContract = require('../packages/max/objectiveOrchestration/ObjectiveContract');
const { admitObjectiveTasks } = require('../packages/max/objectiveOrchestration/ObjectiveTaskAdmission');
const { createDurableExecutionOwnership } = require('./maxReliability/durableExecutionOwnership');

const ADMIT_RE = /\b(admit|start|enqueue)\b.*\b(objective|mission|plan)\b/i;
const HOUR_MS = 3600 * 1000;

function actorFromRequest(req, tenantId) {
  const user = req.user || req.session?.user;
  if (!user?.id) return null;
  return {
    id: String(user.id),
    authorizedTenantId: String(tenantId),
    role: user.role || 'operator',
  };
}

function wantsDurableAdmission(question) {
  return ADMIT_RE.test(String(question || ''));
}

function establishmentFromChatQuestion(question) {
  const raw = String(question || '');
  const withoutAdmissionTail = raw.replace(/\b(admit|start|enqueue)\b[\s\S]*$/i, '').trim();
  return (
    operatorObjectives.detectObjectiveEstablishment(withoutAdmissionTail)
    || operatorObjectives.detectObjectiveEstablishment(raw)
  );
}

function defaultChatObjectiveContract() {
  const deadline = new Date(Date.now() + HOUR_MS).toISOString();
  return ObjectiveContract.validateObjectiveContract({
    successPredicates: ['lead_list_ready'],
    allowedSpecialists: ['scout'],
    allowedProviders: ['deterministic_fixture'],
    evidenceFreshnessMs: 60_000,
    deadlineAt: deadline,
    plan: { maxSteps: 5, maxChildren: 5, maxReplans: 2, maxRetries: 4 },
    budget: { caps: { usd: 1, calls: 10 } },
    wakeConditions: ['objective_accepted'],
    verification: {
      initialPollMs: 5000,
      maxPollMs: 60_000,
      maxAttempts: 3,
      backoffMultiplier: 2,
      deadlineAt: new Date(Date.now() + HOUR_MS / 2).toISOString(),
    },
    escalationPolicy: 'operator',
  });
}

async function establishObjectiveFromChat(pool, { tenantId, question, actor, contextExtra = {} }) {
  const establish = operatorObjectives.detectObjectiveEstablishment(question);
  if (!establish || establish.kind !== 'establish') return null;
  let clientId = null;
  if (establish.scope === 'client') {
    clientId = Number.isFinite(Number(tenantId)) ? Number(tenantId) : null;
    if (clientId == null) {
      return {
        handled: true,
        ok: false,
        prose: 'Client-scoped objectives need an active tenant client context.',
        error: 'client_scope_required',
      };
    }
  }
  const created = await operatorObjectives.createOperatorObjective(
    {
      tenantId: String(tenantId),
      scope: establish.scope,
      clientId,
      title: establish.title,
      objectiveText: establish.objectiveText,
      timeHorizon: establish.timeHorizon,
      currentPhase: establish.currentPhase || 'Thesis / problem exposure',
      aliases: establish.aliases,
      context: {
        ...(establish.context || {}),
        ...(contextExtra && typeof contextExtra === 'object' ? contextExtra : {}),
      },
      createdBy: `max_chat_operator_${actor.id}`,
    },
    { pool, tenantId: String(tenantId) },
  );
  return created;
}

async function admitDurablePlanFromChat(pool, { tenantId, objectiveId, rootTaskId, actor }) {
  const tasks = createDurableExecutionOwnership(pool);
  let rootId = rootTaskId ? String(rootTaskId) : null;
  let rootAdmission = null;
  if (!rootId) {
    rootAdmission = await ObjectiveContract.admitObjectiveRoot(
      {
        tenantId: String(tenantId),
        objectiveId: String(objectiveId),
        contract: defaultChatObjectiveContract(),
        actor,
      },
      { pool, objectiveOpts: { pool }, taskStore: tasks },
    );
    if (rootAdmission?.enabled === false) {
      return {
        handled: true,
        ok: true,
        prose: 'The objective was saved. Durable admission is disabled in this environment (MAX_AUTONOMOUS_OBJECTIVES / MAX_DURABLE_TASKS).',
        error: 'max_p0_005_disabled',
        objectiveId: String(objectiveId),
        durableAdmission: rootAdmission,
      };
    }
    rootId = rootAdmission.task.id;
  }
  const result = await admitObjectiveTasks(
    {
      tenantId: String(tenantId),
      objectiveId: String(objectiveId),
      rootTaskId: rootId,
      actor,
    },
    { pool },
  );
  return {
    handled: true,
    ok: true,
    prose: result.outcome === 'replay'
      ? 'That objective plan was already admitted; nothing new was created.'
      : 'The objective was saved and its plan was admitted for durable orchestration. No specialist execution has started.',
    objectiveId: String(objectiveId),
    rootTaskId: rootId,
    admission: result,
    rootAdmission,
  };
}

async function maybeAdmitObjectiveFromChat(req, { tenantId, question, objectiveId, rootTaskId } = {}) {
  const text = String(question || '');
  const establishCue = establishmentFromChatQuestion(text);
  const handlesTurn = Boolean(establishCue) || wantsDurableAdmission(text) || Boolean(objectiveId);
  if (!handlesTurn) return null;

  const actor = actorFromRequest(req, tenantId);
  if (!actor) {
    return {
      handled: true,
      ok: false,
      prose: 'An authenticated tenant-bound operator is required for objective establishment or admission.',
      error: 'authentication_required',
    };
  }

  const pool = req.app?.locals?.pool || require('../db');
  let establishedObjective = null;

  if (establishCue) {
    try {
      const contextExtra = req.body?.context && typeof req.body.context === 'object' ? req.body.context : {};
      const created = await establishObjectiveFromChat(pool, { tenantId, question: text, actor, contextExtra });
      if (created?.handled === true) return created;
      establishedObjective = created;
    } catch (error) {
      return {
        handled: true,
        ok: false,
        prose: error.message || 'Objective establishment was refused.',
        error: error.code || 'objective_establishment_refused',
      };
    }
    if (!wantsDurableAdmission(text)) {
      return {
        handled: true,
        ok: true,
        prose: operatorObjectives.formatObjectiveCreatedResponse(establishedObjective),
        route: 'objective_established',
        objectiveId: establishedObjective.id,
        objective: operatorObjectives.envelopeObjective(establishedObjective),
      };
    }
  }

  const bodyObjectiveId = objectiveId
    || req.body?.objectiveId
    || req.body?.context?.objectiveId
    || establishedObjective?.id;
  const bodyRootTaskId = rootTaskId || req.body?.rootTaskId || req.body?.context?.rootTaskId;

  if (!bodyObjectiveId) {
    return {
      handled: true,
      ok: false,
      prose: 'Objective admission needs objectiveId in the request context, or an establishment message that creates one first.',
      error: 'objective_context_required',
    };
  }

  if (establishedObjective && wantsDurableAdmission(text)) {
    try {
      return await admitDurablePlanFromChat(pool, {
        tenantId,
        objectiveId: bodyObjectiveId,
        rootTaskId: bodyRootTaskId,
        actor,
      });
    } catch (error) {
      return {
        handled: true,
        ok: false,
        prose: error.message || 'Objective admission was refused.',
        error: error.code || 'objective_admission_refused',
        objectiveId: String(bodyObjectiveId),
        objective: establishedObjective ? operatorObjectives.envelopeObjective(establishedObjective) : null,
      };
    }
  }

  if (!bodyRootTaskId) {
    return {
      handled: true,
      ok: false,
      prose: 'Objective plan admission needs rootTaskId, or include both establishment and admission language so Max can admit the root contract.',
      error: 'objective_context_required',
      objectiveId: String(bodyObjectiveId),
    };
  }

  try {
    const result = await admitObjectiveTasks({
      tenantId: String(tenantId),
      objectiveId: String(bodyObjectiveId),
      rootTaskId: String(bodyRootTaskId),
      actor,
    }, { pool });
    return {
      handled: true,
      ok: true,
      prose: result.outcome === 'replay'
        ? 'That objective plan was already admitted; nothing new was created.'
        : 'The objective plan was admitted for durable orchestration. No specialist execution has started.',
      admission: result,
      objectiveId: String(bodyObjectiveId),
      rootTaskId: String(bodyRootTaskId),
    };
  } catch (error) {
    return {
      handled: true,
      ok: false,
      prose: error.message || 'Objective admission was refused.',
      error: error.code || 'objective_admission_refused',
    };
  }
}

module.exports = {
  maybeAdmitObjectiveFromChat,
  defaultChatObjectiveContract,
};