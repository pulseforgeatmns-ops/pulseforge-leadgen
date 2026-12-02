'use strict';

const { admitObjectiveTasks } = require('../packages/max/objectiveOrchestration/ObjectiveTaskAdmission');

const ADMIT_RE = /\b(admit|start|enqueue)\b.*\b(objective|mission)\b/i;

function actorFromRequest(req, tenantId) {
  const user = req.user || req.session?.user;
  if (!user?.id) return null;
  return {
    id: String(user.id),
    authorizedTenantId: String(tenantId),
    role: user.role || 'operator',
  };
}

async function maybeAdmitObjectiveFromChat(req, { tenantId, question, objectiveId, rootTaskId } = {}) {
  if (!ADMIT_RE.test(String(question || '')) && !objectiveId) return null;
  const actor = actorFromRequest(req, tenantId);
  if (!actor) {
    return {
      handled: true,
      ok: false,
      prose: 'An authenticated tenant-bound operator is required to admit an objective plan.',
      error: 'authentication_required',
    };
  }
  const pool = req.app?.locals?.pool || require('../db');
  const bodyObjectiveId = objectiveId || req.body?.objectiveId || req.body?.context?.objectiveId;
  const bodyRootTaskId = rootTaskId || req.body?.rootTaskId || req.body?.context?.rootTaskId;
  if (!bodyObjectiveId || !bodyRootTaskId) {
    return {
      handled: true,
      ok: false,
      prose: 'Objective admission needs objectiveId and rootTaskId in the request context.',
      error: 'objective_context_required',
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
};