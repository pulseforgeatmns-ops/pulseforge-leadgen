'use strict';

const { buildLivingWorkspaceSelectionContext, resolveRelatedCompany } = require('./LivingWorkspaceSelectionContext');

const MODES = new Set(['explore', 'focus', 'spatial']);
const KINDS = new Set(['select_canonical_object', 'reveal_canonical_detail',
  'set_workspace_presentation', 'follow_canonical_relationship']);

function response(status, prose, uiAction = null) {
  return { handled: true, prose, uiAction,
    metadata: { route: 'living_workspace_navigation', readOnly: true,
      mutatesMissionState: false, navigationStatus: status },
    recommendedActions: uiAction ? [uiAction] : [], suggestions: [], mission: null, resolution: null };
}

// Structured intent only. The bounded language adapter must translate a whole
// supported request before calling; this boundary never accepts text fragments.
function resolveLivingWorkspaceNavigation({ projection, selectedId, scope, intent, question } = {}) {
  if (typeof question === 'string' && question.trim())
    return response('not_requested', 'This navigation request needs a supported structured action.');
  if (!intent || !KINDS.has(intent.type) || Object.keys(intent).some(key => !['type', 'targetId', 'mode'].includes(key)))
    return response('not_requested', 'Unsupported workspace navigation request.');
  const base = buildLivingWorkspaceSelectionContext({ projection, selectedId, scope });
  if (!base.ok) return response('unavailable', 'The selected workspace object is unavailable.');
  const targetId = intent.type === 'set_workspace_presentation' ? selectedId : intent.targetId;
  if (typeof targetId !== 'string') return response('unavailable', 'The navigation target is unavailable.');
  if (intent.type === 'follow_canonical_relationship'
    && !base.context.selected.relationships.some(r => r.id === targetId && r.availability === 'available'))
    return response('unavailable', 'The related object is unavailable.');
  const target = buildLivingWorkspaceSelectionContext({ projection, selectedId: targetId, scope });
  const anchor = projection.objects.find(item => item.id === selectedId);
  const company = intent.type === 'follow_canonical_relationship'
    ? resolveRelatedCompany(projection, anchor, targetId, scope) : null;
  if (!target.ok && !company) return response('unavailable', 'The navigation target is unavailable.');
  const mode = intent.mode || (intent.type === 'reveal_canonical_detail' ? 'focus' : null);
  if (mode != null && !MODES.has(mode)) return response('not_requested', 'Unsupported presentation mode.');
  if (intent.type === 'set_workspace_presentation' && !mode)
    return response('not_requested', 'A presentation mode is required.');
  return response('requested', 'Workspace navigation requested. The view must render before completion is confirmed.', {
    type: 'reveal_canonical_object', tenantId: base.context.tenantId,
    actorId: base.context.actorId, targetId, mode,
    ...(company ? { anchorId: selectedId } : {}),
    ...(intent.type === 'set_workspace_presentation' ? { presentationOnly: true } : {}),
    requestGeneration: base.context.requestGeneration,
    sessionGeneration: base.context.sessionGeneration,
  });
}

module.exports = { resolveLivingWorkspaceNavigation };
