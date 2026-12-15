'use strict';

// The caller must supply a server-built, role-filtered M1 projection. This
// adapter performs no database access and never treats browser state as authority.
const SOURCE = Object.freeze({
  strategic_objective: ['objectives', 'operator_objectives'],
  executable_mission: ['missions', 'acquisition_mission'],
  prospect: ['prospects', 'prospect_workspace'],
});

function validGeneration(value) { return Number.isSafeInteger(value) && value >= 0; }
function fail(reason) { return { ok: false, reason, context: null }; }

function buildLivingWorkspaceSelectionContext({ projection, selectedId, scope } = {}) {
  if (!scope || !scope.tenantId || !scope.actorId || !['admin', 'manager', 'viewer', 'client'].includes(scope.role)
    || !validGeneration(scope.requestGeneration) || !validGeneration(scope.sessionGeneration)) return fail('invalid_scope');
  const tenantId = String(scope.tenantId);
  if (!projection || projection.version !== 'living_workspace_projection.v1'
    || String(projection.tenantId) !== tenantId || !Array.isArray(projection.objects)) return fail('stale_or_unavailable_projection');
  if (typeof selectedId !== 'string' || !selectedId.startsWith(`${tenantId}:`)) return fail('invalid_selection');
  const objects = new Map();
  for (const item of projection.objects) {
    if (!item || typeof item.id !== 'string' || String(item.tenantId) !== tenantId
      || !item.id.startsWith(`${tenantId}:`) || objects.has(item.id)) return fail('invalid_projection');
    objects.set(item.id, item);
  }
  const selected = objects.get(selectedId);
  if (!selected) return fail('unavailable_selection');
  const source = SOURCE[selected.type];
  if (!source || selected.source?.system !== source[1]
    || selected.source?.provenance !== 'stored_record'
    || String(selected.source?.recordId || '') !== selected.id.slice(`${tenantId}:${selected.type}:`.length)
    || !selected.id.startsWith(`${tenantId}:${selected.type}:`)) return fail('unsupported_source');
  if (scope.role === 'client' && selected.type === 'prospect') return fail('source_restricted');
  if (projection.sources?.[source[0]]?.status !== 'available') return fail('source_unavailable');
  if (!selected.lifecycle || typeof selected.lifecycle !== 'object'
    || !Array.isArray(selected.related) || !Array.isArray(selected.uncertainty)
    || !Array.isArray(selected.missing)) return fail('invalid_projection');
  const relationships = [];
  for (const relation of selected.related || []) {
    if (!relation || typeof relation.id !== 'string' || !relation.id.startsWith(`${tenantId}:`)) return fail('foreign_relationship');
    const target = objects.get(relation.id);
    relationships.push({ id: relation.id, type: relation.type,
      availability: target && target.type === relation.type ? 'available' : 'unavailable' });
  }
  return { ok: true, reason: null, context: {
    tenantId, actorId: String(scope.actorId), role: scope.role,
    requestGeneration: scope.requestGeneration, sessionGeneration: scope.sessionGeneration,
    selected: { id: selected.id, type: selected.type, title: selected.title || null,
      source: { ...selected.source }, lifecycle: { ...selected.lifecycle },
      state: selected.state ?? null, verification: selected.verification || 'unsupported',
      uncertainty: [...(selected.uncertainty || [])], missing: [...(selected.missing || [])],
      relationships },
  } };
}

module.exports = { buildLivingWorkspaceSelectionContext };
