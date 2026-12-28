'use strict';

const { buildLivingWorkspaceProjection } = require('./livingWorkspaceProjection');
const { buildLivingWorkspaceSelectionContext } = require('../packages/max/workspace/LivingWorkspaceSelectionContext');
const MODES = new Set(['explore', 'focus', 'spatial']);
const DOMAINS = new Set(['acquisition', 'content', 'clients', 'campaigns']);
const DOCKS = new Set(['left', 'right', 'top', 'bottom', 'floating']);
function refuse(statusCode, message) {
  const error = new Error(message); error.statusCode = statusCode;
  error.code = 'living_workspace_context_unavailable'; throw error;
}
function keys(value, allowed) {
  return value && typeof value === 'object' && !Array.isArray(value)
    && Object.keys(value).every(key => allowed.includes(key));
}

// Browser state describes presentation only. All business records are freshly
// resolved through the existing authenticated, read-only canonical projection.
async function hydrateLivingWorkspaceMaxContext(req, raw, tenantId, options = {}) {
  if (!raw || typeof raw !== 'object' || Array.isArray(raw)) return raw;
  const result = { ...raw };
  delete result.spatialWorkspace;
  const input = raw.livingWorkspaceSelection;
  if (input == null) return result;
  if (raw.tenantId != null && String(raw.tenantId) !== String(tenantId)) refuse(403, 'Workspace tenant does not match the authenticated tenant.');
  if (!keys(input, ['version', 'tenantId', 'selectedId', 'mode', 'fieldDomain', 'lens', 'layoutLocked', 'panels'])
      || input.version !== 'living_workspace_selection.v1' || !MODES.has(input.mode)
      || (input.fieldDomain !== null && !DOMAINS.has(input.fieldDomain))
      || !['operations', 'entities', 'objectives'].includes(input.lens)
      || typeof input.layoutLocked !== 'boolean' || !Array.isArray(input.panels) || input.panels.length > 2) {
    refuse(400, 'Workspace presentation context is invalid.');
  }
  if (String(input.tenantId) !== String(tenantId)) refuse(403, 'Workspace tenant does not match the authenticated tenant.');
  const actor = req.authenticatedUser || req.session?.user || req.user;
  if (!actor?.id || !['admin', 'manager', 'viewer', 'client'].includes(actor.role) || actor.active === false) refuse(403, 'Workspace actor is unavailable.');
  const scope = { tenantId: String(tenantId), actorId: String(actor.id), role: actor.role,
    requestGeneration: 0, sessionGeneration: 0 };
  const navigation = raw.livingWorkspaceNavigation;
  if (navigation != null) {
    if (!keys(navigation, ['requestGeneration', 'sessionGeneration'])
      || !Number.isSafeInteger(navigation.requestGeneration) || navigation.requestGeneration < 0
      || !Number.isSafeInteger(navigation.sessionGeneration) || navigation.sessionGeneration < 0) {
      refuse(400, 'Workspace navigation generation is invalid.');
    }
    scope.requestGeneration = navigation.requestGeneration;
    scope.sessionGeneration = navigation.sessionGeneration;
  }
  const pool = options.pool || require('../db');
  const builder = options.buildProjection || buildLivingWorkspaceProjection;
  const projection = await builder({ req: { ...req, query: { ...(req.query || {}), client_id: String(tenantId) } }, pool });
  function record(id) {
    if (id === null) return null;
    if (typeof id !== 'string' || id.length > 240) refuse(400, 'Workspace record reference is invalid.');
    if (!id.startsWith(String(tenantId) + ':')) refuse(403, 'Workspace record belongs to another tenant.');
    if (actor.role === 'client' && id.startsWith(String(tenantId) + ':prospect:')) refuse(403, 'This record is restricted for the authenticated role.');
    const resolved = buildLivingWorkspaceSelectionContext({ projection, selectedId: id, scope });
    if (!resolved.ok) refuse(409, 'Selected workspace record or its source is unavailable.');
    return resolved.context.selected;
  }
  const selected = record(input.selectedId);
  const seen = new Set();
  const panels = input.panels.map(panel => {
    if (!keys(panel, ['id', 'recordId', 'pinned', 'visible', 'dock', 'relatedCompanyId'])
      || !['details', 'investigation'].includes(panel.id) || seen.has(panel.id)
      || typeof panel.pinned !== 'boolean' || typeof panel.visible !== 'boolean' || !DOCKS.has(panel.dock)) {
      refuse(400, 'Workspace panel context is invalid.');
    }
    seen.add(panel.id);
    const resolved = record(panel.recordId);
    let relatedCompany = null;
    if (panel.relatedCompanyId != null) {
      if (typeof panel.relatedCompanyId !== 'string' || !panel.relatedCompanyId.startsWith(String(tenantId) + ':company:')) refuse(403, 'Related company belongs to another workspace.');
      const matches = (projection.relatedCompanies || []).filter(company => company.id === panel.relatedCompanyId);
      const company = matches.length === 1 ? matches[0] : null;
      if (!resolved || !resolved.relationships.some(ref => ref.id === panel.relatedCompanyId && ref.type === 'company')
        || !company || company.tenantId !== String(tenantId) || company.type !== 'company'
        || company.source?.system !== 'prospect_workspace' || company.source.provenance !== 'stored_record'
        || company.id !== `${tenantId}:company:${company.source.recordId}` || !company.name) refuse(409, 'Related company is unavailable.');
      relatedCompany = { id: company.id, name: company.name, source: { ...company.source } };
    }
    return { id: panel.id, pinned: panel.pinned, visible: panel.visible, dock: panel.dock, record: resolved,
      ...(relatedCompany ? { relatedCompany } : {}) };
  });
  const selection = { version: input.version, tenantId: String(tenantId), selectedId: selected?.id || null,
    mode: input.mode, fieldDomain: input.fieldDomain, lens: input.lens, layoutLocked: input.layoutLocked,
    panels: panels.map(panel => ({ id: panel.id, recordId: panel.record?.id || null,
      pinned: panel.pinned, visible: panel.visible, dock: panel.dock,
      ...(panel.relatedCompany ? { relatedCompanyId: panel.relatedCompany.id } : {}) })) };
  result.livingWorkspaceSelection = selection;
  result.spatialWorkspace = { version: 'living_workspace_context.v1', tenantId: scope.tenantId,
    actorId: scope.actorId, navigationScope: { ...scope }, selected, panels, presentation: { mode: selection.mode, fieldDomain: selection.fieldDomain,
      lens: selection.lens, layoutLocked: selection.layoutLocked }, readOnly: true };
  result.selectedEntity = selected ? { id: selected.id, type: selected.type, name: selected.title || 'Untitled record' } : null;
  result.companyId = null; result.recommendationId = null; result.domainId = selection.fieldDomain;
  result.deck = { ...(result.deck && typeof result.deck === 'object' ? result.deck : {}), livingWorkspace: projection };
  return result;
}

module.exports = { hydrateLivingWorkspaceMaxContext };
