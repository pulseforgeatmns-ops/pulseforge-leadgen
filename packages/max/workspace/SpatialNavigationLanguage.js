'use strict';
const { resolveLivingWorkspaceNavigation } = require('./LivingWorkspaceNavigation');
const { buildLivingWorkspaceSelectionContext, resolveRelatedCompany } = require('./LivingWorkspaceSelectionContext');
const { buildStructuredResponse } = require('./WorkspaceTypes');
const { matchFieldDirectives } = require('./SessionDirectiveRegistry');

function startsWithSessionSwitch(command) {
  // Registry aliases also match mentions. Require the entire switch target
  // to be a standalone directive, never a pinned title or a later clause.
  const change = /^(?:switch|change)\s+(?:(?:my|the)\s+)?(?:(?:reasoning|operating|session)\s+)?(?:mode\s+)?to\s+([^.!?;\n]+)/i.exec(command);
  if (!change || /\b(workspace|presentation|focus|explore|spatial|reveal|follow|selected|related|pinned)\b/i.test(command)) return false;
  const target = change[1].trim();
  return matchFieldDirectives(target).some(directive => directive.standalone &&
    directive.aliases.some(alias => alias.exec(target)?.[0] === target));
}

function parseSpatialNavigation(question) {
  const original = String(question || '').trim();
  // Do not strip or simplify an operational clause. Its complete text stays
  // with the established mission/review/execution owner.
  if (/\b(review|approve|approval|reject|execute|execution|mission|run|start|resume|pause|stop|send|draft|write|create|update|edit|delete|remove|advance|promote|launch|schedule|grant|authorize|confirm|research|discover|enrich|refresh|verify|publish|email|call|book|activate)\b/i.test(original)) return null;
  const command = original.replace(/^(?:please\s+|(?:can|could|would) you\s+(?:please\s+)?)/i, '').trim();
  const relevant = /^(?:(?:do not|don't|never|not)\s+)?(?:reveal|open|show|focus|follow|switch|change)\b/i.test(command)
    && (/^(?:(?:do not|don't|never|not)\s+)?(?:reveal|focus|follow|switch)\b/i.test(command)
      || /\b(selected|pinned|related|relationship|mode|explore|focus|spatial)\b/i.test(command));
  if (!relevant) return null;
  // Yield the original turn, including follow-up questions, to session planning.
  if (startsWithSessionSwitch(command)) return null;
  if (/\b(not|never|without|unless|except|but|then|also)\b|don't|[;\n]/i.test(original)) return { kind: 'blocked' };
  // Existing show/explain/summary questions remain investigations. "Show" is
  // navigation only when the operator explicitly requests a composition.
  if (/^show\b/i.test(command) && !/\bin (?:explore|focus|spatial)(?: mode)?[.!?]*$/i.test(command)) return null;
  const q = original.replace(/[.!?]+$/, '').replace(/^(?:please\s+|(?:can|could|would) you\s+(?:please\s+)?)/i, '').trim();
  let m = /^(?:switch|change)(?: the)?(?: workspace| presentation)?(?: mode)? to (explore|focus|spatial)(?: mode)?$/i.exec(q);
  if (m) return { kind: 'mode', mode: m[1].toLowerCase() };
  m = /^(reveal|open|show|focus)(?: the)? selected record(?: in (explore|focus|spatial)(?: mode)?)?$/i.exec(q);
  if (m) return { kind: 'selected', mode: m[2]?.toLowerCase() || (m[1].toLowerCase() === 'focus' ? 'focus' : null) };
  m = /^(?:reveal|open|show)(?: the)? pinned (.+?)(?: in (explore|focus|spatial)(?: mode)?)?$/i.exec(q);
  if (m) return { kind: 'pinned', reference: m[1].trim(), mode: m[2]?.toLowerCase() || null };
  m = /^follow(?: the)? (?:(?:canonical )?relationship|related) (.+?)(?: in (explore|focus|spatial)(?: mode)?)?$/i.exec(q);
  if (m) return { kind: 'related', reference: m[1].trim(), mode: m[2]?.toLowerCase() || null };
  return { kind: 'unsupported' };
}
function turn(prose, status, uiAction = null) {
  return { prose, uiAction, reason: 'explicit_spatial_navigation',
    metadata: { readOnly: true, mutatesMissionState: false, navigationStatus: status },
    structured: buildStructuredResponse({ answer: prose, recommendedActions: [], nextInvestigations: [],
      metadata: { spatialNavigation: true, navigationStatus: status,
        unavailable: uiAction ? [] : ['navigation_target_or_request'] } }) };
}
function navigateSpatialLanguage(question, raw, conversationId) {
  const parsed = parseSpatialNavigation(question);
  if (!parsed) return null;
  if (parsed.kind === 'blocked') return turn('No navigation was requested. Please separate an affirmative navigation request from negation or additional instructions.', 'not_requested');
  if (parsed.kind === 'unsupported') return turn('Please specify a selected record, an identified pinned record, an available related record, or Explore, Focus or Spatial mode.', 'clarification_required');
  const context = raw?.spatialWorkspace, scope = context?.navigationScope;
  const projection = raw?.deck?.livingWorkspace;
  if (!context || context.readOnly !== true || context.version !== 'living_workspace_context.v1'
    || !scope || scope.tenantId !== String(raw.tenantId) || scope.tenantId !== context.tenantId
    || scope.actorId !== context.actorId || !Array.isArray(context.panels)) {
    return turn('Fresh authenticated workspace context is unavailable. Select a record and ask again.', 'unavailable');
  }
  const selectedId = context.selected?.id;
  const selected = buildLivingWorkspaceSelectionContext({ projection, selectedId, scope });
  if (!selected.ok) return turn('Choose an available selected record before requesting workspace navigation.', 'unavailable');
  const normalized = value => String(value || '').trim().replace(/\s+/g, ' ').toLowerCase();
  const mode = parsed.mode || context.presentation.mode;
  let panelId;
  let intent = { type: 'reveal_canonical_detail', targetId: selectedId, mode };
  if (parsed.kind === 'mode') intent = { type: 'set_workspace_presentation', mode: parsed.mode };
  if (parsed.kind === 'pinned') {
    const reference = normalized(parsed.reference);
    const candidates = context.panels.filter(panel => panel.pinned && panel.record
      && (['details', 'investigation'].includes(reference) ? reference === panel.id
        : reference === normalized(panel.record.id) || reference === normalized(panel.record.title)));
    const matches = [...new Map(candidates.map(panel => [panel.record.id, panel.record])).values()];
    if (matches.length !== 1) return turn('Which pinned record do you mean? Specify Details, Investigation, or a unique canonical name or ID.', 'clarification_required');
    // Keep an explicit surface constraint even when both panels pin the
    // same record. It can only narrow a successful canonical resolution.
    if (['details', 'investigation'].includes(reference)) panelId = reference;
    intent = { type: 'reveal_canonical_detail', targetId: matches[0].id, mode };
  }
  if (parsed.kind === 'related') {
    const anchor = projection.objects.find(item => item.id === selectedId), reference = normalized(parsed.reference);
    const candidates = selected.context.selected.relationships.filter(ref => ref.availability === 'available').map(ref => ({ ref,
      target: projection.objects.find(item => item.id === ref.id) || resolveRelatedCompany(projection, anchor, ref.id, scope) }))
      .filter(({ ref, target }) => target && [normalized(ref.id), normalized(ref.type), normalized(target.title || target.name)].includes(reference));
    if (candidates.length !== 1) return turn('That relationship is unavailable or ambiguous. Identify one available canonical relationship; no similarly named record will be substituted.', 'clarification_required');
    intent = { type: 'follow_canonical_relationship', targetId: candidates[0].ref.id, mode };
  }
  const result = resolveLivingWorkspaceNavigation({ projection, selectedId, scope, intent });
  if (!result.uiAction) return turn(result.prose, result.metadata.navigationStatus);
  return turn(result.prose, 'requested', { ...result.uiAction, conversationId, ...(panelId ? { panelId } : {}) });
}
module.exports = { navigateSpatialLanguage, parseSpatialNavigation };
