import { appendEmailRevision, createEmailArtifact, currentEmailRevision, deriveEmailReadiness, initialEmailGreeting, migrateOperationsV2,
  parseLegacyEmail, serializeEmailContent, transformEmailContent, validateOperationsV2 } from './email-artifacts.mjs';

// Presentation state only. Neither this registry nor commands grant business authority.
// History model (V0.6):
// - Layout history (undo/redo) holds geometry, docking, field mode/size and saved layouts.
// - Navigation history (back/forward) holds the shared selection and domain focus.
// - Panels either follow the shared selection (default for tools opened on it) or are
//   explicitly pinned. After every command, undo, redo or navigation step, following
//   panels are reconciled to the authoritative selection, so no history operation can
//   leave a panel silently showing a different record.
export const tools = Object.freeze({
  domain: Object.freeze({ title: 'Details' }),
  investigation: Object.freeze({ title: 'Investigation' }),
  email: Object.freeze({ title: 'Email draft' }),
});
const clone = value => structuredClone(value);
const clamp = (n, min, max) => Math.max(min, Math.min(max, n));
export function createWorkspace(fixtures, initialTenant = Object.keys(fixtures)[0], { storage = null } = {}) {
  let generation = 0;
  let state;
  let past = [], future = [];
  const standardViews = ['focus', 'explore', 'spatial'];
  const layoutKeys = ['panels', 'focused', 'fieldMode', 'fieldDock', 'fieldRatio', 'savedLayouts', 'viewLayouts'];
  const navKeys = ['selected', 'fieldFocus', 'lens', 'entityQuery', 'entityDomain', 'workspaceView', 'businessSection', 'activeWorkingCellId'];
  let navPast = [], navFuture = [], preference = null, lastResult = { ok: true };
  const capture = () => Object.fromEntries(layoutKeys.map(key => [key, clone(state[key])]));
  const layoutCommands = new Set(['open_tool', 'dock_panel', 'resize_panel', 'move_panel', 'maximize_panel', 'close_panel', 'minimize_panel', 'restore_panel', 'set_panel_presence', 'set_field_mode', 'restore_checkpoint', 'pin_panel', 'set_field_dock', 'arrange_layout', 'save_layout', 'load_layout', 'delete_layout', 'reset_standard_view']);
  const isProtectedLayoutStep = step => layoutCommands.has(step?.type) || ['checkpoint_layout', 'undo_layout', 'redo_layout'].includes(step?.type);
  const storageKey = id => `pulseforge.fixture.layouts.v1.${id}`;
  const preferenceKey = id => `pulseforge.fixture.workspace.v1.${id}`;
  const workflowKey = id => `pulseforge.fixture.objectives.v1.${id}`;
  const contextKey = id => `pulseforge.fixture.context.v1.${id}`;
  const workingKey = id => `pulseforge.fixture.working-cells.v1.${id}`;
  const operationsKey = id => `pulseforge.fixture.operations.v2.${id}`;
  const readLegacyWorkingCells = id => {
    try {
      const saved = JSON.parse(storage?.getItem(workingKey(id)) || '{}');
      return Object.fromEntries(Object.entries(saved).filter(([key, cell]) => key === cell?.id && cell.tenantId === id && cell.type === 'email' && typeof cell.subject === 'string' && typeof cell.body === 'string'));
    } catch { return {}; }
  };
  const readOperations = id => {
    try {
      const saved = JSON.parse(storage?.getItem(operationsKey(id)) || 'null');
      if (validateOperationsV2(saved, id)) return saved;
    } catch { /* migrate below */ }
    const migrated = migrateOperationsV2({ tenantId: id, fixture: fixtures[id], legacyCells: readLegacyWorkingCells(id) });
    try { storage?.setItem(operationsKey(id), JSON.stringify(migrated)); } catch { /* session state remains usable */ }
    return migrated;
  };
  const persistOperations = s => {
    try { if (!storage) { s.storageWarning = true; return true; } storage.setItem(operationsKey(s.tenantId), JSON.stringify({ schemaVersion: 2, contacts: s.contacts, emailArtifacts: s.emailArtifacts, emailApprovals: s.emailApprovals })); return true; }
    catch { s.storageWarning = true; return false; }
  };
  const projectWorkingCell = (artifact, prior = {}) => {
    const revision = currentEmailRevision(artifact);
    return { id: artifact.workingCellId, artifactId: artifact.id, type: 'email', tenantId: artifact.tenantId,
      context: { recordId: artifact.entityId, objectiveId: fixtures[artifact.tenantId].records.find(record => record.id === artifact.entityId)?.businessProfile?.relatedObjectives?.[0] || null },
      status: 'draft', lifecycle: prior.lifecycle || 'active', recipient: revision?.recipientContext.addressAtRevision || '',
      recipientStatus: revision?.recipientContext.verificationAtRevision || 'missing', subject: revision?.content.subject || '', body: revision ? serializeEmailContent(revision.content) : '',
      revision: revision?.number || 0, dirty: revision?.author.kind !== 'migration', createdAt: artifact.createdAt, updatedAt: artifact.updatedAt,
      revisions: artifact.revisions.slice(0, -1).map(item => ({ revision: item.number, actor: item.author.kind, recipient: item.recipientContext.addressAtRevision || '',
        subject: item.content.subject, body: serializeEmailContent(item.content), at: item.createdAt })) };
  };
  const workingCellProjections = (operations, prior = {}) => Object.fromEntries(Object.values(operations.emailArtifacts)
    .map(artifact => [artifact.workingCellId, projectWorkingCell(artifact, prior[artifact.workingCellId])]));
  const defaultWorkflows = id => Object.fromEntries(fixtures[id].objectives.map(objective => [objective.id, {
    revision: 0, proposal: null, decisions: [], checkpoint: objective.checkpoint, activity: [], lastChangedAt: null,
  }]));
  function hydrateProposal(proposal, objective) {
    if (!proposal || typeof proposal !== 'object') return null;
    const status = proposal.status === 'pending' ? 'proposed' : proposal.status;
    const authorizationStatus = proposal.authorizationStatus || (['approved', 'rejected'].includes(status) ? status : 'pending');
    const execution = proposal.execution || { status: proposal.executionStatus || 'not_started', specialist: objective.nextAction.specialist?.name || null, attempts: [], result: null };
    const verification = proposal.verification || { status: proposal.verificationStatus || 'unverified', criteria: [], evidenceRetrieved: false, evidenceVerified: false, qualificationRequirementSatisfied: false, objectiveOutcomeAchieved: false };
    const hydrated = { ...proposal, status, authorizationStatus, lifecycleStatus: proposal.lifecycleStatus || (status === 'proposed' ? 'proposed' : status), execution, verification };
    if (hydrated.execution.status === 'running') {
      hydrated.execution.status = 'interrupted'; hydrated.lifecycleStatus = 'interrupted';
      const attempt = hydrated.execution.attempts.at(-1); if (attempt?.status === 'running') { attempt.status = 'interrupted'; attempt.endedAt = '2026-12-01T12:05:00Z'; attempt.note = 'Prototype reloaded before the deterministic fixture result was recorded.'; }
    }
    return hydrated;
  }
  function readWorkflow(id) {
    const fallback = { objectives: defaultWorkflows(id), lastObjectiveId: null };
    try {
      const saved = JSON.parse(storage?.getItem(workflowKey(id)) || 'null');
      if (!saved || typeof saved !== 'object') return fallback;
      const objectives = defaultWorkflows(id);
      for (const [objectiveId, value] of Object.entries(saved.objectives || {})) if (objectives[objectiveId] && value && Number.isInteger(value.revision)) {
        const objective = fixtures[id].objectives.find(item => item.id === objectiveId);
        objectives[objectiveId] = { ...objectives[objectiveId], ...value, proposal: hydrateProposal(value.proposal, objective),
          decisions: Array.isArray(value.decisions) ? value.decisions.slice(-12) : [], activity: Array.isArray(value.activity) ? value.activity.slice(-20) : [] };
        if (objectives[objectiveId].proposal?.execution.status === 'interrupted') {
          objectives[objectiveId].checkpoint = 'Execution was interrupted by a reload. It was not restarted; the result remains unverified and a new attempt requires a new proposal.';
          if (!objectives[objectiveId].activity.some(item => item.text?.startsWith('Execution interrupted'))) objectives[objectiveId].activity.push({ at: '2026-12-01T12:05:00Z', actor: 'Workspace recovery', text: 'Execution interrupted on reload; no retry or duplicate attempt was created.' });
        }
      }
      return { objectives, lastObjectiveId: objectives[saved.lastObjectiveId] ? saved.lastObjectiveId : null };
    } catch { return fallback; }
  }
  function persistWorkflow(s) {
    try {
      if (!storage) { s.storageWarning = true; return true; }
      storage.setItem(workflowKey(s.tenantId), JSON.stringify({ objectives: s.objectiveWorkflows, lastObjectiveId: s.lastObjectiveId })); return true;
    } catch { s.storageWarning = true; return false; }
  }
  function readContext(id) {
    try {
      const saved = JSON.parse(storage?.getItem(contextKey(id)) || 'null');
      const record = fixtures[id].records.find(item => item.id === saved?.selected);
      return record?.kind === 'object' && record.businessProfile && ['focus', 'explore', 'spatial', 'custom'].includes(saved.workspaceView)
        ? { selected: record.id, workspaceView: saved.workspaceView, businessSection: ['overview', 'contacts', 'activity', 'research'].includes(saved.businessSection) ? saved.businessSection : 'overview', activeWorkingCellId: typeof saved.activeWorkingCellId === 'string' ? saved.activeWorkingCellId : null,
          messages: Array.isArray(saved.messages) ? saved.messages.filter(message => ['human', 'max'].includes(message?.source) && typeof message.text === 'string').slice(-40) : [],
          maxOpen: saved.maxOpen === true, fieldFocus: record.domain, lens: 'entities' } : null;
    } catch { return null; }
  }
  function persistContext(s) {
    const record = fixtures[s.tenantId].records.find(item => item.id === s.selected);
    if (record?.kind !== 'object' || !record.businessProfile) return true;
    try {
      if (!storage) { s.storageWarning = true; return true; }
      storage.setItem(contextKey(s.tenantId), JSON.stringify({ selected: record.id, workspaceView: s.workspaceView, businessSection: s.businessSection,
        activeWorkingCellId: s.activeWorkingCellId, messages: s.messages.slice(-40), maxOpen: s.maxOpen })); return true;
    } catch { s.storageWarning = true; return false; }
  }
  function validTemplate(t) {
    return t && ['docked', 'expanded', 'minimized'].includes(t.fieldMode)
      && ['top', 'bottom', 'left', 'right'].includes(t.fieldDock)
      && Number.isFinite(t.fieldRatio) && t.fieldRatio >= .3 && t.fieldRatio <= .65
      && Array.isArray(t.panels) && t.panels.length <= 20 && t.panels.every(p =>
        Object.hasOwn(tools, p.toolId) && ['left', 'right', 'top', 'bottom', 'floating'].includes(p.dock)
        && ['x', 'y', 'width', 'height'].every(k => Number.isFinite(p[k]) && p[k] >= 0 && p[k] <= 4000)
        && p.width >= 280 && p.width <= 2000 && p.height >= 200 && p.height <= 1400
        && typeof p.minimized === 'boolean' && typeof p.maximized === 'boolean'
        && (p.presence === undefined || (p.presence?.mode === 'follow' || (p.presence?.mode === 'views' && Array.isArray(p.presence.views)
          && p.presence.views.length > 0 && p.presence.views.every(view => standardViews.includes(view))))));
  }
  function readLayouts(id) {
    try {
      const saved = JSON.parse(storage?.getItem(storageKey(id)) || '{}');
      return Object.fromEntries(Object.entries(saved).filter(([name, t]) => name.trim() && name.length <= 40 && validTemplate(t)).slice(0, 12));
    } catch { return {}; }
  }
  function readPreference(id) {
    try {
      const t = JSON.parse(storage?.getItem(preferenceKey(id)) || 'null');
      if (!t) return null;
      // V0.6 stored a bare template. V0.7 wraps it with lock metadata.
      if (validTemplate(t)) return { template: t, locked: false, revision: 0 };
      if (!(validTemplate(t.template) && typeof t.locked === 'boolean' && Number.isInteger(t.revision))) return null;
      const viewLayouts = Object.fromEntries(Object.entries(t.viewLayouts || {}).filter(([view, entry]) => standardViews.includes(view)
        && entry && typeof entry.customized === 'boolean' && validTemplate(entry.template)));
      return { ...t, viewLayouts };
    } catch { return null; }
  }
  // The operator's current composition is remembered per tenant (record-free) and re-applied on return.
  function persistPreference() {
    const next = { template: templateOf(state), viewLayouts: clone(state.viewLayouts), locked: state.layoutLocked, revision: state.compositionRevision };
    try {
      if (!storage) { state.storageWarning = true; preference = next; state.hasPreference = true; return true; }
      storage.setItem(preferenceKey(state.tenantId), JSON.stringify(next));
      preference = next; state.hasPreference = true; return true;
    } catch { state.storageWarning = true; return false; }
  }
  function reconcile(s) {
    if (!s.selected) return;
    for (const p of s.panels) {
      if (!p.follow || p.recordId === s.selected) continue;
      const id = `${p.toolId}:${s.selected}`;
      if (s.panels.some(q => q !== p && q.id === id)) { p.follow = false; continue; } // another panel already shows it: keep this one, explicitly pinned
      if (s.focused === p.id) s.focused = id;
      p.id = id; p.recordId = s.selected;
    }
  }
  const prefSignature = s => JSON.stringify([s.panels.map(({ toolId, dock, x, y, width, height, minimized, maximized }) => [toolId, dock, x, y, width, height, minimized, maximized]), s.fieldMode, s.fieldDock, s.fieldRatio, s.viewLayouts]);
  const authorizationScope = step => JSON.stringify(Object.fromEntries(Object.entries(step)
    .filter(([key]) => !['source', 'authorization'].includes(key)).sort(([a], [b]) => a.localeCompare(b))));
  function persist() {
    try { if (!storage) { state.storageWarning = true; return true; } storage.setItem(storageKey(state.tenantId), JSON.stringify(state.savedLayouts)); return true; }
    catch { state.storageWarning = true; return false; }
  }
  const listeners = new Set();
  const emit = () => listeners.forEach(fn => fn(clone(state)));
  function switchTenant(tenantId) {
    if (!Object.hasOwn(fixtures, tenantId)) throw new Error('Unknown fixture tenant');
    generation++; past = []; future = []; navPast = []; navFuture = []; preference = readPreference(tenantId);
    // A fresh page restores the last focused business. An explicit tenant
    // switch still starts with a clean active context, preserving isolation.
    const workflow = readWorkflow(tenantId), context = state ? null : readContext(tenantId), operations = readOperations(tenantId);
    const workingCells = workingCellProjections(operations);
    state = { tenantId, generation, selected: context?.selected || null, trail: context?.selected ? [context.selected] : [], panels: [], focused: null,
      history: [], messages: context?.messages || [], maxOpen: context?.maxOpen || false, fieldMode: 'docked', fieldDock: 'top', fieldRatio: .48, savedLayouts: readLayouts(tenantId), canUndo: false, canRedo: false, storageWarning: false, fieldView: { x: 0, y: 0, zoom: 1 }, fieldFocus: null, layoutCheckpoint: null, canBack: false, canForward: false, hasPreference: !!preference,
      // Lens/context are navigation, never composition. Lock therefore never blocks them.
      lens: context?.lens || 'operations', entityQuery: '', entityDomain: 'all', nodeBudget: 18, workspaceView: context?.workspaceView || 'explore', businessSection: context?.businessSection || 'overview',
      layoutLocked: !!preference?.locked, compositionRevision: preference?.revision || 0, viewLayouts: clone(preference?.viewLayouts || {}),
      objectiveWorkflows: workflow.objectives, lastObjectiveId: workflow.lastObjectiveId, workingCells,
      contacts: operations.contacts, emailArtifacts: operations.emailArtifacts, emailApprovals: operations.emailApprovals,
      activeWorkingCellId: workingCells[context?.activeWorkingCellId] ? context.activeWorkingCellId : null };
    // Switching tenants restores protected logical field geometry immediately;
    // panels are re-associated only when the normal startup/opening flow runs.
    if (preference?.template) {
      state.fieldMode = preference.template.fieldMode;
      state.fieldDock = preference.template.fieldDock;
      state.fieldRatio = preference.template.fieldRatio;
    }
    emit();
  }
  switchTenant(initialTenant);
  function dispatch(command) {
    const reject = reason => { lastResult = { ok: false, reason, tenantId: state.tenantId, revision: state.compositionRevision }; return false; };
    if (!command || command.tenantId !== state.tenantId || command.generation !== generation) return reject('stale_scope');
    if (!['human', 'max'].includes(command.source)) return reject('invalid_source');
    if (command.type === 'lock_layout') {
      if (state.layoutLocked) return reject('already_locked');
      const prior = { locked: state.layoutLocked, revision: state.compositionRevision };
      state.layoutLocked = true; state.compositionRevision++; if (!persistPreference()) { state.layoutLocked = prior.locked; state.compositionRevision = prior.revision; return reject('persistence_failed'); }
      lastResult = { ok: true, action: 'locked', revision: state.compositionRevision }; emit(); return true;
    }
    if (command.type === 'unlock_layout') {
      if (!state.layoutLocked) return reject('not_locked');
      if (command.tenantId !== state.tenantId || command.revision !== state.compositionRevision || command.confirm !== true) return reject('unlock_confirmation_required');
      const prior = { locked: state.layoutLocked, revision: state.compositionRevision };
      state.layoutLocked = false; state.compositionRevision++; if (!persistPreference()) { state.layoutLocked = prior.locked; state.compositionRevision = prior.revision; return reject('persistence_failed'); }
      lastResult = { ok: true, action: 'unlocked', revision: state.compositionRevision }; emit(); return true;
    }
    if (command.type === 'copy_locked_composition') {
      if (!state.layoutLocked || command.confirm !== true || command.revision !== state.compositionRevision) return reject('copy_confirmation_required');
      const name = `Temporary copy ${state.compositionRevision}`;
      if (Object.keys(state.savedLayouts).length >= 12) return reject('saved_layout_limit');
      const next = { ...state.savedLayouts, [name]: templateOf(state) };
      const prior = state.savedLayouts; state.savedLayouts = next;
      if (!persist()) { state.savedLayouts = prior; return reject('persistence_failed'); }
      state.layoutLocked = false; state.compositionRevision++; if (!persistPreference()) { state.layoutLocked = true; state.compositionRevision--; return reject('persistence_failed'); }
      lastResult = { ok: true, action: 'temporary_copy', name, revision: state.compositionRevision }; emit(); return true;
    }
    if (command.type === 'undo_layout' || command.type === 'redo_layout') {
      const from = command.type === 'undo_layout' ? past : future;
      const to = command.type === 'undo_layout' ? future : past;
      if (!from.length) return reject('empty_layout_history');
      if (state.layoutLocked) {
        const a = command.authorization;
        if (!(command.source === 'max' && a?.kind === 'explicit_max_layout_request' && a.tenantId === state.tenantId
          && a.generation === generation && a.revision === state.compositionRevision
          && JSON.stringify(a.scope) === JSON.stringify([authorizationScope({ type: command.type })]))) return reject('layout_locked');
      }
      const prefBefore = prefSignature(state);
      to.push(capture()); Object.assign(state, from.pop()); reconcile(state);
      state.canUndo = past.length > 0; state.canRedo = future.length > 0;
      state.history = [...state.history, { type: command.type, source: command.source, recordId: null }].slice(-60);
      persist(); if (prefSignature(state) !== prefBefore) persistPreference(); state.compositionRevision++; lastResult = { ok: true }; emit(); return true;
    }
    if (command.type === 'navigate_back' || command.type === 'navigate_forward') {
      const from = command.type === 'navigate_back' ? navPast : navFuture;
      const to = command.type === 'navigate_back' ? navFuture : navPast;
      if (!from.length) return reject('empty_navigation_history');
      to.push(Object.fromEntries(navKeys.map(k => [k, state[k]])));
      const target = from.pop();
      Object.assign(state, target); state.fieldView = { x: 0, y: 0, zoom: 1 };
      if (target.selected) state.trail = [...state.trail.filter(id => id !== target.selected), target.selected].slice(-20);
      reconcile(state);
      state.canBack = navPast.length > 0; state.canForward = navFuture.length > 0;
      state.history = [...state.history, { type: command.type, source: command.source, recordId: state.selected }].slice(-60);
      persistContext(state); lastResult = { ok: true }; emit(); return true;
    }
    const before = capture();
    const next = clone(state);
    let changedLayout = false, touchedSaved = false, changedWorkflow = false, changedWorking = false;
    // A batch applies registered commands in order to one draft: all or nothing,
    // one undo step. Max plans run this way so the operator never sees half a plan.
    const list = command.type === 'batch' ? command.commands : [command];
    if (!Array.isArray(list) || !list.length || list.length > 24) return reject('invalid_batch');
    // Gate the whole plan before applying its first step. This includes Max plans.
    const protectedSteps = list.filter(isProtectedLayoutStep);
    if (state.layoutLocked && protectedSteps.length) {
      const authorization = command.authorization;
      const authorized = command.source === 'max' && authorization?.kind === 'explicit_max_layout_request'
        && authorization.tenantId === state.tenantId && authorization.generation === generation
        && authorization.revision === state.compositionRevision
        && JSON.stringify(authorization.scope) === JSON.stringify(protectedSteps.map(authorizationScope));
      if (!authorized) return reject('layout_locked');
    }
    for (const step of list) {
      if (!step || typeof step !== 'object' || ['batch', 'undo_layout', 'redo_layout', 'navigate_back', 'navigate_forward', 'lock_layout', 'unlock_layout'].includes(step.type)) return reject('invalid_batch_step');
      if (step.type === 'decide_objective_proposal') {
        const workflow = next.objectiveWorkflows[step.objectiveId], proposal = workflow?.proposal;
        if (!proposal || proposal.status !== 'proposed' || proposal.id !== step.proposalId || proposal.revision !== step.proposalRevision) return reject('stale_proposal');
      }
      if (!applyCommand(next, { ...step, source: command.source })) return reject('invalid_command');
      if (command.source === 'max' && ['set_field_mode', 'restore_checkpoint', 'set_field_dock', 'arrange_layout', 'load_layout'].includes(step.type)) next.workspaceView = 'custom';
      if (layoutCommands.has(step.type) && standardViews.includes(next.workspaceView) && !['save_layout', 'delete_layout', 'reset_standard_view'].includes(step.type)) {
        rememberView(next, ['dock_panel', 'resize_panel', 'move_panel', 'maximize_panel'].includes(step.type));
      }
      next.history.push({ type: step.type, source: command.source, recordId: step.recordId || next.panels.find(p => p.id === step.panelId)?.recordId || null });
      if (layoutCommands.has(step.type)) changedLayout = true;
      if (['save_layout', 'delete_layout'].includes(step.type)) touchedSaved = true;
      if (['prepare_objective_action', 'configure_objective_diagnostic', 'decide_objective_proposal', 'queue_objective_action', 'start_objective_action', 'complete_objective_action', 'evaluate_objective_result'].includes(step.type)
        || (step.type === 'select_entity' && fixtures[next.tenantId].records.find(r => r.id === step.recordId)?.kind === 'objective')) changedWorkflow = true;
      if (['create_email_cell', 'edit_email_draft', 'edit_email_artifact', 'revise_email_draft', 'undo_email_revision', 'set_working_cell_lifecycle',
        'resolve_email_recipient', 'approve_email_revision'].includes(step.type)) changedWorking = true;
    }
    next.history = next.history.slice(-60);
    reconcile(next);
    if (navKeys.some(k => next[k] !== state[k])) {
      navPast.push(Object.fromEntries(navKeys.map(k => [k, state[k]]))); navPast = navPast.slice(-40); navFuture = [];
    }
    next.canBack = navPast.length > 0; next.canForward = navFuture.length > 0;
    if (changedLayout && JSON.stringify(before) !== JSON.stringify(Object.fromEntries(layoutKeys.map(k => [k, next[k]])))) {
      past.push(before); past = past.slice(-40); future = [];
    }
    next.canUndo = past.length > 0; next.canRedo = future.length > 0;
    const prefChanged = prefSignature(next) !== prefSignature(state);
    if (changedWorkflow && !persistWorkflow(next)) return reject('persistence_failed');
    if (changedWorking && !persistOperations(next)) return reject('persistence_failed');
    state = next;
    if (changedLayout) state.compositionRevision++;
    if (touchedSaved && !persist()) return reject('persistence_failed');
    if (prefChanged && !persistPreference()) return reject('persistence_failed');
    if (navKeys.some(k => state[k] !== undefined) && (state.selected !== null || list.some(step => step.type === 'set_workspace_view'))) persistContext(state);
    lastResult = { ok: true }; emit(); return true;
  }
  // Startup composition (system, not an operator action): no undo, navigation or history
  // entries. The tenant's remembered composition, if any, is then applied to the opened tools.
  function initialize(commands) {
    const next = clone(state);
    for (const step of commands) if (!applyCommand(next, { ...step, source: 'system' })) return false;
    if (preference) { applyTemplate(next, preference.template); next.layoutLocked = preference.locked; next.compositionRevision = preference.revision; }
    reconcile(next);
    state = next; emit(); return true;
  }
  function forgetPreference() {
    // Reset is a composition change. Do not erase a persisted lock before the
    // preset gate has a chance to reject the change.
    if (state.layoutLocked) { lastResult = { ok: false, reason: 'layout_locked', tenantId: state.tenantId, revision: state.compositionRevision }; return false; }
    preference = null; state.hasPreference = false;
    try { storage?.removeItem?.(preferenceKey(state.tenantId)); } catch { /* ignore */ }
    emit(); return true;
  }
  const templateOf = s => ({ fieldDock: s.fieldDock, fieldRatio: s.fieldRatio, fieldMode: s.fieldMode,
    panels: s.panels.map(({ toolId, dock, x, y, width, height, minimized, maximized, presence }) => ({ toolId, dock, x, y, width, height, minimized, maximized,
      presence: clone(presence || { mode: 'follow', views: [] }) })) });
  function standardDefault(s, view) {
    const template = templateOf(s);
    template.panels = template.panels.map(panel => ({ ...panel, minimized: false, maximized: false,
      ...(view === 'explore' ? { dock: panel.toolId === 'domain' ? 'left' : 'right' } : {}) }));
    return template;
  }
  function rememberView(s, customized = false) {
    if (!standardViews.includes(s.workspaceView)) return;
    const prior = s.viewLayouts[s.workspaceView];
    s.viewLayouts[s.workspaceView] = { customized: customized || !!prior?.customized, template: templateOf(s) };
  }
  // Applies a record-free template to the open tools, matching slots by tool; records and selection are untouched.
  function applyTemplate(next, template) {
    if (!validTemplate(template)) return false;
    next.fieldDock = template.fieldDock; next.fieldRatio = template.fieldRatio; next.fieldMode = template.fieldMode;
    const used = new Set();
    next.panels.forEach(p => {
      const index = template.panels.findIndex((slot, i) => !used.has(i) && slot.toolId === p.toolId);
      if (index >= 0) { used.add(index); for (const key of ['dock', 'x', 'y', 'width', 'height', 'minimized', 'maximized']) p[key] = template.panels[index][key];
        p.presence = clone(template.panels[index].presence || { mode: 'follow', views: [] }); }
    });
    return true;
  }
  function applyCommand(next, command) {
    const record = fixtures[next.tenantId].records.find(r => r.id === command.recordId);
    const panel = next.panels.find(p => p.id === command.panelId);
    switch (command.type) {
      case 'set_field_dock':
        if (!['top', 'bottom', 'left', 'right'].includes(command.dock) || !Number.isFinite(command.ratio)) return false;
        next.fieldDock = command.dock; next.fieldRatio = clamp(command.ratio, .3, .65); next.fieldMode = 'docked';
        break;
      case 'arrange_layout': {
        if (!['spatial-first', 'research', 'review', 'field'].includes(command.preset)) return false;
        next.fieldDock = command.preset === 'research' ? 'left' : 'top';
        next.fieldRatio = command.preset === 'research' ? .55 : .48;
        next.fieldMode = { review: 'minimized', field: 'expanded' }[command.preset] || 'docked';
        next.panels.forEach((p, i) => { p.dock = command.preset === 'research' ? (i % 2 ? 'bottom' : 'top') : (i % 2 ? 'right' : 'left'); p.minimized = false; p.maximized = false; });
        break;
      }
      case 'save_layout': {
        const name = typeof command.name === 'string' ? command.name.trim() : '';
        if (!name || name.length > 40 || (!Object.hasOwn(next.savedLayouts, name) && Object.keys(next.savedLayouts).length >= 12)) return false;
        next.savedLayouts = { ...next.savedLayouts, [name]: templateOf(next) };
        break;
      }
      case 'load_layout': {
        if (!Object.hasOwn(next.savedLayouts, command.name)) return false;
        if (!applyTemplate(next, next.savedLayouts[command.name])) return false;
        break;
      }
      case 'checkpoint_layout':
        // Max records the operator's layout before changing it, so "restore my previous layout" is exact.
        if (command.source !== 'max' && command.source !== 'system') return false;
        next.layoutCheckpoint = templateOf(next); break;
      case 'restore_checkpoint':
        if (!next.layoutCheckpoint || !applyTemplate(next, next.layoutCheckpoint)) return false;
        next.layoutCheckpoint = null; break;
      case 'delete_layout':
        if (!Object.hasOwn(next.savedLayouts, command.name)) return false;
        delete next.savedLayouts[command.name]; break;
      case 'minimize_panel':
        if (!panel) return false;
        panel.minimized = true;
        if (next.focused === panel.id) next.focused = next.panels.find(p => !p.minimized)?.id || null;
        break;
      case 'restore_panel':
        if (!panel) return false;
        panel.minimized = false; next.focused = panel.id; break;
      case 'set_field_mode':
        if (!['expanded', 'docked', 'minimized'].includes(command.mode)) return false;
        next.fieldMode = command.mode;
        break;
      case 'set_field_view':
        if (![command.x, command.y, command.zoom].every(Number.isFinite)) return false;
        next.fieldView = { x: clamp(command.x, -500, 500), y: clamp(command.y, -500, 500), zoom: clamp(command.zoom, .7, 1.6) };
        break;
      case 'focus_domain': {
        // Orbital navigation: null returns to the overview. Focus changes recentre the camera.
        const domainIds = fixtures[state.tenantId].overview.domains.map(d => d.id);
        if (command.domainId !== null && !domainIds.includes(command.domainId)) return false;
        if (next.fieldFocus !== command.domainId) next.fieldView = { x: 0, y: 0, zoom: 1 };
        next.fieldFocus = command.domainId;
        break;
      }
      case 'set_lens':
        if (!['operations', 'entities', 'objectives'].includes(command.lens)) return false;
        next.lens = command.lens; break;
      case 'set_workspace_view':
        if (!['focus', 'explore', 'spatial', 'custom'].includes(command.mode)) return false;
        if (command.mode === next.workspaceView) break;
        if (!next.layoutLocked && standardViews.includes(next.workspaceView)) rememberView(next);
        next.workspaceView = command.mode;
        if (!next.layoutLocked && standardViews.includes(command.mode)) {
          const remembered = next.viewLayouts[command.mode];
          const template = remembered?.template || standardDefault(next, command.mode);
          if (!applyTemplate(next, template)) return false;
          next.viewLayouts[command.mode] = { customized: !!remembered?.customized, template: clone(template) };
        }
        break;
      case 'reset_standard_view': {
        const view = command.view || next.workspaceView;
        if (!standardViews.includes(view) || view !== next.workspaceView) return false;
        const template = standardDefault(next, view);
        if (!applyTemplate(next, template)) return false;
        next.viewLayouts[view] = { customized: false, template: clone(template) };
        break;
      }
      case 'set_business_section':
        if (!['overview', 'contacts', 'activity', 'research'].includes(command.section)) return false;
        next.businessSection = command.section; break;
      case 'set_active_working_cell':
        if (command.cellId !== null && !next.workingCells[command.cellId] && !/^investigation:[a-z0-9-]+$/.test(command.cellId)) return false;
        next.activeWorkingCellId = command.cellId; break;
      case 'set_panel_presence': {
        if (!panel || !['email', 'investigation'].includes(panel.toolId) || !['follow', 'views'].includes(command.mode)) return false;
        const views = command.mode === 'follow' ? [] : [...new Set(command.views || [])];
        if (command.mode === 'views' && (!views.length || views.some(view => !standardViews.includes(view)))) return false;
        panel.presence = { mode: command.mode, views };
        for (const entry of Object.values(next.viewLayouts)) {
          const ordinal = next.panels.filter(item => item.toolId === panel.toolId).indexOf(panel);
          const slot = entry.template.panels.filter(item => item.toolId === panel.toolId)[ordinal];
          if (slot) slot.presence = clone(panel.presence);
        }
        break;
      }
      case 'create_email_cell': {
        if (!record?.businessProfile || record.type !== 'Prospect') return false;
        const id = `email:${record.id}`, artifactId = `email-artifact:${record.id}`;
        const contactId = fixtures[next.tenantId].entityContacts?.[record.id]?.[0] || null;
        const greeting = initialEmailGreeting(next.contacts[contactId], next.tenantId, record.id, `Hello ${record.name} team,`);
        if (!next.emailArtifacts[artifactId]) next.emailArtifacts[artifactId] = createEmailArtifact({ tenantId: next.tenantId, entityId: record.id,
          contactId, subject: `A quick idea for ${record.name}`,
          body: `${greeting}\n\nI noticed the fictional signs of growth around your second storefront and online ordering experience. I would welcome a conversation about whether focused support could help.\n\nBest,\nHarbor Works`, author: command.source === 'max' ? 'max' : 'operator' });
        next.workingCells[id] = projectWorkingCell(next.emailArtifacts[artifactId], next.workingCells[id]); next.workingCells[id].lifecycle = 'active'; break;
      }
      case 'edit_email_draft': {
        const cell = next.workingCells[command.cellId];
        if (command.source !== 'human' || !cell || cell.type !== 'email') return false;
        if (!['recipient', 'subject', 'body'].includes(command.field) || typeof command.value !== 'string' || command.value.length > 5000) return false;
        const artifact = next.emailArtifacts[cell.artifactId], current = currentEmailRevision(artifact); if (!artifact || !current) return false;
        let content = clone(current.content), intendedRecipient = artifact.intendedRecipient;
        if (command.field === 'subject') content.subject = command.value;
        if (command.field === 'body') content = parseLegacyEmail(content.subject, command.value);
        if (command.field === 'recipient') {
          const contact = next.contacts[intendedRecipient.contactId]; if (!contact) return false;
          const channel = contact.channels.email[0]; channel.value = command.value.trim() || null; channel.verification = command.value.trim() ? 'operator_entered_unverified' : 'missing';
          intendedRecipient = { contactId: contact.id, channelId: command.value.trim() ? channel.id : null };
        }
        appendEmailRevision(artifact, { author: 'operator', changeType: command.field === 'recipient' ? 'recipient_edit' : `${command.field}_edit`, content, intendedRecipient, contacts: next.contacts, at: '2026-12-05T12:01:00Z' });
        next.workingCells[cell.id] = projectWorkingCell(artifact, cell); next.activeWorkingCellId = cell.id;
        break;
      }
      case 'edit_email_artifact': {
        const artifact = next.emailArtifacts[command.artifactId], current = currentEmailRevision(artifact);
        if (command.source !== 'human' || !artifact || !current || command.expectedRevisionId !== current.id || typeof command.value !== 'string' || command.value.length > 5000
          || !['subject', 'greeting', 'body', 'closing', 'signOff'].includes(command.section)) return false;
        const content = clone(current.content);
        if (command.section === 'subject') content.subject = command.value;
        if (command.section === 'greeting') content.greeting = command.value;
        if (command.section === 'body') content.bodyBlocks = command.value.split(/\n\s*\n/).map((text, index) => ({ id: current.content.bodyBlocks[index]?.id || `body-${index + 1}`, text: text.trim() })).filter(block => block.text);
        if (command.section === 'closing') content.closing = command.value;
        if (command.section === 'signOff') { const [phrase, ...sender] = command.value.split('\n'); content.signOff = { phrase, senderName: sender.join('\n') }; }
        appendEmailRevision(artifact, { author: 'operator', changeType: `${command.section}_edit`, content, contacts: next.contacts, at: '2026-12-06T12:01:00Z' });
        next.workingCells[artifact.workingCellId] = projectWorkingCell(artifact, next.workingCells[artifact.workingCellId]); next.activeWorkingCellId = artifact.workingCellId; break;
      }
      case 'revise_email_draft': {
        const cell = next.workingCells[command.cellId], artifact = next.emailArtifacts[cell?.artifactId], current = currentEmailRevision(artifact);
        if (command.source !== 'max' || !cell || cell.type !== 'email' || !['shorter', 'longer', 'direct', 'warmer', 'less_salesy', 'conversational', 'subject', 'opening', 'closing'].includes(command.transformation)) return false;
        appendEmailRevision(artifact, { author: 'max', changeType: command.transformation, content: transformEmailContent(current.content, command.transformation), contacts: next.contacts, at: '2026-12-05T12:02:00Z' });
        next.workingCells[cell.id] = projectWorkingCell(artifact, cell); next.activeWorkingCellId = cell.id; break;
      }
      case 'undo_email_revision': {
        const cell = next.workingCells[command.cellId], artifact = next.emailArtifacts[cell?.artifactId], current = currentEmailRevision(artifact);
        const prior = artifact?.revisions.find(revision => revision.id === current?.previousRevisionId);
        if (!cell || !prior || current.author.kind !== 'max') return false;
        appendEmailRevision(artifact, { author: 'operator', changeType: 'undo', content: prior.content,
          intendedRecipient: { contactId: prior.recipientContext.contactId, channelId: prior.recipientContext.channelId }, contacts: next.contacts, at: '2026-12-05T12:03:00Z' });
        next.workingCells[cell.id] = projectWorkingCell(artifact, cell); break;
      }
      case 'resolve_email_recipient': {
        const artifact = next.emailArtifacts[command.artifactId], current = currentEmailRevision(artifact), contact = next.contacts[command.contactId];
        const discovery = fixtures[next.tenantId].recipientDiscovery?.[command.contactId];
        if (command.source !== 'max' || !artifact || !current || artifact.entityId !== command.recordId || artifact.intendedRecipient.contactId !== contact?.id || !discovery) return false;
        const channel = contact.channels.email.find(item => item.id === discovery.channelId); if (!channel) return false;
        if (channel.value === discovery.value && channel.verification === 'fixture_verified' && artifact.intendedRecipient.channelId === channel.id) break;
        Object.assign(channel, { value: discovery.value, verification: discovery.verification, sourceRef: discovery.sourceRef, observedAt: discovery.observedAt, evidence: discovery.evidence });
        appendEmailRevision(artifact, { author: 'max', changeType: 'recipient_resolved', content: current.content,
          intendedRecipient: { contactId: contact.id, channelId: channel.id }, contacts: next.contacts, at: discovery.observedAt });
        next.workingCells[artifact.workingCellId] = projectWorkingCell(artifact, next.workingCells[artifact.workingCellId]); next.activeWorkingCellId = artifact.workingCellId; break;
      }
      case 'approve_email_revision': {
        const artifact = next.emailArtifacts[command.artifactId], current = currentEmailRevision(artifact);
        if (command.source !== 'human' || !artifact || !current || command.revisionId !== current.id || command.expectedRevisionNumber !== current.number) return false;
        const readiness = deriveEmailReadiness(artifact, next.contacts, next.emailApprovals);
        if (readiness.state !== 'ready_for_approval' || readiness.contact.id !== command.expectedContactId || readiness.channel.id !== command.expectedChannelId) return false;
        const id = `email-approval:${artifact.id}:${current.number}`; if (next.emailApprovals[id]) return false;
        next.emailApprovals[id] = { id, tenantId: next.tenantId, artifactId: artifact.id, revisionId: current.id, revisionNumber: current.number,
          approvedBy: { kind: 'operator', id: 'fixture-operator' }, approvedAt: '2026-12-06T12:20:00Z', recipientSnapshot: { contactId: readiness.contact.id,
            channelId: readiness.channel.id, address: readiness.channel.value, verification: readiness.channel.verification }, status: 'active' }; break;
      }
      case 'set_working_cell_lifecycle': {
        const cell = next.workingCells[command.cellId]; if (!cell || !['active', 'minimized', 'closed', 'needs_attention'].includes(command.lifecycle)) return false;
        cell.lifecycle = command.lifecycle; cell.updatedAt = '2026-12-05T12:04:00Z'; break;
      }
      case 'set_entity_filter':
        if (typeof command.query !== 'string' || command.query.length > 80 || !['all', ...fixtures[next.tenantId].overview.domains.map(d => d.id)].includes(command.domain)) return false;
        next.entityQuery = command.query; next.entityDomain = command.domain; break;
      case 'retarget_panel': {
        // Point an open tool at another record in place, keeping its geometry and dock.
        if (!panel || !record) return false;
        const id = `${panel.toolId}:${record.id}`;
        if (id === panel.id) { next.focused = id; break; }
        if (next.panels.some(p => p.id === id)) return false;
        panel.id = id; panel.recordId = record.id; panel.minimized = false; panel.follow = record.id === next.selected;
        if (next.focused === command.panelId) next.focused = id;
        break;
      }
      case 'pin_panel':
        // Pinned panels keep their record; following panels track the shared selection.
        if (!panel || typeof command.pinned !== 'boolean') return false;
        panel.follow = !command.pinned; break;
      case 'select_entity':
        if (!record) return false;
        next.selected = record.id;
        // A rich business opens its briefing and an objective opens its working
        // surfaces. Ordinary field navigation stays in Spatial instead of
        // unexpectedly changing the operator's primary view.
        if (record.kind === 'object' && record.businessProfile) next.workspaceView = 'focus';
        else if (record.kind === 'objective') next.workspaceView = 'explore';
        if (record.kind === 'object' && record.businessProfile) next.businessSection = 'overview';
        if (record.kind === 'objective') next.lastObjectiveId = record.id;
        next.trail = [...next.trail.filter(id => id !== record.id), record.id].slice(-20);
        break;
      case 'prepare_objective_action': {
        if (!record || record.kind !== 'objective' || next.selected !== record.id) return false;
        const workflow = next.objectiveWorkflows[record.id]; if (!workflow || workflow.proposal?.status === 'proposed') return false;
        const revision = workflow.revision + 1;
        workflow.revision = revision;
        workflow.proposal = { id: `${record.id}:${record.nextAction.id}:${revision}`, objectiveId: record.id, actionId: record.nextAction.id,
          title: record.nextAction.title, rationale: record.nextAction.rationale, authorization: record.nextAction.authorization,
          evidenceIds: record.evidence.filter(e => e.verification === 'verified').map(e => e.id), status: 'proposed', authorizationStatus: 'pending', lifecycleStatus: 'proposed', revision,
          preparedAt: '2026-12-01T12:00:00Z', diagnostic: { scenario: 'sufficient', pauseAt: null }, execution: { status: 'not_started', specialist: record.nextAction.specialist?.name || null, attempts: [], result: null },
          verification: { status: 'unverified', criteria: [], evidenceRetrieved: false, evidenceVerified: false, qualificationRequirementSatisfied: false, objectiveOutcomeAchieved: false } };
        workflow.checkpoint = `Proposal prepared: ${record.nextAction.title}. Awaiting a specific operator decision.`;
        workflow.activity.push({ at: '2026-12-01', actor: 'Max · simulated', text: `Prepared “${record.nextAction.title}”; nothing executed.` });
        workflow.lastChangedAt = '2026-12-01'; next.lastObjectiveId = record.id;
        break;
      }
      case 'configure_objective_diagnostic': {
        const workflow = next.objectiveWorkflows[record?.id], proposal = workflow?.proposal, specialist = record?.nextAction.specialist;
        if (command.source !== 'human' || !record || record.kind !== 'objective' || !proposal || proposal.status !== 'proposed'
          || proposal.authorizationStatus !== 'pending' || !specialist?.scenarios?.[command.scenario] || ![null, 'running'].includes(command.pauseAt)) return false;
        proposal.diagnostic = { scenario: command.scenario, pauseAt: command.pauseAt }; proposal.revision++; workflow.revision++;
        workflow.checkpoint = command.pauseAt === 'running' ? 'Diagnostic mode armed: approval will pause after the simulated specialist starts.' : `Diagnostic fixture path set to ${command.scenario}; orchestration remains automatic.`;
        workflow.activity.push({ at: '2026-12-01T12:00:30Z', actor: 'Fixture operator', text: `Configured diagnostic path: ${command.scenario}${command.pauseAt ? `, pause at ${command.pauseAt}` : ''}.` });
        break;
      }
      case 'decide_objective_proposal': {
        if (command.source !== 'human' || !record || record.kind !== 'objective' || !['approved', 'rejected'].includes(command.decision)) return false;
        const workflow = next.objectiveWorkflows[record.id], proposal = workflow?.proposal;
        if (!proposal || proposal.id !== command.proposalId || proposal.revision !== command.proposalRevision || proposal.status !== 'proposed') return false;
        proposal.status = command.decision; proposal.authorizationStatus = command.decision; proposal.lifecycleStatus = command.decision; proposal.decidedAt = '2026-12-01T12:01:00Z'; proposal.decidedBy = 'Fixture operator';
        workflow.revision++;
        const approved = command.decision === 'approved';
        workflow.checkpoint = approved
          ? `Proposal approved for the fixture workflow; execution has not started and remains unverified.`
          : `Proposal rejected; no execution occurred. A new proposal requires fresh preparation.`;
        workflow.decisions.push({ proposalId: proposal.id, proposalRevision: command.proposalRevision, decision: command.decision, at: '2026-12-01' });
        workflow.activity.push({ at: '2026-12-01', actor: 'Fixture operator', text: `${approved ? 'Approved' : 'Rejected'} “${proposal.title}”; execution not started.` });
        workflow.lastChangedAt = '2026-12-01'; next.lastObjectiveId = record.id;
        break;
      }
      case 'queue_objective_action': {
        const workflow = next.objectiveWorkflows[record?.id], proposal = workflow?.proposal;
        if (!record || record.kind !== 'objective' || next.selected !== record.id || !record.nextAction.specialist
          || !proposal || proposal.id !== command.proposalId || proposal.revision !== command.proposalRevision
          || proposal.authorizationStatus !== 'approved' || proposal.execution.status !== 'not_started') return false;
        proposal.execution.status = 'queued'; proposal.lifecycleStatus = 'queued'; proposal.execution.queuedAt = '2026-12-01T12:02:00Z';
        workflow.checkpoint = `Approved action queued for ${proposal.execution.specialist}; no execution has started.`;
        workflow.activity.push({ at: '2026-12-01T12:02:00Z', actor: command.source === 'max' ? 'Max · workflow coordinator' : 'Fixture operator', text: `Queued “${proposal.title}” for one simulated research attempt.` }); workflow.revision++;
        break;
      }
      case 'start_objective_action': {
        const workflow = next.objectiveWorkflows[record?.id], proposal = workflow?.proposal, specialist = record?.nextAction.specialist;
        const scenario = command.scenario || proposal?.diagnostic?.scenario || 'sufficient';
        if (!record || record.kind !== 'objective' || !specialist?.scenarios?.[scenario] || !proposal
          || proposal.id !== command.proposalId || proposal.revision !== command.proposalRevision
          || scenario !== (proposal.diagnostic?.scenario || 'sufficient') || proposal.authorizationStatus !== 'approved' || proposal.execution.status !== 'queued' || proposal.execution.attempts.length) return false;
        const attempt = { id: `${proposal.id}:attempt-1`, status: 'running', scenario, startedAt: '2026-12-01T12:03:00Z', endedAt: null,
          specialistId: specialist.id, specialist: specialist.name, inputs: clone(specialist.input) };
        proposal.execution.status = 'running'; proposal.execution.activeAttemptId = attempt.id; proposal.execution.attempts.push(attempt); proposal.lifecycleStatus = 'running';
        workflow.checkpoint = `${specialist.name} is running one fixture-only attempt. No external service is being accessed.`;
        workflow.activity.push({ at: attempt.startedAt, actor: specialist.name, text: `Started attempt 1 with the approved bounded inputs.` }); workflow.revision++;
        break;
      }
      case 'complete_objective_action': {
        const workflow = next.objectiveWorkflows[record?.id], proposal = workflow?.proposal, specialist = record?.nextAction.specialist;
        const attempt = proposal?.execution.attempts.find(item => item.id === command.attemptId), scenario = attempt && specialist?.scenarios?.[attempt.scenario];
        if (!record || record.kind !== 'objective' || !proposal || proposal.id !== command.proposalId || proposal.revision !== command.proposalRevision
          || proposal.authorizationStatus !== 'approved' || proposal.execution.status !== 'running' || !attempt || attempt.status !== 'running' || !scenario) return false;
        const completed = scenario.outcome === 'completed'; attempt.status = scenario.outcome; attempt.endedAt = '2026-12-01T12:04:00Z';
        const evidence = scenario.evidence.map(([text, source, confidence], index) => ({ id: `${attempt.id}:evidence-${index + 1}`, text, source, observed: '2026-12-01T12:04:00Z', confidence, verification: 'retrieved' }));
        proposal.execution.status = scenario.outcome; proposal.lifecycleStatus = scenario.outcome;
        proposal.execution.result = { scenario: attempt.scenario, summary: scenario.summary, uncertainty: scenario.uncertainty, gaps: [...scenario.gaps], evidence };
        workflow.checkpoint = completed ? `Research result recorded with ${evidence.length} evidence reference(s); independent verification is still required.` : `Research attempt failed; no result was verified and the blocker remains.`;
        workflow.activity.push({ at: attempt.endedAt, actor: specialist.name, text: completed ? `Completed attempt 1; result awaits evaluation.` : `Attempt 1 failed; no evidence was retrieved.` }); workflow.revision++;
        break;
      }
      case 'evaluate_objective_result': {
        const workflow = next.objectiveWorkflows[record?.id], proposal = workflow?.proposal, specialist = record?.nextAction.specialist, result = proposal?.execution.result;
        if (!record || record.kind !== 'objective' || !proposal || proposal.id !== command.proposalId || proposal.revision !== command.proposalRevision
          || proposal.execution.status !== 'completed' || !result || proposal.verification.status !== 'unverified' || !specialist) return false;
        const evidence = result.evidence || [], named = /Mara Venn/.test(result.summary), independent = new Set(evidence.map(item => item.source)).size >= 2;
        const confident = evidence.length > 0 && evidence.every(item => ['medium', 'high'].includes(item.confidence));
        const checks = [named, independent, confident].map((passed, index) => ({ criterion: specialist.acceptanceCriteria[index], passed }));
        const satisfied = checks.every(check => check.passed);
        result.evidence = evidence.map(item => ({ ...item, verification: satisfied ? 'verified' : 'unverified' }));
        proposal.verification = { status: satisfied ? 'verified' : 'verification_failed', evaluatedAt: '2026-12-01T12:05:00Z', criteria: checks,
          evidenceRetrieved: evidence.length > 0, evidenceVerified: satisfied, qualificationRequirementSatisfied: satisfied, objectiveOutcomeAchieved: false,
          summary: satisfied ? 'The decision-path requirement is satisfied by the fixture evidence. The objective remains open pending operator qualification review.' : 'Evidence is insufficient to satisfy the decision-path requirement; the blocker remains unresolved.' };
        proposal.lifecycleStatus = satisfied ? 'verified' : 'verification_failed';
        workflow.checkpoint = proposal.verification.summary;
        workflow.activity.push({ at: proposal.verification.evaluatedAt, actor: 'Max · simulated evaluator', text: proposal.verification.summary }); workflow.revision++;
        break;
      }
      case 'open_tool': {
        if (!Object.hasOwn(tools, command.toolId) || !record) return false;
        const id = `${command.toolId}:${record.id}`;
        if (!next.panels.some(p => p.id === id)) {
          const viewSpecific = ['email', 'investigation'].includes(command.toolId);
          next.panels.push({ id, toolId: command.toolId, recordId: record.id, follow: command.toolId === 'email' ? false : record.id === next.selected,
            presence: viewSpecific ? { mode: 'views', views: ['explore'] } : { mode: 'follow', views: [] }, dock: 'floating',
            x: 30 + next.panels.length * 24, y: 40 + next.panels.length * 24, width: 360, height: 420, maximized: false, minimized: false });
        }
        next.panels.find(p => p.id === id).minimized = false;
        next.focused = id;
        if (['email', 'investigation'].includes(command.toolId)) next.activeWorkingCellId = id;
        break;
      }
      case 'dock_panel':
        if (!panel || !['left', 'right', 'top', 'bottom', 'floating'].includes(command.dock)) return false;
        panel.dock = command.dock; panel.minimized = false; panel.maximized = false; next.focused = panel.id;
        break;
      case 'resize_panel':
        if (!panel || !Number.isFinite(command.width) || !Number.isFinite(command.height)) return false;
        panel.width = clamp(command.width, panel.toolId === 'email' ? 340 : 280, 2000); panel.height = clamp(command.height, panel.toolId === 'email' ? 300 : 200, 1400);
        if (Number.isFinite(command.x) && Number.isFinite(command.y)) { panel.x = clamp(command.x, 0, 4000); panel.y = clamp(command.y, 0, 4000); panel.dock = 'floating'; panel.maximized = false; }
        break;
      case 'move_panel':
        if (!panel || !Number.isFinite(command.x) || !Number.isFinite(command.y)) return false;
        panel.x = clamp(command.x, 0, 4000); panel.y = clamp(command.y, 0, 4000);
        panel.dock = 'floating'; panel.maximized = false;
        break;
      case 'focus_panel':
        if (!panel) return false;
        next.focused = panel.id;
        break;
      case 'maximize_panel':
        if (!panel) return false;
        panel.maximized = !panel.maximized; next.focused = panel.id;
        break;
      case 'close_panel':
        if (!panel) return false;
        next.panels = next.panels.filter(p => p.id !== panel.id);
        if (next.focused === panel.id) next.focused = next.panels.at(-1)?.id || null;
        break;
      case 'toggle_max': next.maxOpen = !next.maxOpen; break;
      case 'message': {
        if (typeof command.text !== 'string' || !command.text.trim() || command.text.length > 1000) return false;
        const receipt = command.receipt ?? [];
        if (!Array.isArray(receipt) || receipt.length > 12 || !receipt.every(r => typeof r === 'string' && r.length <= 120)) return false;
        next.messages.push(receipt.length ? { source: command.source, text: command.text, receipt: [...receipt] } : { source: command.source, text: command.text });
        next.messages = next.messages.slice(-40);
        break;
      }
      default: return false;
    }
    return true;
  }
  const authorizeMaxLayout = commands => ({ kind: 'explicit_max_layout_request', tenantId: state.tenantId, generation,
    revision: state.compositionRevision, scope: commands.filter(isProtectedLayoutStep).map(authorizationScope) });
  return { getState: () => clone(state), getLastResult: () => clone(lastResult), scope: () => ({ tenantId: state.tenantId, generation }),
    dispatch, switchTenant, initialize, forgetPreference, authorizeMaxLayout, subscribe(fn) { listeners.add(fn); return () => listeners.delete(fn); } };
}
