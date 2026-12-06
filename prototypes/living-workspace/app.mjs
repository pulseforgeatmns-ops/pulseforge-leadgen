import { workspaceGeometry, MIN_PANEL, resizeGeometry } from './layout.mjs';
import { panelSteps, planMaxTurn, describeContext, suggestions } from './max-sim.mjs';
import { createSpatialField } from './spatial-field.mjs';
import { fixtures } from './fixtures.mjs';
import { createWorkspace, tools } from './store.mjs';
import { renderTool } from './tools.mjs';
import { statusChip, chip, scoreDetails } from './surfaces.mjs';
import { createWorkflowCoordinator } from './workflow-coordinator.mjs';
import { deriveBusinessDecision } from './decision-model.mjs';
import { currentEmailRevision, deriveEmailReadiness } from './email-artifacts.mjs';

let layoutStorage = null;
try { layoutStorage = window.localStorage; } catch { /* in-memory fallback */ }
const workspace = createWorkspace(fixtures, 'harbor', { storage: layoutStorage });
const $ = id => document.getElementById(id);
// V0.7 controls are created here so the fixture HTML stays compatible with V0.6 embeds.
const lockControl = document.createElement('button');
lockControl.id = 'layout-lock'; lockControl.type = 'button'; lockControl.setAttribute('aria-pressed', 'false');
document.querySelector('.layout-actions').insertBefore(lockControl, $('layout-menu'));
const lensControl = document.createElement('nav');
lensControl.className = 'lens-control'; lensControl.setAttribute('aria-label', 'Workspace lens');
for (const lens of ['operations', 'entities', 'objectives']) { const b = document.createElement('button'); b.type = 'button'; b.dataset.lens = lens; b.textContent = lens[0].toUpperCase() + lens.slice(1); lensControl.append(b); }
$('field').querySelector('.field-header').append(lensControl);
const viewControl = document.createElement('nav'); viewControl.className = 'view-control'; viewControl.setAttribute('aria-label', 'Workspace view');
for (const [mode, label] of [['focus', 'Focus · Decide'], ['explore', 'Explore · Work'], ['spatial', 'Spatial · Relate']]) { const b = document.createElement('button'); b.type = 'button'; b.dataset.workspaceView = mode; b.textContent = label; viewControl.append(b); }
document.querySelector('.workspace-bar').append(viewControl);
const entitySearch = document.createElement('input'); entitySearch.id = 'entity-search'; entitySearch.type = 'search'; entitySearch.placeholder = 'Search entities'; entitySearch.setAttribute('aria-label', 'Search entities'); entitySearch.hidden = true;
entitySearch.setAttribute('role', 'combobox'); entitySearch.setAttribute('aria-autocomplete', 'list'); entitySearch.setAttribute('aria-controls', 'entity-suggestions'); entitySearch.setAttribute('aria-expanded', 'false');
const entitySearchWrap = document.createElement('div'); entitySearchWrap.className = 'entity-search-wrap'; entitySearchWrap.hidden = true;
const entitySuggestions = document.createElement('div'); entitySuggestions.id = 'entity-suggestions'; entitySuggestions.className = 'entity-suggestions'; entitySuggestions.setAttribute('role', 'listbox'); entitySuggestions.hidden = true;
entitySearchWrap.append(entitySearch, entitySuggestions);
const entityDomain = document.createElement('select'); entityDomain.id = 'entity-domain'; entityDomain.setAttribute('aria-label', 'Filter entities by domain'); entityDomain.hidden = true;
entityDomain.innerHTML = '<option value="all">All domains</option><option value="acquisition">Acquisition</option><option value="clients">Clients</option><option value="campaigns">Campaigns</option><option value="content">Content</option>';
$('field').querySelector('.field-header').append(entitySearchWrap, entityDomain);
const scoreDialog = document.createElement('dialog'); scoreDialog.id = 'score-dialog'; scoreDialog.className = 'score-dialog'; scoreDialog.setAttribute('aria-labelledby', 'score-dialog-title');
const scoreDialogHead = document.createElement('header'), scoreDialogTitle = document.createElement('h2'), scoreDialogClose = document.createElement('button'), scoreDialogBody = document.createElement('div');
scoreDialogTitle.id = 'score-dialog-title'; scoreDialogClose.type = 'button'; scoreDialogClose.textContent = 'Close'; scoreDialogClose.setAttribute('aria-label', 'Close score details'); scoreDialogBody.className = 'score-dialog-content';
scoreDialogHead.append(scoreDialogTitle, scoreDialogClose); scoreDialog.append(scoreDialogHead, scoreDialogBody); document.body.append(scoreDialog); scoreDialogClose.addEventListener('click', () => scoreDialog.close());
const panelNodes = new Map();
const send = (type, data = {}, source = 'human', scope = workspace.scope()) =>
  workspace.dispatch({ ...data, type, source, ...scope });
const recordFor = id => fixtures[workspace.getState().tenantId].records.find(r => r.id === id);
function element(tag, text, className) {
  const el = document.createElement(tag);
  if (text) el.textContent = text;
  if (className) el.className = className;
  return el;
}
function button(text, label, action) {
  const el = element('button', text); el.type = 'button'; el.setAttribute('aria-label', label);
  el.addEventListener('click', action); return el;
}
const domainRecord = (domainId, tenantId = workspace.getState().tenantId) => fixtures[tenantId].records.find(r => r.kind === 'domain' && r.domain === domainId);
const objectsOf = domainId => fixtures[workspace.getState().tenantId].records.filter(r => r.kind === 'object' && r.domain === domainId);
const domainLabel = domainId => fixtures[workspace.getState().tenantId].overview.domains.find(d => d.id === domainId)?.label || domainId;
// Human navigation runs as one batch per gesture: one undo step, never a half-applied view.
// Existing panels of a tool are retargeted in place (geometry kept) — the same helper Max plans with.
const batch = (commands, source = 'human', scope = workspace.scope()) => send('batch', { commands }, source, scope);
// Bring a domain planet into focus, select its record and show its details.
function focusDomain(domainId, source = 'human', scope = workspace.scope()) {
  const record = domainRecord(domainId, scope.tenantId);
  const state = workspace.getState();
  return batch([{ type: 'focus_domain', domainId }, { type: 'select_entity', recordId: record.id },
    ...(state.layoutLocked ? [] : panelSteps(state, 'domain', record.id, 'left'))], source, scope);
}
function openRecord(record, source = 'human', scope = workspace.scope()) {
  if (record.kind === 'objective') return selectObjective(record, source, scope);
  if (record.kind === 'object') return selectObject(record, source, scope);
  focusDomain(record.domain, source, scope);
  send('set_field_mode', { mode: 'docked' }, source, scope);
}
// Selecting a business object in the field updates shared context and both working panels.
function selectObject(record, source = 'human', scope = workspace.scope()) {
  const state = workspace.getState();
  return batch([{ type: 'focus_domain', domainId: record.domain }, { type: 'select_entity', recordId: record.id },
    ...(state.layoutLocked ? [] : [...panelSteps(state, 'domain', record.id, 'left'), ...panelSteps(state, 'investigation', record.id, 'right'),
      ...(state.fieldMode === 'minimized' ? [{ type: 'set_field_mode', mode: 'docked' }] : [])])], source, scope);
}
function selectObjective(record, source = 'human', scope = workspace.scope()) {
  const state = workspace.getState();
  return batch([{ type: 'focus_domain', domainId: null }, { type: 'select_entity', recordId: record.id },
    ...(state.layoutLocked ? [] : [...panelSteps(state, 'domain', record.id, 'left'), ...panelSteps(state, 'investigation', record.id, 'right')])], source, scope);
}
function returnToOverview(source = 'human', scope = workspace.scope()) {
  send('focus_domain', { domainId: null }, source, scope);
}
// Narrow api handed to registered tool renderers.
const toolApi = () => ({
  fixture: fixtures[workspace.getState().tenantId], recordFor,
  select: record => (record.kind === 'objective' ? selectObjective(record) : record.kind === 'object' ? selectObject(record) : focusDomain(record.domain)),
  investigate: record => openInvestigation(record),
  workflowFor: objectiveId => workspace.getState().objectiveWorkflows[objectiveId],
  businessSection: () => workspace.getState().businessSection,
  setBusinessSection: section => send('set_business_section', { section }),
  openScoreDetails,
  workingCellFor: (type, recordId) => workspace.getState().workingCells[`${type}:${recordId}`],
  editEmail: (cellId, field, value) => send('edit_email_draft', { cellId, field, value }),
  contactsFor: recordId => Object.values(workspace.getState().contacts || {}).filter(contact => contact.entityId === recordId),
  emailArtifactFor: recordId => workspace.getState().emailArtifacts?.[`email-artifact:${recordId}`],
  emailReadiness: artifactId => deriveEmailReadiness(workspace.getState().emailArtifacts[artifactId], workspace.getState().contacts, workspace.getState().emailApprovals),
  emailApprovalsFor: artifactId => Object.values(workspace.getState().emailApprovals || {}).filter(approval => approval.artifactId === artifactId),
  editEmailArtifact: (artifactId, expectedRevisionId, section, value) => send('edit_email_artifact', { artifactId, expectedRevisionId, section, value }),
  resolveEmailRecipient: (artifactId, contactId) => {
    const artifact = workspace.getState().emailArtifacts[artifactId];
    return send('resolve_email_recipient', { artifactId, contactId, recordId: artifact.entityId }, 'max');
  },
  approveEmail: artifactId => {
    const state = workspace.getState(), artifact = state.emailArtifacts[artifactId], revision = currentEmailRevision(artifact);
    const readiness = deriveEmailReadiness(artifact, state.contacts, state.emailApprovals);
    return send('approve_email_revision', { artifactId, revisionId: revision.id, expectedRevisionNumber: revision.number,
      expectedContactId: readiness.contact?.id, expectedChannelId: readiness.channel?.id });
  },
  undoEmail: cellId => send('undo_email_revision', { cellId }),
  openWorkingCell: (toolId, record) => batch([{ type: 'set_workspace_view', mode: 'explore' }, ...panelSteps(workspace.getState(), toolId, record.id, 'right')]),
  decideObjective(record, proposal, decision) {
    return send('decide_objective_proposal', { recordId: record.id, objectiveId: record.id, proposalId: proposal.id, proposalRevision: proposal.revision, decision });
  },
  advanceObjective(record, proposal, type, fields = {}) {
    return send(type, { recordId: record.id, objectiveId: record.id, proposalId: proposal.id, proposalRevision: proposal.revision, ...fields });
  },
  configureObjectiveDiagnostic(record, proposal, scenario, pauseAt = null) {
    return send('configure_objective_diagnostic', { recordId: record.id, objectiveId: record.id, proposalId: proposal.id, proposalRevision: proposal.revision, scenario, pauseAt });
  },
  runAction(record, a) {
    if (a.kind === 'max') { if (!workspace.getState().maxOpen) toggleMax(); return askMax('What is still outstanding?'); }
    const compare = a.label.match(/^Compare with (.+)$/);
    const other = compare && fixtures[workspace.getState().tenantId].records.find(r => r.name === compare[1]);
    if (other) return selectObject(other);
    return openInvestigation(record);
  },
  runBusinessAction(record, objective) {
    if (!objective) return false;
    const workflow = workspace.getState().objectiveWorkflows[objective.id];
    if (!workflow?.proposal) {
      selectObjective(objective);
      if (!workspace.getState().maxOpen) toggleMax();
      return askMax('Prepare the next action');
    }
    if (workflow.proposal.status === 'proposed') return selectObjective(objective);
    const investigation = workspace.getState().panels.find(panel => panel.toolId === 'investigation' && panel.recordId === record.id);
    const commands = [{ type: 'set_workspace_view', mode: 'explore' }];
    if (investigation) commands.push({ type: 'focus_panel', panelId: investigation.id });
    batch(commands);
    $('status').textContent = 'Showing what Max found for Northgate Bakery. The business remains selected.';
    return true;
  },
});

function openScoreDetails(record) {
  if (!record?.businessProfile) return false;
  const state = workspace.getState(), objective = record.businessProfile.relatedObjectives.map(recordFor).find(Boolean), workflow = objective ? state.objectiveWorkflows[objective.id] : null;
  const contacts = Object.values(state.contacts || {}).filter(contact => contact.entityId === record.id);
  scoreDialogTitle.textContent = `${record.name} · score details`; scoreDialogBody.replaceChildren(scoreDetails(deriveBusinessDecision(record, workflow, contacts)));
  scoreDialog.showModal(); return true;
}

function syncBusinessSection(node, state) {
  node.querySelectorAll('[data-business-section]').forEach(button => { const active = button.dataset.businessSection === state.businessSection; button.setAttribute('aria-selected', String(active)); button.tabIndex = active ? 0 : -1; });
  node.querySelectorAll('[data-business-pane]').forEach(pane => { pane.hidden = pane.dataset.businessPane !== state.businessSection; });
}

function gesture(handle, node, panelId, resize) {
  handle.addEventListener('pointerdown', event => {
    if (workspace.getState().layoutLocked) { event.preventDefault(); $('status').textContent = 'Layout is locked. Unlock this tenant composition before moving panels.'; return; }
    if (event.button !== 0) return;
    handle.focus();
    const scope = workspace.scope();
    send('focus_panel', { panelId });
    const area = $('work-area').getBoundingClientRect();
    const rect = node.getBoundingClientRect();
    const start = { x: event.clientX, y: event.clientY, left: rect.left - area.left, top: rect.top - area.top };
    let final = null;
    handle.setPointerCapture(event.pointerId);
    function move(e) {
      if (e.pointerId !== event.pointerId) return;
      const dx = e.clientX - start.x, dy = e.clientY - start.y;
      if (resize) {
        final = { width: Math.max(280, Math.min(area.width - start.left, rect.width + dx)), height: Math.max(240, Math.min(area.height - start.top, rect.height + dy)) };
        node.style.width = `${final.width}px`; node.style.height = `${final.height}px`;
      } else {
        final = { x: Math.max(0, Math.min(area.width - rect.width, start.left + dx)), y: Math.max(0, Math.min(area.height - rect.height, start.top + dy)) };
        node.style.left = `${final.x}px`; node.style.top = `${final.y}px`; node.style.right = 'auto';
      }
    }
    function finish(e) {
      if (e.pointerId !== event.pointerId) return;
      handle.removeEventListener('pointermove', move); handle.removeEventListener('pointerup', finish); handle.removeEventListener('pointercancel', finish);
      if (handle.hasPointerCapture(event.pointerId)) handle.releasePointerCapture(event.pointerId);
      if (final && e.type !== 'pointercancel') {
        send(resize ? 'resize_panel' : 'move_panel', { panelId, ...(resize ? { x: start.left, y: start.top } : {}), ...final }, 'human', scope);
      }
      render(workspace.getState());
    }
    handle.addEventListener('pointermove', move); handle.addEventListener('pointerup', finish); handle.addEventListener('pointercancel', finish);
  });
}
function workingCellResizeHandles(node, panel) {
  if (!['email', 'investigation'].includes(panel.toolId)) return;
  for (const direction of ['n', 's', 'e', 'w', 'nw', 'ne', 'sw', 'se']) {
    const handle = element('div', '', `cell-resize cell-resize-${direction}`); handle.dataset.resizeDirection = direction;
    handle.setAttribute('aria-hidden', 'true');
    handle.addEventListener('pointerdown', event => {
      if (workspace.getState().layoutLocked || event.button !== 0) { if (workspace.getState().layoutLocked) $('status').textContent = 'Layout is locked. Artifact editing remains available.'; return; }
      event.preventDefault(); event.stopPropagation();
      const area = $('work-area').getBoundingClientRect(), rect = node.getBoundingClientRect();
      const start = { x: event.clientX, y: event.clientY, rect: { x: rect.left - area.left, y: rect.top - area.top, width: rect.width, height: rect.height } };
      handle.setPointerCapture(event.pointerId); node.dataset.resizing = direction; send('focus_panel', { panelId: panel.id }); send('set_active_working_cell', { cellId: panel.id });
      const move = e => { const next = resizeGeometry(start.rect, direction, e.clientX - start.x, e.clientY - start.y, { width: area.width, height: area.height }, panel.toolId === 'email' ? { width: 340, height: 300 } : MIN_PANEL); Object.assign(node.style, { left: `${next.x}px`, top: `${next.y}px`, width: `${next.width}px`, height: `${next.height}px` }); };
      const end = e => { if (e.pointerId !== event.pointerId) return; handle.removeEventListener('pointermove', move); handle.removeEventListener('pointerup', end); handle.removeEventListener('pointercancel', end); delete node.dataset.resizing; if (handle.hasPointerCapture(e.pointerId)) handle.releasePointerCapture(e.pointerId); if (e.type !== 'pointercancel') { const r = node.getBoundingClientRect(); send('resize_panel', { panelId: panel.id, x: r.left - area.left, y: r.top - area.top, width: r.width, height: r.height }); } };
      handle.addEventListener('pointermove', move); handle.addEventListener('pointerup', end); handle.addEventListener('pointercancel', end);
    });
    node.append(handle);
  }
}
function makePanel(panel) {
  const tool = tools[panel.toolId], record = recordFor(panel.recordId);
  const node = element('section', '', 'panel'); node.dataset.panelId = panel.id; node.dataset.toolId = panel.toolId;
  node.tabIndex = -1; node.setAttribute('aria-label', `${tool.title}: ${record.name}`);
  const header = element('header');
  const grip = button('', `Move ${tool.title}; drag or use arrow keys`, () => send('focus_panel', { panelId: panel.id }));
  grip.className = 'grip'; grip.append(element('span', tool.title, 'grip-title'), element('span', record.name, 'grip-record'), element('span', 'Pinned', 'pin-badge'));
  grip.addEventListener('keydown', event => {
    const delta = { ArrowLeft: [-20, 0], ArrowRight: [20, 0], ArrowUp: [0, -20], ArrowDown: [0, 20] }[event.key];
    if (!delta) return; event.preventDefault();
    const rect = node.getBoundingClientRect(), area = $('work-area').getBoundingClientRect();
    send('move_panel', { panelId: panel.id, x: Math.max(0, Math.min(area.width - rect.width, rect.left - area.left + delta[0])), y: Math.max(0, Math.min(area.height - rect.height, rect.top - area.top + delta[1])) });
  });
  // One compact, accessible title-bar menu holds docking, floating, sizing and focus.
  const menuButton = button('⋯', `${tool.title} panel options`, () => openPanelMenu(panel.id, menuButton));
  menuButton.className = 'panel-menu-button'; menuButton.setAttribute('aria-haspopup', 'menu'); menuButton.setAttribute('aria-expanded', 'false');
  menuButton.addEventListener('keydown', e => { if (e.key === 'ArrowDown' || e.key === 'ArrowUp') { e.preventDefault(); openPanelMenu(panel.id, menuButton, e.key === 'ArrowUp'); } });
  header.append(grip, menuButton, button('−', 'Minimize panel', () => send('minimize_panel', { panelId: panel.id })), button('×', 'Close panel', () => closePanel(panel.id)));
  const body = element('div', '', 'panel-body'); renderTool(panel.toolId, body, record, toolApi());
  const trail = element('p', '', 'trail'); body.append(trail);
  const resize = button('◢', 'Resize panel; arrow keys resize', () => {}); resize.className = 'resize';
  resize.addEventListener('keydown', event => {
    const delta = { ArrowLeft: [-20, 0], ArrowRight: [20, 0], ArrowUp: [0, -20], ArrowDown: [0, 20] }[event.key];
    if (!delta) return; event.preventDefault(); resizeBy(panel.id, node, ...delta);
  });
  node.append(header, body, resize);
  workingCellResizeHandles(node, panel);
  node.addEventListener('focusin', () => { if (workspace.getState().focused !== panel.id) send('focus_panel', { panelId: panel.id }); });
  node.addEventListener('focusin', () => { if (['email', 'investigation'].includes(panel.toolId) && workspace.getState().activeWorkingCellId !== panel.id) send('set_active_working_cell', { cellId: panel.id }); });
  node.addEventListener('pointerdown', () => { if (workspace.getState().focused !== panel.id) send('focus_panel', { panelId: panel.id }); });
  gesture(grip, node, panel.id, false); gesture(resize, node, panel.id, true);
  return node;
}
function panelContentSignature(panel, state) {
  const record = recordFor(panel.recordId);
  const relatedWorkflow = record?.kind === 'objective' ? state.objectiveWorkflows[panel.recordId]
    : record?.businessProfile?.relatedObjectives?.map(id => state.objectiveWorkflows[id]).filter(Boolean);
  const working = panel.toolId === 'email' ? { cell: state.workingCells[`email:${panel.recordId}`], artifact: state.emailArtifacts?.[`email-artifact:${panel.recordId}`],
    contacts: Object.values(state.contacts || {}).filter(contact => contact.entityId === panel.recordId), approvals: Object.values(state.emailApprovals || {}).filter(approval => approval.artifactId === `email-artifact:${panel.recordId}`) } : null;
  return `${panel.recordId}|${relatedWorkflow ? JSON.stringify(relatedWorkflow) : ''}|${working ? JSON.stringify(working) : ''}`;
}
function refreshPanelContent(node, panel) {
  const body = node.querySelector('.panel-body');
  const scrollTop = body.scrollTop;
  const active = body.contains(document.activeElement) ? {
    label: document.activeElement.getAttribute('aria-label'),
    text: document.activeElement.textContent,
    tag: document.activeElement.tagName,
  } : null;
  body.replaceChildren();
  renderTool(panel.toolId, body, recordFor(panel.recordId), toolApi());
  body.append(element('p', '', 'trail'));
  const restore = () => { body.scrollTop = Math.min(scrollTop, Math.max(0, body.scrollHeight - body.clientHeight)); };
  if (active) {
    const controls = [...body.querySelectorAll('button, input, select, textarea, [tabindex]')];
    const target = controls.find(control => active.label && control.getAttribute('aria-label') === active.label)
      || controls.find(control => control.tagName === active.tag && control.textContent === active.text);
    (target || node).focus({ preventScroll: true });
  }
  restore();
  requestAnimationFrame(() => { restore(); requestAnimationFrame(restore); });
}
function closePanel(panelId) {
  send('close_panel', { panelId });
  const focused = workspace.getState().focused;
  if (focused) panelNodes.get(focused)?.focus(); else $('cdViewToggle').focus();
}
function resizeBy(panelId, node, dw, dh) {
  const rect = node.getBoundingClientRect(), area = $('work-area').getBoundingClientRect();
  return send('resize_panel', { panelId, x: rect.left - area.left, y: rect.top - area.top, width: Math.max(MIN_PANEL.width, rect.width + dw), height: Math.max(MIN_PANEL.height, rect.height + dh) });
}
let openMenu = null;
function closePanelMenu(restoreFocus = false) {
  if (!openMenu) return;
  const { menu, anchor, onOutside } = openMenu; openMenu = null;
  menu.remove(); anchor.setAttribute('aria-expanded', 'false');
  document.removeEventListener('pointerdown', onOutside, true);
  if (restoreFocus && anchor.isConnected) anchor.focus({ preventScroll: true });
}
function openPanelMenu(panelId, anchor, focusLast = false) {
  if (openMenu?.anchor === anchor) return closePanelMenu(true);
  closePanelMenu();
  const p = workspace.getState().panels.find(x => x.id === panelId); if (!p) return;
  const node = panelNodes.get(panelId);
  const menu = element('div', '', 'panel-menu'); menu.id = 'panel-menu'; menu.setAttribute('role', 'menu');
  menu.setAttribute('aria-label', `${tools[p.toolId].title} panel options`);
  const items = [];
  const item = (text, action, opts = {}, parent = menu, track = true) => {
    const b = element('button', text); b.type = 'button'; b.tabIndex = -1; b.dataset.action = opts.id;
    b.setAttribute('role', opts.checked === undefined ? 'menuitem' : opts.checkRole || 'menuitemradio');
    if (opts.checked !== undefined) b.setAttribute('aria-checked', String(opts.checked));
    b.addEventListener('click', () => { closePanelMenu(); action(); (anchor.isConnected ? anchor : panelNodes.get(panelId))?.focus({ preventScroll: true }); });
    parent.append(b); if (track) items.push(b); return b;
  };
  const section = (label, id, build) => {
    const details = element('details', '', 'panel-menu-section'), summary = element('summary', label); summary.tabIndex = -1; summary.dataset.action = id; summary.setAttribute('role', 'menuitem');
    const body = element('div', '', 'panel-menu-section-body'); details.append(summary, body); menu.append(details); items.push(summary);
    build((text, action, opts = {}) => item(text, action, opts, body, false));
  };
  section(`Placement · ${p.dock === 'floating' ? 'Floating' : p.dock[0].toUpperCase() + p.dock.slice(1)}`, 'placement', add => {
    for (const dock of ['left', 'right', 'top', 'bottom']) add(`Dock ${dock}`, () => send('dock_panel', { panelId, dock }), { id: `dock-${dock}`, checked: p.dock === dock });
    add('Float', () => send('dock_panel', { panelId, dock: 'floating' }), { id: 'dock-floating', checked: p.dock === 'floating' });
  });
  section(`Size · ${p.maximized ? 'Fills workspace' : 'Custom'}`, 'size', add => {
    add(p.maximized ? 'Restore size' : 'Focus (fill workspace)', () => send('maximize_panel', { panelId }), { id: 'maximize' });
    for (const [label, dw, dh, id] of [['Wider', 40, 0, 'wider'], ['Narrower', -40, 0, 'narrower'], ['Taller', 0, 40, 'taller'], ['Shorter', 0, -40, 'shorter']]) add(`${label} (floats)`, () => resizeBy(panelId, node, dw, dh), { id });
  });
  item(p.follow ? 'Pin to this record' : 'Follow the selection', () => send('pin_panel', { panelId, pinned: !!p.follow }), { id: 'pin' });
  if (['email', 'investigation'].includes(p.toolId)) {
    const presence = p.presence || { mode: 'follow', views: [] };
    const presenceLabel = presence.mode === 'follow' ? 'Follows views' : presence.views.length === 1 ? `${presence.views[0][0].toUpperCase() + presence.views[0].slice(1)} only` : `${presence.views.length} views`;
    section(`View presence · ${presenceLabel}`, 'presence', add => {
      const currentView = ['focus', 'explore', 'spatial'].includes(workspace.getState().workspaceView) ? workspace.getState().workspaceView : 'explore';
      add('Current view only', () => send('set_panel_presence', { panelId, mode: 'views', views: [currentView] }), { id: 'presence-current', checked: presence.mode === 'views' && presence.views.length === 1 && presence.views[0] === currentView });
      add('Follow across views', () => send('set_panel_presence', { panelId, mode: 'follow', views: [] }), { id: 'presence-follow', checked: presence.mode === 'follow' });
      const selected = element('div', 'Selected views', 'menu-heading'); selected.setAttribute('role', 'presentation');
      const body = menu.querySelector('[data-action="presence"]')?.nextElementSibling; body?.append(selected);
      for (const view of ['focus', 'explore', 'spatial']) {
        const shown = presence.mode === 'follow' || presence.views.includes(view);
        add(`Show in ${view[0].toUpperCase() + view.slice(1)}`, () => {
          const current = workspace.getState().panels.find(panel => panel.id === panelId)?.presence || { mode: 'follow', views: [] };
          const views = current.mode === 'follow' ? ['focus', 'explore', 'spatial'].filter(item => item !== view)
            : shown ? current.views.filter(item => item !== view) : [...current.views, view];
          if (views.length) send('set_panel_presence', { panelId, mode: 'views', views });
        }, { id: `presence-${view}`, checked: shown, checkRole: 'menuitemcheckbox' });
      }
    });
  }
  item('Minimize', () => send('minimize_panel', { panelId }), { id: 'minimize' });
  item('Close', () => closePanel(panelId), { id: 'close' });
  menu.addEventListener('keydown', e => {
    const i = items.indexOf(document.activeElement);
    const go = n => { e.preventDefault(); items[(n + items.length) % items.length].focus(); };
    if (e.key === 'ArrowDown') go(i + 1); else if (e.key === 'ArrowUp') go(i - 1);
    else if (e.key === 'Home') go(0); else if (e.key === 'End') go(items.length - 1);
    else if (e.key === 'Escape') { e.preventDefault(); e.stopPropagation(); closePanelMenu(true); }
    else if (e.key === 'Tab') closePanelMenu();
  });
  document.body.append(menu);
  const r = anchor.getBoundingClientRect(), m = menu.getBoundingClientRect();
  const top = r.bottom + 4 + m.height > innerHeight - 8 ? Math.max(8, r.top - 4 - m.height) : r.bottom + 4;
  Object.assign(menu.style, { left: `${Math.max(8, Math.min(innerWidth - m.width - 8, r.right - m.width))}px`, top: `${top}px` });
  const onOutside = e => { if (!menu.contains(e.target) && e.target !== anchor) closePanelMenu(); };
  document.addEventListener('pointerdown', onOutside, true);
  openMenu = { menu, anchor, onOutside }; anchor.setAttribute('aria-expanded', 'true');
  (focusLast ? items.at(-1) : items.find(b => b.getAttribute('aria-checked') === 'true') || items[0]).focus({ preventScroll: true });
}
function openInvestigation(record, source = 'human', scope = workspace.scope()) {
  if (workspace.getState().layoutLocked) {
    const panel = workspace.getState().panels.find(p => p.toolId === 'investigation' && p.recordId === record.id);
    if (!panel) { $('status').textContent = 'Layout is locked. The objective remains selected; use an existing following Investigation panel or explicitly ask Max to open it.'; return { ok: false, reason: 'layout_locked' }; }
    return send('focus_panel', { panelId: panel.id }, source, scope);
  }
  return batch([{ type: 'select_entity', recordId: record.id }, ...panelSteps(workspace.getState(), 'investigation', record.id, 'right'), { type: 'set_field_mode', mode: 'docked' }], source, scope);
}
function renderCrumbs(state, fixture) {
  const selected = recordFor(state.selected);
  const signature = `${state.tenantId}|${state.fieldFocus}|${state.selected}`;
  const nav = $('field-crumbs');
  if (nav.dataset.signature === signature) return;
  nav.dataset.signature = signature;
  const items = [];
  const crumb = (text, label, action) => { const li = element('li'); li.append(action ? button(text, label, action) : element('span', text)); items.push(li); return li; };
  crumb(fixture.name, `${fixture.name} overview`, state.fieldFocus || selected?.kind === 'objective' ? () => returnToOverview() : null);
  if (selected?.kind === 'objective') {
    crumb('Objectives', 'Objectives lens', () => send('set_lens', { lens: 'objectives' }));
    crumb(selected.title); items.at(-1).firstChild.setAttribute('aria-current', 'location'); nav.querySelector('ol').replaceChildren(...items); return;
  }
  if (state.fieldFocus) {
    const objectInFocus = selected?.kind === 'object' && selected.domain === state.fieldFocus;
    crumb(domainLabel(state.fieldFocus), `${domainLabel(state.fieldFocus)} domain`, objectInFocus ? () => focusDomain(state.fieldFocus) : null);
    if (objectInFocus) crumb(selected.name);
  }
  items.at(-1).firstChild.setAttribute('aria-current', 'location');
  nav.querySelector('ol').replaceChildren(...items);
}
const tabs = element('nav', '', 'panel-tabs'); tabs.setAttribute('aria-label', 'Open panels'); $('work-area').after(tabs);
function render(state) {
  const fixture = fixtures[state.tenantId];
  // Apply the Max reflow before measuring the work area; otherwise the first
  // frame after opening Max can retain the pre-conversation width.
  document.body.dataset.maxOpen = String(state.maxOpen);
  document.body.dataset.workspaceView = state.workspaceView;
  $('work-area').dataset.fieldMode = state.fieldMode;
  $('empty-tools').hidden = state.panels.length > 0 || state.fieldMode !== 'docked';
  document.querySelectorAll('[data-field-mode]').forEach(b => b.setAttribute('aria-pressed', String(b.dataset.fieldMode === state.fieldMode)));
  spatial.render(fixture, state);
  renderCrumbs(state, fixture);
  $('return-overview').hidden = !state.fieldFocus;
  $('nav-back').disabled = !state.canBack; $('nav-forward').disabled = !state.canForward;
  renderSelectionCard(state, fixture);
  renderMaxPresence(state, fixture);
  $('pref-status').textContent = state.hasPreference ? 'Your current composition is remembered for this tenant.' : 'Using the default composition.';
  $('field-summary').textContent = state.fieldFocus
    ? `${domainLabel(state.fieldFocus)} · ${objectsOf(state.fieldFocus).length} ${fixture.overview.domains.find(d => d.id === state.fieldFocus).objectPlural}`
    : `${fixture.overview.domains.length} domains · ${fixture.records.filter(r => r.kind === 'object').length} records`;
  $('zoom-level').textContent = `${Math.round(state.fieldView.zoom * 100)}%`;
  for (const [id, node] of panelNodes) if (!state.panels.some(p => p.id === id)) { node.remove(); panelNodes.delete(id); }
  const area = $('work-area').getBoundingClientRect();
  const selectedRecord = recordFor(state.selected);
  const focusBusiness = state.workspaceView === 'focus' && selectedRecord?.kind === 'object' && selectedRecord.businessProfile;
  const standardWithoutField = ['focus', 'explore'].includes(state.workspaceView), spatialView = state.workspaceView === 'spatial';
  const presentInView = panel => !['focus', 'explore', 'spatial'].includes(state.workspaceView) || panel.presence?.mode !== 'views' || panel.presence.views.includes(state.workspaceView);
  const presentationPanels = state.panels.filter(presentInView);
  const presentationState = standardWithoutField ? { ...state, panels: presentationPanels, fieldMode: 'hidden' } : spatialView ? { ...state, panels: presentationPanels, fieldMode: 'expanded' } : { ...state, panels: presentationPanels };
  const layout = workspaceGeometry(presentationState, area.width, area.height);
  const field = innerWidth <= 700 && presentationState.fieldMode === 'docked' ? { x: 0, y: 0, width: area.width, height: area.height } : layout.field;
  $('field').hidden = standardWithoutField;
  Object.assign($('field').style, { left: `${field.x}px`, top: `${field.y}px`, width: `${field.width}px`, height: `${field.height}px` });
  placeSplitter(state, field, area);
  $('undo-layout').disabled = !state.canUndo; $('redo-layout').disabled = !state.canRedo;
  lockControl.textContent = state.layoutLocked ? 'Unlock layout' : 'Lock layout';
  lockControl.setAttribute('aria-pressed', String(state.layoutLocked));
  lockControl.setAttribute('aria-label', state.layoutLocked ? 'Unlock workspace layout' : 'Lock workspace layout');
  document.querySelectorAll('[data-lens]').forEach(b => b.setAttribute('aria-pressed', String(b.dataset.lens === state.lens)));
  document.querySelectorAll('[data-workspace-view]').forEach(b => b.setAttribute('aria-pressed', String(b.dataset.workspaceView === state.workspaceView)));
  $('reset-composition').textContent = ['focus', 'explore', 'spatial'].includes(state.workspaceView)
    ? `Reset ${state.workspaceView[0].toUpperCase() + state.workspaceView.slice(1)} layout` : 'Reset to default';
  entitySearchWrap.hidden = entityDomain.hidden = state.lens !== 'entities'; entitySearch.hidden = state.lens !== 'entities'; entitySearch.value = state.entityQuery; entityDomain.value = state.entityDomain;
  if (state.lens !== 'entities') closeEntitySuggestions();
  $('field-dock').value = state.fieldDock; $('field-ratio').value = Math.round(state.fieldRatio * 100); $('field-size').textContent = `${Math.round(state.fieldRatio * 100)}%`;
  const savedSignature = `${state.tenantId}:${Object.keys(state.savedLayouts).join('|')}`;
  if ($('saved-layouts').dataset.signature !== savedSignature) {
    $('saved-layouts').dataset.signature = savedSignature;
    $('saved-layouts').replaceChildren(...Object.keys(state.savedLayouts).map(name => { const o = element('option', name); o.value = name; return o; }));
  }
  $('load-layout').disabled = $('delete-layout').disabled = !Object.keys(state.savedLayouts).length;
  if (state.storageWarning) $('layout-status').textContent = 'Device storage unavailable. Layout kept for this session only.';
  for (const panel of state.panels) {
    let node = panelNodes.get(panel.id);
    const contentSignature = panelContentSignature(panel, state);
    if (node && node.dataset.contentSignature !== contentSignature) refreshPanelContent(node, panel);
    if (!node) { node = makePanel(panel); panelNodes.set(panel.id, node); $('panels').append(node); }
    node.dataset.contentSignature = contentSignature;
    syncBusinessSection(node, state);
    node.dataset.focused = String(state.focused === panel.id);
    node.dataset.pinned = String(!panel.follow);
    node.dataset.dock = panel.dock; node.dataset.maximized = String(panel.maximized);
    const compact = innerWidth <= 700;
    let { x, y, width, height } = layout.panels[panel.id] || { x: 0, y: 0, width: panel.width, height: panel.height };
    if (compact) { width = area.width; height = Math.min(panel.height, area.height); x = 0; y = 0; }
    if (panel.maximized) { width = area.width; height = area.height; x = 0; y = 0; }
    const stacked = !compact && layout.stacked.includes(panel.id);
    node.dataset.stacked = String(stacked);
    if (focusBusiness && !state.viewLayouts.focus?.customized && panel.toolId === 'domain' && panel.recordId === state.selected && !compact) {
      const regions = presentationPanels.filter(item => !item.minimized).map(item => layout.panels[item.id]).filter(Boolean);
      if (regions.length) {
        const left = Math.min(...regions.map(item => item.x)), top = Math.min(...regions.map(item => item.y));
        const right = Math.max(...regions.map(item => item.x + item.width)), bottom = Math.max(...regions.map(item => item.y + item.height));
        x = left; y = top; width = right - left; height = bottom - top;
      }
    }
    node.hidden = !presentInView(panel) || panel.minimized || stacked || presentationState.fieldMode === 'expanded' || spatialView || (compact && !focusBusiness && state.focused !== panel.id);
    Object.assign(node.style, { width: `${width}px`, height: `${height}px`, left: `${x}px`, top: `${y}px`, right: 'auto', zIndex: state.focused === panel.id ? '20' : '10' });
    node.querySelector('.trail').textContent = `Shared trail: ${state.trail.map(id => fixture.records.find(r => r.id === id).name).join(' → ') || 'No selection'}`;
  }
  // Keep buttons stable during focus and pointer interactions.
  const signature = state.panels.map(p => `${p.id}:${p.minimized}:${presentInView(p)}:${layout.stacked.includes(p.id)}`).join('|');
  if (tabs.dataset.signature !== signature) {
    tabs.dataset.signature = signature;
    tabs.replaceChildren(...state.panels.filter(presentInView).map(p => {
      const selectPanel = () => {
        if (workspace.getState().workspaceView === 'spatial') send('set_workspace_view', { mode: 'explore' });
        if (workspace.getState().fieldMode === 'expanded') send('set_field_mode', { mode: 'docked' });
        if (workspace.getState().panels.find(panel => panel.id === p.id)?.minimized) send('restore_panel', { panelId: p.id });
        if (workspace.getState().focused !== p.id) send('focus_panel', { panelId: p.id });
        panelNodes.get(p.id)?.focus({ preventScroll: true });
      };
      const stacked = layout.stacked.includes(p.id);
      const tab = button(`${p.minimized ? '▱ ' : stacked ? '⧉ ' : ''}${tools[p.toolId].title} · ${recordFor(p.recordId).name}`, `Show ${p.id}`, selectPanel);
      if (stacked) tab.title = 'Stacked to keep open panels at a usable size. Select to bring forward.';
      // A completed tap selects immediately, even when the browser suppresses
      // a compatibility click after a resize gesture. Scrolling is not a tap.
      let start = null;
      tab.addEventListener('pointerdown', e => { start = e.pointerType === 'touch' ? { id: e.pointerId, x: e.clientX, y: e.clientY } : null; });
      tab.addEventListener('pointercancel', () => { start = null; });
      tab.addEventListener('pointerup', e => {
        if (start && start.id === e.pointerId && Math.hypot(e.clientX - start.x, e.clientY - start.y) < 10) selectPanel();
        start = null;
      });
      return tab;
    }));
  }
  tabs.querySelectorAll('button').forEach((b, i) => b.setAttribute('aria-pressed', String(presentationPanels[i].id === state.focused)));
  $('selection').textContent = state.selected ? `Shared selection · ${recordFor(state.selected).name}` : 'No selection · choose a domain';
  const stackedCount = innerWidth > 700 ? layout.stacked.length : 0;
  tabs.dataset.stackedNote = stackedCount ? `${stackedCount} stacked to keep panels usable` : '';
  document.querySelectorAll('[data-domain-id]').forEach(n => n.classList.toggle('selected', n.dataset.domainId === recordFor(state.selected)?.domain));
  $('conversation').hidden = !state.maxOpen; $('max-orb').setAttribute('aria-expanded', String(state.maxOpen));
  // On wide screens the workspace reflows beside Max instead of hiding under it, so Max's changes stay visible.
  document.body.dataset.maxOpen = String(state.maxOpen);
  renderMaxContext(state, fixture); // always: hidden DOM must never hold another tenant's context
  const messageSignature = JSON.stringify(state.messages);
  if ($('messages').dataset.signature !== messageSignature) {
    $('messages').dataset.signature = messageSignature;
    $('messages').replaceChildren(...state.messages.map(m => {
      const el = element('div', '', `message ${m.source}`);
      el.append(element('span', m.source === 'max' ? 'Max · simulated' : 'You', 'speaker'), element('p', m.text));
      if (m.receipt?.length) {
        const d = element('details', '', 'receipt'); d.append(element('summary', `✓ ${m.receipt.length} workspace command${m.receipt.length > 1 ? 's' : ''} applied and verified`));
        const ol = element('ol'); m.receipt.forEach(r => ol.append(element('li', r))); d.append(ol); el.append(d);
      }
      return el;
    }));
    $('messages').scrollTop = $('messages').scrollHeight;
  }
  $('history').replaceChildren(...state.history.slice(-12).reverse().map(h => element('li', `${h.source === 'max' ? 'Max' : 'You'} · ${h.type.replaceAll('_', ' ')}${h.recordId ? ' · ' + recordFor(h.recordId).name : ''}`)));
}
const spatial = createSpatialField({ host: $('cdSpatialCanvas'), orbit: $('cdSpatialOrbit'), connections: $('cdIntelConnections'), list: $('cdSpatialList'), dispatch: workspace.dispatch, scope: workspace.scope,
  onFocusDomain: domainId => focusDomain(domainId), onSelectObject: record => selectObject(record), onSelectObjective: record => selectObjective(record), onOverview: () => returnToOverview() });
$('return-overview').addEventListener('click', () => { returnToOverview(); $('cdSpatialCanvas').focus({ preventScroll: true }); });
$('cdViewToggle').addEventListener('click', () => {
  const list = !$('cdSpatialCanvas').hidden;
  $('cdSpatialCanvas').hidden = list; $('cdSpatialList').hidden = !list;
  $('cdViewToggle').textContent = list ? 'Spatial view' : 'List view';
  $('cdViewToggle').setAttribute('aria-pressed', String(list));
});
document.querySelectorAll('[data-field-mode]').forEach(b => b.addEventListener('click', () => batch([{ type: 'set_workspace_view', mode: 'custom' }, { type: 'set_field_mode', mode: b.dataset.fieldMode }])));
document.querySelectorAll('[data-lens]').forEach(b => b.addEventListener('click', () => batch([{ type: 'set_workspace_view', mode: 'spatial' }, { type: 'set_lens', lens: b.dataset.lens }])));
document.querySelectorAll('[data-workspace-view]').forEach(b => b.addEventListener('click', () => send('set_workspace_view', { mode: b.dataset.workspaceView })));
let entitySearchTimer;
let entitySuggestionIndex = -1;
const entityMatches = () => {
  const query = entitySearch.value.trim().toLowerCase();
  if (!query) return [];
  const matches = [];
  for (const record of fixtures[workspace.getState().tenantId].records) {
    if (record.kind === 'object' && (entityDomain.value === 'all' || record.domain === entityDomain.value)
      && `${record.name} ${record.type} ${record.stage} ${record.summary}`.toLowerCase().includes(query)) matches.push(record);
    if (matches.length === 8) break;
  }
  return matches;
};
function closeEntitySuggestions() {
  entitySuggestionIndex = -1; entitySuggestions.hidden = true; entitySearch.setAttribute('aria-expanded', 'false'); entitySearch.removeAttribute('aria-activedescendant');
}
function setEntitySuggestion(index) {
  const options = [...entitySuggestions.querySelectorAll('[role=option]')];
  if (!options.length) return;
  entitySuggestionIndex = (index + options.length) % options.length;
  options.forEach((option, i) => option.setAttribute('aria-selected', String(i === entitySuggestionIndex)));
  entitySearch.setAttribute('aria-activedescendant', options[entitySuggestionIndex].id);
  options[entitySuggestionIndex].scrollIntoView({ block: 'nearest' });
}
function chooseEntitySuggestion(record) {
  clearTimeout(entitySearchTimer);
  send('set_entity_filter', { query: entitySearch.value, domain: entityDomain.value });
  // Selection and domain focus are navigation only. Store reconciliation updates
  // following panels in place and leaves pinned panels and layout geometry alone.
  batch([{ type: 'focus_domain', domainId: record.domain }, { type: 'select_entity', recordId: record.id }]);
  closeEntitySuggestions();
  // Dismiss touch keyboards after a committed selection. Keyboard users land
  // on the selected record in the field instead of remaining in a closed list.
  entitySearch.blur();
  const focusCommittedSelection = () => {
    const fieldTarget = document.querySelector(`[data-object-id="${record.id}"]`);
    const target = workspace.getState().workspaceView === 'focus'
      ? document.querySelector('.focus-briefing .primary-business-action button, .panel[data-tool-id="domain"]')
      : fieldTarget;
    target?.focus({ preventScroll: true });
  };
  focusCommittedSelection();
  // Touch browsers may apply their default focus after the click handler has
  // removed the suggestion option. Reassert once that gesture has settled.
  setTimeout(focusCommittedSelection, 50);
}
function renderEntitySuggestions() {
  const query = entitySearch.value.trim(), matches = entityMatches();
  entitySuggestions.replaceChildren(); entitySuggestionIndex = -1;
  if (!query || workspace.getState().lens !== 'entities') return closeEntitySuggestions();
  const status = element('div', matches.length ? `${matches.length}${matches.length === 8 ? '+' : ''} match${matches.length === 1 ? '' : 'es'} · showing up to 8` : `No entities match “${query}”`, 'entity-suggestion-status');
  status.setAttribute('role', matches.length ? 'presentation' : 'status'); entitySuggestions.append(status);
  for (const [index, record] of matches.entries()) {
    const option = element('button', '', 'entity-suggestion'); option.type = 'button'; option.id = `entity-suggestion-${index}`; option.setAttribute('role', 'option'); option.setAttribute('aria-selected', 'false');
    option.append(element('strong', record.name), element('span', `${record.type} · ${domainLabel(record.domain)} · ${record.stage}`));
    option.addEventListener('pointerdown', event => event.preventDefault()); option.addEventListener('click', () => chooseEntitySuggestion(record)); entitySuggestions.append(option);
  }
  entitySuggestions.hidden = false; entitySearch.setAttribute('aria-expanded', 'true');
}
entitySearch.addEventListener('input', () => {
  renderEntitySuggestions(); clearTimeout(entitySearchTimer);
  entitySearchTimer = setTimeout(() => send('set_entity_filter', { query: entitySearch.value, domain: entityDomain.value }), 120);
});
entitySearch.addEventListener('focus', renderEntitySuggestions);
entitySearch.addEventListener('keydown', event => {
  const options = [...entitySuggestions.querySelectorAll('[role=option]')];
  if (event.key === 'ArrowDown' && options.length) { event.preventDefault(); if (entitySuggestions.hidden) renderEntitySuggestions(); setEntitySuggestion(entitySuggestionIndex + 1); }
  else if (event.key === 'ArrowUp' && options.length) { event.preventDefault(); setEntitySuggestion(entitySuggestionIndex < 0 ? options.length - 1 : entitySuggestionIndex - 1); }
  else if (event.key === 'Enter' && entitySuggestionIndex >= 0) { event.preventDefault(); options[entitySuggestionIndex].click(); }
  else if (event.key === 'Escape') { event.preventDefault(); closeEntitySuggestions(); entitySearch.blur(); }
});
entitySearchWrap.addEventListener('focusout', event => { if (!entitySearchWrap.contains(event.relatedTarget)) closeEntitySuggestions(); });
entityDomain.addEventListener('change', () => { send('set_entity_filter', { query: entitySearch.value, domain: entityDomain.value }); renderEntitySuggestions(); });
lockControl.addEventListener('click', () => {
  const state = workspace.getState();
  if (!state.layoutLocked) send('lock_layout');
  else if (confirm(`Unlock the ${fixtures[state.tenantId].name} layout at revision ${state.compositionRevision}?`)) send('unlock_layout', { revision: state.compositionRevision, confirm: true });
  const result = workspace.getLastResult(); if (!result.ok) $('status').textContent = `Layout change blocked: ${result.reason.replaceAll('_', ' ')}.`;
});
for (const [id, delta] of [['zoom-in', .1], ['zoom-out', -.1]]) $(id).addEventListener('click', () => send('set_field_view', { ...workspace.getState().fieldView, zoom: workspace.getState().fieldView.zoom + delta }));
$('reset-field').addEventListener('click', () => send('set_field_view', { x: 0, y: 0, zoom: 1 }));
$('open-context').addEventListener('click', () => openDemonstration());
$('tenant').addEventListener('change', () => {
  $('question').value = ''; $('layout-name').value = ''; $('layout-menu').open = false; $('layout-status').textContent = 'Saved locally on this device. Records stay in context.';
  workspace.switchTenant($('tenant').value);
  render(workspace.getState());
  $('status').textContent = `Switched to ${fixtures[$('tenant').value].name}. Previous context cleared.`;
});
function toggleMax() { closePanelMenu(); send('toggle_max'); if (workspace.getState().maxOpen) $('question').focus(); else $('max-orb').focus(); }
$('max-orb').addEventListener('click', toggleMax); $('close-max').addEventListener('click', toggleMax);
document.addEventListener('keydown', event => {
  if (event.key === 'Escape' && workspace.getState().maxOpen) { event.preventDefault(); toggleMax(); }
});
// Expanded field is a first-class layout: the selection stays visible in the field itself.
function renderSelectionCard(state, fixture) {
  const card = $('field-selection'), record = recordFor(state.selected);
  const show = (state.fieldMode === 'expanded' || state.workspaceView === 'spatial') && !!record;
  card.hidden = !show; if (!show) return;
  const signature = `${state.tenantId}|${record.id}`;
  if (card.dataset.signature === signature) return;
  card.dataset.signature = signature;
  const title = element('div', '', 'sel-title');
  title.append(element('span', record.kind === 'objective' ? 'Objective' : record.kind === 'object' ? `${record.type} · ${domainLabel(record.domain)}` : 'Domain', 'eyebrow'), element('strong', record.name));
  const row = element('div', '', 'chip-row');
  if (record.kind === 'object') row.append(chip(record.stage, 'stage'), statusChip(record.status));
  const controls = element('div', '', 'selection-actions');
  controls.append(button('Show in panels', `Show ${record.name} in the working panels`, () => send('set_workspace_view', { mode: 'explore' })));
  if (record.businessProfile) controls.append(button('Score details', `Open score details for ${record.name}`, () => openScoreDetails(record)));
  card.replaceChildren(title, row, element('p', record.summary), controls);
}
// Max presence: engaged while open; attention when the selection carries open questions Max hasn't been shown.
const maxSeen = new Set();
function renderMaxPresence(state) {
  const record = recordFor(state.selected);
  const key = `${state.tenantId}|${state.selected}`;
  if (state.maxOpen) maxSeen.add(key);
  const questions = record?.questions?.length || 0;
  const attention = !state.maxOpen && questions > 0 && !maxSeen.has(key);
  $('max-orb').dataset.attention = String(attention);
  $('max-orb').setAttribute('aria-label', attention ? `Talk to Max (simulation) — ${questions} open question${questions > 1 ? 's' : ''} on ${record.name}` : 'Talk to Max (simulation)');
}
$('nav-back').addEventListener('click', () => send('navigate_back'));
$('nav-forward').addEventListener('click', () => send('navigate_forward'));
document.addEventListener('keydown', e => {
  if (!e.altKey || e.target.closest('input, textarea, select')) return;
  if (e.key === 'ArrowLeft') { e.preventDefault(); send('navigate_back'); }
  if (e.key === 'ArrowRight') { e.preventDefault(); send('navigate_forward'); }
});
$('reset-composition').addEventListener('click', () => {
  const view = workspace.getState().workspaceView;
  if (['focus', 'explore', 'spatial'].includes(view)) {
    const ok = send('reset_standard_view', { view });
    $('layout-status').textContent = ok ? `${view[0].toUpperCase() + view.slice(1)} layout restored to its standard default.` : 'Layout is locked. Unlock it before resetting this view.';
    return;
  }
  if (!workspace.forgetPreference()) {
    $('layout-status').textContent = 'Layout is locked. Unlock it before resetting this tenant composition.';
    return;
  }
  send('arrange_layout', { preset: 'spatial-first' });
  $('layout-status').textContent = 'Default composition restored for this tenant.';
});
// What Max sees, shown to the operator so the shared context is never hidden.
function renderMaxContext(state, fixture) {
  const ctx = describeContext(state, fixture);
  const signature = `${ctx.summary}|${state.layoutCheckpoint ? 1 : 0}`;
  if ($('max-context').dataset.signature === signature) return;
  $('max-context').dataset.signature = signature;
  const rows = [['Workspace', ctx.path.join(' › ')], ['Selected', ctx.selected ? `${ctx.selected.name}${ctx.selected.kind === 'object' ? ` · ${ctx.selected.type}` : ''}` : 'Nothing'],
    ['Panels', ctx.visible.length ? ctx.visible.map(p => `${p.title} (${p.dock}${p.pinned ? ', pinned' : ''}) · ${p.record.name}`).join(' / ') : 'None open'], ['Field', ctx.field]];
  const dl = element('dl'); rows.forEach(([k, v]) => dl.append(element('dt', k), element('dd', v)));
  $('max-context').replaceChildren(dl);
  $('max-context-line').textContent = `${ctx.path.join(' › ')} · ${ctx.visible.length} panel${ctx.visible.length === 1 ? '' : 's'}`;
  $('max-suggestions').replaceChildren(...suggestions(state, fixture).map(text => button(text, `Ask Max: ${text}`, () => askMax(text))));
}
const maxFieldRatio = (dock = workspace.getState().fieldDock) => {
  const area = $('work-area').getBoundingClientRect(), horizontal = ['top', 'bottom'].includes(dock);
  const size = horizontal ? area.height : area.width, min = horizontal ? MIN_PANEL.height : MIN_PANEL.width;
  return workspace.getState().panels.some(p => !p.minimized) && size ? Math.max(0.3, Math.min(0.65, (size - 8 - min) / size)) : 0.65;
};
// Geometry facts for Max, from the same pure layout function the workspace renders with.
function fitRatioForRows(rows) {
  const h = $('work-area').getBoundingClientRect().height;
  return h ? (h - 8 - rows * MIN_PANEL.height - 8 * (rows - 1)) / h : 0;
}
function panelRelation(st, a, b) {
  const area = $('work-area').getBoundingClientRect();
  const g = workspaceGeometry(st, area.width, area.height);
  if (st.fieldMode === 'expanded') return 'hidden';
  if (g.stacked.includes(a) || g.stacked.includes(b)) return 'stacked';
  const A = g.panels[a], B = g.panels[b]; if (!A || !B) return 'hidden';
  if (B.y >= A.y + A.height - 1) return 'below';
  if (A.y >= B.y + B.height - 1) return 'above';
  return 'beside';
}
// One Max turn: plan from current context → dispatch as one batch → reply from the verified result.
function askMax(text) {
  const scope = workspace.scope();
  if (!send('message', { text })) return;
  const before = workspace.getState();
  const plan = planMaxTurn(text, before, fixtures[before.tenantId], { maxFieldRatio: maxFieldRatio(), fitRatioForRows, relation: panelRelation });
  let ok = true;
  if (plan.undo) {
    const authorization = plan.explicitLayout ? workspace.authorizeMaxLayout([{ type: plan.undo }]) : undefined;
    ok = send(plan.undo, { authorization }, 'max', scope);
  } else if (plan.steps.length) {
    const authorization = plan.explicitLayout ? workspace.authorizeMaxLayout(plan.steps) : undefined;
    ok = send('batch', { commands: plan.steps, authorization }, plan.actor || 'max', scope);
  }
  const after = workspace.getState();
  const { text: reply, receipt } = plan.report(after, ok);
  if (!send('message', { text: reply, receipt }, 'max', scope)) return; // tenant changed underneath: discard
  if (ok) markMaxChanges(before, after);
}
// Briefly outline panels Max moved or retargeted so the operator sees what changed.
function markMaxChanges(before, after) {
  const sig = p => p && `${p.dock}|${p.minimized}|${p.maximized}|${p.x}|${p.y}|${p.width}|${p.height}`;
  for (const p of after.panels) {
    const prior = before.panels.find(q => q.id === p.id);
    if (prior && sig(prior) === sig(p) && before.fieldRatio === after.fieldRatio && before.fieldMode === after.fieldMode) continue;
    const node = panelNodes.get(p.id); if (!node) continue;
    node.dataset.maxTouched = 'true'; clearTimeout(node.maxTimer);
    node.maxTimer = setTimeout(() => { delete node.dataset.maxTouched; }, 1800);
  }
}
$('ask').addEventListener('submit', event => {
  event.preventDefault();
  const text = $('question').value.trim(); if (!text) return;
  $('question').value = ''; askMax(text);
});
// Field splitter: drag (mouse/touch), or keyboard as an ARIA separator. Previews live; commits one undo step.
function placeSplitter(state, field, area) {
  const splitter = $('field-splitter');
  const show = state.fieldMode === 'docked' && innerWidth > 700 && !state.layoutLocked;
  splitter.hidden = !show; if (!show) return;
  const horizontal = ['top', 'bottom'].includes(state.fieldDock);
  splitter.dataset.orientation = horizontal ? 'horizontal' : 'vertical';
  splitter.setAttribute('aria-orientation', horizontal ? 'horizontal' : 'vertical');
  const g = 8;
  const box = { top: { x: field.x, y: field.y + field.height, w: field.width, h: g }, bottom: { x: field.x, y: field.y - g, w: field.width, h: g },
    left: { x: field.x + field.width, y: field.y, w: g, h: field.height }, right: { x: field.x - g, y: field.y, w: g, h: field.height } }[state.fieldDock];
  Object.assign(splitter.style, { left: `${box.x}px`, top: `${box.y}px`, width: `${box.w}px`, height: `${box.h}px` });
  const max = Math.round(maxFieldRatio(state.fieldDock) * 100);
  splitter.setAttribute('aria-valuemin', '30'); splitter.setAttribute('aria-valuemax', String(max));
  splitter.setAttribute('aria-valuenow', String(Math.round(state.fieldRatio * 100)));
  splitter.setAttribute('aria-valuetext', `Spatial field ${Math.round(state.fieldRatio * 100)}% of the workspace`);
}
function setFieldRatio(ratio, scope = workspace.scope()) {
  const state = workspace.getState();
  const next = Math.max(0.3, Math.min(maxFieldRatio(state.fieldDock), ratio));
  if (Math.abs(next - state.fieldRatio) < 0.001) return render(state);
  batch([{ type: 'set_workspace_view', mode: 'custom' }, { type: 'set_field_dock', dock: state.fieldDock, ratio: Math.round(next * 1000) / 1000 }], 'human', scope);
}
{
  const splitter = $('field-splitter');
  const ratioAt = e => {
    const a = $('work-area').getBoundingClientRect(), dock = workspace.getState().fieldDock;
    return { top: (e.clientY - a.top) / a.height, bottom: (a.bottom - e.clientY) / a.height, left: (e.clientX - a.left) / a.width, right: (a.right - e.clientX) / a.width }[dock];
  };
  let drag = null;
  splitter.addEventListener('pointerdown', e => {
    if (workspace.getState().layoutLocked) return;
    if (e.button !== 0) return;
    e.preventDefault(); splitter.focus({ preventScroll: true });
    drag = { id: e.pointerId, scope: workspace.scope(), ratio: workspace.getState().fieldRatio };
    splitter.setPointerCapture(e.pointerId); splitter.dataset.dragging = 'true';
  });
  splitter.addEventListener('pointermove', e => {
    if (!drag || drag.id !== e.pointerId) return;
    drag.ratio = Math.max(0.3, Math.min(maxFieldRatio(), ratioAt(e)));
    render({ ...workspace.getState(), fieldRatio: drag.ratio }); // preview only; not dispatched
  });
  const end = e => {
    if (!drag || drag.id !== e.pointerId) return;
    const d = drag; drag = null; delete splitter.dataset.dragging;
    if (splitter.hasPointerCapture(e.pointerId)) splitter.releasePointerCapture(e.pointerId);
    if (e.type === 'pointercancel') return render(workspace.getState());
    setFieldRatio(d.ratio, d.scope);
  };
  splitter.addEventListener('pointerup', end); splitter.addEventListener('pointercancel', end);
  splitter.addEventListener('keydown', e => {
    const dock = workspace.getState().fieldDock, r = workspace.getState().fieldRatio;
    const grow = { top: 'ArrowDown', bottom: 'ArrowUp', left: 'ArrowRight', right: 'ArrowLeft' }[dock];
    const shrink = { top: 'ArrowUp', bottom: 'ArrowDown', left: 'ArrowLeft', right: 'ArrowRight' }[dock];
    const step = { [grow]: 0.02, [shrink]: -0.02, PageUp: 0.06, PageDown: -0.06 }[e.key];
    if (step !== undefined) { e.preventDefault(); setFieldRatio(r + step); }
    else if (e.key === 'Home') { e.preventDefault(); setFieldRatio(0.3); }
    else if (e.key === 'End') { e.preventDefault(); setFieldRatio(0.65); }
  });
}
// Opening composition: the business field overview on top, acquisition details and evidence underneath.
function openDemonstration() {
  const state = workspace.getState(), restored = recordFor(state.selected);
  const record = restored?.kind === 'object' && restored.businessProfile ? restored : domainRecord('acquisition');
  const activeEmail = state.workingCells[`email:${record.id}`]?.lifecycle !== 'closed' && state.workingCells[`email:${record.id}`];
  const commands = [{ type: 'select_entity', recordId: record.id }, ...(restored ? [{ type: 'set_workspace_view', mode: state.workspaceView }] : []), ...panelSteps(state, 'domain', record.id, 'left'),
    ...panelSteps(state, 'investigation', record.id, 'right'), ...(activeEmail ? panelSteps(state, 'email', record.id, 'right') : []), { type: 'set_field_mode', mode: 'docked' }];
  // First composition of a fresh session is a system step (no undo entry); later requests are operator actions.
  if (!workspace.getState().panels.length && !workspace.getState().history.length) workspace.initialize(commands); else batch(commands);
}
$('undo-layout').addEventListener('click', () => send('undo_layout'));
$('redo-layout').addEventListener('click', () => send('redo_layout'));
document.querySelectorAll('[data-preset]').forEach(b => b.addEventListener('click', () => { batch([{ type: 'set_workspace_view', mode: 'custom' }, { type: 'arrange_layout', preset: b.dataset.preset }]); $('layout-menu').open = false; }));
$('field-dock').addEventListener('change', () => batch([{ type: 'set_workspace_view', mode: 'custom' }, { type: 'set_field_dock', dock: $('field-dock').value, ratio: workspace.getState().fieldRatio }]));
$('field-ratio').addEventListener('change', () => batch([{ type: 'set_workspace_view', mode: 'custom' }, { type: 'set_field_dock', dock: $('field-dock').value, ratio: Number($('field-ratio').value) / 100 }]));
$('save-layout-form').addEventListener('submit', e => {
  e.preventDefault(); const name = $('layout-name').value.trim();
  const ok = send('save_layout', { name });
  $('layout-status').textContent = ok ? (workspace.getState().storageWarning ? 'Saved for this session; device storage unavailable.' : `Saved “${name}” for this tenant.`) : 'Use a name up to 40 characters; at most 12 layouts per tenant.';
  if (ok) { $('saved-layouts').value = name; $('layout-name').value = ''; }
});
$('load-layout').addEventListener('click', () => { batch([{ type: 'set_workspace_view', mode: 'custom' }, { type: 'load_layout', name: $('saved-layouts').value }]); $('layout-menu').open = false; });
$('delete-layout').addEventListener('click', () => send('delete_layout', { name: $('saved-layouts').value }));
document.addEventListener('keydown', e => {
  if (!(e.ctrlKey || e.metaKey) || e.target.closest('input, textarea, select, [contenteditable]')) return;
  if (e.key.toLowerCase() === 'z') { e.preventDefault(); send(e.shiftKey ? 'redo_layout' : 'undo_layout'); }
});
workspace.subscribe(render); render(workspace.getState());
createWorkflowCoordinator(workspace, fixtures);
openDemonstration();
new ResizeObserver(() => render(workspace.getState())).observe($('work-area'));
// Explicit prototype inspection seam for deterministic tests, not a production API.
window.livingWorkspace = workspace;
