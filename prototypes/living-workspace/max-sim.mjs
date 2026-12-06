// Simulated, deterministic Max for the fixture workspace. No model, network or
// production orchestration: a small phrase interpreter turns an utterance plus
// the current workspace context into registered dispatcher commands, and the
// reply is composed afterwards from the *resulting* state, never from intent.
import { tools } from './store.mjs';
import { calculateScorecard, scoreExplanation } from './scoring.mjs';
import { deriveBusinessDecision } from './decision-model.mjs';
import { currentEmailRevision, deriveEmailReadiness } from './email-artifacts.mjs';

const DOCK_WORD = { left: 'on the left', right: 'on the right', top: 'across the top', bottom: 'across the bottom', floating: 'floating' };
const toolTitle = id => tools[id]?.title || id;

export function panelSteps(state, toolId, recordId, dock) {
  const target = `${toolId}:${recordId}`;
  const existing = state.panels.find(p => p.id === target);
  if (existing) return [...(existing.minimized ? [{ type: 'restore_panel', panelId: target }] : []), { type: 'focus_panel', panelId: target }];
  const candidates = state.panels.filter(p => p.toolId === toolId);
  const reuse = candidates.find(p => p.id === state.focused) || candidates.filter(p => p.dock !== 'floating').at(-1) || candidates.at(-1);
  if (reuse) return [{ type: 'retarget_panel', panelId: reuse.id, recordId }];
  return [{ type: 'open_tool', toolId, recordId }, { type: 'dock_panel', panelId: target, dock }];
}

// What Max "sees": derived from shared state only. Used for the context strip and every reply.
export function describeContext(state, fixture) {
  const record = id => fixture.records.find(r => r.id === id);
  const domain = fixture.overview.domains.find(d => d.id === state.fieldFocus) || null;
  const selected = record(state.selected) || null;
  const panels = state.panels.map(p => ({ id: p.id, toolId: p.toolId, title: toolTitle(p.toolId), dock: p.dock, minimized: p.minimized, maximized: p.maximized, pinned: p.follow === false, record: record(p.recordId) }));
  const path = [fixture.name, domain?.label, ['object', 'objective'].includes(selected?.kind) ? selected.name : null].filter(Boolean);
  const visible = panels.filter(p => !p.minimized);
  const panelText = visible.length ? visible.map(p => `${p.title} (${p.dock}) — ${p.record.name}`).join('; ') : 'no panels open';
  const field = state.fieldMode === 'docked' ? `docked ${state.fieldDock} at ${Math.round(state.fieldRatio * 100)}%` : state.fieldMode;
  return { tenant: fixture.name, domain, selected, panels, visible, path, field,
    summary: `${path.join(' › ')} · ${panelText} · field ${field}` };
}

export function deriveWorkContext(state, fixture) {
  const selected = fixture.records.find(record => record.id === state.selected) || null;
  const objective = selected?.businessProfile?.relatedObjectives?.map(id => fixture.records.find(record => record.id === id)).find(Boolean) || null;
  const artifact = selected ? state.emailArtifacts?.[`email-artifact:${selected.id}`] || null : null;
  const revision = currentEmailRevision(artifact), readiness = artifact ? deriveEmailReadiness(artifact, state.contacts, state.emailApprovals) : null;
  return { selected, objective, artifact, revision, intendedContact: readiness?.contact || null, readiness,
    approval: readiness?.approval || Object.values(state.emailApprovals || {}).find(item => item.artifactId === artifact?.id && item.status === 'active') || null,
    openWorkingCells: state.panels.filter(panel => ['email', 'investigation'].includes(panel.toolId)) };
}

// Match a business object in the *current* tenant only: full name, or its distinctive first word.
function findObject(text, fixture) {
  const words = new Set(text.split(/[^a-z0-9-]+/));
  return fixture.records.find(r => {
    if (r.kind !== 'object') return false;
    const name = r.name.toLowerCase(), first = name.split(/\s+/)[0];
    return text.includes(name) || (first.length >= 4 && words.has(first));
  });
}
const findDomain = (text, fixture) => fixture.overview.domains.find(d => new RegExp(`\\b${d.id}\\b`).test(text));
const domainRecord = (fixture, id) => fixture.records.find(r => r.kind === 'domain' && r.domain === id);

// Stable semantic boundary for the fixture interpreter. Future production
// resolution can replace this parser while keeping the governed operations.
export function resolveMaxIntent(utterance, state, fixture) {
  const text = String(utterance).toLowerCase().replace(/^\s*(hey\s+)?max[,:]?\s*/, '').replace(/[.!?]+$/, '').trim();
  const selected = fixture.records.find(record => record.id === state.selected);
  const explicitTool = /\b(email|draft|subject|opening|closing)\b/.test(text) ? 'email'
    : /\b(research|investigation|evidence)\b/.test(text) ? 'investigation' : /\b(details|profile)\b/.test(text) ? 'domain' : null;
  const activeTool = state.activeWorkingCellId?.split(':')[0];
  const toolId = explicitTool || (['email', 'investigation'].includes(activeTool) ? activeTool : null);
  const recordId = selected?.id || state.activeWorkingCellId?.split(':').slice(1).join(':') || null;
  const target = toolId ? { kind: toolId === 'email' ? 'artifact_and_cell' : 'working_cell', toolId, recordId, panelId: recordId ? `${toolId}:${recordId}` : null,
    resolution: explicitTool ? 'explicit' : 'active' } : selected ? { kind: 'selected_record', recordId: selected.id, resolution: 'context' } : null;
  const base = (family, operation, extra = {}) => ({ family, operation, target, constraints: { selectedId: selected?.id || null,
    activeCellId: state.activeWorkingCellId || null, workspaceView: state.workspaceView, operatorArtifactIsSource: family === 'artifact_edit' }, ...extra });

  const emailTarget = { kind: 'artifact_and_cell', toolId: 'email', recordId, panelId: recordId ? `email:${recordId}` : null, resolution: explicitTool ? 'explicit' : activeTool === 'email' ? 'active' : 'context' };
  if (/\b(i approve|approve) (this|the) (email|version)\b|\bapprove this version\b/.test(text)) return { ...base('email_approval', 'approve_current_revision'), target: emailTarget };
  if (/\b(this looks good|that looks good|looks good|that'?s better|perfect)\b/.test(text)) return { ...base('email_approval', 'request_approval_confirmation'), target: emailTarget };
  if (/\bget (this|the email|it) ready (for me )?to review\b|\bmake (this|the email|it) ready (for me )?to review\b/.test(text)) return { ...base('email_readiness', 'prepare_for_review'), target: emailTarget };
  if (/\bshow (me )?(the )?contact evidence\b|\bshow (me )?what('s| is) missing\b/.test(text)) return { ...base('dependency_navigation', 'show_contact'), target: emailTarget };
  if (/\bwhat('s| is) missing\b|\bwhat('s| is) holding (this|it) back\b|\bis (this|the email|it) ready\b/.test(text)) return { ...base('email_readiness', /\bis .*ready\b/.test(text) ? 'explain_status' : 'explain_blockers'), target: emailTarget };
  if (/\bfind the recipient\b|\bfind (her|mara'?s) email\b/.test(text)) return { ...base('recipient_context', 'resolve_channel'), target: emailTarget };
  if (/\bdo we have (her|mara'?s) email\b|\bwho are we emailing\b|\bwhy her\b/.test(text)) return { ...base('recipient_context', /why her/.test(text) ? 'explain_recipient' : /who are/.test(text) ? 'identify_intended_contact' : 'check_channel'), target: emailTarget };
  if (/\b(draft|write|compose|email)\b.*\b(decision maker|mara|email|introduction)\b/.test(text)) return { ...base('email_composition', 'create'), target: emailTarget };

  if (toolId && /\b(follow|keep).*(across|when i switch|with me)\b/.test(text)) return base('view_presence', 'follow_views');
  const view = ['focus', 'explore', 'spatial'].find(name => new RegExp(`\\b${name}\\b`).test(text));
  if (toolId && view && /\b(don't|do not|remove|not in|leave out|without)\b/.test(text)) return base('view_presence', 'remove_from_view', { view });
  if (toolId && view && /\b(show|bring|add).*(too|also|in)|\binto\b/.test(text)) return base('view_presence', 'add_to_view', { view });
  if (toolId && view && /\b(keep|leave|only)\b/.test(text)) return base('view_presence', 'set_views', { views: [view] });
  const contextualEmail = activeTool === 'email' && /\b(it|this|that)\b/.test(text);
  if (/\b(beside|next to|alongside|side by side)\b/.test(text) && (/\b(email|draft)\b/.test(text) || contextualEmail) && /\b(research|investigation|evidence)\b/.test(text))
    return { family: 'workspace_manipulation', operation: 'arrange_side_by_side', targets: ['email', 'investigation'],
      target: { kind: 'artifact_and_cell', toolId: 'email', recordId, panelId: recordId ? `email:${recordId}` : null, resolution: /\b(email|draft)\b/.test(text) ? 'explicit' : 'active' },
      constraints: { selectedId: selected?.id || null, workspaceView: state.workspaceView } };
  if (toolId && /\bwider\b|\bmore horizontal (?:room|space)\b/.test(text)) return base('workspace_manipulation', 'resize_wider');
  if (toolId && /\bnarrower\b|\bless horizontal (?:room|space)\b/.test(text)) return base('workspace_manipulation', 'resize_narrower');
  if (toolId && /\btaller\b|\bmore vertical (?:room|space)\b/.test(text)) return base('workspace_manipulation', 'resize_taller');
  if (toolId && /\b(?:cell|panel).*(?:shorter|less tall)\b|\bmake (?:this|the) (?:cell|panel) shorter\b/.test(text)) return base('workspace_manipulation', 'resize_shorter');
  if (toolId && /\b(bigger|larger|more (room|space)|increase .*size|enlarge)\b/.test(text)) return base('workspace_manipulation', 'resize_larger');
  if (toolId && /\b(smaller|less (room|space)|decrease .*size|shrink)\b/.test(text)) return base('workspace_manipulation', 'resize_smaller');
  if (toolId && /\bmaximi[sz]e\b|\bfill the workspace\b|\bexpand (?:the )?(?:working )?(?:cell|panel)\b/.test(text)) return base('workspace_manipulation', 'expand');
  if (toolId && /\bminimi[sz]e\b/.test(text)) return base('workspace_manipulation', 'minimize');
  if (toolId && /\b(hide|dismiss)\b/.test(text)) return base('workspace_manipulation', 'hide');
  if (toolId && /\bfloat|free ?form\b/.test(text)) return base('workspace_manipulation', 'float');
  const dock = toolId && text.match(/\b(?:dock|move|put)\b.*\b(left|right|top|bottom)\b/)?.[1];
  if (dock) return base('workspace_manipulation', 'dock', { dock });
  if (toolId === 'email') {
    const operation = /\b(lengthen|make .*longer|add (a little )?(more )?detail|expand (this|it|the email))\b/.test(text) ? 'increase_length'
      : /\b(shorten|make .*shorter|cut .*down)\b/.test(text) ? 'decrease_length' : /\bwarmer\b/.test(text) ? 'make_warmer'
        : /\bmore direct\b/.test(text) ? 'make_more_direct' : /\bless salesy\b/.test(text) ? 'less_salesy'
          : /\bmore conversational\b/.test(text) ? 'more_conversational' : /\b(rewrite|stronger|change).*subject\b/.test(text) ? 'rewrite_subject'
            : /\b(change|rewrite).*opening\b/.test(text) ? 'rewrite_opening' : /\b(rewrite|change).*(last paragraph|closing)\b/.test(text) ? 'rewrite_closing'
              : /\bundo( that| the change)?|go back|restore my version\b/.test(text) ? 'undo' : null;
    if (operation) return base('artifact_edit', operation);
    if (/\bemail|draft|subject\b/.test(text) && !/\b(write|draft|compose|open|show|reveal)\b/.test(text)) return base('unsupported', 'unknown');
  }
  if (toolId && (toolId === 'email' || /\bworking cell\b/.test(text)) && /\b(open|reveal|restore|show)\b/.test(text)) return base('navigation', 'reveal');
  return null;
}

function label(step, fixture) {
  const rec = id => fixture.records.find(r => r.id === id)?.name || id;
  const panel = id => { const [tool, recordId] = String(id).split(':'); return `${toolTitle(tool)} (${rec(recordId)})`; };
  switch (step.type) {
    case 'focus_domain': return step.domainId ? `focus_domain → ${step.domainId}` : 'focus_domain → overview';
    case 'select_entity': return `select_entity → ${rec(step.recordId)}`;
    case 'open_tool': return `open_tool → ${toolTitle(step.toolId)} for ${rec(step.recordId)}`;
    case 'set_panel_presence': return `set_panel_presence → ${panel(step.panelId)} ${step.mode === 'follow' ? 'follows views' : step.views.join(', ')}`;
    case 'retarget_panel': return `retarget_panel → ${panel(step.panelId)} now shows ${rec(step.recordId)}`;
    case 'dock_panel': return `dock_panel → ${panel(step.panelId)} ${step.dock}`;
    case 'set_field_mode': return `set_field_mode → ${step.mode}`;
    case 'set_field_dock': return `set_field_dock → ${step.dock} ${Math.round(step.ratio * 100)}%`;
    case 'checkpoint_layout': return 'checkpoint_layout → remembered your current layout';
    case 'restore_checkpoint': return 'restore_checkpoint → applied the remembered layout';
    case 'arrange_layout': return `arrange_layout → ${step.preset}`;
    case 'prepare_objective_action': return `prepare_objective_action → ${rec(step.recordId)}`;
    case 'decide_objective_proposal': return `${step.decision}_objective_proposal → ${rec(step.recordId)}`;
    case 'queue_objective_action': return `queue_objective_action → ${rec(step.recordId)}`;
    case 'start_objective_action': return `start_objective_action → ${rec(step.recordId)}`;
    case 'complete_objective_action': return `complete_objective_action → ${rec(step.recordId)}`;
    case 'evaluate_objective_result': return `evaluate_objective_result → ${rec(step.recordId)}`;
    default: return `${step.type}${step.panelId ? ` → ${panel(step.panelId)}` : ''}${step.name ? ` → ${step.name}` : ''}`;
  }
}

const failed = 'I couldn’t do that: the workspace rejected the change, so nothing moved.';
function panelFor(state, toolId, recordId) { return state.panels.find(p => p.toolId === toolId && p.recordId === recordId); }
function where(p) { return p.minimized ? 'minimized in the dock' : p.maximized ? 'filling the workspace' : DOCK_WORD[p.dock]; }

/**
 * Plan a Max turn. Returns { kind, steps, report(after, ok) → { text, receipt } }.
 * `steps` are registered dispatcher commands without scope/source; the caller
 * dispatches them as one batch from Max. `env.maxFieldRatio` caps field growth
 * so the panels underneath keep their usable minimum height.
 */
export function planMaxTurn(utterance, state, fixture, env = {}) {
  const text = String(utterance).toLowerCase().replace(/^\s*(hey\s+)?max[,:]?\s*/, '').replace(/[.!?]+$/, '').trim();
  const ctx = describeContext(state, fixture);
  const sel = ctx.selected;
  const plan = (kind, steps, verify, actor = 'max') => ({ kind, steps, actor, explicitLayout: steps.explicitLayout === true, report(after, ok) {
    const receipt = ok ? steps.map(s => label(s, fixture)) : [];
    if (steps.length && !ok) return { text: after.layoutLocked && steps.explicitLayout === true
      ? 'Your layout is locked, so I left it unchanged. You can keep the lock, create a temporary copy, or explicitly unlock this tenant composition.'
      : failed, receipt };
    return { text: verify(after, describeContext(after, fixture)), receipt };
  } });
  const say = (kind, message) => plan(kind, [], () => message);
  const explicitLayout = steps => Object.assign(steps, { explicitLayout: true });
  const layoutChange = steps => explicitLayout([{ type: 'checkpoint_layout' }, ...steps]);

  if (!text) return say('empty', 'Ask me to show a business, open the investigation, or rearrange the workspace.');

  if (sel?.kind === 'objective') {
    const workflow = state.objectiveWorkflows[sel.id];
    const proposal = workflow?.proposal;
    if (/what('s| is) blocking|blockers?/.test(text)) {
      const blockers = sel.blockers.length ? sel.blockers.map(b => typeof b === 'string' ? `${b} (fixture blocker; unverified unless supported below)` : `${b.title} (${b.status}; ${b.verification})`).join('; ') : 'No blockers are recorded';
      return say('objective-blockers', `${sel.title}: ${blockers}. I’m reporting the fixture record only; unverified items are not treated as facts.`);
    }
    if (/what should we do next|next action|what needs to happen next/.test(text) && !/prepare/.test(text)) {
      const next = !proposal ? `Prepare “${sel.nextAction.title}”.` : proposal.status === 'proposed' ? 'Review and approve or reject the proposal.'
        : proposal.authorizationStatus === 'rejected' ? 'Prepare a revised proposal if the objective still matters.' : proposal.execution.status === 'not_started' || proposal.execution.status === 'queued' ? 'Max is preparing the approved research automatically.'
          : proposal.execution.status === 'running' ? 'The bounded simulated specialist is running; no operator action is required.'
            : proposal.execution.status === 'completed' && proposal.verification.status === 'unverified' ? 'Max is evaluating the result against its acceptance criteria.'
              : proposal.verification.qualificationRequirementSatisfied ? 'Operator qualification review is still required; the objective remains open.' : 'The blocker remains unresolved; prepare a different bounded next action.';
      return say('objective-next', `Next: ${next} ${sel.nextAction.rationale}`);
    }
    if (/what changed since|where were we|resume/.test(text)) {
      const recent = workflow?.activity?.at(-1)?.text || sel.activity.at(-1)?.text;
      return say('objective-continuity', `${workflow?.checkpoint || sel.checkpoint} Latest recorded change: ${recent}. ${proposal?.status === 'proposed' ? 'A proposal is pending explicit approval.' : 'There is no pending approval decision.'}`);
    }
    if (/what.*approval.*authori[sz]|what does approval|explain.*approval/.test(text)) return say('objective-authorization', proposal
      ? `Approval authorizes only one fixture-backed attempt by ${proposal.execution.specialist || 'the named simulated specialist'} using the recorded inputs. It does not authorize external research, contact, messaging, qualification, objective completion, or a second attempt.`
      : `No proposal exists yet. If prepared, its approval scope will be: ${sel.nextAction.authorization}`);
    if (/execution status|action status|where.*action/.test(text)) return say('objective-status', proposal
      ? `Authorization: ${proposal.authorizationStatus}. Execution: ${proposal.execution.status} with ${proposal.execution.attempts.length} attempt(s). Verification: ${proposal.verification.status}. Qualification requirement satisfied: ${proposal.verification.qualificationRequirementSatisfied}. Objective outcome achieved: ${proposal.verification.objectiveOutcomeAchieved}.`
      : 'No objective action has been proposed.');
    if (/prepare.*(next )?action|prepare the next action/.test(text)) {
      if (proposal?.status === 'proposed') return say('objective-prepare', `The current proposal is already ready for review: ${proposal.title}. It has not executed.`);
      const steps = [{ type: 'prepare_objective_action', recordId: sel.id, objectiveId: sel.id }];
      return plan('objective-prepare', steps, after => {
        const proposal = after.objectiveWorkflows[sel.id]?.proposal;
        return proposal?.status === 'proposed'
          ? `Prepared “${proposal.title}” for review using ${proposal.evidenceIds.length} cited fixture evidence item(s). Nothing was sent or executed. Approve or reject this specific revision in Objective Details.`
          : 'I could not confirm a reviewable proposal, so nothing was executed.';
      });
    }
    if (/queue.*(action|research)/.test(text)) {
      if (!proposal) return say('objective-queue', 'Prepare and approve a proposal before anything can be queued.');
      return plan('objective-queue', [{ type: 'queue_objective_action', recordId: sel.id, objectiveId: sel.id, proposalId: proposal.id, proposalRevision: proposal.revision }], after => `Execution is ${after.objectiveWorkflows[sel.id].proposal.execution.status}. Approval remains separate from execution and verification.`);
    }
    if (/start.*(research|specialist|action)/.test(text)) {
      if (!proposal) return say('objective-start', 'There is no approved action to start.');
      return plan('objective-start', [{ type: 'start_objective_action', recordId: sel.id, objectiveId: sel.id, proposalId: proposal.id, proposalRevision: proposal.revision, scenario: 'sufficient' }], after => `The simulated specialist is ${after.objectiveWorkflows[sel.id].proposal.execution.status}. It uses fixture data only and has not contacted anyone.`);
    }
    if (/record.*(result|research)|complete.*(research|attempt)/.test(text)) {
      const attempt = proposal?.execution.attempts.at(-1);
      if (!attempt) return say('objective-complete', 'No running fixture attempt exists.');
      return plan('objective-complete', [{ type: 'complete_objective_action', recordId: sel.id, objectiveId: sel.id, proposalId: proposal.id, proposalRevision: proposal.revision, attemptId: attempt.id }], after => {
        const action = after.objectiveWorkflows[sel.id].proposal; return `Execution is ${action.execution.status}. ${action.execution.result?.summary || 'No result was produced.'} Verification remains ${action.verification.status}.`;
      });
    }
    if (/evaluate.*(result|evidence)|verify.*result/.test(text)) {
      if (!proposal) return say('objective-evaluate', 'There is no result to evaluate.');
      return plan('objective-evaluate', [{ type: 'evaluate_objective_result', recordId: sel.id, objectiveId: sel.id, proposalId: proposal.id, proposalRevision: proposal.revision }], after => {
        const verification = after.objectiveWorkflows[sel.id].proposal.verification;
        return `${verification.summary} Evidence retrieved: ${verification.evidenceRetrieved}. Evidence verified: ${verification.evidenceVerified}. Objective outcome achieved: ${verification.objectiveOutcomeAchieved}.`;
      });
    }
    if (/open.*related prospect/.test(text)) {
      const prospect = sel.related.map(id => fixture.records.find(r => r.id === id)).find(r => r?.kind === 'object' && r.type === 'Prospect');
      if (!prospect) return say('objective-related', 'This objective has no related prospect in the fixture record.');
      return plan('objective-related', [{ type: 'focus_domain', domainId: prospect.domain }, { type: 'select_entity', recordId: prospect.id }], after => after.selected === prospect.id
        ? `Opened ${prospect.name}. Your objective remains in navigation history, and pinned panels keep their records.`
        : `I could not select ${prospect.name}.`);
    }
    if (/show.*evidence|evidence/.test(text) && !/beside|below|above|close|hide/.test(text)) {
      const wasOpen = panelFor(state, 'investigation', sel.id);
      return plan('objective-evidence', explicitLayout([...panelSteps(state, 'investigation', sel.id, 'right')]), after => panelFor(after, 'investigation', sel.id)
        ? `${wasOpen ? 'Focused' : 'Opened'} the objective Investigation. It separates verified evidence, assumptions, and missing evidence.`
        : 'I could not confirm an Investigation panel; the objective remains selected.');
    }
  }

  if (sel?.kind === 'object' && sel.businessProfile) {
    const objective = sel.businessProfile.relatedObjectives.map(id => fixture.records.find(record => record.id === id)).find(Boolean);
    const workflow = objective ? state.objectiveWorkflows[objective.id] : null;
    const entityContacts = Object.values(state.contacts || {}).filter(contact => contact.entityId === sel.id);
    const score = calculateScorecard(sel, workflow, entityContacts), decision = deriveBusinessDecision(sel, workflow, entityContacts);
    const emailId = `email:${sel.id}`, email = state.workingCells?.[emailId];
    const normalized = resolveMaxIntent(utterance, state, fixture);
    const work = deriveWorkContext(state, fixture), artifactId = `email-artifact:${sel.id}`;
    const createSteps = () => [{ type: 'create_email_cell', recordId: sel.id }, { type: 'set_workspace_view', mode: 'explore' }, ...panelSteps(state, 'email', sel.id, 'right'),
      { type: 'set_panel_presence', panelId: emailId, mode: 'views', views: ['explore'] }];
    if (normalized?.family === 'email_composition' && normalized.operation === 'create') {
      const steps = explicitLayout(createSteps());
      return plan('email-create', steps, after => {
        const ready = deriveWorkContext(after, fixture).readiness;
        return `${email ? 'Opened the existing' : 'Created a'} fictional email draft for Mara Venn. ${ready?.blockers[0] || 'It is ready for operator review.'} Nothing was sent.`;
      });
    }
    if (normalized?.family === 'recipient_context') {
      const contact = work.intendedContact || state.contacts?.[fixture.entityContacts?.[sel.id]?.[0]];
      if (normalized.operation === 'resolve_channel') {
        const steps = [...(!email ? createSteps() : []), { type: 'resolve_email_recipient', artifactId, contactId: contact?.id, recordId: sel.id }];
        return plan('recipient-resolve', !email ? explicitLayout(steps) : steps, after => {
          const ready = deriveWorkContext(after, fixture).readiness;
          return ready?.channel?.verification === 'fixture_verified'
            ? `The fixture-only contact record now verifies ${ready.contact.displayName} at ${ready.channel.value}. The email is ${ready.label.toLowerCase()}. Nothing was contacted or sent.`
            : 'No verified fixture recipient was available, so I left the email blocked.';
        });
      }
      if (!contact) return say('recipient-missing', 'The current business has no supported intended contact. I will not invent one.');
      if (normalized.operation === 'explain_recipient') return say('recipient-why', `${contact.displayName} is the intended recipient because the accepted fictional research supports her role as ${contact.relationship.toLowerCase()}. That does not by itself establish a direct email.`);
      if (normalized.operation === 'identify_intended_contact') return say('recipient-who', `The intended recipient is ${contact.displayName}, ${contact.role} and ${contact.relationship.toLowerCase()}.`);
      const channel = contact.channels.email.find(item => item.verification === 'fixture_verified');
      return say('recipient-channel', channel ? `Yes. The fixture verifies ${channel.value} for ${contact.displayName}. Nothing has been sent.` : `${contact.displayName} is known, but her direct email is not verified yet.`);
    }
    if (normalized?.family === 'email_readiness') {
      if (normalized.operation === 'prepare_for_review') {
        const contactId = fixture.entityContacts?.[sel.id]?.[0];
        const steps = [...(!email ? createSteps() : []), ...((!work.readiness || work.readiness.state === 'needs_information') ? [{ type: 'resolve_email_recipient', artifactId, contactId, recordId: sel.id }] : [])];
        if (!steps.length) return say('email-ready', `The current email is already ${work.readiness.label.toLowerCase()}. Nothing was approved or sent.`);
        return plan('email-prepare-review', !email ? explicitLayout(steps) : steps, after => {
          const ready = deriveWorkContext(after, fixture).readiness;
          return ready?.state === 'ready_for_approval' ? `The fixture-only recipient dependency is resolved and the email is ready for your approval. I did not approve or send it.`
            : `I prepared what I could, but the email remains ${ready?.label.toLowerCase()}: ${ready?.blockers.join(' ')}`;
        });
      }
      if (!work.artifact) return say('email-readiness', 'There is no email artifact for this business yet. Ask me to draft one.');
      return say('email-readiness', work.readiness.blockers.length ? `${work.readiness.label}: ${work.readiness.blockers.join(' ')} ${work.readiness.nextAction?.label || ''}.`
        : `${work.readiness.label}. ${work.readiness.state === 'approved' ? 'This exact revision is approved; sending is still unavailable.' : 'Nothing is approved or sent.'}`);
    }
    if (normalized?.family === 'email_approval') {
      if (!work.artifact) return say('email-approval', 'There is no email artifact to approve.');
      if (normalized.operation === 'request_approval_confirmation') return say('email-approval-confirm', `This is revision ${work.revision.number}. If you intend to approve this exact version for ${work.readiness.contact?.displayName || 'the intended recipient'}, say “I approve this email.” Nothing has been approved yet.`);
      if (work.readiness.state !== 'ready_for_approval') return say('email-approval-blocked', `I cannot record approval: ${work.readiness.blockers.join(' ') || `the email is ${work.readiness.label.toLowerCase()}`}`);
      return plan('email-approve', [{ type: 'approve_email_revision', artifactId: work.artifact.id, revisionId: work.revision.id,
        expectedRevisionNumber: work.revision.number, expectedContactId: work.readiness.contact.id, expectedChannelId: work.readiness.channel.id }],
      after => deriveWorkContext(after, fixture).readiness.state === 'approved'
        ? `Approved revision ${work.revision.number} for ${work.readiness.contact.displayName}. This approval does not send anything.` : 'The exact revision was not approved.', 'human');
    }
    if (normalized?.family === 'dependency_navigation') return plan('email-contact-context', [{ type: 'set_workspace_view', mode: 'explore' }, { type: 'set_business_section', section: 'contacts' }],
      after => after.businessSection === 'contacts' ? `Showing the supported contact intelligence for ${sel.name}. The Email Working Cell and its geometry are unchanged.` : 'I could not reveal the contact context.');
    if (normalized?.target?.toolId === 'email' && !email)
      return say('email-target', 'I can see which email you mean, but there is no draft for this business yet. Ask me to write one first.');
    if (normalized?.family === 'artifact_edit') {
      const transformations = { increase_length: 'longer', decrease_length: 'shorter', make_warmer: 'warmer', make_more_direct: 'direct',
        less_salesy: 'less_salesy', more_conversational: 'conversational', rewrite_subject: 'subject', rewrite_opening: 'opening', rewrite_closing: 'closing' };
      if (normalized.operation === 'undo') return plan('email-undo', [{ type: 'undo_email_revision', cellId: emailId }], after =>
        `Restored the version immediately before Max’s last revision. Current revision ${after.workingCells[emailId].revision}; the Working Cell remains available.`);
      const transformation = transformations[normalized.operation];
      if (transformation) return plan('email-revise', [{ type: 'revise_email_draft', cellId: emailId, transformation }], after =>
        after.workingCells[emailId].revision === email.revision
          ? `The current draft is already ${transformation === 'subject' ? 'using that subject' : transformation}; I did not create a duplicate revision.`
          : `Updated the current operator-edited draft to be ${transformation === 'subject' ? 'clearer in the subject' : transformation}. Revision ${after.workingCells[emailId].revision}; nothing was sent.`);
    }
    if (normalized?.family === 'view_presence') {
      if (state.layoutLocked) return say('presence-locked', 'Your layout is locked, so I left where this Working Cell appears unchanged. Artifact content remains editable.');
      const panel = panelFor(state, normalized.target.toolId, sel.id);
      const reveal = panel ? [] : panelSteps(state, normalized.target.toolId, sel.id, 'right');
      const current = panel?.presence || { mode: 'follow', views: [] };
      let mode = 'views', views = [...current.views];
      if (normalized.operation === 'follow_views') { mode = 'follow'; views = []; }
      else if (normalized.operation === 'set_views') views = normalized.views;
      else if (normalized.operation === 'add_to_view') views = current.mode === 'follow' ? [normalized.view] : [...new Set([...views, normalized.view])];
      else if (normalized.operation === 'remove_from_view') {
        views = current.mode === 'follow' ? ['focus', 'explore', 'spatial'].filter(view => view !== normalized.view) : views.filter(view => view !== normalized.view);
        if (!views.length) return say('presence-clarify', 'That would hide the Working Cell from every standard view. Tell me which view should keep it.');
      }
      const steps = explicitLayout([...reveal, { type: 'set_panel_presence', panelId: `${normalized.target.toolId}:${sel.id}`, mode, views }]);
      return plan('presence-update', steps, after => {
        const updated = panelFor(after, normalized.target.toolId, sel.id)?.presence;
        return updated?.mode === 'follow' ? `The ${toolTitle(normalized.target.toolId)} Working Cell will follow you across standard views; each view keeps its own geometry.`
          : `The ${toolTitle(normalized.target.toolId)} Working Cell now appears in ${updated.views.map(view => view[0].toUpperCase() + view.slice(1)).join(' and ')}. Its artifact and saved per-view geometry are unchanged.`;
      });
    }
    if (normalized?.family === 'navigation' && normalized.operation === 'reveal') {
      if (state.layoutLocked) return say('reveal-locked', 'Your layout is locked, so I left the Working Cell hidden. Its artifact is still available.');
      const steps = explicitLayout([{ type: 'set_workspace_view', mode: state.workspaceView === 'spatial' ? 'explore' : state.workspaceView },
        ...panelSteps(state, normalized.target.toolId, sel.id, 'right')]);
      return plan('cell-reveal', steps, after => panelFor(after, normalized.target.toolId, sel.id)
        ? `Revealed the ${toolTitle(normalized.target.toolId)} Working Cell without changing its artifact.` : `I could not reveal that Working Cell.`);
    }
    if (normalized?.family === 'workspace_manipulation') {
      if (state.layoutLocked) return say('workspace-locked', 'Your layout is locked, so I left the Working Cells exactly where they are. I can still edit the email content if you ask.');
      if (['resize_larger', 'resize_smaller', 'resize_wider', 'resize_narrower', 'resize_taller', 'resize_shorter'].includes(normalized.operation)) {
        const panel = panelFor(state, normalized.target.toolId, sel.id);
        if (!panel) return say('workspace-target', `I can see which ${normalized.target.toolId} Working Cell you mean, but it is not open yet.`);
        const grow = ['resize_larger', 'resize_wider', 'resize_taller'].includes(normalized.operation), scale = grow ? 1.2 : .82;
        const horizontal = ['resize_larger', 'resize_smaller', 'resize_wider', 'resize_narrower'].includes(normalized.operation);
        const vertical = ['resize_larger', 'resize_smaller', 'resize_taller', 'resize_shorter'].includes(normalized.operation);
        const steps = explicitLayout([{ type: 'set_active_working_cell', cellId: panel.id }, { type: 'resize_panel', panelId: panel.id, x: panel.x, y: panel.y,
          width: Math.round(panel.width * (horizontal ? scale : 1)), height: Math.round(panel.height * (vertical ? scale : 1)) }]);
        return plan('email-cell-resize', steps, after => {
          const updated = panelFor(after, panel.toolId, panel.recordId);
          return `Resized the ${toolTitle(panel.toolId)} Working Cell. The email content and revision history did not change.`;
        });
      }
      if (['expand', 'minimize', 'hide', 'float', 'dock'].includes(normalized.operation)) {
        const panel = panelFor(state, normalized.target.toolId, sel.id);
        if (!panel) return say('workspace-target', `I can see which ${normalized.target.toolId} Working Cell you mean, but it is not open yet.`);
        let command;
        if (normalized.operation === 'expand') command = panel.maximized ? { type: 'focus_panel', panelId: panel.id } : { type: 'maximize_panel', panelId: panel.id };
        else if (normalized.operation === 'minimize' || normalized.operation === 'hide') command = { type: 'minimize_panel', panelId: panel.id };
        else command = { type: 'dock_panel', panelId: panel.id, dock: normalized.operation === 'float' ? 'floating' : normalized.dock };
        return plan('cell-geometry', explicitLayout([command]), after => `Updated the ${toolTitle(panel.toolId)} Working Cell. Its artifact content is unchanged.`);
      }
      if (normalized.operation === 'arrange_side_by_side') {
        const steps = explicitLayout([{ type: 'set_workspace_view', mode: 'explore' }, ...panelSteps(state, 'investigation', sel.id, 'left'), ...panelSteps(state, 'email', sel.id, 'right'),
          { type: 'set_panel_presence', panelId: `investigation:${sel.id}`, mode: 'views', views: ['explore'] },
          { type: 'set_panel_presence', panelId: `email:${sel.id}`, mode: 'views', views: ['explore'] },
          { type: 'dock_panel', panelId: `investigation:${sel.id}`, dock: 'left' }, { type: 'dock_panel', panelId: `email:${sel.id}`, dock: 'right' },
          { type: 'set_active_working_cell', cellId: `email:${sel.id}` }]);
        return plan('email-research-arrange', steps, after => panelFor(after, 'email', sel.id) && panelFor(after, 'investigation', sel.id)
          ? 'Placed the email beside the research in Explore. Neither artifact was changed.' : 'I could not confirm both Working Cells, so I left their content unchanged.');
      }
    }
    if (/write|draft|compose/.test(text) && /email/.test(text)) {
      const steps = explicitLayout([{ type: 'create_email_cell', recordId: sel.id }, { type: 'set_workspace_view', mode: 'explore' }, ...panelSteps(state, 'email', sel.id, 'right'),
        { type: 'set_panel_presence', panelId: emailId, mode: 'views', views: ['explore'] }]);
      return plan('email-create', steps, after => after.workingCells?.[emailId]
        ? `${email ? 'Opened the existing' : 'Created a'} fictional email draft for ${sel.name}. The recipient is still missing because no verified direct email exists. Nothing was sent.`
        : 'I could not confirm a draft, so nothing was sent.');
    }
    if (/open|show|reveal/.test(text) && /(email|draft)/.test(text)) {
      if (!email) return say('email-open', 'There is no email draft for this business yet. Ask me to write one.');
      const current = panelFor(state, 'email', sel.id)?.presence;
      const views = current?.mode === 'views' ? [...new Set([...current.views, 'explore'])] : ['explore'];
      return plan('email-open', explicitLayout([{ type: 'set_workspace_view', mode: 'explore' }, ...panelSteps(state, 'email', sel.id, 'right'),
        { type: 'set_panel_presence', panelId: emailId, mode: current?.mode === 'follow' ? 'follow' : 'views', views: current?.mode === 'follow' ? [] : views },
        ]), after => panelFor(after, 'email', sel.id) ? `Opened the current revision ${email.revision} draft. Nothing was sent.` : 'I could not reveal the draft.');
    }
    if (/show me what matters|what matters( right now)?/.test(text)) {
      return plan('business-matters', [{ type: 'set_workspace_view', mode: 'focus' }, { type: 'set_business_section', section: 'overview' }], after => after.selected === sel.id
        ? `${sel.name} has ${decision.potential.score}/100 opportunity potential. ${decision.operationalReadiness.label}: ${decision.blockers.slice(0, 3).join(' ')} Max recommends: ${decision.recommendation}`
        : 'I could not preserve the selected business, so I did not claim the briefing was focused.');
    }
    if (/show me (the )?contacts?|contact (details|information)/.test(text)) {
      return plan('business-contacts', [{ type: 'set_workspace_view', mode: 'explore' }, { type: 'set_business_section', section: 'contacts' }], after => after.selected === sel.id
        ? `Showing ${sel.name} contacts. Direct email and phone remain missing; I have not inferred them.` : 'I could not preserve the selected business.');
    }
    if (/what happened( with (this|the) business)?|show (me )?(the )?(activity|history)/.test(text)) {
      return plan('business-activity', [{ type: 'set_workspace_view', mode: 'explore' }, { type: 'set_business_section', section: 'activity' }], after => after.selected === sel.id
        ? `Showing ${sel.name} activity, objective milestones, and workflow events.` : 'I could not preserve the selected business.');
    }
    if (/show me (the )?(evidence|what max found|findings)|review what max found/.test(text)) {
      return plan('business-evidence', [{ type: 'set_workspace_view', mode: 'explore' }, { type: 'set_business_section', section: 'research' }], after => after.selected === sel.id
        ? `Showing ${sel.name} research in Explore view. The business remains selected; findings, evidence, uncertainties, and related Investigation are available.`
        : `I could not preserve ${sel.name} as the selected business, so I did not claim the findings were opened.`);
    }
    if (/why.*(promising|attractive|good)|what makes.*promising/.test(text)) {
      const top = scoreExplanation(score).slice(0, 3).join(' ');
      return say('business-promising', `${sel.name} has ${decision.potential.score}/100 opportunity potential, based on the fixture criteria—not a prediction. ${top} Contact intelligence is ${decision.contactIntelligence.score}/100, but ${decision.operationalReadiness.label.toLowerCase()} because explicit requirements remain open. ${decision.authorization.detail}`);
    }
    if (/what('s| is).*(holding|blocking)|hold.*back|risk|uncertain/.test(text)) {
      return say('business-gaps', `${decision.blockers.join(' ')} Contact intelligence is ${decision.contactIntelligence.score}/100, but it does not determine outreach eligibility. ${decision.authorization.detail}`);
    }
    if (/decision[- ]?maker|who.*decid|contact person/.test(text)) {
      const contact = Object.values(state.contacts || {}).find(item => item.entityId === sel.id), channel = contact?.channels.email.find(item => item.verification === 'fixture_verified');
      return say('business-contact', contact
        ? `${contact.displayName} is the supported ${contact.role.toLowerCase()} and ${contact.relationship.toLowerCase()}. ${channel ? `The fixture verifies ${channel.value}.` : 'No direct email or phone is verified yet.'} Nothing has been contacted.`
        : 'The fixture does not establish who makes marketing decisions. I will not invent a contact.');
    }
    if (/what should we do next|next action|recommend/.test(text)) return plan('business-next', [{ type: 'set_workspace_view', mode: 'focus' }, { type: 'set_business_section', section: 'overview' }], after => after.selected === sel.id
      ? `${decision.recommendation} ${decision.operationalReadiness.label}. ${decision.authorization.detail}` : 'I could not preserve the selected business.');
    if (/why.*score.*change|score change|changed.*score/.test(text)) {
      if (!score.delta) return say('business-score-change', `The score has not changed from its ${score.baselineOverall} fixture baseline. No newly verified criterion is available.`);
      return say('business-score-change', `The weighted assessment increased ${score.delta} points from ${score.baselineOverall} to ${score.overall}. ${score.changes.map(change => `${change.factor} gained ${change.points} criterion points because ${change.criterion.toLowerCase()}.`).join(' ')} Opportunity potential is ${decision.potential.score}/100 and contact intelligence is ${decision.contactIntelligence.score}/100; neither changes the explicit operational or authorization gates.`);
    }
    if (normalized?.family === 'unsupported' && normalized.target?.toolId === 'email')
      return say('email-unsupported', `I can see the ${sel.name} email, but I don't support that edit yet. I left the draft and its Working Cell unchanged.`);
  }

  if (/\b(what|where)\b.*\b(looking at|am i|see|context|selected|in view)\b|^(status|context)$/.test(text)) {
    return say('context', `You’re in ${ctx.path.join(' › ')}. ${sel ? `Selected: ${sel.name}${sel.kind === 'object' ? ` (${sel.type}, ${sel.stage})` : ''}.` : 'Nothing is selected.'} Open: ${ctx.visible.length ? ctx.visible.map(p => `${p.title} ${DOCK_WORD[p.dock]} showing ${p.record.name}`).join('; ') : 'no panels'}. The spatial field is ${ctx.field}.`);
  }

  if (/\b(outstanding|open questions?|unanswered|still (open|unknown|missing))\b/.test(text)) {
    if (!sel) return say('questions', 'Select a business first and I’ll list its open questions.');
    const own = ['object', 'objective'].includes(sel.kind) ? sel.questions.map(q => typeof q === 'string' ? q : q.text) : fixture.records.filter(r => r.kind === 'object' && r.domain === sel.domain).flatMap(o => o.questions.map(q => `${o.name}: ${q}`));
    return say('questions', own.length ? `Open questions on ${sel.name}: ${own.map((q, i) => `(${i + 1}) ${q}`).join(' ')} These come from fixture research notes; nothing has been asked of anyone.` : `There are no open questions recorded for ${sel.name}.`);
  }
  if (/\b(restore|revert|bring back|go back to|return to)\b.*\b(previous|last|earlier|prior|old|original)\b.*\blayout\b|\bundo your (layout|change)/.test(text)) {
    if (!state.layoutCheckpoint) return say('restore', `There’s no earlier layout of yours waiting to be restored: I keep the one from before my most recent layout change, and it has already been restored or I haven’t changed anything.${state.canUndo ? ' Undo steps back through layout changes one at a time.' : ''}`);
    const before = describeContext(state, fixture);
    return plan('restore', explicitLayout([{ type: 'restore_checkpoint' }]), (after, a) => {
      const notes = [];
      if (after.fieldRatio !== state.fieldRatio || after.fieldMode !== state.fieldMode) notes.push(`the field is ${a.field} again (was ${before.field})`);
      const moved = a.visible.filter(p => { const prior = before.panels.find(q => q.id === p.id); return prior && prior.dock !== p.dock; });
      if (moved.length) notes.push(moved.map(p => `${p.title} is ${DOCK_WORD[p.dock]}`).join(', '));
      return `Restored the layout you had before my last change${notes.length ? `: ${notes.join('; ')}` : ' (it already matched)'}. Selection is unchanged${a.selected ? `: ${a.selected.name}` : ''}. Changes you made after mine were replaced too; Undo brings them back.`;
    });
  }
  if (/^(undo|redo)$/.test(text)) return { kind: text, steps: [], undo: `${text}_layout`, explicitLayout: true, report: (after, ok) => ({ text: ok ? `Layout ${text} complete. Your selection is unchanged.` : `There’s no layout change to ${text}.`, receipt: ok ? [`${text}_layout`] : [] }) };
  const saveLoad = text.match(/^(save|load) layout (.+)$/);
  if (saveLoad) {
    const name = utterance.trim().replace(/[.!?]+$/, '').split(/\s+/).slice(2).join(' ');
    return plan(saveLoad[1], explicitLayout([{ type: `${saveLoad[1]}_layout`, name }]), () => saveLoad[1] === 'save' ? `Saved this layout as “${name}” for ${ctx.tenant}.` : `Restored “${name}”. Your records and selection are unchanged.`);
  }

  if (/\b(field|map|orbit|orbital|spatial|solar)\b/.test(text)) {
    const mode = /\b(expand|maximi[sz]e|enlarge|full ?screen|fill)\b/.test(text) ? 'expanded' : /\b(minimi[sz]e|collapse|hide|shrink away)\b/.test(text) ? 'minimized' : /\b(dock|restore|normal|reset)\b/.test(text) ? 'docked' : null;
    if (mode) return plan('field', layoutChange([{ type: 'set_field_mode', mode }]), after => after.fieldMode === mode
      ? `The spatial field is now ${mode}.${mode !== 'docked' ? ' Your panels are kept in the dock with their records.' : ''}`
      : `I asked for a ${mode} field, but it is ${after.fieldMode}.`);
    const grow = /\b(bigger|taller|larger|more (room|space)|grow)\b/.test(text) ? 1 : /\b(smaller|shorter|less (room|space))\b/.test(text) ? -1 : 0;
    if (grow) {
      const ratio = Math.max(0.3, Math.min(env.maxFieldRatio ?? 0.65, 0.65, state.fieldRatio + grow * 0.1));
      if (Math.abs(ratio - state.fieldRatio) < 0.005) return say('field', `The field is already as ${grow > 0 ? 'large as it can be while keeping the panels usable' : 'small as it goes'} (${Math.round(state.fieldRatio * 100)}%).`);
      return plan('field', layoutChange([{ type: 'set_field_dock', dock: state.fieldDock, ratio }]), after => `The field now takes ${Math.round(after.fieldRatio * 100)}% (was ${Math.round(state.fieldRatio * 100)}%).`);
    }
  }

  const evidence = /\b(evidence|investigation)\b/.test(text);
  const arrangement = /\b(beside|next to|alongside|side by side|by the side|right of|left of)\b/.test(text) ? 'side' : /\b(below|under|beneath|underneath)\b/.test(text) ? 'below' : /\b(above|over)\b/.test(text) ? 'above' : null;
  if (evidence && arrangement && /\b(details|prospect|profile|record)\b/.test(text)) {
    if (!sel) return say('arrange', 'Select a business first. Then I can put its evidence beside its details.');
    const [detailsDock, evidenceDock] = { side: ['left', 'right'], below: ['top', 'bottom'], above: ['bottom', 'top'] }[arrangement];
    // Stacking needs room for two usable rows: make the field smaller if that is enough.
    const fit = arrangement !== 'side' && state.fieldMode === 'docked' && ['top', 'bottom'].includes(state.fieldDock) && env.fitRatioForRows ? env.fitRatioForRows(2) : null;
    const resize = fit !== null && fit >= 0.3 && fit < state.fieldRatio ? [{ type: 'set_field_dock', dock: state.fieldDock, ratio: Math.round(fit * 1000) / 1000 }] : [];
    const steps = layoutChange([...resize,
      ...panelSteps(state, 'domain', sel.id, detailsDock), ...panelSteps(state, 'investigation', sel.id, evidenceDock),
      { type: 'dock_panel', panelId: `domain:${sel.id}`, dock: detailsDock }, { type: 'dock_panel', panelId: `investigation:${sel.id}`, dock: evidenceDock },
      ...(state.fieldMode === 'docked' ? [] : [{ type: 'set_field_mode', mode: 'docked' }]),
    ]);
    return plan('arrange', steps, after => {
      const d = panelFor(after, 'domain', sel.id), e = panelFor(after, 'investigation', sel.id);
      if (!d || !e || d.dock !== detailsDock || e.dock !== evidenceDock) return 'I tried to arrange the panels, but they didn’t end up where I intended. Check the layout, or use Undo.';
      // Report what is on screen, not just the dock setting: minimum sizes can reflow panels.
      const seen = env.relation ? env.relation(after, d.id, e.id) : null;
      const wanted = { side: 'beside', below: 'below', above: 'above' }[arrangement];
      const resized = resize.length ? ` I made the field smaller (${Math.round(after.fieldRatio * 100)}%) to make room.` : '';
      if (seen && seen !== wanted) {
        const actual = seen === 'beside' ? 'side by side' : seen === 'stacked' ? 'with the evidence stacked in the dock' : seen;
        return `I docked Details ${DOCK_WORD[d.dock]} and the evidence ${DOCK_WORD[e.dock]}, but there isn’t room to show both ${wanted} at a usable size here, so they’re ${actual} for now. They’ll ${wanted === 'beside' ? 'sit side by side' : 'stack'} when there’s space. Both show ${sel.name}.`;
      }
      return `Done. Details is ${DOCK_WORD[d.dock]} and the evidence is ${DOCK_WORD[e.dock]}, both for ${sel.name}.${resized} Say “restore my previous layout” to go back.`;
    });
  }
  if (evidence && /\b(close|hide|dismiss)\b/.test(text)) {
    const open = state.panels.filter(p => p.toolId === 'investigation');
    if (!open.length) return say('close', 'No investigation is open.');
    return plan('close', layoutChange(open.map(p => ({ type: 'close_panel', panelId: p.id }))), after => after.panels.some(p => p.toolId === 'investigation') ? 'The investigation is still open; the close didn’t apply.' : `Closed the investigation. ${after.selected ? `${ctx.selected.name} is still selected.` : ''}`.trim());
  }
  if (evidence && /\b(open|show|see|bring up|pull up)\b/.test(text) && !findObject(text, fixture)) {
    if (!sel) return say('investigate', 'Nothing is selected yet. Tell me which business to show, for example “show me Northgate Bakery”.');
    const wasOpen = panelFor(state, 'investigation', sel.id);
    return plan('investigate', explicitLayout([...(wasOpen ? [] : [{ type: 'checkpoint_layout' }]), ...panelSteps(state, 'investigation', sel.id, 'right'), ...(state.fieldMode === 'expanded' ? [{ type: 'set_field_mode', mode: 'docked' }] : [])]), after => {
      const p = panelFor(after, 'investigation', sel.id);
      if (!p) return `I couldn’t confirm an investigation panel for ${sel.name}.`;
      return `${wasOpen ? 'The investigation was already open; I brought it forward.' : 'Opened the investigation.'} It shows ${sel.name}’s evidence, ${where(p)}.`;
    });
  }

  if (/\b(overview|zoom out|all domains|whole system)\b|\bback to (the )?(sun|start|top)\b/.test(text)) {
    return plan('overview', [{ type: 'focus_domain', domainId: null }], after => after.fieldFocus === null
      ? `Back at the ${ctx.tenant} overview: four domains.${after.selected ? ` ${describeContext(after, fixture).selected.name} stays selected.` : ''}` : 'I couldn’t return to the overview.');
  }

  const object = findObject(text, fixture);
  if (object) {
    const steps = [{ type: 'focus_domain', domainId: object.domain }, { type: 'select_entity', recordId: object.id },
      ...panelSteps(state, 'domain', object.id, 'left'), ...panelSteps(state, 'investigation', object.id, 'right'),
      ...(state.fieldMode === 'minimized' ? [{ type: 'set_field_mode', mode: 'docked' }] : [])];
    return plan('select', steps, (after, a) => {
      const d = panelFor(after, 'domain', object.id), e = panelFor(after, 'investigation', object.id);
      if (after.selected !== object.id || after.fieldFocus !== object.domain) return `I tried to select ${object.name}, but the selection is ${a.selected?.name || 'empty'}.`;
      const domain = fixture.overview.domains.find(dd => dd.id === object.domain);
      const placement = after.fieldMode === 'expanded' ? '; the field is expanded, so Details and Investigation are ready in the dock (say “dock the field” to show them)' : d && e ? `; Details is ${where(d)} and the evidence is ${where(e)}` : '';
      const qs = object.questions.length ? ` ${object.questions.length} open question${object.questions.length > 1 ? 's' : ''} recorded.` : '';
      return `Here’s ${object.name}, a ${object.type.toLowerCase()} in ${domain.label} (${object.stage}). It’s highlighted in the field${placement}.${qs}`;
    });
  }

  const domain = findDomain(text, fixture);
  if (domain) {
    const rec = domainRecord(fixture, domain.id);
    const investigate = /\binvestigat/.test(text);
    const steps = [{ type: 'focus_domain', domainId: domain.id }, { type: 'select_entity', recordId: rec.id }, ...panelSteps(state, 'domain', rec.id, 'left')];
    if (investigate) steps.push({ type: 'dock_panel', panelId: `domain:${rec.id}`, dock: 'left' }, ...panelSteps(state, 'investigation', rec.id, 'right'), { type: 'dock_panel', panelId: `investigation:${rec.id}`, dock: 'right' }, { type: 'set_field_mode', mode: 'docked' });
    return plan('domain', steps, after => {
      if (after.fieldFocus !== domain.id) return `I couldn’t bring ${domain.label} into focus.`;
      const count = fixture.records.filter(r => r.kind === 'object' && r.domain === domain.id).length;
      const showing = after.panels.filter(p => p.recordId === rec.id).map(p => toolTitle(p.toolId));
      const pinned = after.panels.filter(p => p.follow === false && p.recordId !== rec.id).map(p => `${toolTitle(p.toolId)} stays pinned to ${fixture.records.find(r => r.id === p.recordId).name}`);
      return `${/\bback\b/.test(text) ? 'Back in' : 'Now in'} ${domain.label}: ${count} ${domain.objectPlural}. ${showing.length ? `${showing.join(' and ')} ${showing.length > 1 ? 'now show' : 'now shows'} the domain.` : 'No panel shows the domain yet.'}${pinned.length ? ` ${pinned.join('; ')}.` : ''}`;
    });
  }

  if (/\barrange\b/.test(text)) {
    const preset = /spatial|default|top/.test(text) ? 'spatial-first' : /review/.test(text) ? 'review' : 'research';
    return plan('preset', layoutChange([{ type: 'arrange_layout', preset }]), after => `Applied the ${preset} layout (field ${describeContext(after, fixture).field}). Your selection is unchanged; “restore my previous layout” undoes it.`);
  }
  if (/^minimi[sz]e (all )?panels$/.test(text)) {
    return plan('minimize', layoutChange(state.panels.filter(p => !p.minimized).map(p => ({ type: 'minimize_panel', panelId: p.id }))), after => `Minimized ${after.panels.filter(p => p.minimized).length} panel(s). Restore them from the workspace dock.`);
  }
  if (/\bclose (all )?panels\b/.test(text)) {
    if (!state.panels.length) return say('close', 'There are no panels open.');
    return plan('close', layoutChange(state.panels.map(p => ({ type: 'close_panel', panelId: p.id }))), after => `Closed ${state.panels.length - after.panels.length} panel(s). Your selection is still available.`);
  }
  return say('unknown', `I didn’t find that in ${ctx.tenant}. Name the Working Cell and what you want changed, or ask me to show the current business.`);
}

// Context-aware suggestions for the conversation (touch-friendly shortcuts that submit the same text).
export function suggestions(state, fixture) {
  const ctx = describeContext(state, fixture);
  const first = fixture.records.find(r => r.kind === 'object' && r.domain === 'acquisition');
  if (ctx.selected?.kind === 'objective') {
    const proposal = state.objectiveWorkflows[ctx.selected.id]?.proposal;
    const action = !proposal ? 'Prepare the next action' : proposal.status === 'proposed' ? 'What does approval authorize?'
      : ['not_started', 'queued', 'running'].includes(proposal.execution.status) || (proposal.execution.status === 'completed' && proposal.verification.status === 'unverified') ? 'What is the execution status?' : 'What should we do next?';
    return ["What's blocking this objective?", action, 'What is the execution status?'];
  }
  if (ctx.selected?.kind === 'object' && ctx.selected.businessProfile) {
    const objectiveId = ctx.selected.businessProfile.relatedObjectives[0], workflow = state.objectiveWorkflows[objectiveId];
    return [workflow?.proposal?.verification.qualificationRequirementSatisfied ? 'Why did this score change?' : 'Why is this prospect promising?', "What's holding us back?", 'What should we do next?'];
  }
  if (ctx.selected?.kind === 'object') {
    const out = [];
    if (!panelFor(state, 'investigation', ctx.selected.id)) out.push('Open the investigation');
    out.push('Put the evidence beside the prospect details');
    if (state.layoutCheckpoint) out.push('Restore my previous layout');
    out.push(`Take me back to ${fixture.overview.domains.find(d => d.id === ctx.selected.domain).label}`);
    return out.slice(0, 3);
  }
  return [first ? `Show me ${first.name}` : 'What am I looking at?', state.fieldMode === 'expanded' ? 'Dock the spatial field' : 'Expand the spatial field', 'What am I looking at?'];
}
