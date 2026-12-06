// Registered workspace tools: renderer per store tool id. Renderers receive a
// record and a narrow api (select, investigate, askMax, lookups); they never
// dispatch directly or touch other panels.
import { tools } from './store.mjs';
import { pipelines } from './fixtures.mjs';
import { businessWorkflowNarrative, calculateScorecard } from './scoring.mjs';
import { deriveBusinessDecision } from './decision-model.mjs';
import { currentEmailRevision, serializeEmailContent } from './email-artifacts.mjs';
import * as ui from './surfaces.mjs';

const registry = new Map();
export function registerTool(id, renderer) {
  if (!Object.hasOwn(tools, id)) throw new Error(`Tool ${id} is not registered in the store`);
  registry.set(id, renderer);
}
export function renderTool(id, body, record, api) {
  const r = registry.get(id);
  if (!r) throw new Error(`No renderer for ${id}`);
  r(body, record, api);
}

const objectsOf = (api, domain) => api.fixture.records.filter(r => r.kind === 'object' && r.domain === domain);
const label = (api, domain) => api.fixture.overview.domains.find(d => d.id === domain).label;
function workingCellTabs(sections) {
  const root = ui.el('div', '', 'working-cell');
  const tabs = ui.el('div', '', 'working-cell-tabs'); tabs.setAttribute('role', 'tablist');
  const panes = ui.el('div', '', 'working-cell-panes');
  sections.forEach(([name, content], index) => {
    const id = name.toLowerCase(), tab = ui.action(name, `${name} section`, () => activate(id), 'quiet'); tab.dataset.cellSection = id; tab.setAttribute('role', 'tab');
    const pane = ui.el('section', '', 'working-cell-pane'); pane.dataset.cellPane = id; pane.setAttribute('role', 'tabpanel'); pane.append(...(Array.isArray(content) ? content : [content]));
    tabs.append(tab); panes.append(pane); if (index) pane.hidden = true;
  });
  const activate = id => { tabs.querySelectorAll('[data-cell-section]').forEach(tab => { const on = tab.dataset.cellSection === id; tab.setAttribute('aria-selected', String(on)); tab.tabIndex = on ? 0 : -1; }); panes.querySelectorAll('[data-cell-pane]').forEach(pane => { pane.hidden = pane.dataset.cellPane !== id; }); };
  root.append(tabs, panes); activate(sections[0][0].toLowerCase()); return root;
}

registerTool('domain', (body, record, api) => {
  const investigate = ui.action('Investigate →', `Investigate ${record.name}`, () => api.investigate(record), 'primary');
  if (record.kind === 'objective') {
    const workflow = api.workflowFor(record.id), related = record.related.map(api.recordFor).filter(Boolean);
    const proposal = workflow.proposal, requirementSatisfied = proposal?.verification.qualificationRequirementSatisfied;
    const blockers = requirementSatisfied ? ['Operator qualification review is still required; the objective is not complete.'] : record.blockers;
    body.append(ui.header({ eyebrow: `Objective · ${record.owner}`, title: record.title,
      chips: [ui.statusChip(record.status), ui.chip(proposal?.lifecycleStatus || 'no action', 'muted')], lede: record.description }));
    body.append(ui.progress(record.progress, 'Measured fixture progress'));
    body.append(investigate);
    body.append(ui.section('Success criteria', ui.checkList(record.criteria), { count: record.criteria.length }));
    body.append(ui.section('Milestones', ui.milestoneList(record.milestones), { count: record.milestones.length }));
    body.append(ui.section('Remaining blockers', ui.questionList(blockers), { count: blockers.length, empty: 'No active blocker.' }));
    body.append(ui.section('What needs to happen next', [ui.el('p', workflow.checkpoint, 'next-objective-action'), ui.el('p', record.nextAction.authorization, 'provenance-note')]));
    if (record.nextAction.specialist) body.append(ui.section('Verification acceptance criteria', ui.checkList(record.nextAction.specialist.acceptanceCriteria), { count: record.nextAction.specialist.acceptanceCriteria.length }));
    if (proposal) body.append(ui.section('Action lifecycle', ui.proposalCard(proposal,
      decision => api.decideObjective(record, proposal, decision), (scenario, pauseAt) => api.configureObjectiveDiagnostic(record, proposal, scenario, pauseAt))));
    if (proposal?.execution.attempts.length) body.append(ui.section('Execution attempts', ui.executionAttempts(proposal.execution.attempts), { count: proposal.execution.attempts.length }));
    if (proposal?.verification) body.append(ui.section('Verification', ui.verificationResult(proposal.verification)));
    const decisions = workflow.decisions.map(item => ({ at: item.at, actor: 'Fixture operator', text: `${item.decision} proposal revision ${item.proposalRevision}` })).reverse();
    body.append(ui.section('Decision history', ui.timeline(decisions), { count: decisions.length, empty: 'No decision recorded.' }));
    body.append(ui.section('Transition history', ui.timeline([...workflow.activity].reverse()), { count: workflow.activity.length }));
    body.append(ui.section('Related records', related.map(rec => ui.recordButton(rec, { relation: rec.domain, onSelect: () => api.select(rec) })), { count: related.length }));
    body.append(ui.section('Latest verified checkpoint', ui.el('p', workflow.checkpoint, 'checkpoint')));
    return;
  }
  if (record.kind === 'object') {
    if (record.businessProfile) {
      const profile = record.businessProfile, objective = profile.relatedObjectives.map(api.recordFor).find(Boolean), workflow = objective ? api.workflowFor(objective.id) : null;
      const decision = deriveBusinessDecision(record, workflow, api.contactsFor(record.id));
      const contacts = api.contactsFor(record.id).map(contact => ({ id: contact.id, name: contact.displayName, role: `${contact.role} · ${contact.relationship}`,
        status: contact.decisionRelevance.status, email: contact.channels.email.find(channel => channel.verification === 'fixture_verified')?.value || null, phone: null,
        note: contact.channels.email.some(channel => channel.verification === 'fixture_verified') ? 'Direct fixture email verified.' : 'Identity and role are supported; direct contact details remain missing.' }));
      body.append(ui.focusBriefing({ record, profile, decision, onAction: () => api.runBusinessAction(record, objective) }));
      body.append(ui.compactBusinessHeader({ record, profile, decision, onScore: () => api.openScoreDetails(record) }));
      body.append(ui.dossierTabs(api.businessSection(), section => api.setBusinessSection(section)));
      const email = api.workingCellFor('email', record.id);
      const overview = [ui.el('p', record.summary, 'checkpoint'), ui.section('Max’s assessment', [ui.el('p', decision.recommendation, 'next-objective-action'), ui.el('p', decision.potential.conclusion, 'provenance-note')]),
        ui.section('Confirmed', ui.noteList(decision.completed), { count: decision.completed.length }), ui.section('Current blockers', ui.questionList(decision.blockers.slice(0, 4)), { count: decision.blockers.length }),
        ui.section('Active work', [ui.action('Open research', 'Open Investigation working cell', () => api.openWorkingCell('investigation', record), 'quiet'), ...(email ? [ui.action('Open email draft', 'Open Email working cell', () => api.openWorkingCell('email', record), 'quiet')] : [])], { count: email ? 2 : 1 }),
        ui.primaryBusinessAction(decision.action.label, decision.action.effect, () => api.runBusinessAction(record, objective))];
      const contactPane = [ui.section('People and contact information', ui.contactList(contacts), { count: contacts.length }), ui.section('Relationship context', [ui.factGrid([['Relationship', profile.relationship.status], ['Owner', profile.relationship.owner], ['Last interaction', profile.relationship.lastTouch || 'No interaction recorded']]), ui.el('p', 'Missing values remain missing; inferred roles are labelled separately.', 'provenance-note')])];
      const workflowActivity = workflow ? [...workflow.activity].reverse() : [];
      const activityPane = [ui.section('Business activity', ui.timeline([...record.activity].reverse()), { count: record.activity.length }), ui.section('Objective milestones', objective ? ui.milestoneList(objective.milestones) : [], { count: objective?.milestones.length || 0 }), ui.section('Workflow and decisions', workflowActivity.length ? ui.timeline(workflowActivity) : [], { count: workflowActivity.length, empty: 'No workflow event recorded.' })];
      const researchPane = [ui.section('Findings', ui.findingList(record.findings), { count: record.findings.length }), ui.section('Evidence', ui.evidenceList(record.evidence), { count: record.evidence.length }), ui.section('Outstanding uncertainties', ui.questionList(record.questions), { count: record.questions.length }),
        ui.section('Related context', [...(objective ? [ui.recordButton(objective, { relation: 'Objective', onSelect: () => api.select(objective) })] : []), investigate])];
      const active = api.businessSection();
      const dossier = ui.el('div', '', 'business-dossier'); dossier.append(ui.dossierPane('overview', overview, active), ui.dossierPane('contacts', contactPane, active), ui.dossierPane('activity', activityPane, active), ui.dossierPane('research', researchPane, active)); body.append(dossier);
      return;
    }
    body.append(ui.header({ eyebrow: `${record.type} · ${label(api, record.domain)}`, title: record.name,
      chips: [ui.chip(record.stage, 'stage'), ui.statusChip(record.status)], lede: record.summary }));
    body.append(investigate);
    body.append(ui.section('Stage', ui.stageTrack(pipelines[record.type], record.stage)));
    body.append(ui.section(record.type === 'Prospect' ? 'Qualification signals' : 'Signals', ui.signalList(record.signals), { count: record.signals.length }));
    body.append(ui.section('Profile', ui.factGrid([...record.facts, ['Source', 'Local fixture']])));
    const related = record.related.map(rel => ({ rel, rec: api.recordFor(rel.recordId) })).filter(x => x.rec);
    body.append(ui.section('Relationships', related.map(({ rel, rec }) => ui.recordButton(rec, { relation: rel.relation, onSelect: () => api.select(rec) })), { count: related.length, empty: 'No related records.' }));
    body.append(ui.section('Suggested next actions', ui.actionList(record.nextActions, a => api.runAction(record, a))));
    const siblings = objectsOf(api, record.domain);
    if (siblings.length > 1) body.append(ui.section(`Also in ${label(api, record.domain)}`, siblings.map(o => ui.recordButton(o, { current: o.id === record.id, onSelect: () => api.select(o) })), { count: siblings.length }));
    return;
  }
  const objects = objectsOf(api, record.domain);
  const domain = api.fixture.overview.domains.find(d => d.id === record.domain);
  body.append(ui.header({ eyebrow: `Domain · ${domain.label}`, title: record.name, chips: [ui.statusChip(domain.status)], lede: record.summary }));
  body.append(investigate);
  body.append(ui.metricRow([[domain.objectPlural, objects.length], ['need attention', objects.filter(o => o.status === 'attention').length], ['open questions', objects.reduce((n, o) => n + o.questions.length, 0)]]));
  body.append(ui.section('In this domain', objects.map(o => ui.recordButton(o, { onSelect: () => api.select(o) })), { count: objects.length }));
  body.append(ui.section('Record', ui.factGrid([['Record', record.id], ['Status', domain.note], ['Source', 'Local fixture']])));
});

registerTool('investigation', (body, record, api) => {
  if (record.kind === 'objective') {
    const workflow = api.workflowFor(record.id), related = record.related.map(api.recordFor).filter(Boolean);
    body.append(ui.header({ eyebrow: 'Objective investigation', title: record.title, chips: [ui.statusChip(record.status)], lede: 'Basis for progress, blockers, and the next decision.' }));
    body.append(ui.section('Supporting evidence', ui.evidenceList(record.evidence), { count: record.evidence.length }));
    if (workflow.proposal?.execution.result) {
      const result = workflow.proposal.execution.result;
      body.append(ui.section('Specialist result', [ui.el('p', result.summary, 'checkpoint'), ui.el('p', `Uncertainty · ${result.uncertainty}`, 'provenance-note')], { count: result.evidence.length }));
      body.append(ui.section('Retrieved evidence', ui.evidenceList(result.evidence), { count: result.evidence.length, empty: 'No evidence retrieved.' }));
      body.append(ui.section('Unresolved gaps', ui.questionList(result.gaps), { count: result.gaps.length, empty: 'No gaps recorded.' }));
    }
    if (workflow.proposal?.execution.attempts.length) body.append(ui.section('Execution attempts', ui.executionAttempts(workflow.proposal.execution.attempts), { count: workflow.proposal.execution.attempts.length }));
    if (workflow.proposal?.verification) body.append(ui.section('Evaluation', ui.verificationResult(workflow.proposal.verification)));
    const missing = record.evidence.filter(e => e.verification !== 'verified');
    body.append(ui.section('Conflicting or missing evidence', ui.evidenceList(missing), { count: missing.length, empty: 'No missing evidence recorded.' }));
    body.append(ui.section('Outstanding questions', ui.questionList(record.questions), { count: record.questions.length }));
    body.append(ui.section('Dependencies', ui.checkList(record.dependencies), { count: record.dependencies.length }));
    body.append(ui.section('Relevant relationships', related.map(rec => ui.recordButton(rec, { relation: rec.domain, onSelect: () => api.select(rec) })), { count: related.length }));
    body.append(ui.section('Recent activity', ui.timeline([...record.activity, ...workflow.activity].reverse()), { count: record.activity.length + workflow.activity.length }));
    body.append(ui.el('p', 'Verified, missing, and assumed evidence are labelled separately. All records are fictional fixtures.', 'provenance-note'));
  } else if (record.kind === 'object') {
    if (record.businessProfile) {
      const profile = record.businessProfile, objective = profile.relatedObjectives.map(api.recordFor).find(Boolean), workflow = objective ? api.workflowFor(objective.id) : null;
      const score = calculateScorecard(record, workflow, api.contactsFor(record.id)), resultEvidence = workflow?.proposal?.execution.result?.evidence || [];
      const result = workflow?.proposal?.execution.result, verification = workflow?.proposal?.verification;
      const conclusion = result?.summary || record.findings[0]?.text || 'Max has reviewed the available fictional business evidence.';
      body.append(ui.header({ eyebrow: 'Investigation working cell', title: record.name, chips: [ui.chip(record.stage, 'stage'), ui.statusChip(record.status)], lede: 'Research for the current business decision.' }));
      body.append(workingCellTabs([
        ['Findings', [ui.section('Conclusion', ui.el('p', conclusion, 'checkpoint')), ui.section('What changed', ui.el('p', verification?.summary || 'No evaluated research change is recorded yet.', 'business-note')), ui.section('Confirmed findings', ui.findingList(record.findings), { count: record.findings.length }), ui.section('Remaining uncertainty', ui.questionList(result?.gaps || record.questions), { count: (result?.gaps || record.questions).length }), ui.section('Next decision', ui.el('p', workflow ? businessWorkflowNarrative(workflow).next : 'Decide whether another bounded investigation is worthwhile.', 'next-objective-action'))]],
        ['Evidence', [ui.section('Evidence records', ui.evidenceList([...profile.scoreEvidence, ...resultEvidence]), { count: profile.scoreEvidence.length + resultEvidence.length }), ui.el('p', 'Each item identifies its fictional source, date, confidence, and supported claim.', 'provenance-note')]],
        ['Gaps', [ui.section('Missing information', ui.questionList([...record.questions, ...api.contactsFor(record.id).filter(contact => !contact.channels.email.some(channel => channel.verification === 'fixture_verified')).map(contact => `${contact.role}: direct contact information is incomplete.`)])), ui.section('Can another investigation help?', ui.el('p', 'A new bounded investigation may address a named gap, but it requires a separate proposal and approval. Nothing starts automatically.', 'business-note'))]],
        ['History', [ui.section('Research and decision history', ui.timeline([...(workflow?.activity || []), ...record.activity].reverse()), { count: (workflow?.activity.length || 0) + record.activity.length }), ui.el('p', `Working revision · ${workflow?.revision || 0}`, 'provenance-note')]],
      ]));
      body.append(ui.action('Score details', `Open score details for ${record.name}`, () => api.openScoreDetails(record), 'quiet'));
      body.append(ui.el('p', 'Fictional fixture data. Investigation never contacts the business or starts additional research.', 'provenance-note'));
      return;
      body.append(ui.header({ eyebrow: 'Business investigation', title: record.name, chips: [ui.chip(record.stage, 'stage'), ui.statusChip(record.status)], lede: 'Evidence, uncertainties, notes and score support for the same selected business.' }));
      body.append(ui.section('Explainable scorecard', ui.opportunityScorecard(score)));
      if (workflow?.proposal?.execution.result) {
        const result = workflow.proposal.execution.result, verification = workflow.proposal.verification;
        body.append(ui.section('What Max found', [ui.el('p', result.summary, 'checkpoint'), ui.el('p', `What changed · ${verification.summary || 'The evidence review is not complete.'}`, 'business-note'), ui.el('p', `Still unresolved · ${result.gaps?.join(' ') || 'No unresolved fixture gap recorded.'}`, 'business-note'), ui.el('p', businessWorkflowNarrative(workflow).next, 'next-objective-action')]));
      }
      body.append(ui.section('Evidence and provenance', ui.evidenceList([...profile.scoreEvidence, ...resultEvidence]), { count: profile.scoreEvidence.length + resultEvidence.length }));
      body.append(ui.section('Buying signals', ui.signalList(record.signals), { count: record.signals.length }));
      body.append(ui.section('Research findings', ui.findingList(record.findings), { count: record.findings.length }));
      body.append(ui.section('Uncertainties and missing information', ui.questionList([...record.questions, ...api.contactsFor(record.id).filter(contact => !contact.channels.email.some(channel => channel.verification === 'fixture_verified')).map(contact => `${contact.role}: direct contact information is incomplete.`)])));
      body.append(ui.section('Outstanding questions', ui.questionList(record.questions), { count: record.questions.length }));
      body.append(ui.section('Relationship and outreach history', profile.relationship.outreachHistory.length ? ui.timeline(profile.relationship.outreachHistory) : ui.el('p', 'No outreach recorded. This business remains an uncontacted research prospect.', 'empty')));
      body.append(ui.section('Notes and observations', ui.noteList([...profile.notes, ...profile.observations]), { count: profile.notes.length + profile.observations.length }));
      body.append(ui.section('Activity', ui.timeline([...record.activity].reverse()), { count: record.activity.length }));
      if (objective) body.append(ui.section('Related objective', ui.recordButton(objective, { relation: 'Objective', onSelect: () => api.select(objective) })));
      body.append(ui.el('p', 'Fictional fixture data. Missing contact details remain explicitly missing; nothing here contacts anyone.', 'provenance-note'));
      body.append(ui.action('Select this record', `Select ${record.name}`, () => api.select(record), 'quiet'));
      return;
    }
    body.append(ui.header({ eyebrow: `Investigation · ${record.type}`, title: record.name, chips: [ui.chip(record.stage, 'stage'), ui.statusChip(record.status)], lede: record.summary }));
    body.append(ui.section('Evidence', ui.evidenceList(record.evidence), { count: record.evidence.length }));
    body.append(ui.section('Research findings', ui.findingList(record.findings), { count: record.findings.length, empty: 'No findings yet.' }));
    body.append(ui.section('Outstanding questions', ui.questionList(record.questions), { count: record.questions.length, empty: 'No open questions.' }));
    body.append(ui.section('Activity', ui.timeline([...record.activity].reverse()), { count: record.activity.length }));
  } else {
    const objects = objectsOf(api, record.domain);
    body.append(ui.header({ eyebrow: 'Investigation · Domain', title: record.name, lede: record.summary }));
    body.append(ui.section('Evidence', ui.evidenceList(record.evidence.map(t => ({ text: (s => s[0].toUpperCase() + s.slice(1))(t.replace(/^Fixture note: /, '')), source: 'Fixture note', observed: '2026-11-15', confidence: 'medium' }))), { count: record.evidence.length }));
    const questions = objects.flatMap(o => o.questions.map(q => `${o.name}: ${q}`));
    body.append(ui.section('Outstanding questions', ui.questionList(questions), { count: questions.length, empty: 'No open questions.' }));
    const activity = objects.flatMap(o => o.activity.map(a => ({ ...a, text: `${o.name} — ${a.text}` }))).sort((a, b) => b.at.localeCompare(a.at)).slice(0, 6);
    body.append(ui.section('Recent activity', ui.timeline(activity), { count: activity.length }));
  }
  if (record.kind !== 'objective') body.append(ui.el('p', 'Fictional fixture data. Nothing here contacts anyone or runs anything.', 'provenance-note'));
  body.append(ui.action('Select this record', `Select ${record.name}`, () => api.select(record), 'quiet'));
});

registerTool('email', (body, record, api) => {
  const artifact = api.emailArtifactFor(record.id), revision = currentEmailRevision(artifact);
  if (!artifact || !revision) { body.append(ui.header({ eyebrow: 'Email working cell', title: record.name, lede: 'No draft exists for this business.' })); return; }
  const readiness = api.emailReadiness(artifact.id), contact = readiness.contact;
  body.append(ui.header({ eyebrow: 'Email working cell · fictional draft', title: record.name,
    chips: [ui.chip(readiness.label, readiness.state === 'approved' ? 'stage' : 'muted'), ui.chip(`revision ${revision.number}`, 'muted')], lede: 'One shared artifact for operator and Max collaboration.' }));
  const recipient = ui.el('div', '', 'email-recipient-summary');
  recipient.append(ui.el('strong', contact ? `${contact.displayName} · ${contact.relationship}` : 'Intended recipient not identified'),
    ui.el('span', readiness.channel?.value ? `${readiness.channel.value} · verified fixture address` : 'Direct email not verified'));
  body.append(recipient);
  const readinessBox = ui.el('section', '', `email-readiness ${readiness.state}`); readinessBox.setAttribute('aria-label', 'Email readiness');
  readinessBox.append(ui.el('strong', readiness.label), ui.el('p', readiness.blockers[0] || (readiness.state === 'approved'
    ? `Approved for ${readiness.contact.displayName} at ${readiness.channel.value}.` : 'Everything required is present. Nothing will be sent.')));
  if (readiness.nextAction?.kind === 'resolve_recipient') readinessBox.append(ui.action(readiness.nextAction.label, 'Run deterministic fixture-only recipient discovery', () => api.resolveEmailRecipient(artifact.id, contact?.id), 'primary'));
  if (readiness.nextAction?.kind === 'approve') readinessBox.append(ui.action(readiness.nextAction.label, 'Approve this exact email revision', () => api.approveEmail(artifact.id), 'primary'));
  body.append(readinessBox);
  const form = ui.el('div', '', 'email-editor');
  const field = (label, section, control, value) => { const wrap = ui.el('label', '', `email-field email-${section}`); wrap.append(ui.el('span', label), control); control.value = value;
    control.addEventListener('change', () => api.editEmailArtifact(artifact.id, revision.id, section, control.value)); return wrap; };
  const subject = ui.el('input'), greeting = ui.el('input'), message = ui.el('textarea'), closing = ui.el('textarea'), signOff = ui.el('textarea');
  message.rows = 8; closing.rows = 2; signOff.rows = 2;
  const canvas = ui.el('div', '', 'email-message-canvas');
  canvas.append(field('Greeting', 'greeting', greeting, revision.content.greeting), field('Message', 'body', message, revision.content.bodyBlocks.map(block => block.text).join('\n\n')),
    field('Closing', 'closing', closing, revision.content.closing), field('Sign-off', 'signOff', signOff, [revision.content.signOff.phrase, revision.content.signOff.senderName].join('\n')));
  form.append(field('Subject', 'subject', subject, revision.content.subject), canvas);
  body.append(form);
  const history = ui.el('details', '', 'email-history'); history.append(ui.el('summary', 'Revision, approval & recipient details'));
  history.append(ui.factGrid([['Current revision', revision.number], ['Current author', revision.author.kind], ['Readiness', readiness.label], ['Updated', artifact.updatedAt]]),
    ui.el('p', `Current structured message · ${serializeEmailContent(revision.content).length} characters`, 'provenance-note'));
  const approvals = api.emailApprovalsFor(artifact.id); history.append(ui.section('Approval history', approvals.length
    ? ui.timeline(approvals.map(item => ({ at: item.approvedAt, actor: 'Fixture operator', text: `Approved revision ${item.revisionNumber} for ${item.recipientSnapshot.address}` })))
    : ui.el('p', 'No revision approved.', 'empty'), { count: approvals.length })); body.append(history);
  body.append(ui.action('Undo Max revision', 'Create a new revision from the version before Max’s latest change', () => api.undoEmail(artifact.workingCellId), 'quiet'));
  body.append(ui.el('p', 'Sending is not available in this prototype. This cell creates and edits a fictional draft only.', 'cell-governance'));
});
