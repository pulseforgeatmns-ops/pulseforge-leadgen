// Reusable, dependency-free surface components for registered workspace tools.
// Pure DOM builders: no state, no dispatch. Future agent tools (Scout, Emmett,
// Paige, Penny, Rex) compose the same pieces with their own fixture data.
import { lifecycleLabel } from './workflow-coordinator.mjs';
export function el(tag, text, className, attrs = {}) {
  const n = document.createElement(tag);
  if (text) n.textContent = text;
  if (className) n.className = className;
  for (const [k, v] of Object.entries(attrs)) n.setAttribute(k, v);
  return n;
}
export function action(text, label, onClick, className = '') {
  const b = el('button', text, className, { type: 'button', 'aria-label': label });
  b.addEventListener('click', onClick); return b;
}
const STATUS = { attention: 'Needs attention', steady: 'On track', new: 'New', active: 'Active' };
export function statusChip(status) {
  const c = el('span', '', `status-chip status-${status}`);
  c.append(el('i', '', 'status-dot', { 'aria-hidden': 'true' }), document.createTextNode(STATUS[status] || status));
  return c;
}
export const chip = (text, tone = '') => el('span', text, `chip ${tone}`.trim());
export function header({ eyebrow, title, chips = [], lede }) {
  const h = el('div', '', 'surface-head');
  h.append(el('p', eyebrow, 'eyebrow'), el('h2', title));
  if (chips.length) { const row = el('div', '', 'chip-row'); row.append(...chips); h.append(row); }
  if (lede) h.append(el('p', lede, 'lede'));
  return h;
}
export function section(title, content, { count, empty } = {}) {
  const s = el('section', '', 'surface-section');
  const h = el('h3', title);
  if (count !== undefined) h.append(el('span', String(count), 'count'));
  s.append(h);
  const items = [].concat(content).filter(Boolean);
  s.append(...(items.length ? items : [el('p', empty || 'Nothing recorded.', 'empty')]));
  return s;
}
export function stageTrack(stages, current) {
  const ol = el('ol', '', 'stage-track', { 'aria-label': `Stage: ${current} of ${stages.length}` });
  const at = stages.indexOf(current);
  stages.forEach((name, i) => {
    const li = el('li', name, i < at ? 'done' : i === at ? 'current' : 'todo');
    if (i === at) li.setAttribute('aria-current', 'step');
    ol.append(li);
  });
  return ol;
}
const STRENGTH = { strong: 3, moderate: 2, weak: 1 };
export function signalList(signals) {
  return signals.map(s => {
    const row = el('div', '', 'signal');
    const meter = el('span', '', `meter meter-${s.strength}`, { role: 'img', 'aria-label': `${s.strength} signal` });
    for (let i = 1; i <= 3; i++) meter.append(el('i', '', i <= STRENGTH[s.strength] ? 'on' : ''));
    const text = el('div'); text.append(el('strong', s.label), el('span', s.note, 'note'));
    row.append(meter, text); return row;
  });
}
export function factGrid(rows) {
  const dl = el('dl', '', 'fact-grid');
  for (const [k, v] of rows) dl.append(el('dt', k), el('dd', v));
  return dl;
}
export function recordButton(record, { relation, onSelect, current }) {
  const b = action('', `Select ${record.name}`, onSelect, 'record-row');
  if (current) b.setAttribute('aria-current', 'true');
  const main = el('span', '', 'record-main');
  if (relation) main.append(el('span', relation, 'relation'));
  main.append(el('strong', record.name), el('span', record.kind === 'object' ? `${record.type} · ${record.stage}` : record.kind === 'objective' ? `Objective · ${record.progress}% complete` : 'Domain', 'meta'));
  b.append(el('i', '', `status-dot status-${record.status || 'steady'}`, { 'aria-hidden': 'true' }), main);
  return b;
}
// Next actions are suggestions. Workspace actions change the view; proposals are labelled and never run.
export function actionList(actions, run) {
  return actions.map(a => {
    if (a.kind === 'proposal') {
      const row = el('div', '', 'next-action proposal');
      row.append(el('span', a.label), chip('Proposal · not executed', 'muted'));
      return row;
    }
    const b = action(a.label, a.label, () => run(a), 'next-action');
    b.append(el('span', a.kind === 'max' ? 'Ask Max' : 'Open', 'go'));
    return b;
  });
}
export function evidenceList(items) {
  return items.map((e, i) => {
    const row = el('article', '', 'evidence');
    row.append(el('span', String(i + 1).padStart(2, '0'), 'index'));
    const body = el('div');
    const prov = el('p', '', 'provenance');
    prov.append(el('span', e.source), el('span', e.observed), chip(`${e.confidence} confidence`, `confidence-${e.confidence}`));
    if (e.verification) prov.append(chip(e.verification, `verification-${e.verification}`));
    body.append(el('p', e.text), prov);
    row.append(body); return row;
  });
}
export function progress(value, label = 'Objective progress') {
  const wrap = el('div', '', 'objective-progress-detail');
  const top = el('div'); top.append(el('strong', `${value}%`), el('span', label));
  const meter = el('div', '', 'progress-meter', { role: 'progressbar', 'aria-valuemin': '0', 'aria-valuemax': '100', 'aria-valuenow': String(value), 'aria-label': label });
  const fill = el('i'); fill.style.width = `${value}%`; meter.append(fill); wrap.append(top, meter); return wrap;
}
export function checkList(items) {
  return items.map(item => { const row = el('p', '', 'criterion'); row.append(el('span', '○', 'mark', { 'aria-hidden': 'true' }), el('span', item)); return row; });
}
export function milestoneList(items) {
  return items.map(item => { const row = el('div', '', `milestone milestone-${item.status}`); row.append(chip(item.status, item.status), el('span', item.title)); return row; });
}
export function proposalCard(proposal, decide, configureDiagnostic) {
  const card = el('article', '', `objective-proposal proposal-${proposal.status}`);
  card.append(el('p', 'Reviewable action proposal', 'eyebrow'), el('h4', proposal.title), el('p', lifecycleLabel(proposal), 'lifecycle-status'), el('p', proposal.rationale),
    factGrid([['Action', proposal.lifecycleStatus], ['Authorization', proposal.authorizationStatus], ['Execution', proposal.execution.status], ['Verification', proposal.verification.status], ['Assigned specialist', proposal.execution.specialist || 'None'], ['Approval scope', proposal.authorization]]));
  if (proposal.status === 'proposed') {
    const actions = el('div', '', 'proposal-actions');
    actions.append(action('Approve proposal', `Approve ${proposal.title}`, () => decide('approved'), 'primary'),
      action('Reject', `Reject ${proposal.title}`, () => decide('rejected'), 'quiet')); card.append(actions);
  } else card.append(chip(`${proposal.authorizationStatus} · ${proposal.execution.status} · ${proposal.verification.status}`, proposal.authorizationStatus));
  if (proposal.status === 'proposed') {
    const diagnostics = el('details', '', 'diagnostic-controls'); diagnostics.append(el('summary', 'Fixture diagnostics · test only'));
    const note = el('p', 'Default approval runs the sufficient fixture path automatically. Diagnostics change only the deterministic test outcome and remain revision-bound.', 'provenance-note');
    const controls = el('div', '', 'proposal-actions diagnostic-actions');
    for (const [label, scenario, pauseAt] of [['Default automatic path', 'sufficient', null], ['Pause after research starts', 'sufficient', 'running'], ['Insufficient-evidence path', 'insufficient', null], ['Execution-failure path', 'failure', null]]) {
      const selected = proposal.diagnostic?.scenario === scenario && (proposal.diagnostic?.pauseAt || null) === pauseAt;
      const button = action(`${selected ? '✓ ' : ''}${label}`, `Diagnostic: ${label}`, () => configureDiagnostic(scenario, pauseAt), 'quiet'); if (selected) button.setAttribute('aria-pressed', 'true'); controls.append(button);
    }
    diagnostics.append(note, controls); card.append(diagnostics);
  }
  return card;
}
export function executionAttempts(attempts) {
  return attempts.map(attempt => { const card = el('article', '', 'execution-attempt'); card.append(
    el('strong', `${attempt.specialist} · ${attempt.status}`),
    factGrid([['Attempt', attempt.id], ['Started', attempt.startedAt], ['Ended', attempt.endedAt || 'In progress'], ['Input', attempt.inputs.question], ['Prospect', attempt.inputs.prospectId]]));
    if (attempt.note) card.append(el('p', attempt.note, 'provenance-note')); return card; });
}
export function verificationResult(verification) {
  const card = el('article', '', `verification-result verification-${verification.status}`);
  card.append(el('p', verification.summary || 'No evaluation has been recorded.', 'checkpoint'),
    factGrid([['Evidence retrieved', String(verification.evidenceRetrieved)], ['Evidence verified', String(verification.evidenceVerified)], ['Qualification requirement satisfied', String(verification.qualificationRequirementSatisfied)], ['Objective outcome achieved', String(verification.objectiveOutcomeAchieved)]]));
  if (verification.criteria?.length) card.append(...verification.criteria.map(item => { const row = el('p', '', 'criterion'); row.append(el('span', item.passed ? '✓' : '×', 'mark'), el('span', item.criterion)); return row; }));
  return card;
}
export function findingList(items) {
  return items.map(f => { const p = el('p', '', 'finding'); p.append(el('span', f.text), chip(f.confidence, `confidence-${f.confidence}`)); return p; });
}
export function timeline(items) {
  const ol = el('ol', '', 'timeline');
  for (const a of items) {
    const li = el('li');
    li.append(el('time', a.at), el('span', a.actor, 'actor'), el('span', a.text, 'what'));
    ol.append(li);
  }
  return ol;
}
export function questionList(questions) {
  return questions.map(q => { const p = el('p', '', 'question'); p.append(el('span', '?', 'mark', { 'aria-hidden': 'true' }), el('span', q)); return p; });
}
export function metricRow(metrics) {
  const row = el('div', '', 'metric-row');
  for (const [label, value] of metrics) { const m = el('div', '', 'metric'); m.append(el('strong', String(value)), el('span', label)); row.append(m); }
  return row;
}
export function opportunityScorecard(scorecard) {
  const card = el('section', '', 'scorecard', { 'aria-label': `Opportunity score ${scorecard.overall} out of 100` });
  const summary = el('div', '', 'score-summary');
  const overall = el('div', '', 'score-overall'); overall.append(el('strong', String(scorecard.attractiveness)), el('span', 'Opportunity potential'), el('small', 'Potential, not qualification'));
  const readiness = el('div', '', 'score-readiness'); readiness.append(el('strong', String(scorecard.contactReadiness)), el('span', 'Contact intelligence'), el('small', 'Research coverage · not outreach eligibility'));
  summary.append(overall, readiness); card.append(summary);
  if (scorecard.delta) card.append(chip(`${scorecard.delta > 0 ? '+' : ''}${scorecard.delta} since baseline evidence`, scorecard.delta > 0 ? 'confidence-high' : 'muted'));
  const primaryIds = ['buyingUrgency', 'outsourcingLikelihood', 'evidenceStrength'];
  const indicators = el('div', '', 'score-indicators');
  for (const factor of scorecard.factors.filter(item => primaryIds.includes(item.id))) {
    const item = el('div', '', 'score-indicator');
    const label = factor.id === 'outsourcingLikelihood' ? 'Likelihood of outsourcing' : factor.label;
    const top = el('div', '', 'score-factor-head'); top.append(el('strong', label), el('span', `${factor.score}/100`));
    const bar = el('div', '', 'score-bar', { role: 'progressbar', 'aria-valuemin': '0', 'aria-valuemax': '100', 'aria-valuenow': String(factor.score), 'aria-label': `${label}: ${factor.score} out of 100` });
    const fill = el('i'); fill.style.width = `${factor.score}%`; bar.append(fill);
    item.append(top, bar, el('p', factor.explanation, 'score-factor-note')); indicators.append(item);
  }
  card.append(indicators);
  const disclosure = el('details', '', 'score-breakdown'); disclosure.append(el('summary', 'Why this assessment?'), el('p', `Weighted overall assessment: ${scorecard.overall}/100. Opportunity potential and readiness to contact are intentionally separate.`, 'provenance-note'));
  const factors = el('div', '', 'score-factors');
  for (const factor of scorecard.factors) {
    const row = el('article', '', 'score-factor');
    const head = el('div', '', 'score-factor-head'); head.append(el('strong', factor.label), el('span', `${factor.score}/100 · ${Math.round(factor.weight * 100)}% weight · ${factor.contribution} points`));
    const bar = el('div', '', 'score-bar', { role: 'progressbar', 'aria-valuemin': '0', 'aria-valuemax': '100', 'aria-valuenow': String(factor.score), 'aria-label': `${factor.label}: ${factor.score} out of 100` });
    const fill = el('i'); fill.style.width = `${factor.score}%`; bar.append(fill);
    const details = el('details', '', 'score-evidence'); details.append(el('summary', 'How this is calculated'), el('p', factor.explanation, 'provenance-note'));
    for (const criterion of factor.criteria) {
      const item = el('div', '', `score-criterion ${criterion.met ? 'met' : 'unmet'}`);
      item.append(el('span', criterion.met ? '✓' : '—', 'mark'), el('strong', `${criterion.label} · ${criterion.met ? criterion.points : 0}/${criterion.points}`), el('p', criterion.explanation));
      if (criterion.evidence.length) item.append(el('p', criterion.evidence.map(e => `${e.source}: ${e.text}`).join(' · '), 'provenance-note'));
      details.append(item);
    }
    row.append(head, bar, el('p', factor.explanation, 'score-factor-note'), details); factors.append(row);
  }
  disclosure.append(factors); card.append(disclosure); return card;
}

export function businessSummary(assessment) {
  const wrap = el('section', '', 'business-assessment', { 'aria-label': 'Max business assessment' });
  wrap.append(el('p', 'Max’s assessment', 'eyebrow'), el('h3', 'What matters right now'));
  const interesting = el('div', '', 'assessment-lead'); interesting.append(el('strong', 'Why this is interesting'), el('p', assessment.interesting)); wrap.append(interesting);
  const grid = el('div', '', 'assessment-grid');
  for (const [title, items, tone] of [['Confirmed', assessment.confirmed, 'confirmed'], ['Still uncertain', assessment.uncertain, 'uncertain']]) {
    const group = el('div', '', `assessment-group ${tone}`); group.append(el('h4', title));
    const list = el('ul'); for (const item of items) list.append(el('li', item)); group.append(list); grid.append(group);
  }
  const next = el('div', '', 'assessment-next'); next.append(el('strong', 'Recommended next step'), el('p', assessment.next));
  wrap.append(grid, next); return wrap;
}

export function primaryBusinessAction(label, description, onClick) {
  const wrap = el('div', '', 'primary-business-action');
  const text = el('div'); text.append(el('span', 'Next action', 'eyebrow'), el('p', description));
  wrap.append(text, action(label, label, onClick, 'primary')); return wrap;
}

export function workflowNarrative(narrative) {
  const card = el('section', '', 'workflow-narrative', { 'aria-label': 'Workflow progress' });
  card.append(el('p', 'Workflow progress', 'eyebrow'), el('h3', narrative.stage));
  const rows = [['Max has completed', narrative.completed], ['Needs your attention', narrative.attention], ['What happens next', narrative.next], ['Current blocker', narrative.blocker]];
  const dl = el('dl'); for (const [name, value] of rows) dl.append(el('dt', name), el('dd', value)); card.append(dl); return card;
}

export function focusBriefing({ record, profile, decision, onAction }) {
  const wrap = el('section', '', 'focus-briefing', { 'aria-label': `${record.name} decision briefing` });
  const identity = el('div', '', 'focus-identity');
  const title = el('div'); title.append(el('p', `${profile.relationship.status} · ${record.stage}`, 'eyebrow'), el('h2', record.name), el('p', `${profile.identity.industry} · ${profile.identity.location}`, 'focus-meta'));
  identity.append(title, statusChip(record.status));
  const assessment = el('div', '', 'focus-assessment'); assessment.append(el('p', `${decision.stage} · Max recommends`, 'eyebrow'), el('h3', decision.recommendation), el('p', decision.potential.conclusion));
  const concepts = el('div', '', 'decision-concepts');
  for (const concept of [decision.potential, decision.evidenceConfidence, decision.contactIntelligence]) {
    const card = el('article', '', 'decision-concept');
    const top = el('div'); top.append(el('strong', String(concept.score)), el('span', concept.label));
    const bar = el('div', '', 'score-bar', { role: 'progressbar', 'aria-valuemin': '0', 'aria-valuemax': '100', 'aria-valuenow': String(concept.score), 'aria-label': `${concept.label}: ${concept.score} out of 100` });
    const fill = el('i'); fill.style.width = `${concept.score}%`; bar.append(fill); card.append(top, bar, el('small', concept.conclusion)); concepts.append(card);
  }
  const readiness = el('article', '', 'decision-readiness');
  readiness.append(el('strong', decision.operationalReadiness.label), el('span', 'Operational readiness'), el('p', decision.operationalReadiness.gates.filter(gate => !gate.satisfied).map(gate => gate.detail).join(' ')));
  const authorization = el('article', '', 'decision-authorization'); authorization.append(el('strong', decision.authorization.label), el('span', 'Authorization status'), el('p', decision.authorization.detail));
  const progress = el('div', '', 'focus-progress');
  const completed = el('div'); completed.append(el('h4', 'Completed'), ...decision.completed.map(item => el('p', item)));
  const blockers = el('div'); blockers.append(el('h4', 'Still required'), ...decision.blockers.slice(0, 4).map(item => el('p', item)));
  progress.append(completed, blockers);
  const next = primaryBusinessAction(decision.action.label, decision.action.effect, onAction); next.classList.add('focus-next');
  const disclosure = el('details', '', 'focus-explanation'); disclosure.append(el('summary', 'How this decision is determined'),
    el('p', `Opportunity potential: ${decision.potential.conclusion}`, 'provenance-note'),
    el('p', `Evidence confidence: ${decision.evidenceConfidence.conclusion}`, 'provenance-note'),
    el('p', `Contact intelligence: ${decision.contactIntelligence.conclusion}`, 'provenance-note'),
    el('p', 'Operational readiness uses the explicit requirements shown in Explore. Authorization is checked separately.', 'provenance-note'));
  wrap.append(identity, assessment, concepts, readiness, authorization, progress, next, disclosure); return wrap;
}

export function compactBusinessHeader({ record, profile, decision, onScore }) {
  const header = el('header', '', 'dossier-header');
  const identity = el('div', '', 'dossier-identity'); identity.append(el('p', `${record.type} · ${profile.relationship.status}`, 'eyebrow'), el('h2', record.name), el('p', `${profile.identity.industry} · ${profile.identity.location}`, 'focus-meta'));
  const indicators = el('div', '', 'dossier-indicators');
  for (const [label, value] of [['Potential', decision.potential.score], ['Evidence', decision.evidenceConfidence.score], ['Readiness', decision.operationalReadiness.ready ? 'Ready' : 'Blocked']]) {
    const item = el('span', '', 'dossier-indicator'); item.append(el('strong', String(value)), el('small', label)); indicators.append(item);
  }
  indicators.append(action('Score details', `Open score details for ${record.name}`, onScore, 'quiet score-details-open'));
  header.append(identity, chip(decision.stage, 'stage'), indicators); return header;
}

export function dossierTabs(active, onSelect) {
  const tabs = el('nav', '', 'dossier-tabs', { 'aria-label': 'Business profile sections', role: 'tablist' });
  for (const id of ['overview', 'contacts', 'activity', 'research']) {
    const button = action(id[0].toUpperCase() + id.slice(1), `${id} section`, () => onSelect(id));
    button.dataset.businessSection = id; button.setAttribute('role', 'tab'); button.setAttribute('aria-selected', String(id === active)); button.tabIndex = id === active ? 0 : -1; tabs.append(button);
  }
  return tabs;
}

export function dossierPane(id, content, active) {
  const pane = el('section', '', 'dossier-pane', { role: 'tabpanel', 'data-business-pane': id });
  pane.hidden = id !== active; pane.append(...[].concat(content).filter(Boolean)); return pane;
}

export function scoreDetails(decision) {
  const body = el('div', '', 'score-details-body');
  const summary = el('div', '', 'score-details-summary');
  for (const concept of [decision.potential, decision.evidenceConfidence, decision.contactIntelligence]) {
    const item = el('article'); item.append(el('strong', `${concept.score}/100`), el('span', concept.label), el('p', concept.conclusion)); summary.append(item);
  }
  const readiness = el('article', '', 'score-gate-summary'); readiness.append(el('strong', decision.operationalReadiness.label), el('span', 'Operational readiness'), el('p', decision.authorization.detail)); summary.append(readiness);
  body.append(summary, section('Decision gates', decision.gates.map(gate => { const row = el('p', '', `criterion ${gate.satisfied ? 'met' : 'unmet'}`); row.append(el('span', gate.satisfied ? '✓' : '—', 'mark'), el('span', `${gate.label} · ${gate.detail}`)); return row; }), { count: decision.gates.length }), opportunityScorecard(decision.scorecard));
  return body;
}
export function contactList(contacts) {
  return contacts.map(contact => { const card = el('article', '', `contact-card contact-${contact.status}`); card.append(
    el('strong', contact.name || 'Contact not established'), chip(contact.status, contact.status === 'confirmed' ? 'confidence-high' : 'muted'),
    factGrid([['Role', contact.role], ['Email', contact.email || 'Missing'], ['Phone', contact.phone || 'Missing']]), el('p', contact.note, 'provenance-note')); return card; });
}
export function noteList(items) {
  return items.map(item => { const note = el('p', '', 'business-note'); note.append(el('span', '•', 'mark'), el('span', item)); return note; });
}
