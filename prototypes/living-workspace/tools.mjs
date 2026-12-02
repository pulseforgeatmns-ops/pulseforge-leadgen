// Registered workspace tools: renderer per store tool id. Renderers receive a
// record and a narrow api (select, investigate, askMax, lookups); they never
// dispatch directly or touch other panels.
import { tools } from './store.mjs';
import { pipelines } from './fixtures.mjs';
import { businessAssessment, businessWorkflowNarrative, calculateScorecard } from './scoring.mjs';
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
      const score = calculateScorecard(record, workflow);
      const assessment = businessAssessment(record, workflow);
      const verifiedDecisionMaker = workflow?.proposal?.verification.qualificationRequirementSatisfied;
      const contacts = verifiedDecisionMaker ? [{ id: 'decision-maker', name: 'Mara Venn', role: 'Fictional co-owner and marketing decision owner', status: 'role verified', email: null, phone: null, note: 'Name and role are supported by the simulated objective evidence. Direct contact details remain missing.' }] : profile.contacts;
      const recommendation = verifiedDecisionMaker ? 'Review the verified decision-path evidence and make the qualification decision. Do not treat the missing direct contact details as permission to reach out.' : profile.recommendation;
      body.append(ui.header({ eyebrow: `${record.type} · unified business profile`, title: record.name,
        chips: [ui.chip(record.stage, 'stage'), ui.statusChip(record.status)], lede: profile.identity.context }));
      const proposal = workflow?.proposal;
      const actionState = !proposal ? ['Ask Max to investigate', 'Max will prepare a bounded research proposal for you to review.']
        : proposal.status === 'proposed' ? ['Review Max’s proposal', 'Review the exact research scope and decide whether to approve it.']
          : proposal.status === 'rejected' ? ['Review the decision', 'The research proposal was rejected and nothing ran.']
            : ['not_started', 'queued', 'running'].includes(proposal.execution.status) ? ['Review research progress', 'See what was authorized and the current research checkpoint.']
              : proposal.execution.status === 'failed' || proposal.execution.status === 'interrupted' ? ['Review what happened', 'Research stopped and requires a new operator decision.']
                : ['Review what Max found', proposal.verification.status === 'verified' ? 'Review the evidence and the remaining qualification decision.' : 'Review the current research result and what is still missing.'];
      body.append(ui.primaryBusinessAction(...actionState, () => api.runBusinessAction(record, objective)));
      body.append(ui.businessSummary(assessment));
      body.append(ui.workflowNarrative(businessWorkflowNarrative(workflow)));
      body.append(investigate);
      body.append(ui.section('About the business', [ui.factGrid([['Trading name', profile.identity.tradingName], ['Legal name', profile.identity.legalName], ['Location', profile.identity.location], ['Industry', profile.identity.industry], ['Footprint', profile.identity.footprint], ['Relationship', profile.relationship.status]]), ui.el('p', record.summary, 'checkpoint')]));
      body.append(ui.section('Opportunity scorecard', ui.opportunityScorecard(score)));
      body.append(ui.section('Opportunities and buying signals', [...ui.noteList(profile.observations), ...ui.signalList(record.signals)]));
      body.append(ui.section('Stage', ui.stageTrack(pipelines[record.type], record.stage)));
      body.append(ui.section('Qualification signals', ui.signalList(record.signals), { count: record.signals.length }));
      body.append(ui.section('What should happen next', [ui.el('p', recommendation, 'next-objective-action'), ui.el('p', 'Opportunity attractiveness and contact readiness are deliberately scored separately.', 'provenance-note')]));
      body.append(ui.section('People and contact information', ui.contactList(contacts), { count: contacts.length }));
      body.append(ui.section('Related objectives and opportunities', [
        ...profile.relatedObjectives.map(api.recordFor).filter(Boolean).map(item => ui.recordButton(item, { relation: 'Objective', onSelect: () => api.select(item) })),
        ...profile.opportunities.map(item => ui.el('p', item, 'business-note')),
      ]));
      const relationships = record.related.map(rel => ({ rel, rec: api.recordFor(rel.recordId) })).filter(item => item.rec);
      body.append(ui.section('Relationships', relationships.map(({ rel, rec }) => ui.recordButton(rec, { relation: rel.relation, onSelect: () => api.select(rec) })), { count: relationships.length }));
      body.append(ui.section('Suggested next actions', ui.actionList(record.nextActions, action => api.runAction(record, action))));
      body.append(ui.section('Notes and relationship history', [...ui.noteList(profile.notes), ...(profile.relationship.outreachHistory.length ? ui.timeline(profile.relationship.outreachHistory) : [ui.el('p', 'No outreach recorded.', 'empty')])], { count: profile.notes.length }));
      const siblings = objectsOf(api, record.domain);
      if (siblings.length > 1) body.append(ui.section(`Also in ${label(api, record.domain)}`, siblings.map(item => ui.recordButton(item, { current: item.id === record.id, onSelect: () => api.select(item) })), { count: siblings.length }));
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
      const score = calculateScorecard(record, workflow), resultEvidence = workflow?.proposal?.execution.result?.evidence || [];
      body.append(ui.header({ eyebrow: 'Business investigation', title: record.name, chips: [ui.chip(record.stage, 'stage'), ui.statusChip(record.status)], lede: 'Evidence, uncertainties, notes and score support for the same selected business.' }));
      body.append(ui.section('Explainable scorecard', ui.opportunityScorecard(score)));
      if (workflow?.proposal?.execution.result) {
        const result = workflow.proposal.execution.result, verification = workflow.proposal.verification;
        body.append(ui.section('What Max found', [ui.el('p', result.summary, 'checkpoint'), ui.el('p', `What changed · ${verification.summary || 'The evidence review is not complete.'}`, 'business-note'), ui.el('p', `Still unresolved · ${result.gaps?.join(' ') || 'No unresolved fixture gap recorded.'}`, 'business-note'), ui.el('p', businessWorkflowNarrative(workflow).next, 'next-objective-action')]));
      }
      body.append(ui.section('Evidence and provenance', ui.evidenceList([...profile.scoreEvidence, ...resultEvidence]), { count: profile.scoreEvidence.length + resultEvidence.length }));
      body.append(ui.section('Buying signals', ui.signalList(record.signals), { count: record.signals.length }));
      body.append(ui.section('Research findings', ui.findingList(record.findings), { count: record.findings.length }));
      body.append(ui.section('Uncertainties and missing information', ui.questionList([...record.questions, ...profile.contacts.filter(contact => !contact.name || !contact.email || !contact.phone).map(contact => `${contact.role}: direct contact information is incomplete.`)])));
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
