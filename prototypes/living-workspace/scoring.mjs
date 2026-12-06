const clamp = value => Math.max(0, Math.min(100, value));
const round = value => Math.round(value * 10) / 10;

function workflowSignals(workflow, contacts = []) {
  const verification = workflow?.proposal?.verification, result = workflow?.proposal?.execution?.result;
  return {
    decisionMakerNamed: Boolean(verification?.qualificationRequirementSatisfied && /Mara Venn/.test(result?.summary || '')),
    decisionMakerEvidenceVerified: Boolean(verification?.evidenceVerified),
    qualificationRequirementSatisfied: Boolean(verification?.qualificationRequirementSatisfied),
    directChannelVerified: contacts.some(contact => contact.channels?.email?.some(channel => channel.verification === 'fixture_verified')),
  };
}

function evidenceMap(record, workflow) {
  const all = [...(record.evidence || []), ...(record.businessProfile?.scoreEvidence || []), ...(workflow?.proposal?.execution?.result?.evidence || [])];
  return new Map(all.map(item => [item.id, item]));
}

function compute(record, workflow, contacts = []) {
  const model = record.businessProfile?.scorecard;
  if (!model) return null;
  const signals = workflowSignals(workflow, contacts), evidence = evidenceMap(record, workflow);
  const factors = model.factors.map(factor => {
    const criteria = factor.criteria.map(criterion => {
      const met = criterion.condition ? Boolean(signals[criterion.condition]) : Boolean(criterion.met);
      const ids = criterion.evidenceIds.length ? criterion.evidenceIds : criterion.condition ? (workflow?.proposal?.execution?.result?.evidence || []).map(item => item.id) : [];
      return { ...criterion, met, evidence: ids.map(id => evidence.get(id)).filter(Boolean) };
    });
    const possible = criteria.reduce((sum, item) => sum + item.points, 0);
    const earned = criteria.filter(item => item.met).reduce((sum, item) => sum + item.points, 0);
    const score = possible ? round(clamp(earned / possible * 100)) : 0;
    return { ...factor, weight: model.weights[factor.id], criteria, earned, possible, score, contribution: round(score * model.weights[factor.id]) };
  });
  const weightTotal = factors.reduce((sum, factor) => sum + factor.weight, 0);
  if (Math.abs(weightTotal - 1) > .0001) throw new Error('Scorecard weights must sum to 1');
  const overall = round(factors.reduce((sum, factor) => sum + factor.contribution, 0));
  const attractive = factors.filter(factor => factor.id !== 'contactReadiness');
  const attractiveWeight = attractive.reduce((sum, factor) => sum + factor.weight, 0);
  const attractiveness = round(attractive.reduce((sum, factor) => sum + factor.score * factor.weight, 0) / attractiveWeight);
  const contactReadiness = factors.find(factor => factor.id === 'contactReadiness')?.score ?? 0;
  return { version: model.version, overall, attractiveness, contactReadiness, factors, weights: { ...model.weights } };
}

export function calculateScorecard(record, workflow = null, contacts = []) {
  const current = compute(record, workflow, contacts); if (!current) return null;
  const baseline = compute(record, null, []);
  const changes = current.factors.flatMap(factor => {
    const prior = baseline.factors.find(item => item.id === factor.id);
    return factor.criteria.filter(item => item.met && !prior.criteria.find(old => old.id === item.id)?.met)
      .map(item => ({ factorId: factor.id, factor: factor.label, criterion: item.label, points: item.points, explanation: item.explanation }));
  });
  return { ...current, baselineOverall: baseline.overall, delta: round(current.overall - baseline.overall), changes };
}

export function scoreExplanation(scorecard) {
  if (!scorecard) return [];
  return [...scorecard.factors].sort((a, b) => b.contribution - a.contribution).map(factor =>
    `${factor.label}: ${factor.score}/100, contributing ${factor.contribution} weighted points (${Math.round(factor.weight * 100)}% weight). ${factor.explanation}`);
}

// Business-language assessment derived only from the same fixture inputs and
// governed workflow state used by the scorecard. This keeps the primary view
// concise without creating a second source of truth.
export function businessAssessment(record, workflow = null, contacts = []) {
  const score = calculateScorecard(record, workflow, contacts);
  if (!score || !record.businessProfile) return null;
  const verified = Boolean(workflow?.proposal?.verification?.qualificationRequirementSatisfied);
  return {
    interesting: `${record.name} shows strong local fit and timely growth signals. Its ${score.attractiveness}/100 opportunity potential reflects the second-storefront, extended-hours, and ordering-friction evidence; it is not a qualification or conversion prediction.`,
    confirmed: verified
      ? ['The fixture evidence supports a named marketing decision owner.', 'Expansion and extended-hours signals are supported by recent fictional sources.', 'No outreach has been recorded or authorized.']
      : ['Expansion and extended-hours signals are supported by recent fictional sources.', 'A generic contact route exists.', 'No outreach has been recorded or authorized.'],
    uncertain: verified
      ? ['Direct email and phone are still missing.', 'The second storefront has not been independently confirmed.', 'An operator qualification decision is still required.']
      : ['The marketing decision-maker is not established.', 'Direct email and phone are missing.', 'The second storefront has not been independently confirmed.'],
    next: verified
      ? 'Review what Max found, then decide whether the opportunity meets the qualification standard. It is not ready for outreach.'
      : 'Ask Max to investigate the missing decision path. This prepares a bounded research proposal for review; it does not contact the business.',
  };
}

export function businessWorkflowNarrative(workflow = null) {
  const proposal = workflow?.proposal;
  if (!proposal) return { stage: 'Research needed', completed: 'Max has reviewed the available business signals.', attention: 'A decision-maker is still missing.', next: 'Ask Max to prepare a bounded investigation for your review.', blocker: 'Research cannot begin without your approval of the exact scope.' };
  if (proposal.status === 'proposed') return { stage: 'Waiting for your approval', completed: 'Max prepared a focused research proposal.', attention: 'Review what the investigation covers before approving or rejecting it.', next: 'Approve once to let Max coordinate the displayed research.', blocker: 'Nothing will run until you decide.' };
  if (proposal.status === 'rejected') return { stage: 'Research not approved', completed: 'Your decision was recorded and no research ran.', attention: 'The decision-maker remains unresolved.', next: 'Review the rejected scope before deciding whether a different proposal is needed.', blocker: 'A changed or retried action requires a new proposal and approval.' };
  if (['not_started', 'queued', 'running'].includes(proposal.execution.status) || (proposal.execution.status === 'completed' && proposal.verification.status === 'unverified')) return { stage: 'Max is investigating', completed: 'Your approval was recorded for the displayed scope.', attention: 'No conclusion is shown until the evidence review finishes.', next: 'Max is coordinating the approved research; no extra operator step is needed.', blocker: 'A failure or interruption will stop here and require your decision.' };
  if (proposal.execution.status === 'failed' || proposal.execution.status === 'interrupted') return { stage: 'More information needed', completed: 'The attempt stopped without claiming a result.', attention: 'The qualification question remains unresolved.', next: 'Review what happened before asking for a new proposal.', blocker: 'There is no automatic retry; fresh approval is required.' };
  if (proposal.verification.status !== 'verified' || !proposal.verification.qualificationRequirementSatisfied) return { stage: 'More information needed', completed: 'Max reviewed the available research result.', attention: 'The evidence did not satisfy the decision-maker requirement.', next: 'Review the gaps and decide whether a new bounded investigation is worthwhile.', blocker: 'The business is not qualified and no retry is authorized.' };
  return { stage: 'Ready for your review', completed: 'Max found and checked evidence supporting a marketing decision owner.', attention: 'Direct contact details are still missing and qualification remains your decision.', next: 'Review what changed, then make the qualification decision.', blocker: 'The objective remains open until the operator records that decision.' };
}
