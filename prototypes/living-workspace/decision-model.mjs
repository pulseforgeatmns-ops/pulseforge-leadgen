import { calculateScorecard } from './scoring.mjs';

const terminal = proposal => ['completed', 'failed', 'interrupted'].includes(proposal?.execution?.status);

// Reusable presentation contract for business entities. Scores explain the
// assessment; explicit requirements and authorization determine what can run.
export function deriveBusinessDecision(record, workflow = null, contacts = []) {
  const scorecard = calculateScorecard(record, workflow, contacts);
  if (!scorecard || !record.businessProfile) return null;
  const proposal = workflow?.proposal || null;
  const verified = Boolean(proposal?.verification?.qualificationRequirementSatisfied);
  const result = proposal?.execution?.result || null;
  const directContact = contacts.some(contact => contact.channels?.email?.some(channel => channel.verification === 'fixture_verified'));
  const qualified = false; // No fixture command records an operator qualification decision yet.
  const outreachAuthorized = false; // This prototype never authorizes outbound activity.
  const evidenceFactor = scorecard.factors.find(factor => factor.id === 'evidenceStrength');

  const gates = [
    { id: 'decision-owner', label: 'Decision owner supported by evidence', satisfied: verified, detail: verified ? 'Max found two supporting fictional references.' : 'The decision path still needs evidence.' },
    { id: 'direct-contact', label: 'Direct contact information available', satisfied: directContact, detail: directContact ? 'A direct channel is recorded.' : 'Direct email and phone remain missing.' },
    { id: 'qualification', label: 'Operator qualification decision recorded', satisfied: qualified, detail: qualified ? 'The operator recorded qualification.' : 'Operator qualification is still required.' },
    { id: 'outreach-authorization', label: 'Outreach specifically authorized', satisfied: outreachAuthorized, detail: 'No outreach has been requested or authorized.' },
  ];

  let stage = 'Research needed', completed = ['Max reviewed the available business and growth signals.'];
  let blockers = gates.filter(gate => !gate.satisfied).map(gate => gate.detail);
  let recommendation = 'Ask Max to investigate the missing decision path.', action = { label: 'Ask Max to investigate', effect: 'Max will prepare one bounded research proposal for your review.' };
  if (proposal?.status === 'proposed') {
    stage = 'Waiting for your approval'; completed = ['Max prepared a focused research proposal.'];
    recommendation = 'Review the exact research scope and decide whether to approve it.'; action = { label: 'Review Max’s proposal', effect: 'Open the related objective to approve or reject this exact research scope.' };
  } else if (proposal?.status === 'rejected') {
    stage = 'Research not approved'; completed = ['Your rejection was recorded; no research ran.'];
    recommendation = 'Review the rejected scope before requesting a different proposal.'; action = { label: 'Review the decision', effect: 'See the rejected proposal and why progress stopped.' };
  } else if (proposal && !terminal(proposal)) {
    stage = 'Max is investigating'; completed = ['Your approval was recorded for the displayed research scope.'];
    recommendation = 'Max is coordinating the approved research; no extra operator step is needed.'; action = { label: 'Review research progress', effect: 'See the approved scope and current checkpoint.' };
  } else if (proposal?.execution?.status === 'failed' || proposal?.execution?.status === 'interrupted') {
    stage = 'More information needed'; completed = ['The attempt stopped without producing a verified conclusion.'];
    blockers = [proposal.execution.status === 'failed' ? 'The research attempt failed.' : 'The research attempt was interrupted.', 'A retry requires a new proposal and fresh approval.', ...blockers];
    recommendation = 'Review what happened before deciding whether to request a new proposal.'; action = { label: 'Review what happened', effect: 'See the stopped attempt and unresolved requirements; nothing will retry automatically.' };
  } else if (proposal && (!verified || proposal.verification.status !== 'verified')) {
    stage = 'More information needed'; completed = ['Max evaluated the available research result.'];
    blockers = [...(result?.gaps || []), 'No retry is authorized; another attempt requires a new proposal and approval.', ...blockers];
    recommendation = 'Review the evidence gaps and decide whether another bounded investigation is worthwhile.'; action = { label: 'Review what Max found', effect: 'Reveal the result, evidence gaps, and remaining decision without leaving this business.' };
  } else if (verified) {
    stage = 'Ready for your review'; completed = ['Max completed the bounded research.', 'Two fictional sources support a likely marketing decision owner.'];
    recommendation = 'Review Max’s research and decide whether to qualify the opportunity.'; action = { label: 'Review what Max found', effect: 'Reveal what changed, what was verified, and what still blocks outreach while keeping this business selected.' };
  }

  const researchAuthorization = !proposal ? 'Not requested' : proposal.status === 'proposed' ? 'Awaiting your approval'
    : proposal.status === 'rejected' ? 'Not approved' : proposal.authorizationStatus === 'approved' ? 'Approved for this research only' : 'Not authorized';
  return {
    stage, recommendation, action, completed, blockers: [...new Set(blockers)], gates,
    potential: { score: scorecard.attractiveness, label: 'Opportunity potential', conclusion: 'Weighted attractiveness assessment; not a qualification or conversion prediction.' },
    evidenceConfidence: { score: evidenceFactor?.score ?? 0, label: 'Evidence confidence', conclusion: 'Strength of the available evidence; not proof that every requirement is satisfied.' },
    contactIntelligence: { score: scorecard.contactReadiness, label: 'Contact intelligence', conclusion: 'How much is known about the decision path; not outreach eligibility.' },
    operationalReadiness: { ready: gates.every(gate => gate.satisfied), label: gates.every(gate => gate.satisfied) ? 'Ready for governed action' : 'Not ready for outreach', gates },
    authorization: { label: researchAuthorization, detail: `${researchAuthorization}. No outreach is authorized.` },
    scorecard,
  };
}
