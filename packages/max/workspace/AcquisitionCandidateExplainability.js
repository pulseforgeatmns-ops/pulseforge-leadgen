'use strict';

const { explainCandidate } = require('../../../services/acquisitionCandidateDecision');

async function retrieveAcquisitionCandidateExplanation(db, query = {}) {
  const explanation = await explainCandidate(db, query);
  if (!explanation.available) {
    return {
      kind: 'acquisition_candidate_explanation',
      available: false,
      reason: explanation.reason,
      query,
    };
  }
  const record = explanation.record || {};
  return {
    kind: 'acquisition_candidate_explanation',
    available: true,
    disposition: explanation.disposition,
    decidedAt: explanation.decidedAt,
    evaluatorVersion: explanation.evaluatorVersion,
    targetingRationale: record.targetingRationale || null,
    facilityContext: record.facilityContext || null,
    purchasingSignals: record.purchasingSignals || [],
    uncertainties: record.uncertainties || [],
    disqualifiers: record.disqualifiers || [],
    commercialApproach: record.commercialApproach || null,
    sellingPoints: record.sellingPoints || [],
    evidence: record.evidence || [],
    qualificationScore: record.qualificationScore ?? null,
    scoreFactors: record.scoreFactors || null,
  };
}

const EXPLAIN_RE = /\b(why (?:are we|did you) (?:contact|prioritize|reject)|what evidence|targeting rationale|why (?:this|that) (?:company|candidate|person|message))\b/i;

function formatExplanation(explanation) {
  if (!explanation.available) {
    return `I do not have a persisted candidate decision for that question yet (${explanation.reason || 'unknown'}).`;
  }
  const lines = [
    `Disposition: ${explanation.disposition}.`,
    explanation.targetingRationale
      ? `Targeting rationale: ${explanation.targetingRationale}`
      : 'Targeting rationale: not recorded.',
  ];
  if (explanation.purchasingSignals?.length) {
    lines.push(`Purchasing signals: ${explanation.purchasingSignals.map((s) => s.label || s).join('; ')}.`);
  }
  if (explanation.uncertainties?.length) {
    lines.push(`Known uncertainties: ${explanation.uncertainties.join('; ')}.`);
  }
  if (explanation.disqualifiers?.length) {
    lines.push(`Disqualifiers: ${explanation.disqualifiers.join('; ')}.`);
  }
  return lines.join('\n');
}

async function maybeHandleCandidateExplainTurn(input = {}) {
  const question = String(input.question || '').trim();
  if (!EXPLAIN_RE.test(question) || !input.pool) return null;
  const envelope = input.context && typeof input.context === 'object' ? input.context : {};
  const tenantId = String(input.authorizedTenantId || envelope.tenantId || envelope.clientId || '').trim();
  if (!tenantId) return null;
  const explanation = await retrieveAcquisitionCandidateExplanation(input.pool, {
    tenantId,
    candidateId: envelope.candidateId || envelope.prospectId,
    companyId: envelope.companyId,
    prospectId: envelope.prospectId,
  });
  return {
    reason: 'acquisition_candidate_explanation',
    prose: formatExplanation(explanation),
    structured: {
      answer: formatExplanation(explanation),
      metadata: { acquisitionCandidateExplanation: explanation },
    },
  };
}

module.exports = {
  retrieveAcquisitionCandidateExplanation,
  maybeHandleCandidateExplainTurn,
};