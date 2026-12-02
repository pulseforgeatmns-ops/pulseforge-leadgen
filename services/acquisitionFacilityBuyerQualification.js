'use strict';

const { persistDecision, buildRecord, latestDecision } = require('./acquisitionCandidateDecision');

const BUYER_EVIDENCE_KINDS = new Set([
  'facility_buyer',
  'facility_operator',
  'outsourcing_signal',
  'purchasing_signal',
  'contract_renewal',
  'multi_site_operations',
  'verified_role',
]);

function asText(value) {
  return typeof value === 'string' ? value.trim() : '';
}

function normalizedEvidenceRows(row = {}, discovery = {}) {
  const out = [];
  const push = (item) => {
    if (!item || typeof item !== 'object') return;
    const statement = asText(item.statement || item.summary || item.label || item.text);
    const source = asText(item.source || item.sourceType || item.provider || item.origin);
    const observedAt = item.observedAt || item.observed_at || item.timestamp || null;
    const kind = asText(item.kind || item.type).toLowerCase();
    if (!statement && !source) return;
    out.push({ statement, source, observedAt, kind });
  };
  for (const item of row.evidence || []) push(item);
  for (const item of row.signals || []) push(item);
  for (const item of discovery.evidence || []) push(item);
  if (row.intelligenceBrief?.summary) {
    push({ statement: row.intelligenceBrief.summary, source: row.intelligenceBrief.source || 'scout_intelligence', kind: 'intelligence_brief' });
  }
  const meta = row.acquisition_metadata || row.metadata || {};
  for (const item of meta.evidence || []) push(item);
  return out;
}

function hasSubstantiveBuyerEvidence(evidence = []) {
  const sourced = evidence.filter((e) => e.source && e.statement);
  const buyerHits = evidence.filter((e) => BUYER_EVIDENCE_KINDS.has(e.kind));
  return sourced.length >= 2 && buyerHits.length >= 1;
}

function rationaleSupported(record = {}, evidence = []) {
  const rationale = asText(record.targetingRationale);
  if (rationale.length < 40) return false;
  // Long generic text without sourced evidence must not pass.
  const sourcedStatements = evidence.map((e) => e.statement).filter(Boolean);
  if (!sourcedStatements.length) return false;
  const match = sourcedStatements.some((statement) =>
    rationale.toLowerCase().includes(statement.slice(0, Math.min(24, statement.length)).toLowerCase()));
  return match;
}

function buyerHitsCount(evidence = []) {
  return evidence.filter((e) => BUYER_EVIDENCE_KINDS.has(e.kind)).length;
}

function evaluateFacilityBuyerCandidate(row = {}, context = {}) {
  const evidence = normalizedEvidenceRows(row, context.discovery || {});
  const facilityContext = {
    vertical: asText(row.vertical || row.industry || row.segment).toLowerCase(),
    facilityBuyer: row.facilityBuyer === true || row.targetingAlignment?.facilityBuyer === true,
  };
  const targetingRationale = asText(row.rationale || row.targetingRationale || row.reason);
  const record = {
    targetingRationale,
    facilityContext,
    targetingAlignment: {
      facilityBuyer: facilityContext.facilityBuyer,
      summary: row.targetingAlignment?.summary || null,
    },
    evidence,
    purchasingSignals: evidence.filter((e) => ['purchasing_signal', 'contract_renewal'].includes(e.kind)),
    uncertainties: [],
    disqualifiers: [],
  };

  if (/office.?interior|interior.?design|furniture/i.test(`${row.name || ''} ${facilityContext.vertical}`)) {
    if (!hasSubstantiveBuyerEvidence(evidence)) {
      record.disqualifiers.push('misclassified_office_interiors_without_buyer_evidence');
      return { disposition: 'reject', eligible: false, code: 'not_facility_buyer', record };
    }
  }

  if (!hasSubstantiveBuyerEvidence(evidence)) {
    const historical = context.allowHistoricalInvestigation === true;
    record.uncertainties.push('insufficient_sourced_facility_buyer_evidence');
    return {
      disposition: historical ? 'investigate' : 'defer',
      eligible: false,
      code: 'insufficient_qualification_evidence',
      record,
      investigate: historical,
    };
  }

  if (!rationaleSupported(record, evidence)) {
    record.disqualifiers.push('targeting_rationale_not_evidence_backed');
    return { disposition: 'defer', eligible: false, code: 'rationale_unsupported', record };
  }

  record.commercialApproach = row.commercialApproach || 'relationship_and_quote';
  return { disposition: 'pursue', eligible: true, code: null, record };
}

async function applyFacilityBuyerQualification(prioritizationPayload, { mission, discovery, pool, programId = null } = {}) {
  const tenantId = String(mission?.tenantId || '');
  if (tenantId !== '10') return prioritizationPayload;
  const priorities = Array.isArray(prioritizationPayload.priorities) ? prioritizationPayload.priorities : [];
  const rankedTargets = [];
  const held = [];
  for (const row of priorities) {
    const evaluation = evaluateFacilityBuyerCandidate(row, {
      discovery,
      allowHistoricalInvestigation: true,
    });
    await persistDecision(pool, {
      tenantId,
      candidateId: row.candidateId || row.id,
      prospectId: row.prospectId,
      companyId: row.companyId,
      missionId: mission?.id,
      programId,
      disposition: evaluation.disposition,
      ...evaluation.record,
      disqualifiers: [...(evaluation.record.disqualifiers || []), ...(evaluation.code ? [evaluation.code] : [])],
    });
    if (evaluation.eligible) rankedTargets.push({ ...row, qualificationDisposition: 'pursue' });
    else held.push({ candidateId: row.candidateId || row.id, reason: evaluation.code, disposition: evaluation.disposition });
  }
  return {
    ...prioritizationPayload,
    priorities: rankedTargets.length ? rankedTargets : [],
    rankedTargets,
    qualificationHeld: held,
  };
}

async function requalifyHistoricalCandidate(pool, {
  tenantId,
  candidateId,
  crm = {},
  missionId = null,
  programId = null,
} = {}) {
  if (!pool) return null;
  const row = {
    candidateId,
    prospectId: crm.prospect_id || crm.id,
    companyId: crm.company_id,
    name: crm.company_name || crm.name,
    vertical: crm.vertical,
    rationale: crm.acquisition_metadata?.targetingRationale,
    targetingRationale: crm.acquisition_metadata?.targetingRationale,
    targetingAlignment: crm.acquisition_metadata?.targetingAlignment,
    acquisition_metadata: crm.acquisition_metadata,
    evidence: crm.acquisition_metadata?.evidence,
  };
  const evaluation = evaluateFacilityBuyerCandidate(row, { allowHistoricalInvestigation: true });
  await persistDecision(pool, {
    tenantId: String(tenantId),
    candidateId,
    prospectId: row.prospectId,
    companyId: row.companyId,
    missionId,
    programId,
    disposition: evaluation.disposition,
    ...evaluation.record,
    disqualifiers: [...(evaluation.record.disqualifiers || []), ...(evaluation.code ? [evaluation.code] : [])],
  });
  return latestDecision(pool, { tenantId: String(tenantId), candidateId });
}

module.exports = {
  evaluateFacilityBuyerCandidate,
  applyFacilityBuyerQualification,
  requalifyHistoricalCandidate,
  hasSubstantiveBuyerEvidence,
  rationaleSupported,
};