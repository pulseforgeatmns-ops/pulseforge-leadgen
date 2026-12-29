'use strict';

const { persistDecision, buildRecord, latestDecision } = require('./acquisitionCandidateDecision');
const { checkScopedEvidence } = require('./paigeGovernancePolicy');
const { loadPaigeEvidenceAuthority } = require('./paigeEvidenceAuthority');

const BUYER_EVIDENCE_KINDS = new Set([
  'facility_operator',
  'outsourcing_signal',
  'purchasing_signal',
  'contract_renewal',
  'multi_site_operations',
  'verified_role',
]);

const BUYER_STATEMENT_RE = /outsourc|facilit|janitorial|cleaning contract|property manag|operations director|facilities director|maintenance director|RFP/i;

function asText(value) {
  return typeof value === 'string' ? value.trim() : '';
}

function dedupeEvidence(items = []) {
  const seen = new Set();
  const out = [];
  for (const item of items) {
    if (!item || typeof item !== 'object') continue;
    const statement = asText(item.statement || item.summary || item.label || item.text);
    const source = asText(item.source || item.sourceType || item.provider || item.origin);
    const observedAt = item.observedAt || item.observed_at || item.timestamp || null;
    const kind = asText(item.kind || item.type).toLowerCase();
    const subjectId = asText(item.candidateId || item.companyId || item.prospectId);
    if (!statement || !source) continue;
    const key = `${source.toLowerCase()}|${statement.toLowerCase()}|${subjectId}`;
    if (seen.has(key)) continue;
    seen.add(key);
    out.push({ id: asText(item.id) || null, statement, source, observedAt, kind, candidateId: subjectId || null,
      tenantId: asText(item.tenantId || item.tenant_id || item.provenance?.tenantId) || null,
      eventId: asText(item.eventId || item.event_id) || null,
      sourceUrl: asText(item.sourceUrl || item.source_url) || null });
  }
  return out;
}

function normalizedEvidenceRows(row = {}) {
  const out = [];
  const pushRow = (item) => {
    if (!item || typeof item !== 'object') return;
    const base = { ...item };
    if (row.candidateId && !base.candidateId) base.candidateId = row.candidateId;
    if (row.companyId && !base.companyId) base.companyId = row.companyId;
    if (row.prospectId && !base.prospectId) base.prospectId = row.prospectId;
    out.push(base);
  };
  for (const item of row.evidence || []) pushRow(item);
  for (const item of row.signals || []) pushRow(item);
  const meta = row.acquisition_metadata || row.metadata || {};
  for (const item of meta.evidence || []) pushRow(item);
  if (row.intelligenceBrief?.summary) {
    pushRow({
      statement: row.intelligenceBrief.summary,
      source: row.intelligenceBrief.source || 'scout_intelligence',
      kind: 'intelligence_brief',
      candidateId: row.candidateId,
      companyId: row.companyId,
    });
  }
  return dedupeEvidence(out);
}

function isSourcedBuyerEvidence(item = {}) {
  if (!item.source || !item.statement) return false;
  if (BUYER_EVIDENCE_KINDS.has(item.kind)) return true;
  if (item.kind === 'facility_buyer' && /google_places|places/i.test(item.source)) return false;
  return BUYER_STATEMENT_RE.test(item.statement);
}

function hasSubstantiveBuyerEvidence(evidence = []) {
  const sourced = evidence.filter((e) => e.source && e.statement);
  const buyerSourced = sourced.filter(isSourcedBuyerEvidence);
  return sourced.length >= 2 && buyerSourced.length >= 1;
}

function rationaleSupported(record = {}, evidence = []) {
  const rationale = asText(record.targetingRationale);
  if (!rationale) return false;
  const sourcedStatements = evidence.map((e) => asText(e.statement)).filter(Boolean);
  if (!sourcedStatements.length) return false;
  const lower = rationale.toLowerCase();
  return sourcedStatements.some((statement) => {
    const snippet = statement.slice(0, Math.min(24, statement.length)).toLowerCase();
    return snippet.length >= 8 && lower.includes(snippet);
  });
}

function evaluateFacilityBuyerCandidate(row = {}, context = {}) {
  const evidence = normalizedEvidenceRows(row);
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
    purchasingSignals: evidence.filter((e) => ['purchasing_signal', 'contract_renewal', 'outsourcing_signal'].includes(e.kind)),
    uncertainties: [],
    disqualifiers: [],
    commercialApproach: row.commercialApproach || 'relationship_and_quote',
    scoreFactors: row.scoreFactors || null,
    contactEvidence: row.contactEvidence || null,
  };

  if (context.tenantId) {
    const scope = checkScopedEvidence({ candidateId:row.candidateId || row.id, evidence }, { tenantId: context.tenantId,
      candidateId: row.candidateId || row.id, evidenceAuthority: context.evidenceAuthority,
      authoritativeEvents: context.authoritativeEvents,
      now: context.now });
    if (!scope.ok) {
      record.evidence = [];
      record.purchasingSignals = [];
      record.disqualifiers.push(scope.code);
      return { disposition: 'defer', eligible: false, code: scope.code, record };
    }
  }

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

  return { disposition: 'pursue', eligible: true, code: null, record };
}

async function applyFacilityBuyerQualification(prioritizationPayload, { mission, pool, programId = null } = {}) {
  const tenantId = String(mission?.tenantId || '');
  if (tenantId !== '10') return prioritizationPayload;
  const priorities = Array.isArray(prioritizationPayload.priorities) ? prioritizationPayload.priorities : [];
  const rankedTargets = [];
  const held = [];
  for (const row of priorities) {
    const authority = await loadPaigeEvidenceAuthority(pool, { tenantId,
      candidateId:row.candidateId || row.id, row:{ evidence:normalizedEvidenceRows(row) } });
    const evaluation = evaluateFacilityBuyerCandidate(row, { tenantId,
      ...authority, allowHistoricalInvestigation: true });
    if (mission?.structuredMission?.anchorV3 && evaluation.eligible) {
      const v3 = require('./anchorV3');
      const review = v3.reviewFor(mission, row.candidateId || row.id, row.prospectId, row.companyId);
      if (!review) {
        evaluation.eligible = false;
        evaluation.disposition = 'defer';
        evaluation.code = 'anchor_v3_review_required';
      } else {
        if (mission.crmPreparation) {
          const { bindEvidence } = require('./anchorV3CrmHandoff');
          const record = evaluation.record;
          record.evidence = await bindEvidence(pool, review, record.evidence);
          const byId = new Map(record.evidence.map(e => [e.id, e]));
          record.purchasingSignals = record.purchasingSignals.map(e => byId.get(e.id));
        }
        evaluation.record.facilityContext.anchorV3 = review;
      }
    }
    const saved = await persistDecision(pool, {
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
    if (mission?.structuredMission?.anchorV3 && !saved.persisted)
      throw Object.assign(Error('anchor_v3_decision_not_saved'), {code:'anchor_v3_decision_not_saved'});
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
  const authority = await loadPaigeEvidenceAuthority(pool, { tenantId:String(tenantId),
    candidateId, row:{ evidence:normalizedEvidenceRows(row) } });
  const evaluation = evaluateFacilityBuyerCandidate(row, { tenantId: String(tenantId),
    ...authority, allowHistoricalInvestigation: true });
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

async function canonicalQualificationForCandidate(pool, {
  tenantId, candidateId, crm, missionId = null, programId = null,
} = {}) {
  if (!pool || !candidateId || !crm) return { ok: false, code: 'qualification_identity_missing' };
  let decision = await latestDecision(pool, { tenantId, candidateId });
  // A recorded hold is final for this read. Missing decisions enter the
  // existing CRM-backed qualification evaluator; they are never presumed good.
  if (!decision) decision = await requalifyHistoricalCandidate(pool, { tenantId, candidateId, crm, missionId, programId });
  if (!decision) return { ok: false, code: 'qualification_record_missing' };
  const prospectId = String(crm.prospect_id || crm.id || '');
  const companyId = String(crm.company_id || '');
  if ((decision.prospect_id && String(decision.prospect_id) !== prospectId)
    || (decision.company_id && String(decision.company_id) !== companyId)) {
    return { ok: false, code: 'qualification_identity_mismatch', decision };
  }
  if (decision.disposition !== 'pursue') {
    return { ok: false, code: `disposition_${decision.disposition}`, decision };
  }
  const evidence = decision.record?.evidence || [];
  if (!hasSubstantiveBuyerEvidence(evidence)) {
    return { ok: false, code: 'insufficient_qualification_evidence', decision };
  }
  const { evaluateTargetingRationale } = require('../utils/targetingRationaleGate');
  const targeting = evaluateTargetingRationale({
    disposition: decision.disposition, record: decision.record,
    facilityType: decision.record?.facilityContext?.vertical,
    tenantId: String(tenantId), missionKind: 'facility_buyer',
  });
  return targeting.allowed
    ? { ok: true, decision }
    : { ok: false, code: targeting.code, decision };
}

module.exports = {
  evaluateFacilityBuyerCandidate,
  applyFacilityBuyerQualification,
  requalifyHistoricalCandidate,
  hasSubstantiveBuyerEvidence,
  rationaleSupported,
  isSourcedBuyerEvidence,
  normalizedEvidenceRows,
  canonicalQualificationForCandidate,
};
