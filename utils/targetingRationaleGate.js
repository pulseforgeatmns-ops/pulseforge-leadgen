'use strict';

const {
  hasSubstantiveBuyerEvidence,
  rationaleSupported,
} = require('../services/acquisitionFacilityBuyerQualification');

const MISCLASSIFIED_VERTICALS = Object.freeze([
  'commercial_office',
  'office_interiors',
  'interior_design',
  'furniture_dealer',
]);

function asText(value) {
  return typeof value === 'string' ? value.trim() : '';
}

function facilityBuyerRationaleFromRecord(record = {}) {
  const rationale = asText(record.targetingRationale);
  if (rationale) return { ok: true, rationale };
  const parts = [];
  if (asText(record.targetingAlignment?.summary)) parts.push(record.targetingAlignment.summary);
  const evidence = Array.isArray(record.evidence) ? record.evidence : [];
  for (const item of evidence) {
    const statement = asText(item.statement || item.summary || item.label);
    if (statement) parts.push(statement);
  }
  const combined = parts.join(' ').trim();
  if (combined) return { ok: true, rationale: combined };
  return { ok: false, rationale: null };
}

function evaluateTargetingRationale({
  disposition,
  record = {},
  facilityType = null,
  missionKind = 'facility_buyer',
  tenantId = null,
} = {}, company) {
  if (tenantId != null && String(tenantId) !== '10') {
    return { allowed: true, code: null, rationale: null };
  }
  if (missionKind !== 'facility_buyer') {
    return { allowed: true, code: null, rationale: null };
  }
  const vertical = asText(facilityType || record.facilityContext?.type || record.facilityContext?.vertical).toLowerCase();
  const buyerCheck = record.targetingAlignment?.facilityBuyer;
  const { ok, rationale } = facilityBuyerRationaleFromRecord(record);
  if (disposition === 'reject') {
    return { allowed: false, code: 'candidate_rejected', rationale };
  }
  if (buyerCheck === false) {
    return { allowed: false, code: 'not_facility_buyer', rationale };
  }
  if (!ok) {
    return { allowed: false, code: 'missing_targeting_rationale', rationale };
  }
  const evidence = Array.isArray(record.evidence) ? record.evidence : [];
  if (!hasSubstantiveBuyerEvidence(evidence, { company })) {
    return { allowed: false, code: 'insufficient_qualification_evidence', rationale };
  }
  if (!rationaleSupported({ targetingRationale: rationale }, evidence)) {
    return { allowed: false, code: 'rationale_unsupported', rationale };
  }
  if (vertical && MISCLASSIFIED_VERTICALS.includes(vertical) && buyerCheck !== true) {
    return { allowed: false, code: 'vertical_without_buyer_evidence', rationale };
  }
  if (disposition === 'investigate') {
    return { allowed: false, code: 'investigate_not_ready_for_outbound', rationale };
  }
  if (disposition && disposition !== 'pursue') {
    return { allowed: false, code: `disposition_${disposition}`, rationale };
  }
  return { allowed: true, code: null, rationale };
}

module.exports = {
  MISCLASSIFIED_VERTICALS,
  evaluateTargetingRationale,
  facilityBuyerRationaleFromRecord,
};