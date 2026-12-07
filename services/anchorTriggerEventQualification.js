'use strict';

const { TRIGGER_CATEGORIES, EXCLUDED_SEGMENTS } = require('../config/anchorTriggerEventTargeting');
const { normalizeVertical } = require('../utils/normalize');
const { isLocationInMissionGeography } = require('../utils/missionGeography');

const PROCUREMENT_CLOSED = new Set(['awarded', 'cancelled', 'closed', 'expired']);

function text(value) {
  return value == null ? '' : String(value).trim();
}

function evidenceRecord(input = {}) {
  return {
    organizationName: text(input.organizationName || input.name),
    facilityLocation: text(input.facilityLocation || input.location),
    vertical: normalizeVertical(input.vertical || input.industry || ''),
    primaryTriggerCategory: input.primaryTriggerCategory || null,
    secondaryTriggerCategories: Array.isArray(input.secondaryTriggerCategories)
      ? input.secondaryTriggerCategories.filter(Boolean) : [],
    discoveryChannel: text(input.discoveryChannel || input.source),
    evidenceUrl: text(input.evidenceUrl || input.url),
    evidenceSummary: text(input.evidenceSummary || input.summary),
    eventDate: input.eventDate === undefined ? null : input.eventDate,
    publicationDate: input.publicationDate === undefined ? null : input.publicationDate,
    observedAt: input.observedAt || input.researchObservationTimestamp || null,
    triggerConfidence: input.triggerConfidence || null,
    opportunityStatus: text(input.opportunityStatus || input.status),
    serviceFitEstimate: input.serviceFitEstimate || null,
    qualificationStatus: input.qualificationStatus || 'pending',
    missingInformation: Array.isArray(input.missingInformation) ? input.missingInformation : [],
    missionRevisionProvenance: input.missionRevisionProvenance || null,
    observedFacts: Array.isArray(input.observedFacts) ? input.observedFacts : [],
    derivedConclusions: Array.isArray(input.derivedConclusions) ? input.derivedConclusions : [],
    procurement: input.procurement || null,
  };
}

function classifyExcludedSegment(vertical) {
  const key = normalizeVertical(vertical || '');
  return EXCLUDED_SEGMENTS.includes(key);
}

function qualifiesHiringShortage(evidence = {}) {
  const facts = [...(evidence.observedFacts || []), text(evidence.evidenceSummary)];
  const postingOnly = facts.some(f => /\bjob posting\b/i.test(f))
    && !facts.some(f => /\b(shortage|unfilled|vacancy|vacancies|staffing gap)\b/i.test(f));
  if (postingOnly && !(evidence.supportingSignals || []).length) {
    return { qualified: false, reason: 'generic_job_posting_insufficient' };
  }
  return { qualified: true, reason: null };
}

function qualifiesActivePurchasing(evidence = {}) {
  const status = text(evidence.opportunityStatus || evidence.procurement?.status).toLowerCase();
  if (status && PROCUREMENT_CLOSED.has(status)) {
    return { qualified: false, reason: 'procurement_closed' };
  }
  if (status === 'conflicting') {
    return { qualified: false, reason: 'procurement_status_conflicting' };
  }
  const procurementLane = evidence.discoveryChannel === 'government_procurement'
    || text(evidence.discoveryChannel) === 'government_procurement'
    || evidence.procurement != null;
  if (procurementLane) {
    if (!status || status === 'unknown') {
      return { qualified: false, reason: 'procurement_status_unknown' };
    }
    const authority = text(evidence.procurement?.statusAuthority).toLowerCase();
    if (['open', 'active', 'posted'].includes(status)
      && evidence.procurement?.solicitationId
      && authority === 'verified') {
      return { qualified: true, reason: null };
    }
    if (['open', 'active', 'posted'].includes(status) && authority !== 'verified') {
      return { qualified: false, reason: 'procurement_status_unverified' };
    }
    return { qualified: false, reason: 'missing_purchasing_evidence' };
  }
  if (evidence.procurement?.solicitationId && status === 'open') return { qualified: true, reason: null };
  const summary = text(evidence.evidenceSummary);
  if (/\b(rfp|solicitation|vendor solicit|contract renew|cleaning proposal)\b/i.test(summary)) {
    return { qualified: true, reason: null };
  }
  return { qualified: false, reason: 'missing_purchasing_evidence' };
}

function qualifiesByCategory(category, evidence = {}) {
  switch (category) {
    case TRIGGER_CATEGORIES.hiring_shortage:
      return qualifiesHiringShortage(evidence);
    case TRIGGER_CATEGORIES.active_purchasing_or_renewal:
      return qualifiesActivePurchasing(evidence);
    default:
      break;
  }
  if (!text(evidence.evidenceUrl) && !text(evidence.evidenceSummary)) {
    return { qualified: false, reason: 'missing_evidence' };
  }
  if (evidence.eventDate === 'fabricated') return { qualified: false, reason: 'fabricated_date' };
  return { qualified: true, reason: null };
}

function qualifyTriggerEventCandidate(candidate = {}, context = {}) {
  const targeting = context.targeting;
  const cities = targeting?.geography?.cities || context.missionCities || [];
  const vertical = normalizeVertical(candidate.vertical || candidate.industry || '');
  if (classifyExcludedSegment(vertical)) {
    return { qualified: false, reason: 'excluded_segment', vertical };
  }
  const location = text(candidate.location || candidate.address);
  if (cities.length && location && !isLocationInMissionGeography({ location, allowedCities: cities })) {
    return { qualified: false, reason: 'out_of_territory', location };
  }
  const evidence = evidenceRecord({
    ...candidate,
    ...candidate.triggerEvidence,
    organizationName: candidate.name || candidate.company_name,
    missionRevisionProvenance: context.missionRevisionId || null,
  });
  const category = text(candidate.primaryTriggerCategory || evidence.primaryTriggerCategory);
  if (!category || !Object.values(TRIGGER_CATEGORIES).includes(category)) {
    return { qualified: false, reason: 'missing_primary_trigger_category', evidence };
  }
  const gate = qualifiesByCategory(category, evidence);
  if (!gate.qualified) {
    return { qualified: false, reason: gate.reason, evidence };
  }
  return {
    qualified: true,
    organizationKey: text(candidate.organizationKey || candidate.domain || candidate.website || candidate.name).toLowerCase(),
    primaryTriggerCategory: category,
    evidence,
  };
}

module.exports = {
  evidenceRecord,
  qualifyTriggerEventCandidate,
  qualifiesByCategory,
  qualifiesHiringShortage,
  qualifiesActivePurchasing,
  classifyExcludedSegment,
};