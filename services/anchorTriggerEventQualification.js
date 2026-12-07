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
    sourceInvestigation: input.sourceInvestigation || null,
    // Descriptive only (where facilityLocation came from); no decision reads it.
    locationProvenance: input.locationProvenance || null,
  };
}

function hasOrganizationIdentity(evidence = {}, candidate = {}) {
  return Boolean(text(evidence.organizationName || candidate.name || candidate.company_name));
}

function hasSourceAttribution(evidence = {}) {
  return Boolean(text(evidence.evidenceUrl));
}

function sourcePageEvidenceSufficient(evidence = {}) {
  const inv = evidence.sourceInvestigation;
  if (!inv || inv.status !== 'retrieved') return { ok: false, reason: 'source_page_not_retrieved' };
  if (inv.evidenceAuthority !== 'source_page_excerpt') {
    return { ok: false, reason: 'snippet_only_evidence_not_verified' };
  }
  const facts = Array.isArray(evidence.observedFacts) ? evidence.observedFacts : [];
  if (!facts.length) return { ok: false, reason: 'missing_observed_page_facts' };
  return { ok: true, reason: null };
}

function freshnessAcceptable(evidence = {}) {
  const inv = evidence.sourceInvestigation || {};
  if (inv.freshness === 'stale') return { ok: false, reason: 'stale_event' };
  if (inv.freshness === 'ambiguous_date') return { ok: false, reason: 'ambiguous_event_date' };
  if (evidence.eventDate === 'fabricated') return { ok: false, reason: 'fabricated_date' };
  return { ok: true, reason: null };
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
  const authority = text(evidence.procurement?.statusAuthority).toLowerCase();
  if (procurementLane) {
    if (evidence.discoveryChannel === 'government_procurement' || text(evidence.discoveryChannel) === 'government_procurement') {
      if (!status || status === 'unknown') {
        return { qualified: false, reason: 'procurement_status_unknown' };
      }
      if (['open', 'active', 'posted'].includes(status)
        && evidence.procurement?.solicitationId
        && authority === 'verified') {
        return { qualified: true, reason: null };
      }
      return { qualified: false, reason: 'procurement_status_unverified' };
    }
    const pageGate = sourcePageEvidenceSufficient(evidence);
    if (!pageGate.ok) return { qualified: false, reason: pageGate.reason };
    if (status !== 'open') return { qualified: false, reason: 'procurement_status_unknown' };
    if (authority !== 'source_page_excerpt') return { qualified: false, reason: 'procurement_status_unverified' };
    return { qualified: true, reason: null };
  }
  return { qualified: false, reason: 'missing_purchasing_evidence' };
}

function qualifiesByCategory(category, evidence = {}) {
  switch (category) {
    case TRIGGER_CATEGORIES.hiring_shortage: {
      if (!hasSourceAttribution(evidence)) return { qualified: false, reason: 'missing_source_url' };
      const pageGate = sourcePageEvidenceSufficient(evidence);
      if (!pageGate.ok) return { qualified: false, reason: pageGate.reason };
      const fresh = freshnessAcceptable(evidence);
      if (!fresh.ok) return { qualified: false, reason: fresh.reason };
      return qualifiesHiringShortage(evidence);
    }
    case TRIGGER_CATEGORIES.active_purchasing_or_renewal:
      return qualifiesActivePurchasing(evidence);
    default:
      break;
  }
  if (!hasSourceAttribution(evidence)) return { qualified: false, reason: 'missing_source_url' };
  const pageGate = sourcePageEvidenceSufficient(evidence);
  if (!pageGate.ok) return { qualified: false, reason: pageGate.reason };
  const fresh = freshnessAcceptable(evidence);
  if (!fresh.ok) return { qualified: false, reason: fresh.reason };
  if ((evidence.derivedConclusions || []).some((line) => /\b(opportunity|intent|likely buyer)\b/i.test(String(line)))) {
    return { qualified: false, reason: 'unsupported_commercial_inference' };
  }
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
  if (!hasOrganizationIdentity(evidence, candidate)) {
    return { qualified: false, reason: 'missing_organization_identity', evidence };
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
  sourcePageEvidenceSufficient,
  hasOrganizationIdentity,
  hasSourceAttribution,
  freshnessAcceptable,
};