'use strict';

const { TRIGGER_CATEGORIES, EXCLUDED_SEGMENTS } = require('../config/anchorTriggerEventTargeting');
const { normalizeVertical } = require('../utils/normalize');
const { canonicalBuyerKey, exactServiceLocation, observeTriggerEvent } = require('./anchorTriggerEventObservation');

const PROCUREMENT_CLOSED = new Set(['awarded', 'cancelled', 'closed', 'expired']);
// Qualification owns admission authority. Keep this explicit gate aligned with
// Scout's descriptive role contract without importing the research package.
const BUYER_ROLES = new Set(['facility_owner_or_operator', 'tenant_or_occupant']);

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
    actorRole: text(input.actorRole),
    purchasingResponsibility: input.purchasingResponsibility || null,
  };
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
  if (inv.finalUrl !== evidence.evidenceUrl) return { ok: false, reason: 'source_page_url_mismatch' };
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

function qualifiesActivePurchasing(evidence = {}) {
  const status = text(evidence.opportunityStatus || evidence.procurement?.status).toLowerCase();
  if (status && PROCUREMENT_CLOSED.has(status)) {
    return { qualified: false, reason: 'procurement_closed' };
  }
  if (status === 'conflicting') {
    return { qualified: false, reason: 'procurement_status_conflicting' };
  }
  if (evidence.discoveryChannel !== 'government_procurement') {
    return { qualified: false, reason: 'missing_purchasing_evidence' };
  }
  if (!status || status === 'unknown') {
    return { qualified: false, reason: 'procurement_status_unknown' };
  }
  const proc = evidence.procurement;
  const authority = text(proc?.statusAuthority).toLowerCase();
  if (['open', 'active', 'posted'].includes(status) && status === proc?.status
    && proc.solicitationId && authority === 'verified') {
    return { qualified: true, reason: null };
  }
  return { qualified: false, reason: 'procurement_status_unverified' };
}

function qualifiesByCategory(category, evidence = {}) {
  if (!hasSourceAttribution(evidence)) return { qualified: false, reason: 'missing_source_url' };
  if (evidence.discoveryChannel === 'government_procurement') {
    const gate = qualifiesActivePurchasing(evidence);
    if (!gate.qualified) return gate;
    const proc = evidence.procurement;
    const deadline = typeof proc.submissionDeadline === 'string' ? Date.parse(proc.submissionDeadline) : NaN;
    const today = Date.parse(new Date().toISOString().slice(0, 10));
    if (category !== TRIGGER_CATEGORIES.active_purchasing_or_renewal
      || proc.officialUrl !== evidence.evidenceUrl || !proc.issuingOrganization || !/\b(?:janitorial|custodial|commercial cleaning)\b/i.test(proc.title)
      || !Number.isFinite(deadline) || deadline < today) {
      return { qualified: false, reason: 'procurement_buyer_scope_or_deadline_unverified' };
    }
    return gate;
  }
  const pageGate = sourcePageEvidenceSufficient(evidence);
  if (!pageGate.ok) return { qualified: false, reason: pageGate.reason };
  const fresh = freshnessAcceptable(evidence);
  if (!fresh.ok) return { qualified: false, reason: fresh.reason };
  const observation = evidence.observedFacts.map(fact => observeTriggerEvent(fact, category))
    .find(row => row && row.organizationName === evidence.organizationName
      && row.facilityLocation === evidence.facilityLocation && row.eventDate === evidence.eventDate);
  if (!observation) return { qualified: false, reason: 'event_evidence_incomplete' };
  return { qualified: true, reason: null };
}

function qualifyTriggerEventCandidate(candidate = {}, context = {}) {
  const targeting = context.targeting;
  const cities = targeting?.geography?.cities || context.missionCities || [];
  const vertical = normalizeVertical(candidate.vertical || candidate.industry || '');
  if (classifyExcludedSegment(vertical)) {
    return { qualified: false, reason: 'excluded_segment', vertical };
  }
  const evidence = evidenceRecord({
    ...candidate,
    ...candidate.triggerEvidence,
    missionRevisionProvenance: context.missionRevisionId || null,
  });
  if (evidence.actorRole && !BUYER_ROLES.has(evidence.actorRole)) {
    return { qualified: false, reason: 'actor_role_not_buyer', evidence };
  }
  const category = text(candidate.primaryTriggerCategory || evidence.primaryTriggerCategory);
  if (!category || !Object.values(TRIGGER_CATEGORIES).includes(category)) {
    return { qualified: false, reason: 'missing_primary_trigger_category', evidence };
  }
  const gate = qualifiesByCategory(category, evidence);
  if (!gate.qualified) {
    return { qualified: false, reason: gate.reason, evidence };
  }
  const buyer = evidence.discoveryChannel === 'government_procurement'
    ? evidence.procurement?.issuingOrganization : evidence.organizationName;
  const organizationKey = canonicalBuyerKey(buyer);
  if (!organizationKey) {
    return { qualified: false, reason: 'missing_organization_identity', evidence };
  }
  const location = evidence.discoveryChannel === 'government_procurement'
    ? evidence.procurement?.placeOfPerformance : evidence.facilityLocation;
  if (!exactServiceLocation(location, cities.length ? cities : undefined)) {
    return { qualified: false, reason: 'out_of_territory', location, evidence };
  }
  return {
    qualified: true,
    organizationKey,
    primaryTriggerCategory: category,
    evidence,
  };
}

module.exports = {
  evidenceRecord,
  qualifyTriggerEventCandidate,
  qualifiesByCategory,
  qualifiesActivePurchasing,
  classifyExcludedSegment,
  sourcePageEvidenceSufficient,
  hasSourceAttribution,
  freshnessAcceptable,
};
