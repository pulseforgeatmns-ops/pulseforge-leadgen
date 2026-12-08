'use strict';

const { TRIGGER_CATEGORIES } = require('../config/anchorTriggerEventTargeting');
const { evidenceRecord } = require('./anchorTriggerEventQualification');
const { asText } = require('../packages/max/scoutAcquisition/Types');
const { fetchTriggerSourcePage } = require('./anchorTriggerEventSourcePage');

// Preliminary (snippet) screen only. It decides whether a result is worth a
// source-page fetch; it never establishes an event. Inflected forms are
// accepted ("inspections", "permits", "RFPs", "opens") because a plural or tense
// is not evidence of absence. Final qualification reads the source page only.
const CATEGORY_EVENT_PATTERNS = Object.freeze({
  [TRIGGER_CATEGORIES.opening_or_expansion]: /\b(new (?:location|facility|warehouse|plant|office|branch|dealership|campus)s?|expan(?:sion|sions|ds|ded|ding)|opened|opens|will open|to open|opening|grand opening|relocat(?:es|ed|ing|ion)|ribbon[- ]cutting)\b/i,
  [TRIGGER_CATEGORIES.regulatory_or_compliance]: /\b(inspections?|violations?|compliance|sanitation|remediation|cited for|citations?|ordered to correct|orders? to correct)\b/i,
  [TRIGGER_CATEGORIES.construction_turnover_or_occupancy]: /\b(permits?|renovations?|renovated|tenant improvements?|occupancy|completed|completion|will complete|build-?outs?)\b/i,
  [TRIGGER_CATEGORIES.hiring_shortage]: /\b(staffing shortages?|unfilled|vacanc(?:y|ies)|hiring surge|staffing gaps?)\b/i,
  [TRIGGER_CATEGORIES.active_purchasing_or_renewal]: /\b(rfps?|solicitations?|bids?|bid opportunit(?:y|ies)|contract renewals?|procurements?)\b/i,
});

const { canonicalBuyerKey, diagnoseTriggerEvent } = require('./anchorTriggerEventObservation');

const GENERIC_BUSINESS_ONLY = /\b(commercial cleaning|janitorial services|we clean offices)\b/i;

function categorySupportedByText(category, text) {
  const pattern = CATEGORY_EVENT_PATTERNS[category];
  if (!pattern) return false;
  return pattern.test(text);
}

function preScreenSerpHit(hit = {}, ctx = {}) {
  const category = ctx.triggerCategory;
  const link = asText(hit.link);
  const title = asText(hit.title);
  const snippet = asText(hit.snippet);
  if (!link) return { rejected: true, stage: 'preliminary_screening', reason: 'missing_source_url' };
  const blob = `${title} ${snippet}`.toLowerCase();
  if (GENERIC_BUSINESS_ONLY.test(blob) && !categorySupportedByText(category, blob)) {
    return { rejected: true, stage: 'preliminary_screening', reason: 'generic_business_description' };
  }
  if (!categorySupportedByText(category, blob)) {
    return { rejected: true, stage: 'preliminary_screening', reason: 'trigger_event_not_supported_by_snippet' };
  }
  return { rejected: false, link, category };
}

/**
 * Investigate a Serp organic hit: snippet pre-screen → retrieve source page → page-grounded evidence only.
 * Snippet text is never treated as independently verified source evidence.
 */
async function investigateSerpHit(hit = {}, ctx = {}) {
  const pre = preScreenSerpHit(hit, ctx);
  if (pre.rejected) return pre;

  const page = await fetchTriggerSourcePage(pre.link, { fetchPage: ctx.fetchPage });
  if (page.status !== 'retrieved') {
    return {
      rejected: true,
      stage: 'source_retrieval',
      reason: `source_page_${page.status}`,
      detail: page.reason || (page.httpStatus ? `http_${page.httpStatus}` : 'no_response'),
      sourceInvestigation: page,
    };
  }

  const { observation, reason: extractionReason } = diagnoseTriggerEvent(page.pageText, pre.category, ctx.freshness);
  if (!observation) {
    return {
      rejected: true,
      stage: 'evidence_extraction',
      reason: 'event_evidence_incomplete',
      detail: extractionReason,
      sourceInvestigation: page,
    };
  }
  const { organizationName, facilityLocation, eventDate, excerpt, purchasingStatus } = observation;
  const evidenceUrl = page.finalUrl || pre.link;
  const triggerEvidence = evidenceRecord({
    organizationName,
    facilityLocation,
    discoveryChannel: 'trigger_event_public_web',
    evidenceUrl,
    evidenceSummary: excerpt,
    eventDate,
    observedAt: page.observedAt,
    opportunityStatus: purchasingStatus,
    primaryTriggerCategory: pre.category,
    observedFacts: [excerpt],
    derivedConclusions: purchasingStatus ? [] : ['potential_commercial_cleaning_need'],
    sourceInvestigation: {
      status: page.status,
      httpStatus: page.httpStatus,
      finalUrl: page.finalUrl,
      freshness: 'fresh',
      evidenceAuthority: 'source_page_excerpt',
    },
  });

  let candidate = {
    name: organizationName,
    location: facilityLocation,
    vertical: ctx.vertical || 'managed_facilities',
    industry: ctx.vertical || 'managed_facilities',
    website: null,
    discoveryChannel: 'trigger_event_public_web',
    discoverySource: 'trigger_event_public_web',
    primaryTriggerCategory: pre.category,
    triggerEvidence,
    organizationKey: canonicalBuyerKey(organizationName),
  };

  if (ctx.validateWithPlaces) {
    candidate = await validateIdentityWithPlaces(candidate, {
      placesProvider: ctx.placesProvider,
      city: facilityLocation,
    });
  }
  return { rejected: false, candidate, sourceInvestigation: page };
}

async function validateIdentityWithPlaces(candidate, { placesProvider, city } = {}) {
  if (!placesProvider || typeof placesProvider.collectEvidence !== 'function') {
    return { ...candidate, identityValidation: 'places_unavailable' };
  }
  const evidenceRequest = {
    evidenceType: 'identity',
    businessName: candidate.name,
    geography: { cities: [asText(city).split(',')[0]], label: city },
    segment: candidate.vertical || 'managed_facilities',
  };
  try {
    const hits = await placesProvider.collectEvidence(evidenceRequest);
    const match = (hits || [])[0];
    if (!match) return { ...candidate, identityValidation: 'places_no_match' };
    return {
      ...candidate,
      placeId: match.placeId || match.place_id || null,
      address: match.address || candidate.location,
      website: match.website || candidate.website,
      identityValidation: 'places_matched',
    };
  } catch {
    return { ...candidate, identityValidation: 'places_error' };
  }
}

/** @deprecated use investigateSerpHit — kept for unit tests of pre-screen only */
function buildCandidateFromSerpHit(hit, ctx) {
  const pre = preScreenSerpHit(hit, ctx);
  if (pre.rejected) return pre;
  return { rejected: true, stage: 'preliminary_screening', reason: 'source_page_investigation_required' };
}

module.exports = {
  CATEGORY_EVENT_PATTERNS,
  buildCandidateFromSerpHit,
  investigateSerpHit,
  preScreenSerpHit,
};
