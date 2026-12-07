'use strict';

const { TRIGGER_CATEGORIES } = require('../config/anchorTriggerEventTargeting');
const { evidenceRecord } = require('./anchorTriggerEventQualification');
const { asText } = require('../packages/max/scoutAcquisition/Types');

const CATEGORY_EVENT_PATTERNS = Object.freeze({
  [TRIGGER_CATEGORIES.opening_or_expansion]: /\b(new location|expansion|opening|grand opening|relocated|ribbon cutting)\b/i,
  [TRIGGER_CATEGORIES.regulatory_or_compliance]: /\b(inspection|violation|compliance|sanitation|remediation|order to correct)\b/i,
  [TRIGGER_CATEGORIES.construction_turnover_or_occupancy]: /\b(permit|renovation|tenant improvement|occupancy|construction completion|build-out)\b/i,
  [TRIGGER_CATEGORIES.hiring_shortage]: /\b(staffing shortage|unfilled|vacancy|vacancies|hiring surge|now hiring)\b/i,
  [TRIGGER_CATEGORIES.active_purchasing_or_renewal]: /\b(rfp|solicitation|bid opportunity|contract renewal|procurement)\b/i,
});

const GENERIC_BUSINESS_ONLY = /\b(commercial cleaning|janitorial services|we clean offices)\b/i;

function extractOrganizationName(title = '', link = '') {
  const t = asText(title);
  if (!t) return asText(link).replace(/^https?:\/\//, '').split('/')[0];
  const parts = t.split(/\s[-|:|]\s/);
  return asText(parts[0]).slice(0, 160) || t.slice(0, 160);
}

function observedFactsFromHit(hit = {}) {
  const facts = [];
  if (hit.title) facts.push(asText(hit.title));
  if (hit.snippet) facts.push(asText(hit.snippet));
  return facts.filter(Boolean);
}

function categorySupportedByText(category, text) {
  const pattern = CATEGORY_EVENT_PATTERNS[category];
  if (!pattern) return false;
  return pattern.test(text);
}

function inferOpportunityStatus(category, text) {
  if (category === TRIGGER_CATEGORIES.active_purchasing_or_renewal) {
    if (/\b(awarded|cancelled|closed|expired)\b/i.test(text)) return 'closed';
    if (/\b(open|active|posted|accepting bids)\b/i.test(text)) return 'open';
    return 'unknown';
  }
  return null;
}

/**
 * Turn a Serp organic hit into a trigger candidate shell. Does not assert procurement verification
 * from snippets alone — purchasing lane marks statusAuthority search_snippet until page evidence exists.
 */
function buildCandidateFromSerpHit(hit = {}, ctx = {}) {
  const category = ctx.triggerCategory;
  const city = asText(ctx.city);
  const link = asText(hit.link);
  const title = asText(hit.title);
  const snippet = asText(hit.snippet);
  const blob = `${title} ${snippet}`.toLowerCase();
  const orgName = extractOrganizationName(title, link);
  const location = city ? `${city}, NH` : null;

  if (GENERIC_BUSINESS_ONLY.test(blob) && !categorySupportedByText(category, blob)) {
    return { rejected: true, reason: 'generic_business_description' };
  }
  if (!categorySupportedByText(category, blob)) {
    return { rejected: true, reason: 'trigger_event_not_supported_by_source_text' };
  }

  const opportunityStatus = inferOpportunityStatus(category, blob);
  const observedFacts = observedFactsFromHit(hit);
  const triggerEvidence = evidenceRecord({
    organizationName: orgName,
    facilityLocation: location,
    discoveryChannel: 'trigger_event_public_web',
    evidenceUrl: link,
    evidenceSummary: title || snippet,
    eventDate: hit.eventDate || null,
    publicationDate: hit.publicationDate || null,
    observedAt: hit.observedAt || new Date().toISOString(),
    opportunityStatus,
    primaryTriggerCategory: category,
    observedFacts,
    derivedConclusions: [],
    procurement: category === TRIGGER_CATEGORIES.active_purchasing_or_renewal
      ? {
        officialUrl: link,
        title,
        status: opportunityStatus || 'unknown',
        statusAuthority: 'search_snippet',
        placeOfPerformance: location,
      }
      : null,
  });

  if (category === TRIGGER_CATEGORIES.hiring_shortage) {
    const postingOnly = /\b(job posting|careers page|now hiring)\b/i.test(blob)
      && !/\b(shortage|unfilled|vacancy|staffing gap)\b/i.test(blob);
    if (postingOnly) {
      return { rejected: true, reason: 'generic_job_posting_insufficient', triggerEvidence };
    }
  }

  return {
    rejected: false,
    candidate: {
      name: orgName,
      location,
      vertical: ctx.vertical || 'managed_facilities',
      industry: ctx.vertical || 'managed_facilities',
      website: null,
      discoveryChannel: 'trigger_event_public_web',
      discoverySource: 'trigger_event_public_web',
      primaryTriggerCategory: category,
      triggerEvidence,
      organizationKey: asText(hit.organizationKey || link || orgName).toLowerCase(),
    },
  };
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
    const hit = (hits || [])[0];
    if (!hit) return { ...candidate, identityValidation: 'places_no_match' };
    return {
      ...candidate,
      placeId: hit.placeId || hit.place_id || null,
      address: hit.address || candidate.location,
      website: hit.website || candidate.website,
      identityValidation: 'places_matched',
    };
  } catch {
    return { ...candidate, identityValidation: 'places_error' };
  }
}

async function investigateSerpHit(hit, ctx = {}) {
  const built = buildCandidateFromSerpHit(hit, ctx);
  if (built.rejected) return built;
  let candidate = built.candidate;
  if (ctx.validateWithPlaces) {
    candidate = await validateIdentityWithPlaces(candidate, {
      placesProvider: ctx.placesProvider,
      city: ctx.city,
    });
  }
  return { rejected: false, candidate };
}

module.exports = {
  CATEGORY_EVENT_PATTERNS,
  buildCandidateFromSerpHit,
  investigateSerpHit,
  extractOrganizationName,
};