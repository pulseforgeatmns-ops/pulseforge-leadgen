'use strict';

const { TRIGGER_CATEGORIES } = require('../config/anchorTriggerEventTargeting');
const { evidenceRecord } = require('./anchorTriggerEventQualification');
const { asText } = require('../packages/max/scoutAcquisition/Types');
const { fetchTriggerSourcePage, classifyFreshness } = require('./anchorTriggerEventSourcePage');

const CATEGORY_EVENT_PATTERNS = Object.freeze({
  [TRIGGER_CATEGORIES.opening_or_expansion]: /\b(new location|expansion|opening|grand opening|relocated|ribbon cutting)\b/i,
  [TRIGGER_CATEGORIES.regulatory_or_compliance]: /\b(inspection|violation|compliance|sanitation|remediation|order to correct)\b/i,
  [TRIGGER_CATEGORIES.construction_turnover_or_occupancy]: /\b(permit|renovation|tenant improvement|occupancy|construction completion|build-out)\b/i,
  [TRIGGER_CATEGORIES.hiring_shortage]: /\b(staffing shortage|unfilled|vacancy|vacancies|hiring surge|staffing gap)\b/i,
  [TRIGGER_CATEGORIES.active_purchasing_or_renewal]: /\b(rfp|solicitation|bid opportunity|contract renewal|procurement)\b/i,
});

const GENERIC_BUSINESS_ONLY = /\b(commercial cleaning|janitorial services|we clean offices)\b/i;

function extractOrganizationName(title = '', link = '') {
  const t = asText(title);
  if (!t) return asText(link).replace(/^https?:\/\//, '').split('/')[0];
  const parts = t.split(/\s[-|:|]\s/);
  return asText(parts[0]).slice(0, 160) || t.slice(0, 160);
}

function snippetFacts(hit = {}) {
  return [hit.title, hit.snippet].map(asText).filter(Boolean).map((line) => ({
    basis: 'search_result_snippet',
    text: line,
    verified: false,
  }));
}

function pageFacts(pageText = '', category) {
  const pattern = CATEGORY_EVENT_PATTERNS[category];
  if (!pattern || !pageText) return [];
  const sentences = pageText.split(/(?<=[.!?])\s+/).filter((s) => pattern.test(s));
  return sentences.slice(0, 5).map((text) => ({
    basis: 'source_page_excerpt',
    text: text.slice(0, 500),
    verified: true,
  }));
}

function categorySupportedByText(category, text) {
  const pattern = CATEGORY_EVENT_PATTERNS[category];
  if (!pattern) return false;
  return pattern.test(text);
}

function inferProcurementStatusFromPage(pageText = '') {
  const lower = pageText.toLowerCase();
  if (/\b(awarded|cancelled|canceled|closed|expired)\b/.test(lower)) return 'closed';
  if (/\b(open for bid|currently open|accepting bids|solicitation open|posted)\b/.test(lower)) return 'open';
  if (/\b(rfp|solicitation|bid)\b/.test(lower)) return 'unknown';
  return 'unknown';
}

function preScreenSerpHit(hit = {}, ctx = {}) {
  const category = ctx.triggerCategory;
  const city = asText(ctx.city);
  const link = asText(hit.link);
  const title = asText(hit.title);
  const snippet = asText(hit.snippet);
  if (!link) return { rejected: true, reason: 'missing_source_url' };
  const blob = `${title} ${snippet}`.toLowerCase();
  const orgName = extractOrganizationName(title, link);
  if (!orgName) return { rejected: true, reason: 'missing_organization_identity' };
  if (GENERIC_BUSINESS_ONLY.test(blob) && !categorySupportedByText(category, blob)) {
    return { rejected: true, reason: 'generic_business_description' };
  }
  if (!categorySupportedByText(category, blob)) {
    return { rejected: true, reason: 'trigger_event_not_supported_by_snippet' };
  }
  return {
    rejected: false,
    orgName,
    link,
    title,
    snippet,
    city,
    category,
    snippetFacts: snippetFacts(hit),
  };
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
    return { rejected: true, reason: `source_page_${page.status}`, sourceInvestigation: page };
  }

  const pageBlob = `${pre.title} ${page.pageText || ''}`.toLowerCase();
  if (!categorySupportedByText(pre.category, pageBlob)) {
    return { rejected: true, reason: 'trigger_event_not_supported_by_source_page', sourceInvestigation: page };
  }

  const facts = [
    ...pre.snippetFacts,
    ...pageFacts(page.pageText, pre.category),
  ];
  const pageOnlyFacts = facts.filter((f) => f.basis === 'source_page_excerpt').map((f) => f.text);
  if (!pageOnlyFacts.length) {
    return { rejected: true, reason: 'unsupported_inference_no_page_facts', sourceInvestigation: page };
  }

  const freshness = page.freshness?.status === 'fresh' || page.freshness?.status === 'unknown'
    ? page.freshness
    : classifyFreshness(page.freshness?.dates || [], ctx.freshness || {});
  if (freshness.status === 'stale') {
    return { rejected: true, reason: 'stale_event', sourceInvestigation: page, freshness };
  }
  if (freshness.status === 'ambiguous_date') {
    return { rejected: true, reason: 'ambiguous_event_date', sourceInvestigation: page, freshness };
  }

  // The city is the scheduled search query's geography, not a location read
  // from the source page. It is labelled as such so neither geographic
  // scheduling nor the evidence record presents it as a verified event location.
  const locationProvenance = {
    basis: 'search_query_geography',
    verified: false,
    searchCity: pre.city || null,
  };
  let opportunityStatus = null;
  let statusAuthority = null;
  let procurement = null;
  if (pre.category === TRIGGER_CATEGORIES.active_purchasing_or_renewal) {
    opportunityStatus = inferProcurementStatusFromPage(page.pageText);
    statusAuthority = 'source_page_excerpt';
    procurement = {
      officialUrl: page.finalUrl || pre.link,
      title: pre.title,
      status: opportunityStatus,
      statusAuthority,
      placeOfPerformance: pre.city ? `${pre.city}, NH` : null,
      placeOfPerformanceProvenance: locationProvenance,
    };
    if (opportunityStatus !== 'open') {
      return { rejected: true, reason: 'procurement_not_open_on_source_page', sourceInvestigation: page, procurement };
    }
  }

  const triggerEvidence = evidenceRecord({
    organizationName: pre.orgName,
    facilityLocation: pre.city ? `${pre.city}, NH` : null,
    locationProvenance,
    missingInformation: ['verified_event_location'],
    discoveryChannel: 'trigger_event_public_web',
    evidenceUrl: page.finalUrl || pre.link,
    evidenceSummary: pageOnlyFacts[0],
    eventDate: freshness.eventDate,
    publicationDate: freshness.publicationDate,
    observedAt: page.observedAt,
    opportunityStatus,
    primaryTriggerCategory: pre.category,
    observedFacts: pageOnlyFacts,
    derivedConclusions: [],
    procurement,
    sourceInvestigation: {
      status: page.status,
      httpStatus: page.httpStatus,
      finalUrl: page.finalUrl,
      freshness: freshness.status,
      evidenceAuthority: 'source_page_excerpt',
    },
  });

  if (pre.category === TRIGGER_CATEGORIES.hiring_shortage) {
    const pageText = page.pageText || '';
    const postingOnly = /\b(job posting|careers page|now hiring)\b/i.test(pageText)
      && !/\b(shortage|unfilled|vacancy|staffing gap)\b/i.test(pageText);
    if (postingOnly) {
      return { rejected: true, reason: 'generic_job_posting_insufficient', triggerEvidence, sourceInvestigation: page };
    }
  }

  let candidate = {
    name: pre.orgName,
    location: pre.city ? `${pre.city}, NH` : null,
    locationProvenance,
    vertical: ctx.vertical || 'managed_facilities',
    industry: ctx.vertical || 'managed_facilities',
    website: null,
    discoveryChannel: 'trigger_event_public_web',
    discoverySource: 'trigger_event_public_web',
    primaryTriggerCategory: pre.category,
    triggerEvidence,
    organizationKey: asText(hit.organizationKey || page.finalUrl || pre.orgName).toLowerCase(),
  };

  if (ctx.validateWithPlaces) {
    candidate = await validateIdentityWithPlaces(candidate, {
      placesProvider: ctx.placesProvider,
      city: pre.city,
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
  return { rejected: true, reason: 'source_page_investigation_required' };
}

module.exports = {
  CATEGORY_EVENT_PATTERNS,
  buildCandidateFromSerpHit,
  investigateSerpHit,
  preScreenSerpHit,
  extractOrganizationName,
};