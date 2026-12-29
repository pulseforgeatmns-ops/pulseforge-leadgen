'use strict';
const axios = require('axios');
const { crawlWebsite, normalizeDomain, resolveEnrichmentDomain, CRAWL_PURPOSE } = require('../utils/websiteEnrichmentCrawl');
const { isLocationInMissionGeography, resolveMissionAllowedCities } = require('../utils/missionGeography');
const { evaluateReplenishmentAdmission, isFounderLedSmallBusinessMission } = require('../utils/replenishmentVertical');
const { isSmallBusinessOwnerSegment } = require('../utils/canonicalBusinessTaxonomy');
const BUSINESS_EVIDENCE_VERSION = 'scout-website-business-evidence-v2';

// Only known transient failures may authorize a later bounded retry. Provider
// prose, URLs and exception messages never become durable outcome reasons.
function responseFailure(response, requestedUrl, domain) {
  if (normalizeDomain(response?.url || requestedUrl) !== domain) return { reason: 'offsite_redirect', retryable: false };
  const status = response?.status;
  if ([408, 425, 429].includes(status) || (Number.isInteger(status) && status >= 500 && status <= 599)) {
    return { reason: 'transient_http_failure', retryable: true };
  }
  if ([401, 403].includes(status)) return { reason: 'http_access_denied', retryable: false };
  if ([404, 410].includes(status)) return { reason: 'http_not_found', retryable: false };
  if (response?.ok === false || (status != null && status >= 400)) return { reason: 'http_failure', retryable: false };
  if (!/html|text/i.test(String(response?.text ?? '').slice(0, 300))) return { reason: 'invalid_page_content', retryable: false };
  return null;
}
function exceptionFailure(error) {
  if (error?.name === 'AbortError' || ['ETIMEDOUT', 'ECONNABORTED'].includes(error?.code)) {
    return { reason: 'fetch_timeout', retryable: true };
  }
  if (['ECONNRESET', 'ECONNREFUSED', 'EAI_AGAIN', 'ENETUNREACH', 'EHOSTUNREACH'].includes(error?.code)) {
    return { reason: 'transient_network_failure', retryable: true };
  }
  return { reason: 'unknown_fetch_failure', retryable: false };
}

function crawlDiagnostics({ fetchCounts, pages, errors, failures }) {
  const failedReasons = [];
  const seen = new Set();
  for (const item of failures) {
    if (!item?.reason || seen.has(item.reason)) continue;
    seen.add(item.reason);
    failedReasons.push(item.reason);
  }
  return {
    attempts: fetchCounts.size,
    successfulPages: pages.length,
    failedPages: errors.length,
    partial: pages.length > 0 && errors.length > 0,
    ...(failedReasons.length ? { failedReasons } : {}),
  };
}

// Observe official-site business facts only for local, otherwise unresolved
// candidates. Search wording is never accepted as business or location evidence.
// reportOutcome:true returns { outcome, result, reason, crawl }, with retryable
// only for fetch_failed. It never schedules retries. A caller must bound them;
// no_evidence, ineligible and retryable:false must await a changed dependency.
//
// Crawl completeness is diagnostic only. Affirmative evidence on a successfully
// fetched official-site page is evaluated even when an unrelated auxiliary path
// 404s or otherwise fails. Lack of evidence is not evidence of disqualification.
async function acquireBusinessEvidence(candidate, context, { fetchPage, reportOutcome = false, retainUnclassified = false } = {}) {
  let crawl = { attempts: 0, successfulPages: 0, failedPages: 0, partial: false };
  const finish = (outcome, result = null, reason = 'no_supported_business_evidence', extra = {}) =>
    reportOutcome === true ? { outcome, result, reason, crawl, ...extra } : result;
  const domain = resolveEnrichmentDomain({ domain: candidate.domain, website: candidate.website });
  const allowedCities = resolveMissionAllowedCities(context);
  if (!domain) return finish('ineligible', null, 'no_official_domain');
  if (!allowedCities.length) return finish('ineligible', null, 'missing_allowed_cities');
  if (!isLocationInMissionGeography({
    location: candidate.location || candidate.address, city: candidate.city, allowedCities,
  })) return finish('ineligible', null, 'outside_mission_geography');
  const fetcher = fetchPage || (async url => {
    const response = await axios.get(url, { timeout: 5000, maxContentLength: 1500000,
      maxRedirects: 3, headers: { 'User-Agent': 'Mozilla/5.0' }, validateStatus: () => true });
    return { ok: response.status === 200, status: response.status, text: response.data,
      url: response.request?.res?.responseURL || url };
  });
  const failures = [];
  const observedFetcher = async url => {
    try {
      const response = await fetcher(url);
      const failure = responseFailure(response, url, domain);
      if (failure) failures.push(failure);
      return response;
    } catch (error) {
      failures.push(exceptionFailure(error));
      throw error;
    }
  };
  const { pages, errors, fetchCounts } = await crawlWebsite(domain, observedFetcher, {
    maxSuccessfulPages: 3,
    maxRequests: 6,
    purpose: CRAWL_PURPOSE.BUSINESS_CLASSIFICATION,
  });
  crawl = crawlDiagnostics({ fetchCounts, pages, errors, failures });

  // No usable official-site page: preserve transient retry only when every
  // attempt failed before any page could be evaluated.
  if (pages.length === 0) {
    if (reportOutcome === true && (errors.length || failures.length)) {
      const failure = failures.find(item => !item.retryable) || failures[0]
        || { reason: 'unknown_fetch_failure', retryable: false };
      return finish('fetch_failed', null, failure.reason, { retryable: failure.retryable });
    }
    return finish('no_evidence');
  }

  const smallBusinessEvidenceEnabled = process.env.SCOUT_DURABLE_CANDIDATES_ENABLED === 'true'
    && ['string', 'number'].includes(typeof context.tenantId) && ['10', '13'].includes(String(context.tenantId));
  if (smallBusinessEvidenceEnabled && (isFounderLedSmallBusinessMission(context)
    || isSmallBusinessOwnerSegment(context.missionSegment || context.segment))) {
    const observations = require('../utils/websiteSmallBusinessEvidence').extractSmallBusinessEvidence(pages, domain, context, candidate);
    crawl = {
      ...crawl,
      observationsExtracted: Array.isArray(observations) ? observations.length : 0,
      classificationAttempted: Boolean(observations?.length),
    };
    if (!observations) return finish('no_evidence');
    const { classificationObservations, ...original } = candidate;
    // Preserve every original observation and flattened descriptive fact. Do not
    // revive flattened query labels after their provenance has been separated.
    const { industry, vertical, segment, category, ...descriptive } = original;
    const prior = classificationObservations?.length ? [...classificationObservations, descriptive] : [original];
    const observed = { ...candidate, description: observations[0].quote,
      classificationObservations: [...prior, ...observations.map(item => ({
        description: item.quote, vertical: item.vertical, discoverySource: 'company_website',
      }))] };
    const admission = evaluateReplenishmentAdmission(observed, context);
    if (!admission.admitted) {
      return finish('no_evidence', null, 'no_supported_business_evidence', { classificationAdmitted: false });
    }
    return finish('evidence', { candidate: observed, admission, evidence: { source: 'company_website',
      source_url: observations[0].source_url, observed_at: new Date().toISOString(),
      quote: observations[0].quote, vertical: admission.vertical, observations } }, 'supported_business_evidence',
    { classificationAdmitted: true });
  }

  // Mission-compatible facilities / general path: gather first-party descriptive
  // observations only. The canonical replenishment classifier decides vertical.
  const observations = require('../utils/websiteFirstPartyBusinessEvidence')
    .extractFirstPartyBusinessObservations(pages, domain);
  crawl = {
    ...crawl,
    observationsExtracted: Array.isArray(observations) ? observations.length : 0,
    classificationAttempted: Boolean(observations?.length),
  };
  if (!observations) return finish('no_evidence');

  const { classificationObservations, ...original } = candidate;
  const { industry, vertical, segment, category, ...descriptive } = original;
  const prior = classificationObservations?.length ? [...classificationObservations, descriptive] : [original];
  const observedAt = new Date().toISOString();
  const observed = {
    ...candidate,
    description: observations[0].quote,
    classificationObservations: [
      ...prior,
      ...observations.map(item => ({
        description: item.quote,
        discoverySource: 'company_website',
        source_url: item.source_url,
        observed_at: observedAt,
      })),
    ],
  };
  const admission = evaluateReplenishmentAdmission(observed, context);
  if (!admission.admitted) {
    // Preserve one already collected official observation for local ticket
    // review. It is not an affirmative result and cannot authorize admission.
    const keep = reportOutcome && retainUnclassified && String(context.tenantId)==='10'
      && admission.reason === 'unclassifiable_vertical' && observations[0]?.quote;
    return finish('no_evidence', null, 'no_supported_business_evidence', {
      classificationAdmitted: false,
      ...(keep ? { durableCrawl: { source: 'company_website', source_url: observations[0].source_url,
        observed_at: observedAt, quote: observations[0].quote, vertical: null } } : {}),
    });
  }
  return finish('evidence', {
    candidate: observed,
    admission,
    evidence: {
      source: 'company_website',
      source_url: observations[0].source_url,
      observed_at: observedAt,
      quote: observations[0].quote,
      vertical: admission.vertical,
      observations,
    },
  }, 'supported_business_evidence', { classificationAdmitted: true });
}

async function acquireAdmissionWebsiteEvidence(candidate, context, options = {}) {
  const admissionEvidenceRoute = context.facilityResearchRecovery === true ? 'facility_buyer' : 'business';
  const route = async () => {
    if (context.facilityResearchRecovery === true) {
      return require('./scoutFacilityBuyerEvidenceCompletion')
        .acquireFacilityResearchAdmissionEvidence(candidate, context, options);
    }
    return acquireBusinessEvidence(candidate, context, options);
  };
  const result = await route();
  if (options.reportOutcome === true && result && typeof result === 'object') {
    return { ...result, admissionEvidenceRoute };
  }
  return result;
}

module.exports = {
  acquireBusinessEvidence,
  acquireAdmissionWebsiteEvidence,
  BUSINESS_EVIDENCE_VERSION,
};
