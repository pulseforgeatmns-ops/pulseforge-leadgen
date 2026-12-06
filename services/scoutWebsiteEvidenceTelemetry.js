'use strict';

// Observability-only aggregation for Scout website business-evidence decisions.
// Never feeds control decisions. Never logs page bodies, quotes, or secrets.

const WEBSITE_EVIDENCE_OUTCOMES = Object.freeze([
  'evidence',
  'no_evidence',
  'fetch_failed',
  'ineligible',
]);

const WEBSITE_EVIDENCE_REASONS = Object.freeze([
  'no_supported_business_evidence',
  'supported_business_evidence',
  'no_official_domain',
  'missing_allowed_cities',
  'outside_mission_geography',
  'transient_http_failure',
  'http_access_denied',
  'http_not_found',
  'http_failure',
  'invalid_page_content',
  'offsite_redirect',
  'fetch_timeout',
  'transient_network_failure',
  'unknown_fetch_failure',
  'reused_durable_crawl',
]);

const COUNT_KEYS = Object.freeze([
  'investigated',
  'successfulPageCrawls',
  'partialCrawls',
  'noSuccessfulPages',
  'observationsExtracted',
  'candidatesWithObservations',
  'classificationAttempted',
  'classificationAdmitted',
  'evidenceReturned',
  'noEvidence',
  'fetchFailed',
  'transientFetchFailed',
  'ineligible',
  'durableCrawlProduced',
  'durableCrawlReused',
]);

function emptyOutcomeCounts() {
  return Object.fromEntries(WEBSITE_EVIDENCE_OUTCOMES.map(key => [key, 0]));
}

function createWebsiteEvidenceTelemetry() {
  return {
    ...Object.fromEntries(COUNT_KEYS.map(key => [key, 0])),
    outcomes: emptyOutcomeCounts(),
    reasons: Object.fromEntries(WEBSITE_EVIDENCE_REASONS.map(key => [key, 0])),
  };
}

function asNonNegativeInt(value) {
  return typeof value === 'number' && Number.isSafeInteger(value) && value >= 0 ? value : 0;
}

function bumpReason(telemetry, reason) {
  if (!telemetry?.reasons || !WEBSITE_EVIDENCE_REASONS.includes(reason)) return;
  telemetry.reasons[reason] = asNonNegativeInt(telemetry.reasons[reason]) + 1;
}

function bumpOutcome(telemetry, outcome) {
  if (!telemetry?.outcomes || !WEBSITE_EVIDENCE_OUTCOMES.includes(outcome)) return;
  telemetry.outcomes[outcome] = asNonNegativeInt(telemetry.outcomes[outcome]) + 1;
}

/**
 * Record one website business-evidence investigation from an already-computed
 * acquireBusinessEvidence({ reportOutcome:true }) result, or a durable reuse.
 * Does not perform classification or HTTP work.
 */
function recordWebsiteEvidenceInvestigation(telemetry, evidenceOutcome = null, options = {}) {
  if (!telemetry || typeof telemetry !== 'object') return telemetry;
  const reused = options.reused === true || evidenceOutcome?.reused === true;
  telemetry.investigated = asNonNegativeInt(telemetry.investigated) + 1;

  if (reused) {
    telemetry.durableCrawlReused = asNonNegativeInt(telemetry.durableCrawlReused) + 1;
    const outcome = WEBSITE_EVIDENCE_OUTCOMES.includes(evidenceOutcome?.outcome)
      ? evidenceOutcome.outcome
      : 'no_evidence';
    bumpOutcome(telemetry, outcome);
    bumpReason(telemetry, evidenceOutcome?.reason || 'reused_durable_crawl');
    if (outcome === 'evidence') {
      telemetry.evidenceReturned = asNonNegativeInt(telemetry.evidenceReturned) + 1;
    } else if (outcome === 'no_evidence') {
      telemetry.noEvidence = asNonNegativeInt(telemetry.noEvidence) + 1;
    } else if (outcome === 'fetch_failed') {
      telemetry.fetchFailed = asNonNegativeInt(telemetry.fetchFailed) + 1;
    } else if (outcome === 'ineligible') {
      telemetry.ineligible = asNonNegativeInt(telemetry.ineligible) + 1;
    }
    return telemetry;
  }

  if (!evidenceOutcome || typeof evidenceOutcome !== 'object') return telemetry;

  const crawl = evidenceOutcome.crawl && typeof evidenceOutcome.crawl === 'object'
    ? evidenceOutcome.crawl : {};
  const successfulPages = asNonNegativeInt(crawl.successfulPages);
  const observations = asNonNegativeInt(crawl.observationsExtracted);

  if (successfulPages > 0) {
    telemetry.successfulPageCrawls = asNonNegativeInt(telemetry.successfulPageCrawls) + 1;
  } else if (evidenceOutcome.outcome === 'fetch_failed'
    || (evidenceOutcome.outcome !== 'ineligible' && asNonNegativeInt(crawl.attempts) > 0)) {
    telemetry.noSuccessfulPages = asNonNegativeInt(telemetry.noSuccessfulPages) + 1;
  }
  if (crawl.partial === true) {
    telemetry.partialCrawls = asNonNegativeInt(telemetry.partialCrawls) + 1;
  }

  telemetry.observationsExtracted = asNonNegativeInt(telemetry.observationsExtracted) + observations;
  if (observations > 0) {
    telemetry.candidatesWithObservations = asNonNegativeInt(telemetry.candidatesWithObservations) + 1;
  }
  if (crawl.classificationAttempted === true) {
    telemetry.classificationAttempted = asNonNegativeInt(telemetry.classificationAttempted) + 1;
  }
  if (evidenceOutcome.classificationAdmitted === true) {
    telemetry.classificationAdmitted = asNonNegativeInt(telemetry.classificationAdmitted) + 1;
  }

  bumpOutcome(telemetry, evidenceOutcome.outcome);
  bumpReason(telemetry, evidenceOutcome.reason);

  if (evidenceOutcome.outcome === 'evidence') {
    telemetry.evidenceReturned = asNonNegativeInt(telemetry.evidenceReturned) + 1;
    if (evidenceOutcome.durableCrawl?.quote || evidenceOutcome.result?.evidence?.quote) {
      telemetry.durableCrawlProduced = asNonNegativeInt(telemetry.durableCrawlProduced) + 1;
    }
  } else if (evidenceOutcome.outcome === 'no_evidence') {
    telemetry.noEvidence = asNonNegativeInt(telemetry.noEvidence) + 1;
  } else if (evidenceOutcome.outcome === 'fetch_failed') {
    telemetry.fetchFailed = asNonNegativeInt(telemetry.fetchFailed) + 1;
    if (evidenceOutcome.retryable === true) {
      telemetry.transientFetchFailed = asNonNegativeInt(telemetry.transientFetchFailed) + 1;
    }
  } else if (evidenceOutcome.outcome === 'ineligible') {
    telemetry.ineligible = asNonNegativeInt(telemetry.ineligible) + 1;
  }

  return telemetry;
}

function websiteEvidenceDiagnostic(value) {
  const available = value != null && typeof value === 'object' && !Array.isArray(value);
  const count = (n) => (typeof n === 'number' && Number.isSafeInteger(n) && n >= 0 ? n : null);
  const reasons = {};
  for (const key of WEBSITE_EVIDENCE_REASONS) {
    reasons[key] = available ? count(value.reasons?.[key] ?? 0) : null;
  }
  const route = available && (value.admissionEvidenceRoute === 'facility_buyer' || value.admissionEvidenceRoute === 'business')
    ? value.admissionEvidenceRoute
    : null;
  return {
    available,
    facilityResearchRecovery: available ? value.facilityResearchRecovery === true : null,
    admissionEvidenceRoute: route,
    ...Object.fromEntries(COUNT_KEYS.map(key => [key, available ? count(value[key]) : null])),
    outcomes: Object.fromEntries(WEBSITE_EVIDENCE_OUTCOMES.map(key => [
      key,
      available ? count(value.outcomes?.[key] ?? 0) : null,
    ])),
    reasons,
  };
}

module.exports = {
  WEBSITE_EVIDENCE_OUTCOMES,
  WEBSITE_EVIDENCE_REASONS,
  createWebsiteEvidenceTelemetry,
  recordWebsiteEvidenceInvestigation,
  websiteEvidenceDiagnostic,
};
