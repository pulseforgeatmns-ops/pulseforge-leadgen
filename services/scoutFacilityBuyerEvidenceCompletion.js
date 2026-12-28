'use strict';

const { classifyStatement, sentences } = require('./scoutQualificationPolarity');

const axios = require('axios');
const {
  crawlWebsite,
  normalizeDomain,
  resolveEnrichmentDomain,
  CRAWL_PURPOSE,
} = require('../utils/websiteEnrichmentCrawl');
const { isResearchProviderControlError } = require('../utils/anchorResearchProviderPause');
const {
  parseNotesPayload,
  extractQualificationEvidenceFromNotes,
  deferPaidVerificationBeforeBouncer,
} = require('../utils/scoutUnenrichedQueueHygiene');
const {
  isSourcedBuyerEvidence,
  evaluateFacilityBuyerCandidate,
} = require('./acquisitionFacilityBuyerQualification');
const {
  MAX_AUTONOMOUS_EVIDENCE_RECONSIDERS,
  buildOperatorReviewPackage,
  persistOperatorReviewAction,
} = require('./scoutCandidateEvidenceLifecycle');
const { resolveMissionAllowedCities } = require('../utils/missionGeography');

const COMPLETION_VERSION = 'scout-facility-buyer-evidence-completion-v1';
const MARKER = 'buyer_evidence_completion';
const PENDING_CONTACT_MARKER = 'pending_contact_resolution';

const BUYER_SENTENCE_RE = /outsourc|facilit|janitorial|cleaning contract|property manag|operations director|facilities director|maintenance director|\bRFP\b|distribution operations|warehouse operations|facilities team|vendor portal|procurement|our facilities/i;

const GENERIC_MARKETING_RE = /(?:^|\s)(?:welcome to|your trusted|leading provider|best in class|customer service excellence|innovative solutions)(?:\s|$)/i;

function emptyTelemetry() {
  return {
    candidatesDeferred: 0,
    researchAttempted: 0,
    pagesFetched: 0,
    evidenceStatementsFound: 0,
    candidatesWithNewEvidence: 0,
    qualificationReevaluated: 0,
    qualificationPassed: 0,
    qualificationStillDeferred: 0,
    qualificationRejected: 0,
    durableEvidenceProduced: 0,
    durableEvidenceReused: 0,
    proceededToVerification: 0,
    reasonCounts: {},
  };
}

function bumpReason(telemetry, reason) {
  if (!reason) return;
  telemetry.reasonCounts[reason] = (telemetry.reasonCounts[reason] || 0) + 1;
}

function replaceNotesMarker(notes, marker, payload) {
  const base = String(notes || '').trim();
  const escaped = marker.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
  const without = base.replace(new RegExp(`\\|\\s*${escaped}:\\s*\\{[\\s\\S]*?\\}(?=\\s*(?:\\||$))`, 'g'), '').trim();
  const addition = ` | ${marker}: ${JSON.stringify(payload)}`;
  return without ? `${without}${addition}` : addition.trim();
}

function parseCompletionState(notes) {
  const payload = parseNotesPayload(notes, MARKER) || {};
  const attempts = Number.isInteger(payload.attempts) && payload.attempts >= 0 ? payload.attempts : 0;
  return {
    attempts,
    autonomousExhausted: payload.autonomousExhausted === true,
    lastResearchAt: payload.lastResearchAt || null,
    crawlComplete: payload.crawlComplete === true,
    pathsAttempted: Array.isArray(payload.pathsAttempted) ? payload.pathsAttempted : [],
  };
}

function mergeBusinessEvidenceIntoNotes(notes, incoming = []) {
  const evidence = extractQualificationEvidenceFromNotes(notes);
  const seen = new Set(evidence.map((row) => `${String(row.source).toLowerCase()}|${String(row.statement).toLowerCase()}`));
  let added = 0;
  for (const item of incoming) {
    if (!item?.statement || !item?.source) continue;
    const key = `${String(item.source).toLowerCase()}|${String(item.statement).toLowerCase()}`;
    if (seen.has(key)) continue;
    seen.add(key);
    evidence.push(item);
    added += 1;
  }
  const payload = {
    version: COMPLETION_VERSION,
    evidence,
  };
  return { notes: replaceNotesMarker(notes, 'business_evidence', payload), added, evidence };
}

function appendPendingContactResolution(notes, enriched = {}) {
  if (!enriched.email) return notes;
  const payload = {
    version: COMPLETION_VERSION,
    email: enriched.email,
    contact: enriched.contact || null,
    source: enriched.source || null,
    sourceUrl: enriched.sourceUrl || null,
    resolved_at: new Date().toISOString(),
  };
  return replaceNotesMarker(notes, PENDING_CONTACT_MARKER, payload);
}

function readPendingContactResolution(notes) {
  const payload = parseNotesPayload(notes, PENDING_CONTACT_MARKER);
  if (!payload?.email) return null;
  return {
    email: payload.email,
    contact: payload.contact || '',
    source: Array.isArray(payload.source) ? payload.source : (payload.source ? [payload.source] : ['pending_contact_resolution']),
    sourceUrl: payload.sourceUrl || null,
  };
}

function inferBuyerEvidenceKind(statement) {
  const text = String(statement || '');
  if (/\bRFP\b|procurement|vendor|supplier|bid/i.test(text)) return 'purchasing_signal';
  if (/outsourc|janitorial|cleaning contract/i.test(text)) return 'outsourcing_signal';
  if (/facilities director|maintenance director|operations director|facilities team/i.test(text)) return 'verified_role';
  if (/property manag|multi.site|several locations/i.test(text)) return 'multi_site_operations';
  if (/contract renew/i.test(text)) return 'contract_renewal';
  return 'facility_operator';
}

function extractFacilityBuyerStatements(pages, domain, own) {
  const statements = [];
  const seen = new Set();
  for (const page of pages) {
    if (normalizeDomain(page.url) !== domain) continue;
    const identity = require('./scoutIntakeIdentity');
    const visible = identity.visible(String(page.text || ''));
    if (identity.contradictoryNotice(visible, own)) return [];
    identity.removeBoilerplate(visible.doc);
    const text = visible.content(visible.doc).replace(/\s+/g, ' ').trim();
    for (const sentence of sentences(text)) {
      const claim = classifyStatement(sentence, own);
      if (claim.contradiction) return [];
      // The topical filter indexes generic excerpts. A scoped, affirmative
      // cleaning decision can name a service or vendor without a contract.
      const scopedDecision = own?.premises && claim.purchaser;
      if (!claim.usable || sentence.length < 24 ||
          (!claim.current && !scopedDecision && !BUYER_SENTENCE_RE.test(sentence))) continue;
      // A clipped purchase can lose its limiting beneficiary. Never use
      // a prefix as evidence when the complete excerpt cannot be retained.
      if (sentence.length > 400) continue;
      const normalized = sentence;
      const key = normalized.toLowerCase();
      if (seen.has(key)) continue;
      seen.add(key);
      statements.push({
        statement: normalized,
        source: 'company_website',
        source_url: page.url,
        kind: inferBuyerEvidenceKind(normalized),
        observed_at: new Date().toISOString(),
      });
    }
  }
  return statements;
}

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

async function acquireFacilityBuyerEvidence(candidate, context, { fetchPage, reportOutcome = false } = {}) {
  let crawl = { attempts: 0, successfulPages: 0, failedPages: 0, partial: false };
  const finish = (outcome, result = null, reason = 'no_buyer_evidence_found', extra = {}) =>
    (reportOutcome === true ? { outcome, result, reason, crawl, ...extra } : result);

  const domain = resolveEnrichmentDomain({ domain: candidate.domain, website: candidate.website_url || candidate.website });
  if (!domain) return finish('ineligible', null, 'no_official_domain');

  const fetcher = fetchPage || (async (url) => {
    const response = await axios.get(url, {
      timeout: 5000,
      maxContentLength: 1500000,
      maxRedirects: 3,
      headers: { 'User-Agent': 'Mozilla/5.0' },
      validateStatus: () => true,
    });
    return {
      ok: response.status === 200,
      status: response.status,
      text: response.data,
      url: response.request?.res?.responseURL || url,
    };
  });

  const failures = [];
  const observedFetcher = async (url) => {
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
    maxSuccessfulPages: 4,
    maxRequests: 8,
    purpose: CRAWL_PURPOSE.FACILITY_BUYER_EVIDENCE,
  });
  crawl = {
    attempts: fetchCounts.size,
    successfulPages: pages.length,
    failedPages: errors.length,
    partial: pages.length > 0 && errors.length > 0,
    ...(failures.length ? { failedReasons: [...new Set(failures.map((item) => item.reason))] } : {}),
  };

  if (pages.length === 0) {
    const failure = failures.find((item) => !item.retryable) || failures[0]
      || { reason: 'unknown_fetch_failure', retryable: false };
    return finish('fetch_failed', null, failure.reason, { retryable: failure.retryable });
  }

  const identity = require('./scoutIntakeIdentity');
  const statements = extractFacilityBuyerStatements(pages, domain, identity.speaker(candidate));
  if (!statements.length) return finish('no_evidence', null, 'no_buyer_evidence_found');

  return finish('evidence', { statements, crawl }, 'buyer_evidence_acquired');
}

function mergeFacilityStatementsIntoCandidate(candidate, statements = []) {
  if (!statements.length) return candidate;
  const { classificationObservations, ...original } = candidate;
  const prior = classificationObservations?.length ? [...classificationObservations, original] : [original];
  return {
    ...candidate,
    description: statements[0].statement || candidate.description,
    classificationObservations: [
      ...prior,
      ...statements.map((item) => ({
        description: item.statement,
        discoverySource: 'company_website',
        source_url: item.source_url,
        observed_at: item.observed_at,
      })),
    ],
  };
}

// Facility-research recovery admission must not use the PM/STR business classifier.
// Reuse the facility-buyer crawl/extractor, then run the existing facility research
// admission evaluator on the enriched candidate.
async function acquireFacilityResearchAdmissionEvidence(candidate, context, { fetchPage, reportOutcome = false } = {}) {
  const { evaluateReplenishmentAdmission } = require('../utils/replenishmentVertical');
  const acquired = await acquireFacilityBuyerEvidence(candidate, context, { fetchPage, reportOutcome: true });
  const crawlBase = acquired.crawl || acquired.result?.crawl || { attempts: 0, successfulPages: 0, failedPages: 0, partial: false };
  const finish = (outcome, result = null, reason = 'no_supported_business_evidence', extra = {}) =>
    (reportOutcome === true ? { outcome, result, reason, crawl: crawlBase, ...extra } : result);

  if (acquired.outcome === 'fetch_failed') {
    return finish('fetch_failed', null, acquired.reason, { retryable: acquired.retryable });
  }
  if (acquired.outcome === 'ineligible') {
    return finish('ineligible', null, acquired.reason);
  }
  if (acquired.outcome !== 'evidence') {
    const statements = acquired.result?.statements;
    const crawl = {
      ...crawlBase,
      observationsExtracted: Array.isArray(statements) ? statements.length : 0,
      classificationAttempted: Boolean(statements?.length),
    };
    return finish('no_evidence', null, 'no_supported_business_evidence', { classificationAdmitted: false, crawl });
  }

  const statements = acquired.result.statements || [];
  const observed = mergeFacilityStatementsIntoCandidate(candidate, statements);
  const admission = evaluateReplenishmentAdmission(observed, context);
  const crawl = {
    ...crawlBase,
    observationsExtracted: statements.length,
    classificationAttempted: statements.length > 0,
  };
  if (!admission.admitted) {
    return finish('no_evidence', null, 'no_supported_business_evidence', { classificationAdmitted: false, crawl });
  }
  const evidence = {
    source: 'company_website',
    source_url: statements[0].source_url,
    observed_at: statements[0].observed_at,
    quote: statements[0].statement,
    vertical: admission.vertical,
    observations: statements,
  };
  return finish('evidence', { candidate: observed, admission, evidence }, 'supported_facility_research_evidence',
    { classificationAdmitted: true, crawl });
}

function reviewSubject(record, notes) {
  const { facilityKey, unconfirmed } = require('./scoutPendingReview');
  const discovery = parseNotesPayload(notes, 'discovery') || {};
  const places = new Set([discovery.placeId, discovery.place_id, record.placeId, record.place_id].filter(Boolean));
  const [placeId] = places;
  const keys = new Set([discovery.candidateKey, record.candidateKey, record._scoutWorkMeta?.candidateKey,
    placeId && require('./scoutCandidateTickets').candidateKey({placeId})].filter(Boolean));
  if (places.size > 1 || keys.size > 1 || (placeId && typeof placeId !== 'string') ||
      [...keys].some(key => typeof key !== 'string' || !key.trim())) throw unconfirmed();
  const company = { name: record.company, domain: record.domain || record.website_url,
    location: record.location, vertical: record.vertical, queueId: record.id, placeId };
  company._operatorReviewCandidateKey = keys.size ? [...keys][0] : facilityKey(10, company);
  return company;
}

function shouldAttemptResearch(state) {
  if (state.autonomousExhausted) return false;
  return state.attempts < MAX_AUTONOMOUS_EVIDENCE_RECONSIDERS;
}

function evaluateRecordQualification(record) {
  return deferPaidVerificationBeforeBouncer(record);
}

/**
 * Bounded facility-buyer evidence research before paid Bouncer verification.
 */
async function attemptBuyerEvidenceCompletionBeforeBouncer(db, record, {
  admissionContext = {},
  clientId = 10,
  fetchPage = null,
} = {}) {
  const telemetry = emptyTelemetry();
  if (Number(record?.client_id ?? clientId) !== 10) {
    return { record, notes: record?.notes, deferral: null, telemetry };
  }

  const initialDeferral = evaluateRecordQualification(record);
  if (!initialDeferral || initialDeferral.reason !== 'qualification_evidence_deferred') {
    return { record, notes: record?.notes, deferral: initialDeferral, telemetry };
  }

  telemetry.candidatesDeferred += 1;
  let notes = String(record.notes || '');
  const completionState = parseCompletionState(notes);

  // The initial gate already reused sufficient evidence. Rechecking raw
  // length here would strand a row containing duplicate statements.
  if (completionState.crawlComplete && !shouldAttemptResearch(completionState)) {
    telemetry.durableEvidenceReused += 1;
    bumpReason(telemetry, 'research_paths_exhausted');
  }

  let researchOutcome = null;
  if (shouldAttemptResearch(completionState)) {
    telemetry.researchAttempted += 1;
    try {
      researchOutcome = await acquireFacilityBuyerEvidence({
        domain: record.domain,
        website_url: record.website_url,
        company: record.company,
        location: record.location,
      }, admissionContext, { reportOutcome: true, ...(fetchPage ? { fetchPage } : {}) });
      telemetry.pagesFetched += Number(researchOutcome?.crawl?.attempts || 0);
    } catch (error) {
      if (isResearchProviderControlError(error)) {
        bumpReason(telemetry, 'research_provider_blocked');
        return {
          record: { ...record, notes },
          notes,
          deferral: initialDeferral,
          telemetry,
          blocked: true,
        };
      }
      bumpReason(telemetry, 'research_fetch_error');
      researchOutcome = { outcome: 'fetch_failed', reason: 'unknown_fetch_failure', retryable: true, crawl: {} };
    }
  } else {
    bumpReason(telemetry, 'autonomous_research_exhausted');
  }

  let addedEvidence = 0;
  if (researchOutcome?.outcome === 'evidence' && Array.isArray(researchOutcome.result?.statements)) {
    telemetry.evidenceStatementsFound += researchOutcome.result.statements.length;
    const merged = mergeBusinessEvidenceIntoNotes(notes, researchOutcome.result.statements);
    notes = merged.notes;
    addedEvidence = merged.added;
    if (addedEvidence > 0) {
      telemetry.candidatesWithNewEvidence += 1;
      telemetry.durableEvidenceProduced += addedEvidence;
    }
  }

  const nextAttempts = completionState.attempts + (telemetry.researchAttempted > 0 ? 1 : 0);
  const completionPayload = {
    version: COMPLETION_VERSION,
    attempts: nextAttempts,
    lastResearchAt: new Date().toISOString(),
    crawlComplete: researchOutcome?.outcome === 'evidence'
      || researchOutcome?.outcome === 'no_evidence'
      || (researchOutcome?.outcome === 'fetch_failed' && researchOutcome.retryable === false)
      || completionState.crawlComplete,
    autonomousExhausted: nextAttempts >= MAX_AUTONOMOUS_EVIDENCE_RECONSIDERS,
    lastOutcome: researchOutcome?.outcome || null,
    lastReason: researchOutcome?.reason || null,
    pathsAttempted: [
      ...completionState.pathsAttempted,
      ...(telemetry.researchAttempted > 0 ? [researchOutcome?.outcome || 'skipped'] : []),
    ].filter(Boolean).slice(-8),
  };
  notes = replaceNotesMarker(notes, MARKER, completionPayload);

  const workingRecord = { ...record, notes };
  telemetry.qualificationReevaluated += 1;
  const facilityDecision = parseNotesPayload(notes, 'facility_decision');
  const evidence = extractQualificationEvidenceFromNotes(notes);
  const evaluation = evaluateFacilityBuyerCandidate({
    vertical: record.vertical,
    name: record.company,
    evidence,
    facilityBuyer: facilityDecision?.recognition?.vertical != null,
    targetingAlignment: { facilityBuyer: facilityDecision?.admission?.downstreamAuthorized === true },
    acquisition_metadata: { evidence },
  });

  let deferral = evaluateRecordQualification(workingRecord);
  if (evaluation.disposition === 'reject') {
    deferral = { reason: 'qualification_rejected', terminalize: true };
    telemetry.qualificationRejected += 1;
    bumpReason(telemetry, 'qualification_rejected');
  } else if (!deferral) {
    telemetry.qualificationPassed += 1;
    telemetry.proceededToVerification += 1;
    bumpReason(telemetry, 'qualification_passed');
  } else {
    telemetry.qualificationStillDeferred += 1;
    bumpReason(telemetry, deferral.reason || 'qualification_evidence_deferred');
    if (completionPayload.autonomousExhausted && deferral.reason === 'qualification_evidence_deferred') {
      const company = reviewSubject(record, notes);
      const operatorPackage = buildOperatorReviewPackage({
        company,
        admissionContext: {
          ...admissionContext,
          tenantId: '10',
          cities: admissionContext.cities || resolveMissionAllowedCities(admissionContext),
        },
        admission: { admitted: true, reason: null },
        evidenceOutcome: researchOutcome,
        priorEvidence: {
          autonomousReconsiderCount: nextAttempts,
          autonomousPathsAttempted: completionPayload.pathsAttempted,
          durableCrawl: researchOutcome?.result?.statements?.[0]
            ? {
              source: researchOutcome.result.statements[0].source,
              source_url: researchOutcome.result.statements[0].source_url,
              observed_at: researchOutcome.result.statements[0].observed_at,
              quote: researchOutcome.result.statements[0].statement,
            }
            : null,
        },
      });
      const { unconfirmed } = require('./scoutPendingReview');
      if (Number(clientId) !== 10 || Number(admissionContext.tenantId ?? 10) !== 10) throw unconfirmed();
      if (record.id != null) operatorPackage.queueId = record.id;
      if (company.placeId) {
        operatorPackage.identity = { place: require('./scoutBoundedAcquisitionBudget').hash(company.placeId) };
      }
      const persisted = await persistOperatorReviewAction(db, 10, operatorPackage);
      if (!persisted?.actionId || typeof persisted.created !== 'boolean') throw unconfirmed();
      bumpReason(telemetry, 'operator_review_required');
      deferral = { reason: 'operator_review_required', terminalize: false };
    }
  }

  return { record: workingRecord, notes, deferral, telemetry };
}

module.exports = {
  COMPLETION_VERSION,
  MARKER,
  PENDING_CONTACT_MARKER,
  emptyTelemetry,
  parseCompletionState,
  mergeBusinessEvidenceIntoNotes,
  appendPendingContactResolution,
  readPendingContactResolution,
  extractFacilityBuyerStatements,
  acquireFacilityBuyerEvidence,
  acquireFacilityResearchAdmissionEvidence,
  mergeFacilityStatementsIntoCandidate,
  attemptBuyerEvidenceCompletionBeforeBouncer,
  inferBuyerEvidenceKind,
  shouldAttemptResearch,
  isUsefulBuyerStatement: (statement) => classifyStatement(statement).usable && BUYER_SENTENCE_RE.test(statement) && !GENERIC_MARKETING_RE.test(statement),
  isSourcedBuyerEvidence,
};