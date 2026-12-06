'use strict';
const test = require('node:test');
const assert = require('node:assert/strict');
const {
  createWebsiteEvidenceTelemetry,
  recordWebsiteEvidenceInvestigation,
  websiteEvidenceDiagnostic,
} = require('../services/scoutWebsiteEvidenceTelemetry');
const { admissionReceiptDiagnostic, controlCycleDiagnostic } = require('../services/outboundControlDiagnostics');

test('websiteEvidenceDiagnostic exposes admission route metadata', () => {
  const telemetry = createWebsiteEvidenceTelemetry();
  telemetry.facilityResearchRecovery = true;
  telemetry.admissionEvidenceRoute = 'facility_buyer';
  const diag = websiteEvidenceDiagnostic(telemetry);
  assert.equal(diag.facilityResearchRecovery, true);
  assert.equal(diag.admissionEvidenceRoute, 'facility_buyer');
  assert.equal(websiteEvidenceDiagnostic(null).facilityResearchRecovery, null);
});

test('successful pages with zero observations count as noEvidence without classification attempts', () => {
  const telemetry = createWebsiteEvidenceTelemetry();
  recordWebsiteEvidenceInvestigation(telemetry, {
    outcome: 'no_evidence',
    reason: 'no_supported_business_evidence',
    crawl: {
      attempts: 3,
      successfulPages: 1,
      failedPages: 2,
      partial: true,
      observationsExtracted: 0,
      classificationAttempted: false,
    },
  });
  assert.equal(telemetry.investigated, 1);
  assert.equal(telemetry.successfulPageCrawls, 1);
  assert.equal(telemetry.partialCrawls, 1);
  assert.equal(telemetry.observationsExtracted, 0);
  assert.equal(telemetry.candidatesWithObservations, 0);
  assert.equal(telemetry.classificationAttempted, 0);
  assert.equal(telemetry.classificationAdmitted, 0);
  assert.equal(telemetry.noEvidence, 1);
  assert.equal(telemetry.outcomes.no_evidence, 1);
});

test('observations extracted with classifier rejection stay noEvidence and do not admit', () => {
  const telemetry = createWebsiteEvidenceTelemetry();
  recordWebsiteEvidenceInvestigation(telemetry, {
    outcome: 'no_evidence',
    reason: 'no_supported_business_evidence',
    classificationAdmitted: false,
    crawl: {
      attempts: 3,
      successfulPages: 2,
      failedPages: 1,
      partial: true,
      observationsExtracted: 2,
      classificationAttempted: true,
    },
  });
  assert.equal(telemetry.investigated, 1);
  assert.equal(telemetry.observationsExtracted, 2);
  assert.equal(telemetry.candidatesWithObservations, 1);
  assert.equal(telemetry.classificationAttempted, 1);
  assert.equal(telemetry.classificationAdmitted, 0);
  assert.equal(telemetry.noEvidence, 1);
  assert.equal(telemetry.evidenceReturned, 0);
});

test('classifier admission records evidenceReturned and durableCrawlProduced', () => {
  const telemetry = createWebsiteEvidenceTelemetry();
  recordWebsiteEvidenceInvestigation(telemetry, {
    outcome: 'evidence',
    reason: 'supported_business_evidence',
    classificationAdmitted: true,
    crawl: {
      attempts: 3,
      successfulPages: 1,
      failedPages: 2,
      partial: true,
      observationsExtracted: 1,
      classificationAttempted: true,
    },
    durableCrawl: {
      quote: 'We are a precision manufacturer serving New England.',
      source: 'company_website',
      vertical: 'manufacturer',
    },
  });
  assert.equal(telemetry.investigated, 1);
  assert.equal(telemetry.partialCrawls, 1);
  assert.equal(telemetry.candidatesWithObservations, 1);
  assert.equal(telemetry.classificationAttempted, 1);
  assert.equal(telemetry.classificationAdmitted, 1);
  assert.equal(telemetry.evidenceReturned, 1);
  assert.equal(telemetry.durableCrawlProduced, 1);
  assert.equal(telemetry.outcomes.evidence, 1);
});

test('transient complete fetch failure increments fetchFailed and transientFetchFailed', () => {
  const telemetry = createWebsiteEvidenceTelemetry();
  recordWebsiteEvidenceInvestigation(telemetry, {
    outcome: 'fetch_failed',
    reason: 'transient_http_failure',
    retryable: true,
    crawl: { attempts: 6, successfulPages: 0, failedPages: 6, partial: false },
  });
  assert.equal(telemetry.investigated, 1);
  assert.equal(telemetry.noSuccessfulPages, 1);
  assert.equal(telemetry.fetchFailed, 1);
  assert.equal(telemetry.transientFetchFailed, 1);
  assert.equal(telemetry.reasons.transient_http_failure, 1);
});

test('durable crawl reuse increments durableCrawlReused without inventing page crawls', () => {
  const telemetry = createWebsiteEvidenceTelemetry();
  recordWebsiteEvidenceInvestigation(telemetry, {
    outcome: 'no_evidence',
    reason: 'reused_durable_crawl',
    durableCrawl: { quote: 'We manage facilities', source: 'company_website' },
    reused: true,
  }, { reused: true });
  assert.equal(telemetry.investigated, 1);
  assert.equal(telemetry.durableCrawlReused, 1);
  assert.equal(telemetry.successfulPageCrawls, 0);
  assert.equal(telemetry.noEvidence, 1);
  assert.equal(telemetry.reasons.reused_durable_crawl, 1);
});

test('diagnostic projection keeps governed counts and drops arbitrary/secret reason text', () => {
  const telemetry = createWebsiteEvidenceTelemetry();
  recordWebsiteEvidenceInvestigation(telemetry, {
    outcome: 'ineligible',
    reason: 'outside_mission_geography',
    crawl: { attempts: 0, successfulPages: 0, failedPages: 0, partial: false },
  });
  recordWebsiteEvidenceInvestigation(telemetry, {
    outcome: 'no_evidence',
    reason: 'secret@example.com?token=secret',
    crawl: {
      attempts: 1,
      successfulPages: 1,
      observationsExtracted: 0,
      classificationAttempted: false,
    },
  });
  const projected = websiteEvidenceDiagnostic(telemetry);
  assert.equal(projected.available, true);
  assert.equal(projected.investigated, 2);
  assert.equal(projected.ineligible, 1);
  assert.equal(projected.reasons.outside_mission_geography, 1);
  assert.equal(Object.hasOwn(projected.reasons, 'secret@example.com?token=secret'), false);
  assert.ok(!JSON.stringify(projected).includes('secret'));
  assert.ok(!JSON.stringify(projected).includes('We are'));
});

test('admission and control-cycle diagnostics expose websiteEvidence without changing measured zeros', () => {
  const telemetry = createWebsiteEvidenceTelemetry();
  recordWebsiteEvidenceInvestigation(telemetry, {
    outcome: 'evidence',
    reason: 'supported_business_evidence',
    classificationAdmitted: true,
    crawl: {
      attempts: 2,
      successfulPages: 1,
      observationsExtracted: 1,
      classificationAttempted: true,
      partial: true,
    },
    durableCrawl: { quote: 'We are an automotive dealership.', source: 'company_website' },
  });
  const admission = admissionReceiptDiagnostic('10', 'moc_10_1234567890abcdef', {
    discovered: 100,
    evaluated: 100,
    fit: 0,
    admittedToEnrichment: 0,
    retainedForResearch: 93,
    terminallyRejected: 7,
    websiteEvidence: telemetry,
    rejected: { outside_geography: 5 },
  }, true);
  assert.equal(admission.websiteEvidence.investigated, 1);
  assert.equal(admission.websiteEvidence.classificationAdmitted, 1);
  assert.equal(admission.websiteEvidence.evidenceReturned, 1);
  assert.equal(admission.counts.fit, 0);

  const cycle = controlCycleDiagnostic('10', {
    cycleId: 'moc_10_1234567890abcdef',
    state: 'replenish',
    scoutWebsiteEvidence: telemetry,
    cleanInventoryBefore: 0,
    cleanInventoryAfter: 0,
    sentToday: 0,
    sentTodayMeasured: true,
  });
  assert.equal(cycle.scoutWebsiteEvidence.classificationAdmitted, 1);
  assert.equal(cycle.sentToday, 0);
  assert.ok(!JSON.stringify(cycle).includes('automotive dealership'));
});
