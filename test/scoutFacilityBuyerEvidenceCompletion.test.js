'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const {
  acquireFacilityBuyerEvidence,
  attemptBuyerEvidenceCompletionBeforeBouncer,
  extractFacilityBuyerStatements,
  mergeBusinessEvidenceIntoNotes,
  readPendingContactResolution,
  appendPendingContactResolution,
} = require('../services/scoutFacilityBuyerEvidenceCompletion');
const { deferPaidVerificationBeforeBouncer } = require('../utils/scoutUnenrichedQueueHygiene');
const { hasSubstantiveBuyerEvidence } = require('../services/acquisitionFacilityBuyerQualification');
const { MAX_AUTONOMOUS_EVIDENCE_RECONSIDERS } = require('../services/scoutCandidateEvidenceLifecycle');

const facilityDeferredNotes = (businessEvidenceExtra = '') =>
  ` | facility_decision: {"admission":{"status":"admitted","downstreamAuthorized":true}}${businessEvidenceExtra}`;

test('warehouse candidate with one sourced statement defers, runs research, and blocks Bouncer', async () => {
  const { replenishmentPaidVerificationGate } = require('../utils/replenishmentPaidVerification');

  const businessEvidence = ' | business_evidence: {"evidence":[{"kind":"website_observation","source":"company_website","statement":"We operate a freezer warehouse in Londonderry."}]}';
  const record = {
    client_id: 10,
    id: 'uuid-1',
    company: 'Londonderry Freezer Warehouse',
    domain: 'reallycold.com',
    website_url: 'https://reallycold.com',
    vertical: 'managed_facilities',
    notes: facilityDeferredNotes(businessEvidence),
  };

  const gate = deferPaidVerificationBeforeBouncer(record);
  assert.equal(gate.reason, 'qualification_evidence_deferred');
  assert.equal(replenishmentPaidVerificationGate('owner@reallycold.com', { record, clientId: 10 }).allowed, false);

  const fetchPage = async (url) => ({
    ok: true,
    status: 200,
    text: '<html><body><p>Welcome to our innovative customer service excellence platform.</p></body></html>',
    url,
  });
  const completion = await attemptBuyerEvidenceCompletionBeforeBouncer({ query: async () => ({}) }, record, {
    admissionContext: { tenantId: '10', cities: ['Londonderry'] },
    fetchPage,
  });
  assert.equal(completion.telemetry.researchAttempted, 1);
  assert.equal(completion.telemetry.evidenceStatementsFound, 0);
  assert.equal(completion.deferral?.reason, 'qualification_evidence_deferred');
  assert.equal(
    replenishmentPaidVerificationGate('owner@reallycold.com', { record, clientId: 10 }).reason,
    'qualification_evidence_deferred',
  );
});

test('buyer-evidence research can persist statements and clear the pre-Bouncer gate', async () => {
  const fetchPage = async (url) => ({
    ok: true,
    status: url.includes('missing') ? 404 : 200,
    text: url.includes('missing')
      ? 'not found'
      : '<html><body><p>Our facilities team manages distribution operations at this location.</p>'
        + '<p>We publish an annual janitorial RFP for qualified vendors.</p></body></html>',
    url: url.includes('missing') ? url : 'https://warehouse.example/about',
  });
  const acquired = await acquireFacilityBuyerEvidence({
    domain: 'warehouse.example',
    website_url: 'https://warehouse.example',
  }, { tenantId: '10', cities: ['Manchester'] }, { reportOutcome: true, fetchPage });
  assert.equal(acquired.outcome, 'evidence');
  assert.ok(acquired.result.statements.length >= 2);
  assert.equal(hasSubstantiveBuyerEvidence(acquired.result.statements), true);

  const baseNotes = facilityDeferredNotes(
    ' | business_evidence: {"evidence":[{"kind":"website_observation","source":"company_website","statement":"We operate a commercial freezer warehouse."}]}',
  );
  const merged = mergeBusinessEvidenceIntoNotes(baseNotes, acquired.result.statements);
  const record = {
    client_id: 10,
    company: 'Warehouse Co',
    vertical: 'managed_facilities',
    notes: merged.notes,
  };
  assert.equal(deferPaidVerificationBeforeBouncer(record), null);
});

test('generic marketing copy stays deferred without Bouncer', async () => {
  const fetchPage = async () => ({
    ok: true,
    status: 200,
    text: '<html><body><p>Welcome to our innovative solutions for customer service excellence.</p></body></html>',
    url: 'https://generic.example/',
  });
  const acquired = await acquireFacilityBuyerEvidence({
    domain: 'generic.example',
    website_url: 'https://generic.example',
  }, { tenantId: '10' }, { reportOutcome: true, fetchPage });
  assert.equal(acquired.outcome, 'no_evidence');
  const record = {
    client_id: 10,
    company: 'Generic Co',
    vertical: 'managed_facilities',
    notes: facilityDeferredNotes(
      ' | business_evidence: {"evidence":[{"source":"company_website","statement":"Listed as a local business directory profile."}]}',
    ),
  };
  assert.equal(deferPaidVerificationBeforeBouncer(record)?.reason, 'qualification_evidence_deferred');
});

test('affirmative office-interior mismatch rejects without implying Bouncer eligibility', () => {
  const notes = facilityDeferredNotes(
    ' | business_evidence: {"evidence":[{"source":"site","statement":"Office interior design portfolio."},{"source":"site","statement":"Showroom gallery."}]}',
  );
  const record = { client_id: 10, company: 'Office Interiors LLC', vertical: 'office_interior', notes };
  const deferral = deferPaidVerificationBeforeBouncer(record);
  assert.equal(deferral.reason, 'qualification_rejected');
  assert.equal(deferral.terminalize, true);
});

test('sufficient durable buyer evidence skips redundant website research', async () => {
  const notes = facilityDeferredNotes(
    ' | business_evidence: {"evidence":['
    + '{"kind":"outsourcing_signal","source":"website","statement":"Annual janitorial RFP"},'
    + '{"kind":"facility_operator","source":"website","statement":"Facilities team manages distribution operations"}'
    + ']}',
  );
  const record = { client_id: 10, company: 'Ready Co', vertical: 'managed_facilities', notes };
  const completion = await attemptBuyerEvidenceCompletionBeforeBouncer(null, record, {
    admissionContext: { tenantId: '10' },
  });
  assert.equal(completion.telemetry.researchAttempted, 0);
  assert.equal(completion.deferral, null);
  assert.equal(deferPaidVerificationBeforeBouncer(record), null);
});

test('resolved email is preserved across buyer-evidence deferral notes', () => {
  const notes = appendPendingContactResolution(facilityDeferredNotes(), {
    email: 'owner@warehouse.example',
    contact: 'Alex Owner',
    source: ['hunter'],
    sourceUrl: null,
  });
  const pending = readPendingContactResolution(notes);
  assert.equal(pending.email, 'owner@warehouse.example');
  assert.deepEqual(pending.source, ['hunter']);
});

test('partial crawl retains evidence from successful pages', async () => {
  const pages = [
    { url: 'https://partial.example/', text: '<html><body><p>Our facilities team manages distribution operations at this location.</p></body></html>' },
    { url: 'https://partial.example/missing', text: '404' },
  ];
  const statements = extractFacilityBuyerStatements(pages, 'partial.example');
  assert.equal(statements.length, 1);
  assert.match(statements[0].statement, /facilities team manages distribution operations/i);
});

test('autonomous research exhaustion escalates operator_review without disqualification', async () => {
  const attemptsMarker = ` | buyer_evidence_completion: ${JSON.stringify({
    version: 'scout-facility-buyer-evidence-completion-v1',
    attempts: MAX_AUTONOMOUS_EVIDENCE_RECONSIDERS,
    autonomousExhausted: true,
    crawlComplete: true,
    pathsAttempted: ['no_evidence', 'no_evidence', 'no_evidence'],
  })}`;
  const record = {
    client_id: 10,
    company: 'Plausible Warehouse',
    domain: 'plausible.example',
    website_url: 'https://plausible.example',
    vertical: 'managed_facilities',
    location: 'Manchester, NH',
    notes: facilityDeferredNotes(
      ' | business_evidence: {"evidence":[{"source":"company_website","statement":"Commercial warehouse location."}]}',
    ) + attemptsMarker,
  };
  const db = {
    query: async (sql) => {
      if (/INSERT INTO agent_actions/.test(sql)) return { rows: [{ id: 99 }] };
      return { rows: [] };
    },
  };
  const completion = await attemptBuyerEvidenceCompletionBeforeBouncer(db, record, {
    admissionContext: {
      tenantId: '10',
      cities: ['Manchester', 'Bedford', 'Goffstown', 'Hooksett', 'Londonderry', 'Auburn'],
    },
  });
  assert.equal(completion.deferral.reason, 'operator_review_required');
  assert.notEqual(completion.deferral.reason, 'qualification_rejected');
});

test('extractFacilityBuyerStatements ignores generic marketing without buyer signals', () => {
  const statements = extractFacilityBuyerStatements([{
    url: 'https://example.com/',
    text: '<html><body><p>Welcome to our innovative customer service excellence platform.</p></body></html>',
  }], 'example.com');
  assert.equal(statements.length, 0);
});
test('a repeated buyer statement stays deferred until independent additional evidence is available', async () => {
  const { replenishmentPaidVerificationGate } = require('../utils/replenishmentPaidVerification');
  const first = { source: 'company_website', statement: 'Our facilities team manages distribution operations.' };
  const duplicate = { source: 'COMPANY_WEBSITE', statement: first.statement.toUpperCase() };
  const record = { client_id: 10, company: 'Warehouse', domain: 'warehouse.example', vertical: 'managed_facilities',
    notes: facilityDeferredNotes(' | business_evidence: ' + JSON.stringify({ evidence: [first, duplicate] })) };
  const gate = row => replenishmentPaidVerificationGate('owner@warehouse.example', { record: row, clientId: 10 });
  assert.equal(gate(record).reason, 'qualification_evidence_deferred');
  const fetchPage = async url => ({ ok: true, status: 200, text: '<html><p>Our facilities team manages distribution operations.</p></html>', url });
  const same = await attemptBuyerEvidenceCompletionBeforeBouncer(null, record, { fetchPage });
  assert.equal(same.telemetry.researchAttempted, 1);
  assert.equal(gate(same.record).allowed, false);
  const more = await attemptBuyerEvidenceCompletionBeforeBouncer(null, same.record, {
    fetchPage: async url => ({ ok: true, status: 200, text: '<html><p>We publish a janitorial RFP for vendors every year.</p></html>', url }),
  });
  assert.equal(more.telemetry.candidatesWithNewEvidence, 1);
  assert.equal(gate(more.record).allowed, true);
});
