'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const {
  acquireAdmissionWebsiteEvidence,
  acquireBusinessEvidence,
} = require('../services/scoutWebsiteBusinessEvidence');
const {
  acquireFacilityResearchAdmissionEvidence,
} = require('../services/scoutFacilityBuyerEvidenceCompletion');
const {
  classifyInsufficientEvidenceOutcome,
  MAX_AUTONOMOUS_EVIDENCE_RECONSIDERS,
} = require('../services/scoutCandidateEvidenceLifecycle');
const { evaluateReplenishmentAdmission } = require('../utils/replenishmentVertical');
const previousDurable = process.env.SCOUT_DURABLE_CANDIDATES_ENABLED;
process.env.SCOUT_DURABLE_CANDIDATES_ENABLED = 'true';
test.after(() => {
  if (previousDurable == null) delete process.env.SCOUT_DURABLE_CANDIDATES_ENABLED;
  else process.env.SCOUT_DURABLE_CANDIDATES_ENABLED = previousDurable;
});

const facilityContext = {
  tenantId: '10',
  facilityResearchRecovery: true,
  missionSegments: ['managed_facilities', 'restaurant_foh'],
  missionCities: ['Manchester'],
  allowedCities: ['Manchester'],
};

const businessContext = {
  tenantId: '13',
  missionSegment: 'small_business_owners',
  allowedCities: ['Manchester'],
  facilityResearchRecovery: false,
};

test('facilityResearchRecovery=true routes admission website research through facility capability', async () => {
  const response = await acquireAdmissionWebsiteEvidence({
    name: 'Ops Co',
    website: 'https://ops.example',
    address: '101 Main St, Manchester, NH 03101, USA',
    placeTypes: ['point_of_interest'],
  }, facilityContext, {
    reportOutcome: true,
    fetchPage: async (url) => ({
      ok: true,
      url,
      text: '<html><body><p>Our property management team publishes an annual janitorial RFP for facilities director review.</p></body></html>',
    }),
  });
  assert.notEqual(response.reason, 'supported_business_evidence');
  assert.equal(response.outcome, 'evidence');
  assert.equal(response.reason, 'supported_facility_research_evidence');
});

test('facilityResearchRecovery=false preserves PM/STR business-evidence path', async () => {
  const result = await acquireAdmissionWebsiteEvidence({
    name: 'Blue Door',
    website: 'https://bluedoor.example',
    location: 'Manchester, NH',
  }, businessContext, {
    reportOutcome: true,
    fetchPage: async (url) => ({
      ok: true,
      url,
      text: '<html><body><p>We provide residential cleaning services in Manchester.</p></body></html>',
    }),
  });
  assert.equal(result.outcome, 'evidence');
  assert.equal(result.reason, 'supported_business_evidence');
  assert.equal(result.result.admission.vertical, 'cleaning');
});

test('facility buyer statements can satisfy facility-research admission evaluation', async () => {
  const candidate = {
    name: 'Granite Industrial Campus',
    website: 'https://granite.example',
    address: '101 Main St, Manchester, NH 03101, USA',
    placeTypes: ['point_of_interest'],
  };
  assert.equal(evaluateReplenishmentAdmission(candidate, facilityContext).reason, 'unclassifiable_vertical');
  const response = await acquireFacilityResearchAdmissionEvidence(candidate, facilityContext, {
    reportOutcome: true,
    fetchPage: async (url) => ({
      ok: true,
      url,
      text: '<html><body><p>We operate a distribution facility with warehouse operations led by our facilities director.</p></body></html>',
    }),
  });
  assert.equal(response.outcome, 'evidence');
  assert.equal(response.classificationAdmitted, true);
  assert.equal(response.result.admission.admitted, true);
  assert.equal(response.result.admission.vertical, 'warehouse');
  assert.ok(response.result.evidence.observations.length >= 1);
});

test('fetch failures remain fetch_failed and are not treated as evidence', async () => {
  const response = await acquireAdmissionWebsiteEvidence({
    name: 'Transient Co',
    website: 'https://transient.example',
    address: '101 Main St, Manchester, NH 03101, USA',
  }, facilityContext, {
    reportOutcome: true,
    fetchPage: async () => ({ ok: false, status: 503 }),
  });
  assert.equal(response.outcome, 'fetch_failed');
  assert.equal(response.retryable, true);
  assert.equal(response.result, null);
});

test('no buyer evidence stays no_evidence without weakening to admitted', async () => {
  const response = await acquireAdmissionWebsiteEvidence({
    name: 'Empty Site Co',
    website: 'https://empty.example',
    address: '101 Main St, Manchester, NH 03101, USA',
    placeTypes: ['point_of_interest'],
  }, facilityContext, {
    reportOutcome: true,
    fetchPage: async (url) => ({
      ok: true,
      url,
      text: '<html><body><p>Welcome to our trusted customer service excellence homepage.</p></body></html>',
    }),
  });
  assert.equal(response.outcome, 'no_evidence');
  assert.equal(response.reason, 'no_supported_business_evidence');
  assert.equal(response.classificationAdmitted, false);
  const lifecycle = classifyInsufficientEvidenceOutcome({
    admission: evaluateReplenishmentAdmission({
      name: 'Empty Site Co',
      website: 'https://empty.example',
      address: '101 Main St, Manchester, NH 03101, USA',
    }, facilityContext),
    evidenceOutcome: response,
    reconsiderCount: 0,
    company: { name: 'Empty Site Co', domain: 'empty.example', website: 'https://empty.example', location: 'Manchester, NH' },
    admissionContext: facilityContext,
  });
  assert.equal(lifecycle.disposition, 'research_reconsider');
});

test('affirmative facility-policy exclusions remain terminal', () => {
  const admission = evaluateReplenishmentAdmission({
    name: 'Synthetic Factory Historical Marker',
    website: 'https://historic.example',
    address: '101 Main St, Manchester, NH 03101, USA',
    placeTypes: ['historical_landmark'],
  }, facilityContext);
  assert.equal(admission.admitted, false);
  const lifecycle = classifyInsufficientEvidenceOutcome({
    admission,
    evidenceOutcome: { outcome: 'no_evidence' },
    reconsiderCount: MAX_AUTONOMOUS_EVIDENCE_RECONSIDERS,
    company: { name: 'Synthetic Factory Historical Marker', domain: 'historic.example', location: 'Manchester, NH' },
    admissionContext: facilityContext,
  });
  assert.equal(lifecycle.disposition, 'disqualified');
  assert.equal(lifecycle.finish.reason, 'policy_excluded');
});

test('operator review escalation semantics unchanged under facility recovery admission', () => {
  const lifecycle = classifyInsufficientEvidenceOutcome({
    admission: { admitted: false, reason: 'unclassifiable_vertical' },
    evidenceOutcome: { outcome: 'no_evidence', durableCrawl: { quote: 'Facilities team listed', source: 'company_website' } },
    priorEvidence: { autonomousReconsiderCount: MAX_AUTONOMOUS_EVIDENCE_RECONSIDERS - 1 },
    reconsiderCount: MAX_AUTONOMOUS_EVIDENCE_RECONSIDERS - 1,
    company: {
      name: 'Plausible Facility Co',
      domain: 'plausible.example',
      location: 'Manchester, NH',
      website: 'https://plausible.example',
      _scoutWorkMeta: { candidateKey: 'c'.repeat(64) },
    },
    admissionContext: facilityContext,
  });
  assert.equal(lifecycle.disposition, 'operator_review_required');
  assert.ok(lifecycle.operatorPackage);
});

test('replenishment admission loop routes through acquireAdmissionWebsiteEvidence', () => {
  const src = fs.readFileSync(path.join(__dirname, '../services/maxOutboundControlLoop.js'), 'utf8');
  assert.match(src, /acquireAdmissionWebsiteEvidence/);
  assert.doesNotMatch(src, /scoutWebsiteBusinessEvidence'\)\.acquireBusinessEvidence\(company, admissionContext/);
});

test('acquireBusinessEvidence remains available for non-admission callers', () => {
  assert.equal(typeof acquireBusinessEvidence, 'function');
});