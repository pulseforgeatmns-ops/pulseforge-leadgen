'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const {
  facilityResearchRecoveryAdmissionActive,
  anchorExplicitFacilitiesMission,
  FLAG,
} = require('../utils/anchorFacilityResearch');
const { ELIGIBLE_SUBSEGMENTS } = require('../scripts/activateAnchorFacilityBuyerMission');
const {
  _test: { persistDiscoveredCompanies },
  defaultScoutRamp,
} = require('../services/maxOutboundControlLoop');

const facilityBuyerScope = Object.freeze({
  segment: 'facility_buyer',
  eligibleSubsegments: [...ELIGIBLE_SUBSEGMENTS],
  cities: ['manchester'],
  region: 'Greater Manchester',
});

const legacyPmStrScope = Object.freeze({
  eligibleSubsegments: ['property_manager', 'str_manager', 'realtor', 'commercial_office'],
  cities: ['manchester'],
});

function withFacilityFlag(t, enabled = true) {
  const prior = process.env[FLAG];
  if (enabled) process.env[FLAG] = 'true';
  else delete process.env[FLAG];
  t.after(() => {
    if (prior == null) delete process.env[FLAG];
    else process.env[FLAG] = prior;
  });
}

test('anchorExplicitFacilitiesMission recognizes facility-buyer ICP, not legacy PM/STR', () => {
  assert.equal(anchorExplicitFacilitiesMission(facilityBuyerScope), true);
  assert.equal(anchorExplicitFacilitiesMission(legacyPmStrScope), false);
  assert.equal(anchorExplicitFacilitiesMission({ segment: 'commercial_cleaning_buyers' }), false);
});

test('facilityResearchRecoveryAdmissionActive requires tenant 10, flag, and facilities mission', (t) => {
  withFacilityFlag(t, true);
  assert.equal(facilityResearchRecoveryAdmissionActive('10', facilityBuyerScope), true);
  assert.equal(facilityResearchRecoveryAdmissionActive('10', legacyPmStrScope), false);
  assert.equal(facilityResearchRecoveryAdmissionActive('13', facilityBuyerScope), false);
});

test('researchOnly=false with null researchCandidateSink remains valid on scout ramp', async (t) => {
  withFacilityFlag(t, true);
  const pool = {
    query: async () => ({ rows: [], rowCount: 0 }),
  };
  await defaultScoutRamp({
    cycleId: 'moc_test_facility_context_no_sink',
    pool,
    program: { id: 'prog-13', tenant_id: '13', policy: {} },
    source: {
      payload: {
        structuredMission: {
          market: { segment: 'facility_buyer', eligibleSubsegments: [...ELIGIBLE_SUBSEGMENTS] },
          geography: { cities: ['Manchester'], region: 'Greater Manchester' },
        },
      },
    },
    store: { tenantId: '13', clientId: 13, event: async () => {} },
    plan: {
      deficit: 0,
      shouldRunScoutAcquisition: false,
      shouldReplenish: false,
      scoutWorkBudget: 0,
    },
    researchOnly: false,
    researchCandidateSink: null,
    skipVerificationRetry: true,
    enrichment: {
      run: async () => ({
        considered: 0,
        promoted: 0,
        recovered: 0,
        emailResolved: 0,
        emailVerified: 0,
      }),
    },
    recoverExistingInventory: async () => ({ payload: { qualifiedCount: 0 } }),
    loadDiscoveryBackoff: async () => null,
    logger: { log() {}, warn() {} },
  });
});

test('research_only_candidate_sink_required invariant unchanged in scout ramp', () => {
  const src = fs.readFileSync(path.join(__dirname, '../services/maxOutboundControlLoop.js'), 'utf8');
  assert.match(src, /if \(Boolean\(researchOnly\) !== Boolean\(researchCandidateSink\)\) fail\('research_only_candidate_sink_required'\)/);
  assert.doesNotMatch(src, /facilityResearchRecovery: Boolean\(scoutContext\.researchCandidateSink\)/);
});

test('normal autonomous persistDiscoveredCompanies derives facilityResearchRecovery without research sink', async (t) => {
  withFacilityFlag(t, true);
  const completion = require('../services/scoutFacilityBuyerEvidenceCompletion');
  const websiteEvidence = require('../services/scoutWebsiteBusinessEvidence');
  const originalFacility = completion.acquireFacilityResearchAdmissionEvidence;
  const originalBusiness = websiteEvidence.acquireBusinessEvidence;
  let facilityInvocations = 0;
  let businessInvocations = 0;
  completion.acquireFacilityResearchAdmissionEvidence = async (candidate, context, options = {}) => {
    facilityInvocations += 1;
    assert.equal(context.facilityResearchRecovery, true);
    return originalFacility(candidate, context, {
      ...options,
      fetchPage: async (url) => ({
        ok: true,
        url,
        text: '<html><body><p>We operate a distribution facility with warehouse operations led by our facilities director.</p></body></html>',
      }),
    });
  };
  websiteEvidence.acquireBusinessEvidence = async (...args) => {
    businessInvocations += 1;
    return originalBusiness(...args);
  };
  t.after(() => {
    completion.acquireFacilityResearchAdmissionEvidence = originalFacility;
    websiteEvidence.acquireBusinessEvidence = originalBusiness;
  });

  const company = {
    name: 'Granite Industrial Campus',
    domain: 'granite.example',
    website: 'https://granite.example',
    location: '101 Main St, Manchester, NH 03101, USA',
    address: '101 Main St, Manchester, NH 03101, USA',
    placeTypes: ['point_of_interest'],
    _scoutTicketRefs: [],
  };
  const inserts = [];
  const pool = {
    query: async (sql, params) => {
      if (/INSERT INTO scout_unenriched/.test(sql)) {
        inserts.push(params);
        return { rows: [{ id: inserts.length }], rowCount: 1 };
      }
      return { rows: [], rowCount: 0 };
    },
  };
  const ticketPass = {
    renew: async () => true,
    finish: async () => ({ applied: true }),
  };
  const result = await persistDiscoveredCompanies(pool, {
    tenantId: '10',
    clientId: 10,
    candidateOwnership: async () => null,
  }, {
    tenantId: '10',
    companies: [company],
    scoutContext: {
      scope: facilityBuyerScope,
      allowedCities: ['manchester'],
      serviceAreas: ['manchester'],
      clientId: 10,
      investigateBusinessEvidence: true,
      businessEvidenceNotAuthorized: false,
      researchCandidateSink: null,
      ticketPass,
    },
  });

  assert.equal(facilityInvocations, 1, 'facility admission path must run');
  assert.equal(businessInvocations, 0, 'PM/STR business path must not run');
  assert.equal(result.admission.websiteEvidence.facilityResearchRecovery, true);
  assert.equal(result.admission.websiteEvidence.admissionEvidenceRoute, 'facility_buyer');
  assert.equal(result.admission.websiteEvidence.investigated, 1);
  assert.equal(result.admission.websiteEvidence.admissionEvidenceRoute, 'facility_buyer');
});

test('non-facility tenant scope keeps business evidence route on persist', async (t) => {
  withFacilityFlag(t, true);
  const completion = require('../services/scoutFacilityBuyerEvidenceCompletion');
  const websiteEvidence = require('../services/scoutWebsiteBusinessEvidence');
  const originalFacility = completion.acquireFacilityResearchAdmissionEvidence;
  const originalAdmission = websiteEvidence.acquireAdmissionWebsiteEvidence;
  let facilityInvocations = 0;
  let businessInvocations = 0;
  completion.acquireFacilityResearchAdmissionEvidence = async () => {
    facilityInvocations += 1;
    throw new Error('facility path must not run');
  };
  websiteEvidence.acquireAdmissionWebsiteEvidence = async (candidate, context, options = {}) => {
    businessInvocations += 1;
    assert.equal(context.facilityResearchRecovery, false);
    return originalAdmission(candidate, context, {
      ...options,
      fetchPage: async (url) => ({
        ok: true,
        url,
        text: '<html><body><p>We provide residential cleaning services in Manchester.</p></body></html>',
      }),
    });
  };
  t.after(() => {
    completion.acquireFacilityResearchAdmissionEvidence = originalFacility;
    websiteEvidence.acquireAdmissionWebsiteEvidence = originalAdmission;
  });

  const company = {
    name: 'Blue Door Studio',
    domain: 'bluedoor.example',
    website: 'https://bluedoor.example',
    location: 'Manchester, NH',
    _scoutTicketRefs: [],
  };
  const pool = {
    query: async (sql) => {
      if (/INSERT INTO scout_unenriched/.test(sql)) return { rows: [{ id: 1 }], rowCount: 1 };
      return { rows: [], rowCount: 0 };
    },
  };
  const ticketPass = { renew: async () => true, finish: async () => ({ applied: true }) };
  const result = await persistDiscoveredCompanies(pool, {
    tenantId: '13',
    clientId: 13,
    candidateOwnership: async () => null,
  }, {
    tenantId: '13',
    companies: [company],
    scoutContext: {
      scope: { segment: 'small_business_owners', eligibleSubsegments: ['cleaning'] },
      allowedCities: ['manchester'],
      clientId: 13,
      investigateBusinessEvidence: true,
      ticketPass,
    },
  });

  assert.equal(facilityInvocations, 0);
  assert.equal(businessInvocations, 1);
  assert.equal(result.admission.websiteEvidence.facilityResearchRecovery, false);
  assert.equal(result.admission.websiteEvidence.admissionEvidenceRoute, 'business');
});