'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const { FLAG } = require('../utils/anchorFacilityResearch');
const { ELIGIBLE_SUBSEGMENTS } = require('../scripts/activateAnchorFacilityBuyerMission');
const {
  FACILITY_BUYER_ROLE_TERMS,
  resolveScoutContactResolutionIntent,
  facilityBuyerContactResolutionActive,
} = require('../utils/scoutContactResolutionIntent');
const leadgen = require('../leadgen');
const { shouldTerminalizeQueueRow } = require('../utils/scoutUnenrichedQueueHygiene');

const facilityMissionPayload = {
  structuredMission: {
    market: { segment: 'facility_buyer', eligibleSubsegments: [...ELIGIBLE_SUBSEGMENTS] },
    geography: { cities: ['Manchester'], region: 'Greater Manchester' },
  },
};

function withFacilityFlag(t, enabled = true) {
  const prior = process.env[FLAG];
  if (enabled) process.env[FLAG] = 'true';
  else delete process.env[FLAG];
  t.after(() => {
    if (prior == null) delete process.env[FLAG];
    else process.env[FLAG] = prior;
  });
}

function facilityAdmissionContext() {
  const { admissionContextFromConfig } = require('../utils/scoutUnenrichedQueueHygiene');
  return admissionContextFromConfig({ service_area: ['Manchester'] }, facilityMissionPayload);
}

test('facility-buyer role intent uses bounded operational/facilities role terms', () => {
  const intent = resolveScoutContactResolutionIntent({
    clientId: 10,
    admissionContext: facilityAdmissionContext(),
    env: { ...process.env, [FLAG]: 'true' },
  });
  assert.equal(intent.contactResolutionIntent, 'facility_buyer');
  assert.deepEqual(intent.requestedRoleTerms, [...FACILITY_BUYER_ROLE_TERMS]);
  assert.equal(intent.jobTitle, 'facilities');
});

test('tenant 10 without authoritative facility mission keeps owner intent', (t) => {
  withFacilityFlag(t, true);
  const intent = resolveScoutContactResolutionIntent({
    clientId: 10,
    admissionContext: { tenantId: '10', missionSegment: null, missionSegments: [] },
  });
  assert.equal(intent.contactResolutionIntent, 'owner');
  assert.equal(intent.jobTitle, 'owner');
});

test('tenant 10 alone does not activate facility-buyer contact intent on client_id only', (t) => {
  withFacilityFlag(t, true);
  assert.equal(facilityBuyerContactResolutionActive({
    clientId: 10,
    admissionContext: { missionSegment: 'property_manager', missionSegments: ['property_manager'] },
  }), false);
  assert.equal(facilityBuyerContactResolutionActive({
    clientId: 13,
    admissionContext: facilityAdmissionContext(),
  }), false);
});

test('Hunter selects a facilities contact ahead of an unrelated personal contact', () => {
  const emails = [
    { value: 'jane@example.com', first_name: 'Jane', last_name: 'Doe', type: 'personal', position: 'Marketing Coordinator' },
    { value: 'ops@example.com', first_name: 'Pat', last_name: 'Lee', type: 'professional', position: 'Director of Facilities' },
  ];
  const match = leadgen._test.selectHunterDomainSearchMatch(emails, {
    titleIncludes: FACILITY_BUYER_ROLE_TERMS,
    jobTitle: 'facilities',
  });
  assert.equal(match.email, 'ops@example.com');
  assert.match(String(match.title), /facilities/i);
});

test('Hunter does not fabricate a contact when no matching provider email exists', () => {
  const emails = [
    { value: 'jane@example.com', first_name: 'Jane', last_name: 'Doe', type: 'personal', position: 'Marketing Coordinator' },
  ];
  const facilityMatch = leadgen._test.selectHunterDomainSearchMatch(emails, {
    titleIncludes: FACILITY_BUYER_ROLE_TERMS,
    jobTitle: 'facilities',
  });
  assert.equal(facilityMatch, null);

  const ownerMatch = leadgen._test.selectHunterDomainSearchMatch(emails, {
    titleIncludes: ['owner'],
    jobTitle: 'owner',
  });
  assert.equal(ownerMatch.email, 'jane@example.com');
});

test('non-facility candidate preserves owner/default Hunter fallback behavior', () => {
  const emails = [
    { value: 'owner@example.com', first_name: 'Sam', last_name: 'Owner', type: 'personal', position: 'CEO' },
    { value: 'info@example.com', first_name: '', last_name: '', type: 'generic', position: null },
  ];
  const match = leadgen._test.selectHunterDomainSearchMatch(emails, {
    titleIncludes: ['owner'],
    jobTitle: 'owner',
  });
  assert.equal(match.email, 'owner@example.com');
});

test('email_unresolved remains retryable/non-terminal under existing queue semantics', () => {
  assert.equal(shouldTerminalizeQueueRow('email_unresolved'), false);
});

test('promoteRecord uses facility-buyer enrichment intent for governed Anchor mission', async (t) => {
  withFacilityFlag(t, true);
  const { promoteRecord } = require('../scripts/promoteUnenriched');
  const domain = 'school.example.com';
  const calls = [];
  const result = await promoteRecord({
    id: 1,
    client_id: 10,
    domain,
    company: 'Example School',
    location: 'Manchester NH',
  }, {
    loadClientConfig: async () => ({ service_area: ['Manchester'] }),
    verify: async () => { throw new Error('unexpected verification'); },
    enrich: async (...args) => { calls.push(args); return null; },
    db: {
      query: async (sql) => {
        if (/FROM acquisition_outbound_programs/.test(sql)) {
          return { rows: [{ payload: facilityMissionPayload }] };
        }
        assert.match(sql, /UPDATE scout_unenriched/);
        return { rows: [] };
      },
    },
  });

  assert.equal(result.reason, 'email_unresolved');
  assert.equal(calls.length, 1);
  assert.notEqual(calls[0][1], 'owner', 'facility-buyer mission must not use bare owner jobTitle');
  assert.equal(calls[0][1], 'facilities');
  assert.deepEqual(calls[0][2].titleIncludes, [...FACILITY_BUYER_ROLE_TERMS]);
  assert.equal(calls[0][2].contactResolutionIntent, 'facility_buyer');
  assert.equal(result.contactResolutionTelemetry.contactResolutionIntent, 'facility_buyer');
  assert.equal(result.contactResolutionTelemetry.providerSelected, 'none');
  assert.equal(result.contactResolutionTelemetry.emailResolved, false);
});

test('promoteRecord preserves owner enrichment for tenant 10 without facility mission context', async (t) => {
  withFacilityFlag(t, true);
  const { promoteRecord } = require('../scripts/promoteUnenriched');
  const calls = [];
  const result = await promoteRecord({
    id: 2,
    client_id: 10,
    domain: 'legacy.example.com',
    company: 'Legacy Office',
    location: 'Manchester NH',
  }, {
    loadClientConfig: async () => ({ service_area: ['Manchester'] }),
    verify: async () => { throw new Error('unexpected verification'); },
    enrich: async (...args) => { calls.push(args); return null; },
    db: {
      query: async (sql) => {
        if (/FROM acquisition_outbound_programs/.test(sql)) return { rows: [] };
        return { rows: [] };
      },
    },
  });
  assert.equal(result.reason, 'email_unresolved');
  assert.equal(calls[0][1], 'owner');
  assert.equal(calls[0][2].contactResolutionIntent, 'owner');
});

test('promotion path still routes through verification and governed contact gates', () => {
  const source = fs.readFileSync(path.join(__dirname, '../scripts/promoteUnenriched.js'), 'utf8');
  assert.match(source, /const verification = prior \? [^;]*: await verify\(/);
  assert.match(source, /isCanonicallyOutboundEligible\(row\)/);
  assert.match(source, /governedContactEligibility/);
  assert.match(source, /GovernedOutboundStore/);
  assert.doesNotMatch(source, /bypassVerification|skipVerification/i);
});