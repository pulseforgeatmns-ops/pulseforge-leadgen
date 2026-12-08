'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');

test('live serp discovery emits no candidate for an unverified snippet', async () => {
  const { discoverLiveProcurement } = require('../services/anchorGovernmentProcurementLiveSearch');
  const searchFn = async () => ({
    organicResults: [{
      title: 'Manchester School District Custodial Services RFP',
      link: 'https://www.mansd.org/bids/custodial-2026',
      snippet: 'Janitorial services solicitation in Manchester New Hampshire',
    }],
    error: null,
  });
  const { candidates } = await discoverLiveProcurement({ tenantId: '10' }, { searchFn, maxQueries: 1 });
  assert.equal(candidates.length, 0);
});

test('unknown procurement status does not qualify for active purchasing batch', () => {
  const { qualifyTriggerEventCandidate } = require('../services/anchorTriggerEventQualification');
  const { buildTargetingStrategy } = require('../services/anchorTriggerEventMissionRevision');
  const targeting = buildTargetingStrategy();
  const q = qualifyTriggerEventCandidate({
    name: 'Manchester SD',
    organizationKey: 'manchester-sd',
    location: 'Manchester, NH',
    vertical: 'school',
    primaryTriggerCategory: 'active_purchasing_or_renewal',
    discoveryChannel: 'government_procurement',
    triggerEvidence: {
      discoveryChannel: 'government_procurement',
      opportunityStatus: 'unknown',
      evidenceUrl: 'https://example.test/rfp',
      evidenceSummary: 'Custodial RFP',
      procurement: { solicitationId: 'ABC-1', status: 'unknown', officialUrl: 'https://example.test/rfp' },
    },
  }, { targeting, missionCities: targeting.geography.cities });
  assert.equal(q.qualified, false);
  assert.equal(q.reason, 'procurement_status_unknown');
});

test('snippet-only open language does not qualify for purchasing batch', () => {
  const { parseSolicitationFromResult } = require('../services/anchorGovernmentProcurementLiveSearch');
  const { toCandidate } = require('../services/anchorGovernmentProcurementDiscovery');
  const { qualifyTriggerEventCandidate } = require('../services/anchorTriggerEventQualification');
  const { buildTargetingStrategy } = require('../services/anchorTriggerEventMissionRevision');
  // The live lane no longer emits snippet candidates, but the final gate itself still refuses one.
  const candidate = toCandidate(parseSolicitationFromResult({
    title: 'Manchester RFP',
    link: 'https://example.test/rfp',
    snippet: 'Open solicitation for janitorial services in Manchester NH',
  }), { tenantId: '10' });
  const targeting = buildTargetingStrategy();
  const q = qualifyTriggerEventCandidate(candidate, { targeting, missionCities: targeting.geography.cities });
  assert.equal(q.qualified, false);
  assert.equal(q.reason, 'procurement_status_unknown');
});

test('verified open solicitation qualifies', () => {
  const { qualifyTriggerEventCandidate } = require('../services/anchorTriggerEventQualification');
  const { buildTargetingStrategy } = require('../services/anchorTriggerEventMissionRevision');
  const targeting = buildTargetingStrategy();
  const q = qualifyTriggerEventCandidate({
    name: 'Manchester SD',
    organizationKey: 'manchester-sd-open',
    location: 'Manchester, NH',
    vertical: 'school',
    primaryTriggerCategory: 'active_purchasing_or_renewal',
    triggerEvidence: {
      discoveryChannel: 'government_procurement',
      opportunityStatus: 'open',
      evidenceUrl: 'https://example.test/open',
      evidenceSummary: 'Open custodial RFP',
      procurement: {
        solicitationId: 'NH-OPEN-1',
        issuingOrganization: 'Manchester School District',
        title: 'Custodial services RFP',
        placeOfPerformance: 'Manchester, NH',
        submissionDeadline: new Date(Date.now() + 86400000).toISOString(),
        status: 'open',
        statusAuthority: 'verified',
        officialUrl: 'https://example.test/open',
      },
    },
  }, { targeting, missionCities: targeting.geography.cities });
  assert.equal(q.qualified, true);
});

test('unverified place of performance excludes live discovery candidate', async () => {
  const { discoverLiveProcurement } = require('../services/anchorGovernmentProcurementLiveSearch');
  const searchFn = async () => ({
    organicResults: [{
      title: 'Federal custodial contract',
      link: 'https://sam.gov/fed-1',
      snippet: 'Janitorial services nationwide',
    }],
    error: null,
  });
  const { candidates } = await discoverLiveProcurement({ tenantId: '10' }, { searchFn, maxQueries: 1 });
  assert.equal(candidates.length, 0);
});