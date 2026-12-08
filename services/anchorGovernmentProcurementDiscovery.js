'use strict';

/**
 * Government procurement discovery lane for Anchor (tenant 10).
 * Sourcing channel only — qualified opportunities count toward trigger allocations.
 */

const { SERVICE_CITIES } = require('../config/anchorTriggerEventTargeting');
const { TRIGGER_CATEGORIES } = require('../config/anchorTriggerEventTargeting');
const { asText } = require('../packages/max/scoutAcquisition/Types');

const SOURCE_ID = 'government_procurement';

function procurementRecord(input = {}) {
  return {
    solicitationId: asText(input.solicitationId || input.id),
    issuingOrganization: asText(input.issuingOrganization || input.issuer),
    title: asText(input.title),
    placeOfPerformance: asText(input.placeOfPerformance || input.location),
    publicationDate: input.publicationDate ?? null,
    submissionDeadline: input.submissionDeadline ?? null,
    contractPeriod: asText(input.contractPeriod),
    mandatorySiteVisit: input.mandatorySiteVisit === true,
    eligibilityRequirements: asText(input.eligibilityRequirements),
    insuranceBondingRequirements: asText(input.insuranceBondingRequirements),
    officialUrl: asText(input.officialUrl || input.url),
    status: asText(input.status || 'unknown').toLowerCase(),
    statusAuthority: asText(input.statusAuthority || 'unverified'),
    statusEvidence: input.statusEvidence ?? null,
  };
}

function toCandidate(row, searchDefinition) {
  const proc = procurementRecord(row);
  const status = proc.status;
  const active = status === 'open' || status === 'active' || status === 'posted';
  return {
    name: proc.issuingOrganization || proc.title,
    location: proc.placeOfPerformance,
    industry: 'government',
    vertical: 'institutional',
    discoverySource: SOURCE_ID,
    discoveryChannel: SOURCE_ID,
    primaryTriggerCategory: TRIGGER_CATEGORIES.active_purchasing_or_renewal,
    triggerEvidence: {
      discoveryChannel: SOURCE_ID,
      evidenceUrl: proc.officialUrl,
      evidenceSummary: proc.title,
      publicationDate: proc.publicationDate,
      eventDate: proc.submissionDeadline,
      opportunityStatus: status,
      procurement: proc,
      observedFacts: [proc.title, proc.solicitationId].filter(Boolean),
      derivedConclusions: active ? ['active_purchasing_opportunity'] : [],
    },
    tenantId: searchDefinition.tenantId,
  };
}

const FIXTURE_OPPORTUNITIES = Object.freeze([
  {
    solicitationId: 'NH-2026-JAN-001',
    issuingOrganization: 'Manchester School District',
    title: 'Custodial services RFP',
    placeOfPerformance: 'Manchester, NH',
    publicationDate: '2026-11-01',
    submissionDeadline: '2026-12-15',
    status: 'open',
    statusAuthority: 'verified',
    officialUrl: 'https://example.test/manchester-custodial-rfp',
  },
  {
    solicitationId: 'NH-2026-JAN-EXPIRED',
    issuingOrganization: 'Hooksett Town',
    title: 'Janitorial contract renewal',
    placeOfPerformance: 'Hooksett, NH',
    publicationDate: '2025-06-01',
    submissionDeadline: '2025-07-01',
    status: 'expired',
    officialUrl: 'https://example.test/hooksett-expired',
  },
]);

function fixtureDiscover(searchDefinition = {}, opts = {}) {
  const fixtures = opts.fixtures || FIXTURE_OPPORTUNITIES;
  const cityFilter = new Set((searchDefinition.geography?.cities || SERVICE_CITIES)
    .map(c => asText(c).split(',')[0].toLowerCase()));
  return fixtures
    .filter(row => {
      const city = asText(row.placeOfPerformance).toLowerCase();
      if (!cityFilter.size) return true;
      return [...cityFilter].some(c => city.includes(c));
    })
    .map(row => toCandidate(row, searchDefinition));
}

function productionFixtureLaneDisabled() {
  return process.env.ANCHOR_PROCUREMENT_LIVE_SEARCH !== 'true';
}

function createGovernmentProcurementAdapter(opts = {}) {
  const useLive = opts.mode === 'live'
    || (opts.live !== false && process.env.ANCHOR_PROCUREMENT_LIVE_SEARCH === 'true');
  const useFixtures = opts.mode === 'fixture'
    || Object.prototype.hasOwnProperty.call(opts, 'fixtures');
  const discoverFn = opts.discover
    || (useLive
      ? async (def) => {
        const live = await require('./anchorGovernmentProcurementLiveSearch').discoverLiveProcurement(def, opts);
        return live.candidates;
      }
      : useFixtures
        ? (def) => fixtureDiscover(def, opts)
        : async () => []);
  return {
    id: SOURCE_ID,
    sourceType: SOURCE_ID,
    required: false,
    available() {
      return typeof discoverFn === 'function';
    },
    async discover(searchDefinition) {
      const candidates = await discoverFn(searchDefinition, opts);
      return {
        source: SOURCE_ID,
        sourceType: SOURCE_ID,
        candidates,
        coverage: { queries: 1, lane: 'government_procurement' },
        available: true,
        errors: [],
      };
    },
  };
}

module.exports = {
  SOURCE_ID,
  procurementRecord,
  createGovernmentProcurementAdapter,
  fixtureDiscover,
  toCandidate,
  productionFixtureLaneDisabled,
};