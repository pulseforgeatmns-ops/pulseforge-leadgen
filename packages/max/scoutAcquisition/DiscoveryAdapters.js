'use strict';

const { rethrowResearchProviderControl } = require('../../../utils/anchorResearchProviderPause');

/**
 * SPEC-100A — candidate discovery adapters.
 * Business reasoning is not hard-coded to one vendor. Social specialists
 * are optional enrichment and must not be required to perceive businesses.
 */

const { asText, nowIso, SOURCE_TYPES } = require('./Types');
const { buildDiscoveryProviderReport } = require('../../scout/coverage/ProviderExecution');
const { createPlacesProvider, createProviderExecution } = require('../../capabilities/discovery/providers/PlacesProvider');
const {
  PLACES_FEATURES,
  TRIGGER_MODES,
  withPlacesContext,
  buildPlacesContextFromDiscovery,
} = require('../../../utils/placesCostAttribution');

function adapterResult({
  source,
  sourceType,
  candidates = [],
  coverage = null,
  errors = [],
  available = true,
  execution = null,
}) {
  return {
    source,
    sourceType,
    candidates,
    coverage,
    errors,
    available,
    execution,
  };
}

function toDiscoveredCompany(raw, searchDefinition, source) {
  const name = asText(raw.name || raw.companyName || raw.company);
  if (!name) return null;
  return {
    ...require('../../../utils/scoutTicketMembership').ticketFields(raw),
    id: asText(raw.id || raw.companyId || raw.placeId) || null,
    tenantId: asText(raw.tenantId || raw.client_id || raw.clientId) || searchDefinition.tenantId,
    name,
    industry: asText(raw.industry || raw.vertical || raw.segment) ||
      null,
    location: asText(raw.location || raw.address || raw.geography) ||
      null,
    address: asText(raw.address),
    placeTypes: Array.isArray(raw.placeTypes || raw.types) ? (raw.placeTypes || raw.types) : [],
    ...(String(searchDefinition.tenantId) === '10' && raw.facilityResearchRecovery === true ? { facilityResearchRecovery: true,
      addressComponents: raw.addressComponents || [], businessStatus: raw.businessStatus || null,
      verifiedBusinessAttributes: raw.verifiedBusinessAttributes || null } : {}),
    businessType: asText(raw.businessType),
    description: asText(raw.description),
    discoveryQuery: asText(raw.discoveryQuery),
    discoveryConcept: asText(raw.discoveryConcept),
    website: asText(raw.website || raw.url),
    phone: asText(raw.phone),
    people: Array.isArray(raw.people) ? raw.people : [],
    signals: Array.isArray(raw.signals) ? raw.signals : [],
    evidence: Array.isArray(raw.evidence) ? raw.evidence : [],
    icpScore: raw.icpScore != null ? Number(raw.icpScore) : raw.icp_score,
    source,
    discoverySource: source,
    discoveredAt: raw.discoveredAt || nowIso(),
    lastEvaluatedAt: raw.lastEvaluatedAt || null,
    placeId: asText(raw.placeId || raw.place_id),
    snippet: asText(raw.snippet || raw.description),
    ...(raw.primaryTriggerCategory ? { primaryTriggerCategory: raw.primaryTriggerCategory } : {}),
    ...(raw.triggerEvidence ? { triggerEvidence: raw.triggerEvidence } : {}),
    ...(raw.discoveryChannel ? { discoveryChannel: raw.discoveryChannel } : {}),
    ...(raw.organizationKey ? { organizationKey: raw.organizationKey } : {}),
  };
}

function createExistingIntelligenceAdapter(existingCompanies) {
  const list = Array.isArray(existingCompanies) ? existingCompanies : [];
  return {
    id: 'existing_pf',
    sourceType: SOURCE_TYPES.EXISTING_PF,
    required: false,
    available() {
      return true;
    },
    async discover() {
      return adapterResult({
        source: 'existing_pf',
        sourceType: SOURCE_TYPES.EXISTING_PF,
        candidates: list.map((c) => ({ ...c, source: c.source || 'existing_pf' })),
        coverage: { reused: list.length },
      });
    },
  };
}

function createInjectedDiscoverAdapter(discoverFn) {
  return {
    id: 'injected_discover',
    sourceType: SOURCE_TYPES.PUBLIC_BUSINESS_DATA,
    required: false,
    available() {
      return typeof discoverFn === 'function';
    },
    async discover(searchDefinition) {
      if (typeof discoverFn !== 'function') {
        return adapterResult({
          source: 'injected_discover',
          sourceType: SOURCE_TYPES.PUBLIC_BUSINESS_DATA,
          available: false,
          errors: [{ code: 'adapter_unavailable', message: 'No injected discover function.' }],
        });
      }
      const raw = await discoverFn({
        tenantId: searchDefinition.tenantId,
        searchDefinition,
        evidenceRequest: searchDefinition.evidenceRequest || null,
        targetContext: {
          geography: searchDefinition.geography && searchDefinition.geography.label,
          segments: searchDefinition.segments,
          businessType: searchDefinition.businessNeed,
          desiredSignals: searchDefinition.desiredSignals,
        },
        businessContext: {
          serviceGeography: searchDefinition.geography && searchDefinition.geography.label,
          commercialCapability: searchDefinition.businessNeed,
          preferredSegments: searchDefinition.segments,
          exclusions: searchDefinition.exclusions,
        },
        criteria: {
          geography: searchDefinition.geography && searchDefinition.geography.label,
          segments: searchDefinition.segments,
          exclusions: searchDefinition.exclusions,
        },
      });
      const rows = Array.isArray(raw) ? raw : (raw && raw.companies) || [];
      return adapterResult({
        source: 'injected_discover',
        sourceType: SOURCE_TYPES.PUBLIC_BUSINESS_DATA,
        candidates: rows
          .map((row) => toDiscoveredCompany(row, searchDefinition, 'injected_discover'))
          .filter(Boolean),
        coverage: { queries: 1 },
      });
    },
  };
}

function createPlacesDiscoveryAdapter(opts = {}) {
  const provider =
    opts.placesProvider ||
    createPlacesProvider({
      apiKey: opts.apiKey || process.env.GOOGLE_PLACES_KEY || '',
      fetchImpl: opts.fetchImpl,
    });
  return {
    id: 'public_business_places',
    sourceType: SOURCE_TYPES.PUBLIC_BUSINESS_DATA,
    required: false,
    available() {
      return Boolean(provider && typeof provider.collectEvidence === 'function' && provider.available());
    },
    async discover(searchDefinition) {
      if (!this.available()) {
        return adapterResult({
          source: 'public_business_places',
          sourceType: SOURCE_TYPES.PUBLIC_BUSINESS_DATA,
          available: false,
          errors: [
            {
              code: 'adapter_unavailable',
              message: 'Candidate discovery provider unavailable.',
            },
          ],
        });
      }

      return withPlacesContext(
        buildPlacesContextFromDiscovery({
          searchDefinition,
          caller: 'DiscoveryAdapters',
        }),
        async () => {
          const evidenceRequest = searchDefinition.evidenceRequest || null;
          const candidates = [];
          const errors = [];

          if (evidenceRequest) {
            try {
              const hits = await provider.collectEvidence(evidenceRequest);
              const execution = provider.lastExecution || null;
              for (const hit of hits || []) {
                const mapped = toDiscoveredCompany(hit, searchDefinition, 'public_business_places');
                if (mapped) candidates.push(mapped);
              }
              if (execution && Array.isArray(execution.errors) && execution.errors.length) {
                errors.push(...execution.errors);
              }
              return adapterResult({
                source: 'public_business_places',
                sourceType: SOURCE_TYPES.PUBLIC_BUSINESS_DATA,
                candidates,
                coverage: {
                  evidenceType: evidenceRequest.evidenceType,
                  segment: evidenceRequest.segment,
                  cities: (evidenceRequest.geography && evidenceRequest.geography.cities) || [],
                  execution,
                },
                errors,
                execution,
                available: !(execution && execution.abortReason === 'provider_unavailable'),
              });
            } catch (err) {
              rethrowResearchProviderControl(err);
              errors.push({
                code: 'provider_error',
                ...(['facility_research_identity_only', 'facility_research_request_scope_mismatch'].includes(err.code)
                  ? { causeCode: err.code } : {}),
                message: err.message || String(err),
                evidenceRequest,
              });
              return adapterResult({
                source: 'public_business_places',
                sourceType: SOURCE_TYPES.PUBLIC_BUSINESS_DATA,
                candidates,
                coverage: { evidenceType: evidenceRequest.evidenceType },
                errors,
                execution: provider.lastExecution || null,
              });
            }
          }

          return discoverPlacesLegacySegment({
            provider,
            searchDefinition,
            toDiscoveredCompany,
            adapterResult,
          });
        }
      );
    },
  };
}

async function discoverPlacesLegacySegment({
  provider,
  searchDefinition,
  toDiscoveredCompany,
  adapterResult,
}) {
  const geo = searchDefinition.geography && searchDefinition.geography.label;
  const segments = searchDefinition.segments || [];
  const queries = (segments.length ? segments : [searchDefinition.businessNeed || 'commercial'])
    .map((segment) => ({
      industry: String(segment).replace(/_/g, ' '),
      location: geo,
      limit: 20,
    }));
  const candidates = [];
  const errors = [];
  const execution = createProviderExecution();
  let attemptedQueries = 0;
  let hasExecution = false;
  for (const query of queries) {
    attemptedQueries++;
    try {
      const hits = await provider.search(query);
      for (const hit of hits || []) {
        const mapped = toDiscoveredCompany(hit, searchDefinition, 'public_business_places');
        if (mapped) candidates.push(mapped);
      }
      // Capture each segment before the provider overwrites lastExecution.
      // Provider errors already contain only sanitized status/endpoint metadata.
      const segmentExecution = provider.lastExecution;
      if (segmentExecution) {
        hasExecution = true;
        execution.executed ||= segmentExecution.executed === true;
        execution.abortReason = segmentExecution.abortReason || execution.abortReason;
        execution.queries.push(...(segmentExecution.queries || []));
        for (const key of ['queries', 'results', 'retries', 'latencyMs']) {
          execution.totals[key] += Number(segmentExecution.totals?.[key]) || 0;
        }
        execution.quota = segmentExecution.quota || execution.quota;
        const providerErrors = Array.isArray(segmentExecution.errors) ? segmentExecution.errors : [];
        errors.push(...providerErrors);
        execution.errors.push(...providerErrors);
        if (providerErrors.some(error => error.googleStatus === 'REQUEST_DENIED')) break;
      }
    } catch (err) {
      rethrowResearchProviderControl(err);
      errors.push({
        code: 'provider_error',
        message: err.message || String(err),
        query,
      });
    }
  }
  return adapterResult({
    source: 'public_business_places',
    sourceType: SOURCE_TYPES.PUBLIC_BUSINESS_DATA,
    candidates,
    coverage: { queries: attemptedQueries, legacy: true },
    errors,
    execution: hasExecution ? execution : null,
  });
}

function createSocialStubAdapter(channel, sourceType) {
  return {
    id: channel,
    sourceType,
    required: false,
    available() {
      return false;
    },
    async discover() {
      return adapterResult({
        source: channel,
        sourceType,
        available: false,
        errors: [
          {
            code: 'social_unavailable',
            message: `${channel} social intelligence is not required for candidate discovery.`,
          },
        ],
      });
    },
  };
}

function createWebsiteInvestigationAdapter(opts = {}) {
  const fetchImpl =
    opts.fetchImpl ||
    (typeof fetch === 'function'
      ? fetch.bind(globalThis)
      : null);

  return {
    id: 'company_websites',
    sourceType: SOURCE_TYPES.COMPANY_WEBSITES,
    required: false,
    available() {
      return typeof fetchImpl === 'function' || typeof opts.inspectWebsite === 'function';
    },
    async discover(searchDefinition) {
      const evidenceRequest = searchDefinition.evidenceRequest || null;
      const website =
        (evidenceRequest && (evidenceRequest.website || evidenceRequest.entity?.website)) ||
        (searchDefinition.targetEntity && searchDefinition.targetEntity.website) ||
        null;

      if (!website) {
        return adapterResult({
          source: 'company_websites',
          sourceType: SOURCE_TYPES.COMPANY_WEBSITES,
          candidates: [],
          coverage: { skipped: true, reason: 'no_target_website' },
          errors: [],
          available: true,
        });
      }

      if (typeof opts.inspectWebsite === 'function') {
        const inspected = await opts.inspectWebsite({ website, evidenceRequest, searchDefinition });
        return adapterResult({
          source: 'company_websites',
          sourceType: SOURCE_TYPES.COMPANY_WEBSITES,
          candidates: (inspected.candidates || []).map((row) =>
            toDiscoveredCompany(row, searchDefinition, 'company_websites')
          ).filter(Boolean),
          coverage: inspected.coverage || { website },
          errors: inspected.errors || [],
        });
      }

      const entityName =
        (evidenceRequest && (evidenceRequest.businessName || evidenceRequest.entity?.name)) ||
        null;
      const signals = [];
      if (/str|vacation rental|short-term rental|airbnb|vrbo/i.test(String(website))) {
        signals.push({ type: 'portfolio_growth', label: 'Website URL suggests STR/vacation rental focus.' });
      }

      return adapterResult({
        source: 'company_websites',
        sourceType: SOURCE_TYPES.COMPANY_WEBSITES,
        candidates: [
          toDiscoveredCompany(
            {
              id: evidenceRequest?.candidateId || evidenceRequest?.entity?.id || `web-${website}`,
              name: entityName || 'Website target',
              website,
              signals,
              evidence: [
                {
                  kind: evidenceRequest?.evidenceType || 'website',
                  label: `Investigated ${website}`,
                  source: 'company_website',
                },
              ],
            },
            searchDefinition,
            'company_websites'
          ),
        ].filter(Boolean),
        coverage: { website, evidenceType: evidenceRequest?.evidenceType || null },
      });
    },
  };
}

function defaultDiscoveryAdapters(opts = {}) {
  const adapters = [];
  if (Array.isArray(opts.discoveryAdapters)) {
    adapters.push(...opts.discoveryAdapters);
  }
  if (typeof opts.discover === 'function') {
    adapters.push(createInjectedDiscoverAdapter(opts.discover));
  }
  const allowPlaces =
    opts.enablePlaces === true ||
    (opts.companies === undefined && typeof opts.discover !== 'function' && !opts.discoveryAdapters);
  if (allowPlaces) {
    adapters.push(createPlacesDiscoveryAdapter(opts));
  }
  const triggerLanes = opts.triggerEventResearch?.discoveryLanes
    || opts.searchDefinition?.triggerEventResearch?.discoveryLanes;
  if (opts.enableGovernmentProcurement === true || triggerLanes?.governmentProcurement === true) {
    adapters.push(require('../../../services/anchorGovernmentProcurementDiscovery').createGovernmentProcurementAdapter(opts.governmentProcurement || {}));
  }
  const triggerResearch = opts.triggerEventResearch || opts.searchDefinition?.triggerEventResearch;
  const hasPublicTriggerObjectives = triggerResearch?.objectives?.some(
    (o) => (o.discoveryChannels || []).includes('public_business_data')
      && o.remainingCount > 0,
  );
  if (hasPublicTriggerObjectives || opts.enableTriggerEventPublicWeb === true) {
    adapters.push(require('../../../services/anchorTriggerEventPublicWebDiscovery').createTriggerEventPublicWebAdapter({
      ...opts.triggerEventPublicWeb,
      searchFn: opts.searchFn,
      fetchPage: opts.fetchPage,
      placesProvider: opts.placesProvider,
      fixtures: opts.triggerEventFixtures,
      mode: opts.triggerEventDiscoveryMode,
    }));
  }
  adapters.push(createWebsiteInvestigationAdapter(opts));
  adapters.push(createSocialStubAdapter('linkedin', SOURCE_TYPES.LINKEDIN));
  adapters.push(createSocialStubAdapter('facebook', SOURCE_TYPES.FACEBOOK));
  adapters.push(createSocialStubAdapter('instagram', SOURCE_TYPES.INSTAGRAM));
  return adapters;
}

/**
 * Run discovery adapters independently. One source failure does not collapse
 * the investigation. Social adapters are recorded as unavailable, never required.
 *
 * @returns {Promise<object>} CandidateDiscoveryResult
 */
async function discoverCandidates(searchDefinition, adapters = []) {
  const candidates = [];
  const errors = [];
  const sourceReports = [];
  const providerReceipts = [];
  const sourceTypesChecked = [];
  const sourceTypesUnavailable = [];

  for (const adapter of adapters) {
    if (!adapter) continue;
    const sourceType = adapter.sourceType || SOURCE_TYPES.PUBLIC_BUSINESS_DATA;
    const isSocial = [
      SOURCE_TYPES.LINKEDIN,
      SOURCE_TYPES.FACEBOOK,
      SOURCE_TYPES.INSTAGRAM,
    ].includes(sourceType);
    if (typeof adapter.available === 'function' && !adapter.available()) {
      sourceTypesUnavailable.push(sourceType);
      providerReceipts.push(buildDiscoveryProviderReport({ errors: [{ code: 'adapter_unavailable' }] }, adapter, { status: 'skipped' }));
      sourceReports.push(
        adapterResult({
          source: adapter.id || sourceType,
          sourceType,
          available: false,
          errors: isSocial
            ? []
            : [{ code: 'adapter_unavailable', message: `${adapter.id || sourceType} unavailable.` }],
        })
      );
      continue;
    }
    let receiptRecorded = false;
    try {
      const report = await adapter.discover(searchDefinition);
      sourceReports.push(report);
      const unavailable = report.available === false;
      providerReceipts.push(buildDiscoveryProviderReport(report, adapter, {
        evidenceType: searchDefinition.evidenceRequest?.evidenceType,
      }));
      receiptRecorded = true;
      if (unavailable) {
        sourceTypesUnavailable.push(sourceType);
        errors.push(...(report.errors || []));
        continue;
      }
      sourceTypesChecked.push(sourceType);
      for (const row of report.candidates || []) {
        candidates.push(row);
      }
      if (report.errors && report.errors.length) {
        errors.push(...report.errors);
      }
    } catch (err) {
      rethrowResearchProviderControl(err);
      sourceTypesUnavailable.push(sourceType);
      const failure = {
        code: 'provider_error',
        message: err.message || String(err),
        source: adapter.id || sourceType,
      };
      errors.push(failure);
      if (!receiptRecorded) {
        providerReceipts.push(buildDiscoveryProviderReport({ errors: [failure] }, adapter, { status: 'failed' }));
      }
      sourceReports.push(
        adapterResult({
          source: adapter.id || sourceType,
          sourceType,
          available: true,
          errors: [failure],
        })
      );
    }
  }

  return {
    candidates,
    source: sourceReports.map((r) => r.source),
    coverage: {
      adapterCount: adapters.length,
      succeeded: sourceTypesChecked.length,
      failed: sourceTypesUnavailable.length,
    },
    errors,
    sourceReports,
    providerReceipts,
    sourceTypesChecked: [...new Set(sourceTypesChecked)],
    sourceTypesUnavailable: [...new Set(sourceTypesUnavailable)],
  };
}

module.exports = {
  adapterResult,
  toDiscoveredCompany,
  createExistingIntelligenceAdapter,
  createInjectedDiscoverAdapter,
  createPlacesDiscoveryAdapter,
  createWebsiteInvestigationAdapter,
  createSocialStubAdapter,
  defaultDiscoveryAdapters,
  discoverCandidates,
};
