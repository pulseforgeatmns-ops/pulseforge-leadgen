'use strict';

/**
 * SPEC-PENNY-GADS-005 — Penny acquisition Living Workspace composition.
 *
 * Turns the canonical first-party acquisition read model into first-class,
 * recomposable workspace objects. Read-only: no Google Ads mutation, no
 * Pulseforge writes. Platform and first-party measures stay labelled with
 * their source on every object.
 */

const { PLATFORM, AVAILABILITY } = require('./types');
const {
  SPEC,
  MEASURE_SOURCE,
  buildFirstPartyAcquisitionReadModel,
  loadFirstPartyAcquisitionBundle,
  resolveWindow,
} = require('./firstPartyAcquisitionReadModel');

const WORKSPACE = 'penny_acquisition_workspace_v1';

const OBJECT_TYPES = Object.freeze({
  PERFORMANCE_STRIP: 'performance_strip',
  ACQUISITION_FUNNEL: 'acquisition_funnel',
  SPEND_VS_VALUE: 'spend_vs_business_value',
  CAMPAIGN_ATTRIBUTION: 'campaign_attribution_performance',
  OUTCOME_LEDGER: 'outcome_ledger',
  PENNY_OBSERVATIONS: 'penny_observations',
});

function metric(id, label, value, { unit = 'count', source, status = null, note = null } = {}) {
  return { id, label, value: value == null ? null : value, unit, source, status, note };
}

function buildPennyAcquisitionWorkspace(model) {
  const m = model.metrics;
  const p = model.platform;
  const objects = [
    {
      type: OBJECT_TYPES.PERFORMANCE_STRIP,
      id: 'penny-acq-strip',
      title: 'Performance',
      data: {
        businessOutcomes: [
          metric('ad_spend', 'Ad spend', p.spendCents, { unit: 'usd_cents', source: MEASURE_SOURCE.GOOGLE_PLATFORM, status: p.availability }),
          metric('clicks', 'Clicks', p.clicks, { source: MEASURE_SOURCE.GOOGLE_PLATFORM, status: p.availability }),
          metric('captured_leads', 'Captured leads', m.capturedLeads.value, { source: MEASURE_SOURCE.PULSEFORGE_FIRST_PARTY }),
          metric('booked_customers', 'Booked customers', m.bookedCustomers.value, { source: MEASURE_SOURCE.PULSEFORGE_FIRST_PARTY }),
          metric('booked_revenue', 'Booked revenue', m.bookedRevenueCents.cents, {
            unit: 'usd_cents', source: MEASURE_SOURCE.PULSEFORGE_FIRST_PARTY, status: m.bookedRevenueCents.status,
            note: 'Booked, not collected',
          }),
          metric('collected_revenue', 'Collected revenue', m.collectedRevenueCents.cents, {
            unit: 'usd_cents', source: MEASURE_SOURCE.PULSEFORGE_FIRST_PARTY, status: m.collectedRevenueCents.status,
            note: 'Money received',
          }),
        ],
        platformSignals: [
          metric('platform_conversions', 'Google platform conversions', p.platformConversions, {
            source: MEASURE_SOURCE.GOOGLE_PLATFORM, status: p.availability, note: 'Google-reported; not a Pulseforge outcome',
          }),
          metric('platform_conversion_value', 'Google platform conversion value', p.platformConversionValueCents, {
            unit: 'usd_cents', source: MEASURE_SOURCE.GOOGLE_PLATFORM, status: p.availability,
          }),
        ],
        ratios: {
          costPerCapturedLeadCents: m.costPerCapturedLeadCents,
          costPerQualifiedLeadCents: m.costPerQualifiedLeadCents,
          costPerBookedCustomerCents: m.costPerBookedCustomerCents,
          bookedRoas: m.bookedRoas,
          collectedRoas: m.collectedRoas,
          ctr: p.ctr,
          cpcCents: p.cpcCents,
        },
        qualifiedLeads: m.qualifiedLeads.value,
        completedRevenue: m.completedRevenueCents,
      },
    },
    {
      type: OBJECT_TYPES.ACQUISITION_FUNNEL,
      id: 'penny-acq-funnel',
      title: 'Acquisition funnel · Google Ads',
      data: model.funnel,
    },
    {
      type: OBJECT_TYPES.SPEND_VS_VALUE,
      id: 'penny-acq-spend-value',
      title: 'Spend vs business value',
      data: model.timeSeries,
    },
    {
      type: OBJECT_TYPES.CAMPAIGN_ATTRIBUTION,
      id: 'penny-acq-campaigns',
      title: 'Campaign & attribution performance',
      data: model.campaignPerformance,
    },
    {
      type: OBJECT_TYPES.OUTCOME_LEDGER,
      id: 'penny-acq-ledger',
      title: 'First-party outcomes',
      data: model.ledger,
    },
    {
      type: OBJECT_TYPES.PENNY_OBSERVATIONS,
      id: 'penny-acq-observations',
      title: 'Penny observations',
      data: { observations: model.observations, readOnly: true, mutationAllowed: false },
    },
  ];
  return {
    spec: SPEC,
    workspace: WORKSPACE,
    agent: 'penny',
    livingWorkspace: true,
    readOnly: true,
    googleAdsMutation: false,
    tenantId: model.tenantId,
    window: model.window,
    generatedAt: model.generatedAt,
    platform: model.platform,
    firstParty: model.firstParty,
    byScope: model.byScope,
    integrity: model.integrity,
    objects,
    composition: {
      defaultOrder: objects.map((o) => o.id),
      operatorMayReorderPinCollapse: true,
      persistence: 'client (per tenant)',
    },
  };
}

async function defaultLoadPlatform({ pool, tenantId, window, http }) {
  const { resolveAdAccountsForClient } = require('./accountResolution');
  const { readGoogleAdsGate2PlatformEvidence } = require('./adapters/googleAdsGate2Evidence');
  const accounts = await resolveAdAccountsForClient({ clientId: tenantId, platform: PLATFORM.GOOGLE_ADS, pool });
  const account = (accounts || []).find((row) => String(row.platform).toLowerCase() === PLATFORM.GOOGLE_ADS);
  if (!account) {
    return { availability: AVAILABILITY.UNAVAILABLE, error: 'No Google Ads account linked to this workspace' };
  }
  return readGoogleAdsGate2PlatformEvidence({
    account,
    http,
    window: { start: window.start, end: window.end, days: window.days, label: `CUSTOM_${window.days}_DAYS` },
  });
}

/**
 * Load + compose. `loadBundle` / `loadPlatform` are injectable for tests.
 */
async function loadPennyAcquisitionWorkspace(input = {}) {
  const tenantId = Number(input.tenantId);
  const now = input.now || new Date();
  const window = resolveWindow(input.window || {}, now);
  const loadBundle = input.loadBundle || loadFirstPartyAcquisitionBundle;
  const loadPlatform = input.loadPlatform || defaultLoadPlatform;

  const [bundleResult, platformResult] = await Promise.allSettled([
    loadBundle({ pool: input.pool, tenantId }),
    loadPlatform({ pool: input.pool, tenantId, window, http: input.http }),
  ]);
  if (bundleResult.status === 'rejected') {
    const err = bundleResult.reason || new Error('First-party evidence unavailable');
    err.code = err.code || 'FIRST_PARTY_UNAVAILABLE';
    throw err;
  }
  const platform = platformResult.status === 'fulfilled'
    ? platformResult.value
    : { availability: AVAILABILITY.ERROR, error: platformResult.reason?.message || 'Google Ads evidence read failed' };

  const model = buildFirstPartyAcquisitionReadModel({
    tenantId,
    bundle: bundleResult.value.bundle,
    platform,
    window,
    now,
  });
  const workspace = buildPennyAcquisitionWorkspace(model);
  workspace.sourceAvailability = bundleResult.value.availability || {};
  return workspace;
}

module.exports = {
  WORKSPACE,
  OBJECT_TYPES,
  buildPennyAcquisitionWorkspace,
  loadPennyAcquisitionWorkspace,
};
