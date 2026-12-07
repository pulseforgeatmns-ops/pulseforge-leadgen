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
  loadTenantTimeZone,
  resolveReportingTimeZone,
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

/**
 * Living Workspace integration boundary (see the SPEC doc, "Living Workspace boundary").
 *
 * - Each object has a stable `id` and `type`, independent of any renderer. A
 *   Explore / Focus / Spatial view, or Max, addresses an object by `id`.
 * - `data` is a plain, JSON-serializable data contract (`contract` names its
 *   version). It carries no layout, order, pin, collapse, size or theme state.
 * - Layout is NOT part of this payload. The current page keeps reorder / pin /
 *   collapse in browser localStorage only; it is temporary, non-canonical and
 *   replaceable by the canonical workspace state when that exists.
 * - Max reads objects through `selectPennyAcquisitionObjects()` (or the JSON
 *   API), never by reading rendered UI.
 */
const OBJECT_CONTRACT = 'penny_acquisition_object_v1';

const OBJECT_IDS = Object.freeze({
  PERFORMANCE_STRIP: 'penny-acq-strip',
  ACQUISITION_FUNNEL: 'penny-acq-funnel',
  SPEND_VS_VALUE: 'penny-acq-spend-value',
  CAMPAIGN_ATTRIBUTION: 'penny-acq-campaigns',
  OUTCOME_LEDGER: 'penny-acq-ledger',
  PENNY_OBSERVATIONS: 'penny-acq-observations',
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
      id: OBJECT_IDS.PERFORMANCE_STRIP,
      contract: OBJECT_CONTRACT,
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
      id: OBJECT_IDS.ACQUISITION_FUNNEL,
      contract: OBJECT_CONTRACT,
      title: 'Acquisition funnel · Google Ads',
      data: model.funnel,
    },
    {
      type: OBJECT_TYPES.SPEND_VS_VALUE,
      id: OBJECT_IDS.SPEND_VS_VALUE,
      contract: OBJECT_CONTRACT,
      title: 'Spend vs business value',
      data: model.timeSeries,
    },
    {
      type: OBJECT_TYPES.CAMPAIGN_ATTRIBUTION,
      id: OBJECT_IDS.CAMPAIGN_ATTRIBUTION,
      contract: OBJECT_CONTRACT,
      title: 'Campaign & attribution performance',
      data: model.campaignPerformance,
    },
    {
      type: OBJECT_TYPES.OUTCOME_LEDGER,
      id: OBJECT_IDS.OUTCOME_LEDGER,
      contract: OBJECT_CONTRACT,
      title: 'First-party outcomes',
      data: model.ledger,
    },
    {
      type: OBJECT_TYPES.PENNY_OBSERVATIONS,
      id: OBJECT_IDS.PENNY_OBSERVATIONS,
      contract: OBJECT_CONTRACT,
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
    readModel: model.readModel,
    specRevision: model.specRevision,
    window: model.window,
    reportingTimeZone: model.reportingTimeZone,
    generatedAt: model.generatedAt,
    platform: model.platform,
    firstParty: model.firstParty,
    byScope: model.byScope,
    byAttributionClass: model.byAttributionClass,
    integrity: model.integrity,
    objects,
    composition: {
      defaultOrder: objects.map((o) => o.id),
      operatorMayReorderPinCollapse: true,
      // No layout state is served. Any reorder/pin/collapse is renderer-local.
      layoutState: {
        served: false,
        canonical: false,
        currentOwner: 'browser_local_storage',
        ephemeral: true,
        replaceableBy: 'canonical Living Workspace state',
      },
    },
  };
}

async function defaultLoadPlatform({ pool, tenantId, window, windowFor, http }) {
  // Read-only resolver: no schema-ensure DDL (CREATE/ALTER), READ ONLY transaction.
  const { resolveAdAccountsForClientReadOnly } = require('./accountResolution');
  const { readGoogleAdsGate2PlatformEvidence, readGoogleAdsAccountIdentity } = require('./adapters/googleAdsGate2Evidence');
  const accounts = await resolveAdAccountsForClientReadOnly({ clientId: tenantId, platform: PLATFORM.GOOGLE_ADS, pool });
  const account = (accounts || []).find((row) => String(row.platform).toLowerCase() === PLATFORM.GOOGLE_ADS);
  if (!account) {
    return { availability: AVAILABILITY.UNAVAILABLE, error: 'No Google Ads account linked to this workspace' };
  }
  // PENNY-GADS-008: the window is chosen in the account's own time zone before
  // any metric is read, so its boundaries never change interpretation later.
  const identity = await readGoogleAdsAccountIdentity({ account, http });
  const reportingWindow = windowFor ? windowFor(identity.timeZone) : window;
  const evidence = await readGoogleAdsGate2PlatformEvidence({
    account,
    http,
    window: {
      start: reportingWindow.start, end: reportingWindow.end, days: reportingWindow.days, label: `CUSTOM_${reportingWindow.days}_DAYS`,
    },
    // PENNY-GADS-008: historical economics include REMOVED campaigns; the
    // operational / optimization-eligible scopes are derived from status.
    campaignScope: 'historical',
  });
  // The zone that chose the window is the zone the read model counts in; if the
  // identity read failed, both fall back to the tenant zone together.
  if (evidence.accountTimeZone && evidence.accountTimeZone !== identity.timeZone) {
    evidence.accountTimeZoneObservedLater = evidence.accountTimeZone;
  }
  evidence.accountTimeZone = identity.timeZone || null;
  return { ...evidence, reportingWindow };
}

/**
 * Structured access for Max and canonical views: pick objects by stable id or
 * type from a composed workspace. Returns deep copies of plain data — no
 * rendering, no layout.
 */
function selectPennyAcquisitionObjects(workspace, { ids = null, types = null } = {}) {
  const idSet = ids ? new Set(ids) : null;
  const typeSet = types ? new Set(types) : null;
  return (workspace?.objects || [])
    .filter((o) => (!idSet || idSet.has(o.id)) && (!typeSet || typeSet.has(o.type)))
    .map((o) => JSON.parse(JSON.stringify(o)));
}

/**
 * Load + compose. `loadBundle` / `loadPlatform` are injectable for tests.
 */
async function loadPennyAcquisitionWorkspace(input = {}) {
  const tenantId = Number(input.tenantId);
  const now = input.now || new Date();
  const loadBundle = input.loadBundle || loadFirstPartyAcquisitionBundle;
  const loadPlatform = input.loadPlatform || defaultLoadPlatform;
  const loadTimeZone = input.loadTenantTimeZone
    || (input.pool ? loadTenantTimeZone : async () => ({ timeZone: null, availability: 'NOT_LOADED' }));

  // PENNY-GADS-008: the reporting window is resolved in the Google Ads account
  // time zone (read first, inside the platform load); the tenant zone is only
  // the fallback when no account zone is available.
  let tenantTimeZone = null;
  let tenantTimeZoneAvailability = 'NOT_LOADED';
  try {
    const tz = await loadTimeZone({ pool: input.pool, tenantId });
    tenantTimeZone = tz?.timeZone || null;
    tenantTimeZoneAvailability = tz?.availability || 'AVAILABLE';
  } catch (_) {
    tenantTimeZoneAvailability = 'ERROR';
  }
  const windowFor = (accountTimeZone) => resolveWindow(
    input.window || {}, now, resolveReportingTimeZone({ accountTimeZone, tenantTimeZone })
  );
  const fallbackWindow = windowFor(null);

  const [bundleResult, platformResult] = await Promise.allSettled([
    loadBundle({ pool: input.pool, tenantId }),
    loadPlatform({ pool: input.pool, tenantId, window: fallbackWindow, windowFor, http: input.http }),
  ]);
  if (bundleResult.status === 'rejected') {
    const err = bundleResult.reason || new Error('First-party evidence unavailable');
    err.code = err.code || 'FIRST_PARTY_UNAVAILABLE';
    throw err;
  }
  let platform = platformResult.status === 'fulfilled'
    ? platformResult.value
    : { availability: AVAILABILITY.ERROR, error: platformResult.reason?.message || 'Google Ads evidence read failed' };
  let window = fallbackWindow;
  if (platform && platform.reportingWindow) {
    window = platform.reportingWindow;
    const { reportingWindow, ...rest } = platform;
    platform = rest;
  }

  const model = buildFirstPartyAcquisitionReadModel({
    tenantId,
    bundle: bundleResult.value.bundle,
    platform,
    window: { start: window.start, end: window.end },
    tenantTimeZone,
    now,
  });
  const workspace = buildPennyAcquisitionWorkspace(model);
  workspace.sourceAvailability = { ...(bundleResult.value.availability || {}), tenantTimeZone: tenantTimeZoneAvailability };
  return workspace;
}

module.exports = {
  WORKSPACE,
  OBJECT_TYPES,
  OBJECT_IDS,
  OBJECT_CONTRACT,
  selectPennyAcquisitionObjects,
  buildPennyAcquisitionWorkspace,
  loadPennyAcquisitionWorkspace,
};
