'use strict';

/**
 * SPEC-PENNY-GADS-005 Gate 2 — evidence normalization, attribution audit, safety.
 */

const { describe, it, beforeEach } = require('node:test');
const assert = require('node:assert/strict');
const { execFileSync } = require('node:child_process');
const path = require('node:path');

const {
  normalizeCampaignDailyRow,
  aggregateCampaignTotals,
  splitAggregatesByCampaignStatus,
  normalizeConversionActionRow,
  classifyConversionTrackingState,
  CONVERSION_TRACKING_STATE,
  readGoogleAdsGate2PlatformEvidence,
} = require('../adapters/googleAdsGate2Evidence');
const {
  runGoogleAdsGate2Audit,
  ANCHOR_CLIENT_ID,
  classifyLeadGoogleConfidence,
  GOOGLE_CONFIDENCE,
  BOUNDARY_STATE,
  DIAGNOSIS,
} = require('../googleAdsGate2Audit');
const { buildAnchorWebsiteAttributionAudit, FIELD_STATE } = require('../anchorAttributionCaptureAudit');
const {
  classifyRevenueAttributionCapability,
  REVENUE_ATTRIBUTION_CLASS,
} = require('../pulseforgeOutcomeLinkageAudit');
const { redactGate2Report } = require('../gate2Redaction');
const { buildVisualWorkspaceGate2Contract, METRIC_STATUS } = require('../visualWorkspaceGate2Contract');
const { buildProductionGate2Verdict } = require('../gate2ProductionVerdict');
const { buildGate2OperatorSummary } = require('../gate2OperatorSummary');
const { classifySearchTermTrafficQuality, CATEGORY } = require('../gate2SearchTermTrafficQuality');
const { diagnoseConversionTrackingDiscrepancy, HYPOTHESIS } = require('../gate2ConversionTrackingDiagnosis');
const { AVAILABILITY } = require('../types');
const productionScript = require('../../../scripts/verifySpecPennyGads005Gate2Production');

const REPO_ROOT = path.join(__dirname, '..', '..', '..');

function campaignDailyFixture(overrides = {}) {
  return {
    campaign: {
      id: '1001',
      name: 'Active Search',
      status: 'ENABLED',
      advertisingChannelType: 'SEARCH',
      ...(overrides.campaign || {}),
    },
    segments: { date: overrides.date || '2026-11-01' },
    metrics: {
      impressions: '100',
      clicks: '10',
      ctr: 0.1,
      averageCpc: '2000000',
      conversions: 0,
      conversionsValue: 0,
      costMicros: '20000000',
      ...(overrides.metrics || {}),
    },
  };
}

function mockGate2Http(fixtures = {}) {
  let campaignDailyCalls = 0;
  const dailyPages = fixtures.dailyPages || [
    { results: [campaignDailyFixture(), campaignDailyFixture({
      campaign: { id: '2002', name: 'Paused hist', status: 'PAUSED' },
      date: '2026-11-02',
    })] },
  ];
  return {
    post: async (url, body) => {
      if (url.includes('oauth2.googleapis.com/token')) {
        return { data: { access_token: 'tok' } };
      }
      const query = body?.query || '';
      if (/FROM customer/i.test(query)) {
        return { data: { results: [{ customer: { id: '4171164743', currencyCode: 'USD' } }] } };
      }
      if (/FROM campaign_budget|campaign\.id, campaign_budget/i.test(query)) {
        return { data: { results: [{ campaign: { id: 1001 }, campaignBudget: { amountMicros: '50000000' } }] } };
      }
      if (/segments\.date/i.test(query) && /FROM campaign/i.test(query)) {
        const page = dailyPages[campaignDailyCalls] || { results: [] };
        campaignDailyCalls += 1;
        return { data: page };
      }
      if (/FROM keyword_view/i.test(query)) {
        return { data: { results: [{ adGroupCriterion: { keyword: { text: 'law firm cleaning', matchType: 'PHRASE' } }, campaign: { id: 1001, name: 'A', status: 'ENABLED' }, adGroup: { name: 'G1' }, metrics: { impressions: 5, clicks: 1, costMicros: '1000000', conversions: 0 } }] } };
      }
      if (/FROM search_term_view/i.test(query)) {
        return { data: { results: [] } };
      }
      if (/FROM conversion_action/i.test(query) && /metrics/i.test(query)) {
        return { data: { results: [] } };
      }
      if (/FROM conversion_action/i.test(query)) {
        return {
          data: {
            results: [{
              conversionAction: {
                id: 1,
                name: 'Anchor Walkthrough Lead',
                status: 'ENABLED',
                type: 'WEBPAGE',
                category: 'SUBMIT_LEAD_FORM',
                primaryForGoal: true,
                includeInConversionsMetric: true,
                origin: 'WEBSITE',
                countingType: 'ONE_PER_CLICK',
                attributionModelSettings: { attributionModel: 'GOOGLE_ADS_LAST_CLICK' },
              },
            }],
          },
        };
      }
      return { data: { results: [] } };
    },
  };
}

describe('SPEC-PENNY-GADS-005 — campaign daily normalization', () => {
  it('preserves campaign status on daily rows and aggregates separately', () => {
    const rows = [
      normalizeCampaignDailyRow(campaignDailyFixture()),
      normalizeCampaignDailyRow(campaignDailyFixture({
        campaign: { id: '2002', name: 'Paused', status: 'PAUSED' },
        date: '2026-11-02',
      })),
    ];
    assert.equal(rows[0].status, 'ENABLED');
    assert.equal(rows[1].status, 'PAUSED');
    const campaigns = aggregateCampaignTotals(rows);
    assert.equal(campaigns.length, 2);
    const byStatus = splitAggregatesByCampaignStatus(campaigns);
    assert.equal(byStatus.ENABLED.campaignCount, 1);
    assert.equal(byStatus.PAUSED.campaignCount, 1);
  });

  it('distinguishes zero conversions from unknown read failure', () => {
    const ok = normalizeCampaignDailyRow(campaignDailyFixture({ metrics: { conversions: 0 } }));
    const unknown = normalizeCampaignDailyRow({
      campaign: { id: '1', name: 'x', status: 'ENABLED' },
      segments: { date: '2026-11-01' },
      metrics: { impressions: '1', clicks: '0', costMicros: '1000000' },
    });
    assert.equal(ok.conversionReadStatus, 'OK');
    assert.equal(ok.platformConversions, 0);
    assert.equal(unknown.conversionReadStatus, 'UNAVAILABLE');
    assert.equal(unknown.platformConversions, null);
  });
});

describe('SPEC-PENNY-GADS-005 — conversion actions', () => {
  it('normalizes conversion action metadata', () => {
    const row = normalizeConversionActionRow({
      conversionAction: {
        id: 99,
        name: 'Quote Request',
        status: 'ENABLED',
        type: 'WEBPAGE',
        category: 'SUBMIT_LEAD_FORM',
        primaryForGoal: true,
        includeInConversionsMetric: true,
        origin: 'WEBSITE',
        countingType: 'ONE_PER_CLICK',
        attributionModelSettings: { attributionModel: 'GOOGLE_SEARCH_ATTRIBUTION_DATA_DRIVEN' },
      },
      metrics: { conversions: 0, conversionsValue: 0 },
    });
    assert.equal(row.name, 'Quote Request');
    assert.equal(row.recentConversions, 0);
    assert.equal(row.attributionModel, 'GOOGLE_SEARCH_ATTRIBUTION_DATA_DRIVEN');
  });

  it('classifies CONFIGURED_NO_RECENT_CONVERSIONS vs reporting', () => {
    const actions = [{ status: 'ENABLED', recentConversions: 0 }];
    assert.equal(
      classifyConversionTrackingState(actions, { platformConversions: 0 }),
      CONVERSION_TRACKING_STATE.CONFIGURED_NO_RECENT_CONVERSIONS
    );
    assert.equal(
      classifyConversionTrackingState(actions, { platformConversions: 2 }),
      CONVERSION_TRACKING_STATE.CONFIGURED_AND_REPORTING
    );
  });
});

describe('SPEC-PENNY-GADS-005 — attribution identifiers', () => {
  it('classifies Google confirmed vs unattributed leads', () => {
    const confirmed = classifyLeadGoogleConfidence({
      leadSource: 'google_ads',
      attributionStatus: 'deterministic',
      attribution: { raw: { gclid: 'abc' }, normalized: { lead_source: 'google_ads', attribution_status: 'deterministic' } },
    });
  assert.equal(confirmed, GOOGLE_CONFIDENCE.GOOGLE_CONFIRMED);

    const unattributed = classifyLeadGoogleConfidence({
      leadSource: 'direct',
      attributionStatus: 'unattributed',
      attribution: { raw: { landing_page_url: 'https://goanchorcleaning.com/' } },
    });
    assert.equal(unattributed, GOOGLE_CONFIDENCE.UNATTRIBUTED);
  });

  it('repo audit marks gclid captured end-to-end except revenue external keys', () => {
    const audit = buildAnchorWebsiteAttributionAudit();
    const gclid = audit.fields.find((row) => row.field === 'gclid');
    assert.equal(gclid.websiteSession, FIELD_STATE.CAPTURED_AND_PERSISTED);
    assert.equal(gclid.agentActions, FIELD_STATE.CAPTURED_AND_PERSISTED);
    assert.equal(gclid.revenueOpportunityExternal, FIELD_STATE.NOT_IMPLEMENTED);
  });
});

describe('SPEC-PENNY-GADS-005 — revenue attribution classification', () => {
  it('is PARTIAL_ATTRIBUTION not full ROAS', () => {
    const cap = classifyRevenueAttributionCapability();
    assert.equal(cap.classification, REVENUE_ATTRIBUTION_CLASS.PARTIAL_ATTRIBUTION);
    assert.equal(cap.canAnswerRoas, false);
  });
});

describe('SPEC-PENNY-GADS-005 — Gate 2 orchestrator', () => {
  beforeEach(() => {
    process.env.GOOGLE_ADS_CLIENT_ID = 'cid';
    process.env.GOOGLE_ADS_CLIENT_SECRET = 'sec';
    process.env.GOOGLE_ADS_DEVELOPER_TOKEN = 'dev';
  });

  it('enforces tenant 10 isolation', async () => {
    const report = await runGoogleAdsGate2Audit({ clientId: 1 });
    assert.equal(report.pass, false);
    assert.match(report.error, /tenant 10/);
  });

  it('builds gap map and diagnoses with mocked platform + first party', async () => {
    const platform = await readGoogleAdsGate2PlatformEvidence({
      account: { account_id: '4171164743', refresh_token: 'ref', client_id: 10 },
      http: mockGate2Http(),
      window: { start: '2026-11-01', end: '2026-11-14', days: 14, label: 'CUSTOM' },
    });
    assert.equal(platform.availability, AVAILABILITY.AVAILABLE);
    const report = await runGoogleAdsGate2Audit({
      clientId: ANCHOR_CLIENT_ID,
      platformEvidence: platform,
      firstPartyEvidence: {
        availability: AVAILABILITY.AVAILABLE,
        observedCount: 1,
        observationWindow: platform.observationWindow,
        evidence: [{
          kind: 'first_party_attributed_lead',
          evidenceId: '1',
          observedAt: '2026-11-05T12:00:00.000Z',
          leadSource: 'google_ads',
          attributionStatus: 'deterministic',
          campaignId: '1001',
          attribution: { raw: { gclid: 'g1', campaign_id: '1001', utm_source: 'google', utm_medium: 'cpc' }, normalized: { lead_source: 'google_ads', attribution_status: 'deterministic' } },
        }],
      },
      redact: false,
    });
    assert.equal(report.safety.tenantIsolation, true);
    assert.ok(report.attributionGapMap.boundaries.length >= 8);
    assert.ok(report.diagnoses.some((row) => row.code === DIAGNOSIS.ADS_TRAFFIC_WITH_ATTRIBUTED_LEADS));
    assert.equal(report.attributionGapMap.boundaries.find((b) => b.boundary === 'attribution_capture').state,
      BOUNDARY_STATE.VERIFIED);
  });
});

describe('SPEC-PENNY-GADS-005 — production pass semantics', () => {
  it('lists safety failures in blockers (no pass=false with empty blockers)', () => {
    const verdict = buildProductionGate2Verdict({
      safety: { tenantIsolation: false, googleAdsMutateEndpointsUsed: false },
      platformEvidence: {
        availability: AVAILABILITY.AVAILABLE,
        campaigns: [{ id: '1' }],
      },
      production: { customerIdMatches: true, expectedCustomerId: '4171164743', linkedCustomerId: '4171164743' },
    });
    assert.equal(verdict.pass, false);
    assert.ok(verdict.blockers.includes('safety_contract_failed'));
    assert.equal(verdict.executionStatus, 'SUCCESS');
  });

  it('separates infra pass from attribution partial', () => {
    const verdict = buildProductionGate2Verdict({
      safety: { tenantIsolation: true, googleAdsMutateEndpointsUsed: false },
      platformEvidence: { availability: AVAILABILITY.AVAILABLE, campaigns: [{ id: '1' }] },
      pulseforgeLinkage: { revenueAttribution: { classification: REVENUE_ATTRIBUTION_CLASS.PARTIAL_ATTRIBUTION } },
      diagnoses: [{ code: DIAGNOSIS.DOWNSTREAM_REVENUE_LINKAGE_MISSING }],
      production: { customerIdMatches: true },
    });
    assert.equal(verdict.pass, true);
    assert.equal(verdict.attributionStatus, 'PARTIAL');
    assert.ok(verdict.attributionBlockers.length > 0);
  });

  it('parseArgs accepts --summary', () => {
    const opts = productionScript.parseArgs(['--confirm-production', '--summary', '--window-days=30']);
    assert.equal(opts.summary, true);
    assert.equal(opts.windowDays, 30);
  });
});

describe('SPEC-PENNY-GADS-005 — operator summary mode', () => {
  it('omits full search term dumps and includes traffic-quality aggregates', async () => {
    const terms = Array.from({ length: 120 }, (_, i) => ({
      searchTerm: `term ${i}`,
      clicks: 1,
      spend: 1,
    }));
    const summary = await buildGate2OperatorSummary({
      spec: 'SPEC-PENNY-GADS-005',
      tenantId: ANCHOR_CLIENT_ID,
      observedAt: new Date().toISOString(),
      safety: { tenantIsolation: true, googleAdsMutateEndpointsUsed: false },
      production: { expectedCustomerId: '4171164743', linkedCustomerId: '4171164743', customerIdMatches: true },
      platformEvidence: {
        availability: AVAILABILITY.AVAILABLE,
        apiVersion: 'v17',
        aggregates: { spend: 10, clicks: 2, impressions: 20, platformConversions: 0, zeroVsUnknown: 'ZERO_IS_OBSERVED' },
        campaigns: [{ externalCampaignId: '1', name: 'Search', spend: 10, clicks: 2 }],
        dailyTimeSeries: [{ date: '2026-11-01', spend: 10, clicks: 2, platformConversions: 0 }],
        conversionActions: [{ id: '1', name: 'Lead', status: 'ENABLED', category: 'SUBMIT_LEAD_FORM', includeInConversionsMetric: true, recentConversions: 0 }],
        conversionTrackingState: 'CONFIGURED_NO_RECENT_CONVERSIONS',
        searchTerms: terms,
      },
      firstPartyLeads: {
        availability: AVAILABILITY.AVAILABLE,
        observedCount: 1,
        reconciliation: [{
          leadSource: 'google_ads',
          googleAttributionConfidence: GOOGLE_CONFIDENCE.GOOGLE_CONFIRMED,
          googleClickIds: { gclid: 'x' },
          utm: { source: 'google', medium: 'cpc' },
        }],
      },
      pulseforgeLinkage: { revenueAttribution: { classification: REVENUE_ATTRIBUTION_CLASS.PARTIAL_ATTRIBUTION } },
      websiteAttribution: buildAnchorWebsiteAttributionAudit(),
      diagnoses: [{ code: DIAGNOSIS.ADS_TRAFFIC_WITH_ATTRIBUTED_LEADS, confidence: 0.7, boundary: 'pulseforge_lead', evidence: 'x' }],
      attributionGapMap: { boundaries: [] },
    });
    assert.equal(summary.mode, 'operator_summary');
    assert.ok(summary.trafficQuality.categories.length > 0);
    assert.equal(summary.trafficQuality.rowsOmittedFromSummary, 120);
    assert.ok(!('searchTerms' in summary.platform));
    assert.equal(summary.executionStatus, 'SUCCESS');
    assert.equal(summary.attributionStatus, 'PARTIAL');
  });
});

describe('SPEC-PENNY-GADS-005 — traffic quality classification', () => {
  it('classifies known negative phrases as unsupported/informational', () => {
    const result = classifySearchTermTrafficQuality([
      { searchTerm: 'move out cleaning checklist', clicks: 2, spend: 4.5 },
      { searchTerm: 'commercial office cleaning manchester', clicks: 1, spend: 8 },
    ]);
    const unsupported = result.categories.find((row) => row.category === CATEGORY.INFORMATIONAL_RESEARCH);
    const highIntent = result.categories.find((row) => row.category === CATEGORY.HIGH_INTENT_SERVICE);
    assert.ok(unsupported.spend > 0);
    assert.ok(highIntent.spend > 0);
    assert.ok(result.proposedNegativeCandidatesReadOnly.length > 0);
  });
});

describe('SPEC-PENNY-GADS-005 — conversion tracking diagnosis', () => {
  it('ranks label/id misconfiguration when repo guards block gtag conversion', () => {
    const diag = diagnoseConversionTrackingDiscrepancy({
      platform: {
        aggregates: { platformConversions: 0, zeroVsUnknown: 'ZERO_IS_OBSERVED' },
        conversionActions: [{ id: '1', status: 'ENABLED', category: 'SUBMIT_LEAD_FORM', includeInConversionsMetric: true, recentConversions: 0 }],
        conversionTrackingState: CONVERSION_TRACKING_STATE.CONFIGURED_NO_RECENT_CONVERSIONS,
      },
      firstParty: { evidence: [{ leadSource: 'google_ads' }] },
      website: buildAnchorWebsiteAttributionAudit(),
    });
    assert.ok(diag.likelyBreakRanked.includes(HYPOTHESIS.EVENT_WRONG_CONVERSION_ID_LABEL)
      || diag.likelyBreakRanked.includes(HYPOTHESIS.GTAG_SUBMIT_EVENT_NOT_FIRING));
    assert.equal(diag.semanticRule.includes('platformConversions=0'), true);
  });
});

describe('SPEC-PENNY-GADS-005 — visual metric contract', () => {
  it('exposes Living Workspace objects with observed-zero semantics', () => {
    const contract = buildVisualWorkspaceGate2Contract({
      platform: { availability: AVAILABILITY.AVAILABLE, aggregates: { spend: 10, clicks: 1, impressions: 10, platformConversions: 0, zeroVsUnknown: 'ZERO_IS_OBSERVED' }, campaigns: [], observationWindow: { start: '2026-11-01', end: '2026-11-14' }, conversionTrackingState: 'CONFIGURED_NO_RECENT_CONVERSIONS', keywords: [], searchTerms: [] },
      firstParty: { availability: AVAILABILITY.AVAILABLE, observedCount: 1, evidence: [{ leadSource: 'google_ads' }] },
      pulseforge: classifyRevenueAttributionCapability(),
      gapMap: { boundaries: [] },
      observationWindow: { start: '2026-11-01', end: '2026-11-14' },
      leadSummary: { googleAttributedLeads: 1 },
    });
    assert.ok(contract.objects.kpiStrip);
    assert.equal(contract.objects.kpiStrip.googlePlatformConversions.status, METRIC_STATUS.AVAILABLE);
    assert.equal(contract.objects.kpiStrip.googlePlatformConversions.observedZeroSemantics, 'OBSERVED_ZERO');
  });

  it('uses UNKNOWN for revenue ROAS and does not fabricate zeros for unknown leads', () => {
    const contract = buildVisualWorkspaceGate2Contract({
      platform: { availability: AVAILABILITY.AVAILABLE, aggregates: { spend: 10, clicks: 1, impressions: 10, platformConversions: 0 }, campaigns: [], observationWindow: { start: '2026-11-01', end: '2026-11-14' }, conversionTrackingState: 'CONFIGURED_NO_RECENT_CONVERSIONS', keywords: [], searchTerms: [] },
      firstParty: { availability: AVAILABILITY.AVAILABLE, observedCount: 0, evidence: [] },
      pulseforge: classifyRevenueAttributionCapability(),
      gapMap: { boundaries: [] },
      observationWindow: { start: '2026-11-01', end: '2026-11-14' },
    });
    const roas = contract.metrics.find((row) => row.metric === 'roas');
    assert.equal(roas.status, METRIC_STATUS.UNKNOWN);
    assert.equal(roas.value, null);
  });
});

describe('SPEC-PENNY-GADS-005 — safety', () => {
  it('redacts refresh-like tokens from nested reports', () => {
    const redacted = redactGate2Report({ account: { refresh_token: 'ya29.super-secret-token-value' } });
    assert.equal(redacted.account.refresh_token, '[REDACTED]');
  });

  it('Gate 2 sources do not reference googleAds:mutate', () => {
    const targets = [
      'packages/penny-paid-acquisition/adapters/googleAdsGate2Evidence.js',
      'packages/penny-paid-acquisition/googleAdsGate2Audit.js',
    ];
    let out = '';
    try {
      out = execFileSync('rg', ['-n', 'googleAds:mutate|mutateGoogleAds', ...targets.map((t) => path.join(REPO_ROOT, t))], {
        encoding: 'utf8',
        stdio: ['pipe', 'pipe', 'ignore'],
      });
    } catch (err) {
      if (err.status !== 1) throw err;
      out = '';
    }
    assert.equal(out.trim(), '');
  });
});