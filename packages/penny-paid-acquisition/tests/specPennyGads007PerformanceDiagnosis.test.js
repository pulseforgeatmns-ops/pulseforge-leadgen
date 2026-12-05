'use strict';

/**
 * SPEC-PENNY-GADS-007 — Performance diagnosis + Living Workspace contract.
 */

const { describe, it } = require('node:test');
const assert = require('node:assert/strict');
const path = require('node:path');
const fs = require('node:fs');

const { buildPerformanceFunnel, COVERAGE } = require('../performanceFunnel');
const { buildCampaignPerformanceDiagnosis } = require('../campaignPerformanceDiagnosis');
const { buildKeywordPerformanceDiagnosis, KEYWORD_CLASS } = require('../keywordPerformanceDiagnosis');
const {
  classifySearchTermIntent,
  buildSearchTermIntentDiagnosis,
  INTENT,
  RELEVANCE,
} = require('../searchTermIntentDiagnosis');
const {
  buildLeadQualityDiagnosis,
  DROP_OFF,
  LEAD_QUALITY,
} = require('../leadQualityDiagnosis');
const {
  buildPerformanceDiagnoses,
  DIAGNOSIS_CODE,
  EVIDENCE_KIND,
} = require('../performanceDiagnosticEngine');
const {
  buildPerformanceRecommendations,
  RECOMMENDATION_TYPE,
} = require('../performanceRecommendations');
const { buildVisualWorkspaceGate7Contract } = require('../visualWorkspaceGate7Contract');
const { runGoogleAdsGate7Audit, ANCHOR_CLIENT_ID } = require('../googleAdsGate7Audit');
const { assertGate7SourcesExcludeMutateEndpoints } = require('../gate7SourceSafety');
const {
  aggregateRevenueAttributionMetrics,
  buildRevenueAttributionRecords,
  LINKAGE_STATUS,
} = require('../revenueAttributionReadModel');
const { AVAILABILITY } = require('../types');

const REPO_ROOT = path.join(__dirname, '..', '..', '..');

function googleRecord(overrides = {}) {
  return {
    leadId: overrides.leadId || 'wt-1',
    walkthroughActionId: overrides.leadId || 'wt-1',
    prospectId: overrides.prospectId || 'p-1',
    googleAttributed: overrides.googleAttributed !== false,
    observedAt: '2026-11-05T12:00:00.000Z',
    acquisition: {
      source: 'google',
      medium: 'cpc',
      campaignId: overrides.campaignId === undefined ? '1001' : overrides.campaignId,
      gclidPresent: true,
      gbraidPresent: false,
      wbraidPresent: false,
      leadSource: 'google_ads',
      attributionStatus: 'deterministic',
      provenance: { walkthroughActionId: overrides.leadId || 'wt-1', immutable: true },
    },
    qualification: {
      status: Object.prototype.hasOwnProperty.call(overrides, 'qualificationStatus')
        ? overrides.qualificationStatus
        : 'PENDING_REVIEW',
      reviewId: Object.prototype.hasOwnProperty.call(overrides, 'reviewId')
        ? overrides.reviewId
        : 'rev-1',
      linkageStatus: overrides.qualificationLinkage || LINKAGE_STATUS.LINKED,
      opportunityCreationReady: overrides.opportunityCreationReady || false,
      decisionNote: overrides.decisionNote || null,
      evidenceStatus: 'KNOWN',
    },
    opportunity: {
      opportunityId: overrides.opportunityId || null,
      stage: overrides.opportunityStage || null,
      linkageStatus: overrides.opportunityLinkage || LINKAGE_STATUS.ABSENT,
    },
    lifecycle: {
      prospectLinkage: LINKAGE_STATUS.LINKED,
      setterStatus: 'new',
      bookedAt: null,
      wonBooked: Boolean(overrides.wonBooked),
      qualified: Boolean(overrides.qualified),
    },
    revenue: {
      recognizedRevenueCents: overrides.recognizedRevenueCents ?? 0,
      linkageStatus: LINKAGE_STATUS.ABSENT,
      evidenceStatus: overrides.revenueEvidenceStatus || 'NOT_APPLICABLE',
    },
    unresolvedReasons: [],
    contactSafe: overrides.contactSafe || {
      city: 'Manchester',
      spaceType: 'law_office',
      spaceTypeLabel: 'Law office',
      businessNamePresent: true,
    },
    attributionConfidence: 'GOOGLE_CONFIRMED',
  };
}

function platformFixture(overrides = {}) {
  return {
    availability: AVAILABILITY.AVAILABLE,
    customerId: '4171164743',
    aggregates: {
      spend: overrides.spend ?? 726.72,
      impressions: overrides.impressions ?? 12000,
      clicks: overrides.clicks ?? 180,
      platformConversions: 0,
    },
    campaigns: overrides.campaigns || [
      {
        externalCampaignId: '1001',
        name: 'Anchor Search',
        status: 'ENABLED',
        spend: 500,
        impressions: 8000,
        clicks: 120,
        platformConversions: 0,
        platformConversionValue: 0,
      },
      {
        externalCampaignId: '2002',
        name: 'Brand',
        status: 'ENABLED',
        spend: 226.72,
        impressions: 4000,
        clicks: 60,
        platformConversions: 0,
        platformConversionValue: 0,
      },
    ],
    keywords: overrides.keywords || [
      {
        text: 'commercial cleaning manchester',
        matchType: 'PHRASE',
        campaignId: '1001',
        campaignName: 'Anchor Search',
        adGroupName: 'Commercial',
        impressions: 400,
        clicks: 40,
        spend: 200,
        platformConversions: 0,
      },
      {
        text: 'cleaning jobs near me',
        matchType: 'BROAD',
        campaignId: '1001',
        campaignName: 'Anchor Search',
        adGroupName: 'Broad',
        impressions: 300,
        clicks: 25,
        spend: 150,
        platformConversions: 0,
      },
    ],
    searchTerms: overrides.searchTerms || [
      {
        searchTerm: 'commercial cleaning manchester nh',
        campaignId: '1001',
        campaignName: 'Anchor Search',
        keywordText: 'commercial cleaning manchester',
        impressions: 40,
        clicks: 8,
        spend: 40,
        platformConversions: 0,
      },
      {
        searchTerm: 'cleaning jobs manchester',
        campaignId: '1001',
        campaignName: 'Anchor Search',
        impressions: 30,
        clicks: 6,
        spend: 30,
        platformConversions: 0,
      },
      {
        searchTerm: 'house cleaning maid service',
        campaignId: '1001',
        campaignName: 'Anchor Search',
        impressions: 20,
        clicks: 5,
        spend: 25,
        platformConversions: 0,
      },
    ],
    observationWindow: { start: '2026-11-01', end: '2026-11-30', days: 30 },
    ...overrides,
  };
}

describe('SPEC-PENNY-GADS-007 — funnel metrics', () => {
  it('1. calculates funnel rates and costs when evidence permits', () => {
    const funnel = buildPerformanceFunnel({
      platform: platformFixture(),
      attributionAggregates: {
        attributedLeads: 5,
        attributedQualifiedOpportunities: 0,
        attributedWonBooked: 0,
        attributedRevenueCents: 0,
        attributedRevenueDollars: 0,
        attributedRevenueCoverage: 'COMPLETE',
        roasStatus: 'AVAILABLE',
        roas: 0,
      },
    });
    assert.equal(funnel.nodes.find((n) => n.name === 'spend').value, 726.72);
    assert.equal(funnel.rates.clickToAttributedLead.value, 5 / 180);
    assert.equal(funnel.rates.leadToQualifiedOpportunity.value, 0);
    assert.equal(funnel.costs.costPerAttributedLead.value, 726.72 / 5);
    assert.equal(funnel.revenue.roas.value, 0);
    assert.equal(funnel.revenue.roas.status, 'AVAILABLE');
  });

  it('2. preserves ZERO vs UNKNOWN', () => {
    const knownZero = buildPerformanceFunnel({
      platform: platformFixture({ spend: 100 }),
      attributionAggregates: {
        attributedLeads: 2,
        attributedQualifiedOpportunities: 0,
        attributedWonBooked: 0,
        attributedRevenueCents: 0,
        attributedRevenueDollars: 0,
        attributedRevenueCoverage: 'COMPLETE',
        roasStatus: 'AVAILABLE',
        roas: 0,
      },
    });
    assert.equal(knownZero.revenue.coverage, COVERAGE.KNOWN_ZERO);
    assert.equal(knownZero.revenue.roas.value, 0);

    const unknown = buildPerformanceFunnel({
      platform: platformFixture({ spend: 100 }),
      attributionAggregates: {
        attributedLeads: 2,
        attributedQualifiedOpportunities: 0,
        attributedWonBooked: 0,
        attributedRevenueCents: 0,
        attributedRevenueDollars: null,
        attributedRevenueCoverage: 'PARTIAL_UNKNOWN',
        googleLeadsWithUnknownRevenue: 1,
        roasStatus: 'UNAVAILABLE',
      },
    });
    assert.equal(unknown.revenue.coverage, COVERAGE.UNKNOWN);
    assert.equal(unknown.revenue.roas.value, null);
    assert.equal(unknown.revenue.roas.status, 'UNAVAILABLE');
  });
});

describe('SPEC-PENNY-GADS-007 — campaign diagnosis', () => {
  it('3. joins attributed leads by deterministic campaign_id', () => {
    const result = buildCampaignPerformanceDiagnosis({
      campaigns: platformFixture().campaigns,
      attributionRecords: [
        googleRecord({ leadId: 'wt-1', campaignId: '1001' }),
        googleRecord({ leadId: 'wt-2', campaignId: '1001', prospectId: 'p-2' }),
        googleRecord({ leadId: 'wt-3', campaignId: '2002', prospectId: 'p-3' }),
      ],
    });
    const c1 = result.campaigns.find((row) => row.campaignId === '1001');
    const c2 = result.campaigns.find((row) => row.campaignId === '2002');
    assert.equal(c1.attributedLeads, 2);
    assert.equal(c2.attributedLeads, 1);
    assert.equal(result.unassignedGoogleLeads, 0);
  });

  it('4. unknown campaign attribution is not distributed', () => {
    const result = buildCampaignPerformanceDiagnosis({
      campaigns: platformFixture().campaigns,
      attributionRecords: [
        googleRecord({ leadId: 'wt-1', campaignId: null }),
        googleRecord({ leadId: 'wt-2', campaignId: '1001', prospectId: 'p-2' }),
      ],
    });
    assert.equal(result.unassignedGoogleLeads, 1);
    assert.equal(result.campaigns.find((row) => row.campaignId === '1001').attributedLeads, 1);
    assert.equal(result.campaigns.find((row) => row.campaignId === '2002').attributedLeads, 0);
  });
});

describe('SPEC-PENNY-GADS-007 — keyword diagnosis', () => {
  it('5. classifies high-spend no-lead keywords with explicit thresholds', () => {
    const result = buildKeywordPerformanceDiagnosis({
      keywords: [
        {
          text: 'expensive no lead',
          campaignId: '1001',
          campaignName: 'A',
          impressions: 500,
          clicks: 40,
          spend: 300,
          platformConversions: 0,
        },
        {
          text: 'tiny',
          campaignId: '1001',
          campaignName: 'A',
          impressions: 5,
          clicks: 1,
          spend: 3,
          platformConversions: 0,
        },
      ],
      attributionRecords: [], // campaign has zero google leads → known-zero keyword leads
    });
    const expensive = result.keywords.find((row) => row.keyword === 'expensive no lead');
    assert.ok(expensive.classes.includes(KEYWORD_CLASS.HIGH_SPEND_NO_LEAD));
    assert.equal(expensive.attributedLeads, 0);
    assert.ok(result.thresholds.explicit);
  });
});

describe('SPEC-PENNY-GADS-007 — search-term intent', () => {
  it('6. classifies commercial vs employment vs residential intents', () => {
    assert.equal(classifySearchTermIntent('commercial cleaning manchester').intent, INTENT.COMMERCIAL_CLEANING);
    assert.equal(classifySearchTermIntent('cleaning jobs manchester').intent, INTENT.EMPLOYMENT);
    assert.equal(classifySearchTermIntent('house cleaning maid service').intent, INTENT.MAID);
    assert.equal(classifySearchTermIntent('cleaning jobs manchester').relevance, RELEVANCE.IRRELEVANT);
  });

  it('7. negative-keyword recommendations never mutate', () => {
    const result = buildSearchTermIntentDiagnosis({
      searchTerms: platformFixture().searchTerms,
    });
    assert.ok(result.negativeKeywordCandidates.length >= 1);
    assert.equal(result.rules.noGoogleAdsMutation, true);
    for (const row of result.negativeKeywordCandidates) {
      assert.equal(row.mutationAllowed, false);
      assert.equal(row.requiresOperatorApproval, true);
    }
  });
});

describe('SPEC-PENNY-GADS-007 — lead quality + qualification drop-off', () => {
  it('8. aggregates privacy-safe lead quality', () => {
    const result = buildLeadQualityDiagnosis({
      attributionRecords: [
        googleRecord({
          leadId: 'wt-1',
          contactSafe: { city: 'Manchester', spaceType: 'law_office', spaceTypeLabel: 'Law office', businessNamePresent: true },
          qualificationStatus: 'PENDING_REVIEW',
        }),
        googleRecord({
          leadId: 'wt-2',
          prospectId: 'p-2',
          contactSafe: { city: 'Manchester', spaceType: 'residential_move', spaceTypeLabel: 'Move-in / move-out cleaning', businessNamePresent: true },
          qualificationStatus: 'PENDING_REVIEW',
          reviewId: 'rev-2',
        }),
      ],
      firstPartyEvidence: [],
    });
    assert.equal(result.aggregates.googleAttributedLeads, 2);
    assert.equal(result.aggregates.residentialCount, 1);
    assert.equal(result.aggregates.commercialCount, 1);
    assert.ok(!JSON.stringify(result.leads).includes('@'));
    assert.ok(result.leads[0].qualityTags.includes(LEAD_QUALITY.COMMERCIAL)
      || result.leads[0].qualityTags.includes(LEAD_QUALITY.SERVICEABLE));
  });

  it('9. explains qualification drop-off reasons', () => {
    const result = buildLeadQualityDiagnosis({
      attributionRecords: [
        googleRecord({ leadId: 'wt-a', qualificationLinkage: LINKAGE_STATUS.ABSENT, qualificationStatus: 'NO_REVIEW' }),
        googleRecord({
          leadId: 'wt-b',
          prospectId: 'p-b',
          qualificationStatus: 'PENDING_REVIEW',
          reviewId: 'rev-b',
        }),
        googleRecord({
          leadId: 'wt-c',
          prospectId: 'p-c',
          qualificationStatus: 'DISQUALIFIED',
          reviewId: 'rev-c',
          decisionNote: 'Outside service area',
        }),
      ],
    });
    assert.equal(result.aggregates.dropOffCounts[DROP_OFF.NEVER_ENTERED_QUALIFICATION], 1);
    assert.equal(result.aggregates.dropOffCounts[DROP_OFF.QUALIFICATION_PENDING], 1);
    assert.equal(result.aggregates.dropOffCounts[DROP_OFF.AFFIRMATIVELY_REJECTED], 1);
  });

  it('10. incomplete qualification evidence stays unresolved — not disqualified', () => {
    const result = buildLeadQualityDiagnosis({
      attributionRecords: [
        googleRecord({
          leadId: 'wt-x',
          qualificationLinkage: LINKAGE_STATUS.UNRESOLVED,
          qualificationStatus: null,
          contactSafe: { city: null, spaceType: null, spaceTypeLabel: null, businessNamePresent: false },
        }),
      ],
    });
    assert.equal(result.leads[0].qualificationDropOff.code, DROP_OFF.QUALIFICATION_UNRESOLVED);
    assert.ok(!result.leads[0].qualityTags.includes(LEAD_QUALITY.DISQUALIFIED_WITH_EVIDENCE));
    assert.equal(result.rules.lackOfEvidenceIsNotDisqualification, true);
  });
});

describe('SPEC-PENNY-GADS-007 — diagnostic engine + sample size', () => {
  it('11. sample-size confidence discipline emits INSUFFICIENT_SAMPLE_SIZE', () => {
    const pack = buildPerformanceDiagnoses({
      funnel: buildPerformanceFunnel({
        platform: platformFixture({ spend: 726.72, clicks: 40, impressions: 800 }),
        attributionAggregates: {
          attributedLeads: 5,
          attributedQualifiedOpportunities: 0,
          attributedWonBooked: 0,
          attributedRevenueCents: 0,
          attributedRevenueDollars: 0,
          attributedRevenueCoverage: 'COMPLETE',
          roasStatus: 'AVAILABLE',
          roas: 0,
        },
      }),
      platform: platformFixture({ spend: 726.72, clicks: 40, impressions: 800 }),
      attributionAggregates: {
        attributedLeads: 5,
        attributedQualifiedOpportunities: 0,
        attributedWonBooked: 0,
        attributedRevenueCents: 0,
        attributedRevenueCoverage: 'COMPLETE',
      },
      leadQualityDiagnosis: {
        aggregates: {
          googleAttributedLeads: 5,
          residentialCount: 4,
          commercialCount: 1,
          dropOffCounts: { QUALIFICATION_PENDING: 4, NEVER_ENTERED_QUALIFICATION: 1 },
          qualityCounts: { RESIDENTIAL: 4, COMMERCIAL: 1 },
        },
      },
      searchTermDiagnosis: buildSearchTermIntentDiagnosis({ searchTerms: platformFixture().searchTerms }),
      linkageCapable: true,
    });
    assert.ok(pack.diagnoses.some((row) => row.code === DIAGNOSIS_CODE.INSUFFICIENT_SAMPLE_SIZE));
    assert.ok(pack.diagnoses.some((row) => row.code === DIAGNOSIS_CODE.QUALIFICATION_DROPOFF));
    assert.ok(pack.diagnoses.some((row) => row.code === DIAGNOSIS_CODE.LEAD_QUALITY_MISMATCH));
    assert.ok(pack.diagnoses.some((row) => row.code === DIAGNOSIS_CODE.NO_ATTRIBUTED_WON_CUSTOMERS_YET));
    assert.equal(pack.sampleSize.leads, 5);
  });

  it('12. diagnostic evidence carries provenance kinds', () => {
    const pack = buildPerformanceDiagnoses({
      funnel: buildPerformanceFunnel({
        platform: platformFixture(),
        attributionAggregates: {
          attributedLeads: 5,
          attributedQualifiedOpportunities: 0,
          attributedWonBooked: 0,
          attributedRevenueCents: 0,
          attributedRevenueDollars: 0,
          attributedRevenueCoverage: 'COMPLETE',
          roasStatus: 'AVAILABLE',
        },
      }),
      platform: platformFixture(),
      attributionAggregates: {
        attributedLeads: 5,
        attributedQualifiedOpportunities: 0,
        attributedWonBooked: 0,
        attributedRevenueCents: 0,
        attributedRevenueCoverage: 'COMPLETE',
      },
      leadQualityDiagnosis: { aggregates: { googleAttributedLeads: 5, residentialCount: 0, commercialCount: 5, dropOffCounts: {}, qualityCounts: {} } },
      searchTermDiagnosis: { terms: [], negativeKeywordCandidates: [] },
      linkageCapable: true,
    });
    for (const row of pack.diagnoses) {
      assert.ok(Object.values(EVIDENCE_KIND).includes(row.evidenceKind));
      assert.equal(row.type, 'penny_diagnosis');
      assert.ok(Array.isArray(row.evidence));
    }
  });
});

describe('SPEC-PENNY-GADS-007 — visual + recommendation contracts', () => {
  it('13. visual Living Workspace contract exposes required objects', () => {
    const platform = platformFixture();
    const attributionAggregates = {
      attributedLeads: 5,
      attributedQualifiedOpportunities: 0,
      attributedWonBooked: 0,
      attributedRevenueCents: 0,
      attributedRevenueDollars: 0,
      attributedRevenueCoverage: 'COMPLETE',
      unattributedLeads: 1,
      googleLeadsWithKnownRevenue: 5,
      googleLeadsWithUnknownRevenue: 0,
      unresolvedDownstreamLinkage: 0,
      knownZeroRevenueLeads: 5,
      roasStatus: 'AVAILABLE',
    };
    const funnel = buildPerformanceFunnel({ platform, attributionAggregates });
    const campaignDiagnosis = buildCampaignPerformanceDiagnosis({
      campaigns: platform.campaigns,
      attributionRecords: [googleRecord()],
    });
    const keywordDiagnosis = buildKeywordPerformanceDiagnosis({
      keywords: platform.keywords,
      attributionRecords: [googleRecord()],
    });
    const searchTermDiagnosis = buildSearchTermIntentDiagnosis({ searchTerms: platform.searchTerms });
    const leadQualityDiagnosis = buildLeadQualityDiagnosis({ attributionRecords: [googleRecord()] });
    const diagnoses = buildPerformanceDiagnoses({
      funnel,
      platform,
      attributionAggregates,
      searchTermDiagnosis,
      leadQualityDiagnosis,
      linkageCapable: true,
    }).diagnoses;
    const contract = buildVisualWorkspaceGate7Contract({
      funnel,
      platform,
      campaignDiagnosis,
      keywordDiagnosis,
      searchTermDiagnosis,
      leadQualityDiagnosis,
      diagnoses,
      recommendations: [],
      attributionAggregates,
      observationWindow: platform.observationWindow,
    });
    const types = contract.objects.map((row) => row.type);
    assert.ok(types.includes('acquisition_funnel'));
    assert.ok(types.includes('spend_results_time_series'));
    assert.ok(types.includes('campaign_comparison'));
    assert.ok(types.includes('search_intent_waste'));
    assert.ok(types.includes('lead_outcome_flow'));
    assert.ok(types.includes('attribution_data_coverage'));
    assert.ok(types.includes('penny_diagnosis_collection'));
    assert.equal(contract.livingWorkspace, true);
    assert.equal(contract.rules.notAStaticDashboard, true);
  });

  it('14. recommendation contract never allows mutation', () => {
    const pack = buildPerformanceRecommendations({
      diagnoses: [{
        code: DIAGNOSIS_CODE.SEARCH_TERM_WASTE_OBSERVED,
        confidence: 0.8,
        evidence: ['cleaning jobs'],
        sampleSize: { leads: 5 },
      }, {
        code: DIAGNOSIS_CODE.QUALIFICATION_DROPOFF,
        confidence: 0.8,
        evidence: ['pending'],
        sampleSize: { leads: 5 },
      }],
      searchTermDiagnosis: buildSearchTermIntentDiagnosis({ searchTerms: platformFixture().searchTerms }),
      keywordDiagnosis: buildKeywordPerformanceDiagnosis({
        keywords: platformFixture().keywords,
        attributionRecords: [],
      }),
      campaignDiagnosis: buildCampaignPerformanceDiagnosis({
        campaigns: platformFixture().campaigns,
        attributionRecords: [googleRecord()],
      }),
      leadQualityDiagnosis: { aggregates: { qualityCounts: { OUTSIDE_GEOGRAPHY: 1 } } },
    });
    assert.ok(pack.recommendations.some((row) => row.recommendationType === RECOMMENDATION_TYPE.ADD_NEGATIVE_KEYWORD));
    assert.ok(pack.recommendations.some((row) => row.recommendationType === RECOMMENDATION_TYPE.INVESTIGATE_QUALIFICATION_WORKFLOW));
    for (const row of pack.recommendations) {
      assert.equal(row.mutationAllowed, false);
      assert.equal(row.googleAdsMutate, false);
      assert.equal(row.requiresOperatorApproval, true);
    }
  });
});

describe('SPEC-PENNY-GADS-007 — Gate 7 orchestrator + safety', () => {
  it('15. production verifier module requires confirm-production and is read-only', () => {
    const verifier = require('../../../scripts/verifySpecPennyGads007PerformanceDiagnosis');
    assert.equal(verifier.ANCHOR_CLIENT_ID, 10);
    assert.equal(verifier.EXPECTED_CUSTOMER_ID, '4171164743');
    const safety = verifier.assertNoMutateInGate7Code();
    assert.equal(safety.ok, true);
    assert.equal(safety.method, 'node_fs_read');
  });

  it('16. Gate 007 path contains no Google Ads mutate behavior', () => {
    const result = assertGate7SourcesExcludeMutateEndpoints({ repoRoot: REPO_ROOT });
    assert.equal(result.ok, true);
    assert.ok(result.scannedFiles >= 10);
  });

  it('17. Gate 7 report declares no DB/Ads mutation capability', async () => {
    const report = await runGoogleAdsGate7Audit({
      clientId: ANCHOR_CLIENT_ID,
      platformEvidence: platformFixture(),
      firstPartyEvidence: {
        availability: AVAILABILITY.AVAILABLE,
        observedCount: 2,
        evidence: [
          {
            evidenceId: 'wt-1',
            walkthroughActionId: 'wt-1',
            prospectId: 'p-1',
            leadSource: 'google_ads',
            attributionStatus: 'deterministic',
            campaignId: '1001',
            contactSafe: { city: 'Manchester', spaceType: 'law_office', spaceTypeLabel: 'Law office', businessNamePresent: true },
            attribution: {
              raw: { gclid: 'x', campaign_id: '1001' },
              normalized: { lead_source: 'google_ads', attribution_status: 'deterministic' },
            },
          },
          {
            evidenceId: 'wt-2',
            walkthroughActionId: 'wt-2',
            prospectId: 'p-2',
            leadSource: 'direct',
            attributionStatus: 'unattributed',
            campaignId: null,
            contactSafe: { city: 'Bedford', spaceType: 'residential_move', spaceTypeLabel: 'Move-out', businessNamePresent: true },
            attribution: {
              raw: {},
              normalized: { lead_source: 'direct', attribution_status: 'unattributed' },
            },
          },
        ],
      },
      attributionReadModel: {
        records: [
          googleRecord({ leadId: 'wt-1' }),
          {
            ...googleRecord({ leadId: 'wt-2', prospectId: 'p-2', googleAttributed: false, campaignId: null }),
            googleAttributed: false,
            attributionConfidence: 'UNATTRIBUTED',
          },
        ],
        aggregates: aggregateRevenueAttributionMetrics([
          googleRecord({ leadId: 'wt-1' }),
          { ...googleRecord({ leadId: 'wt-2', googleAttributed: false }), googleAttributed: false },
        ], { spend: 726.72 }),
        chainCapability: { opportunityToRevenueJob: 'YES', fuzzyMatchingAuthoritative: false },
        downstreamAvailability: AVAILABILITY.AVAILABLE,
      },
      downstreamReviews: [],
      expectedCustomerId: '4171164743',
      linkedCustomerId: '4171164743',
      customerIdMatches: true,
      redact: false,
    });
    assert.equal(report.pass, true);
    assert.deepEqual(report.blockers, []);
    assert.equal(report.safety.googleAdsMutateEndpointsUsed, false);
    assert.equal(report.safety.productionWrites, false);
    assert.equal(report.safety.negativeKeywordsMutated, false);
    assert.equal(report.systemCapability.googleAdsMutation, false);
    assert.equal(report.passSemantics, 'INFRASTRUCTURE_CAPABLE_NOT_PERFORMANCE_JUDGMENT');
    assert.ok(report.funnel.nodes.length >= 6);
    assert.ok(report.visualWorkspaceContract.objects.length >= 7);
  });

  it('18. no external shell dependency in Gate 7 safety scan', () => {
    const result = assertGate7SourcesExcludeMutateEndpoints({ repoRoot: REPO_ROOT });
    assert.equal(result.method, 'node_fs_read');
    const safetySource = fs.readFileSync(
      path.join(REPO_ROOT, 'packages/penny-paid-acquisition/gate7SourceSafety.js'),
      'utf8'
    );
    assert.equal(/child_process|execSync|spawnSync/.test(safetySource), false);
    assert.match(safetySource, /assertGate2SourcesExcludeMutateEndpoints/);
  });

  it('19. Gate 006 deterministic revenue traversal remains intact', () => {
    const records = buildRevenueAttributionRecords({
      firstPartyEvidence: [{
        evidenceId: 'wt-1',
        walkthroughActionId: 'wt-1',
        prospectId: 'prospect-1',
        leadSource: 'google_ads',
        attributionStatus: 'deterministic',
        campaignId: '1001',
        attribution: {
          raw: { gclid: 'g', campaign_id: '1001' },
          normalized: { lead_source: 'google_ads', attribution_status: 'deterministic' },
        },
      }],
      downstream: {
        reviews: [{
          id: 'rev-1',
          payload: {
            prospect_id: 'prospect-1',
            originating_agent_action_id: 'wt-1',
            qualification_status: 'QUALIFIED_BY_OPERATOR',
          },
        }],
        opportunities: [{
          id: 'opp-1',
          prospect_id: 'prospect-1',
          stage: 'won',
          attribution_metadata: {
            lineage: {
              qualification_review_id: 'rev-1',
              originating_walkthrough_action_id: 'wt-1',
              prospect_id: 'prospect-1',
            },
          },
        }],
        prospects: [{ id: 'prospect-1', setter_status: 'booked' }],
        jobs: [{ id: 'job-1', opportunity_id: 'opp-1', status: 'completed' }],
        payments: [{ id: 'pay-1', job_id: 'job-1', status: 'succeeded', amount_cents: 10000, refunded_amount_cents: 0 }],
        outcomes: [{
          id: 'out-1',
          prospect_id: 'prospect-1',
          opportunity_id: 'opp-1',
          job_id: 'job-1',
          collected_revenue_cents: 10000,
          outcome_status: 'paid',
        }],
        commissions: [],
      },
    });
    assert.equal(records[0].opportunity.linkageStatus, LINKAGE_STATUS.LINKED);
    assert.equal(records[0].revenue.recognizedRevenueCents, 10000);
    const aggregates = aggregateRevenueAttributionMetrics(records, { spend: 50 });
    assert.equal(aggregates.roasStatus, 'AVAILABLE');
    assert.equal(aggregates.roas, 2);
  });

  it('enforces tenant 10 isolation', async () => {
    const report = await runGoogleAdsGate7Audit({ clientId: 1 });
    assert.equal(report.pass, false);
    assert.match(report.error, /tenant 10/);
  });
});
