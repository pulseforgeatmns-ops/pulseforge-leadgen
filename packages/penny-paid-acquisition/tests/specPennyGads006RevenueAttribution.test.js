'use strict';

/**
 * SPEC-PENNY-GADS-006 — Revenue attribution linkage read model + Gate 6 audit.
 */

const { describe, it, beforeEach } = require('node:test');
const assert = require('node:assert/strict');
const path = require('node:path');

const {
  buildRevenueAttributionRecords,
  aggregateRevenueAttributionMetrics,
  loadRevenueAttributionReadModel,
  LINKAGE_STATUS,
  REVENUE_EVIDENCE_STATUS,
  ATTRIBUTION_CONFIDENCE,
} = require('../revenueAttributionReadModel');
const {
  runGoogleAdsGate6Audit,
  ANCHOR_CLIENT_ID,
  DIAGNOSIS,
} = require('../googleAdsGate6Audit');
const { buildVisualWorkspaceGate6Contract, METRIC_STATUS } = require('../visualWorkspaceGate6Contract');
const { buildAttributionMetadataSnapshot, EXTERNAL_ATTRIBUTION_KEYS } = require('../../../lib/leadQualificationOpportunityAdmission');
const { assertGate6SourcesExcludeMutateEndpoints } = require('../gate6SourceSafety');
const { AVAILABILITY } = require('../types');
const { FIELD_STATE, buildAnchorWebsiteAttributionAudit } = require('../anchorAttributionCaptureAudit');
const { mapAgentActionToEvidence } = require('../FirstPartyAttributionEvidence');

const REPO_ROOT = path.join(__dirname, '..', '..', '..');

function googleLead(overrides = {}) {
  return {
    kind: 'first_party_attributed_lead',
    evidenceId: overrides.evidenceId || 'wt-1',
    walkthroughActionId: overrides.walkthroughActionId || overrides.evidenceId || 'wt-1',
    prospectId: overrides.prospectId === undefined ? 'prospect-1' : overrides.prospectId,
    observedAt: '2026-11-05T12:00:00.000Z',
    leadSource: overrides.leadSource || 'google_ads',
    attributionStatus: overrides.attributionStatus || 'deterministic',
    campaignId: overrides.campaignId || '1001',
    sourceKind: 'FIRST_PARTY_ATTRIBUTION',
    attribution: {
      raw: {
        gclid: overrides.gclid === undefined ? 'gclid-abc' : overrides.gclid,
        campaign_id: overrides.campaignId || '1001',
        utm_source: 'google',
        utm_medium: 'cpc',
        utm_campaign: 'anchor-search',
        ...(overrides.raw || {}),
      },
      normalized: {
        lead_source: overrides.leadSource || 'google_ads',
        attribution_status: overrides.attributionStatus || 'deterministic',
      },
      provenance: { sourceKind: 'FIRST_PARTY_ATTRIBUTION' },
    },
    ...overrides.extra,
  };
}

function unattributedLead(overrides = {}) {
  return googleLead({
    evidenceId: 'wt-unattr',
    walkthroughActionId: 'wt-unattr',
    prospectId: 'prospect-unattr',
    leadSource: 'direct',
    attributionStatus: 'unattributed',
    gclid: null,
    raw: { landing_page_url: 'https://goanchorcleaning.com/' },
    ...overrides,
  });
}

function platformFixture(overrides = {}) {
  return {
    availability: AVAILABILITY.AVAILABLE,
    customerId: '4171164743',
    aggregates: {
      spend: overrides.spend ?? 100,
      impressions: overrides.impressions ?? 1000,
      clicks: overrides.clicks ?? 50,
      platformConversions: overrides.platformConversions ?? 0,
    },
    campaigns: [{ campaignId: '1001', spend: 100 }],
    observationWindow: { start: '2026-11-01', end: '2026-11-14', days: 14 },
    conversionTrackingState: 'CONFIGURED_AND_REPORTING',
    keywords: [],
    searchTerms: [],
    ...overrides,
  };
}

describe('SPEC-PENNY-GADS-006 — click id provenance on opportunity admission', () => {
  it('snapshots gclid/gbraid/wbraid into attribution_metadata.external', () => {
    assert.ok(EXTERNAL_ATTRIBUTION_KEYS.includes('gclid'));
    assert.ok(EXTERNAL_ATTRIBUTION_KEYS.includes('gbraid'));
    assert.ok(EXTERNAL_ATTRIBUTION_KEYS.includes('wbraid'));
    const snapshot = buildAttributionMetadataSnapshot('review-1', {
      prospect_id: 'prospect-1',
      originating_agent_action_id: 'wt-1',
      attribution: {
        raw: {
          gclid: 'gclid-1',
          gbraid: 'gbraid-1',
          wbraid: 'wbraid-1',
          utm_source: 'google',
          campaign_id: '1001',
        },
        normalized: { lead_source: 'google_ads', attribution_status: 'deterministic' },
      },
    });
    assert.equal(snapshot.external.gclid, 'gclid-1');
    assert.equal(snapshot.external.gbraid, 'gbraid-1');
    assert.equal(snapshot.external.wbraid, 'wbraid-1');
    assert.equal(snapshot.lineage.prospect_id, 'prospect-1');
    assert.equal(snapshot.lineage.originating_walkthrough_action_id, 'wt-1');
  });

  it('website audit marks click ids persisted on opportunity external keys', () => {
    const audit = buildAnchorWebsiteAttributionAudit();
    for (const field of ['gclid', 'gbraid', 'wbraid']) {
      const row = audit.fields.find((entry) => entry.field === field);
      assert.equal(row.revenueOpportunityExternal, FIELD_STATE.CAPTURED_AND_PERSISTED);
    }
  });
});

describe('SPEC-PENNY-GADS-006 — first-party evidence carries prospectId', () => {
  it('mapAgentActionToEvidence emits durable prospect linkage', () => {
    const evidence = mapAgentActionToEvidence({
      id: 42,
      created_at: '2026-11-05T12:00:00.000Z',
      payload: {
        prospect_id: 'prospect-42',
        attribution: {
          raw: { gclid: 'x', campaign_id: '1' },
          normalized: { lead_source: 'google_ads', attribution_status: 'deterministic' },
          provenance: { sourceKind: 'FIRST_PARTY_ATTRIBUTION' },
        },
      },
    });
    assert.equal(evidence.prospectId, 'prospect-42');
    assert.equal(evidence.walkthroughActionId, 42);
  });
});

describe('SPEC-PENNY-GADS-006 — record-level attribution chain', () => {
  it('1. Google lead → qualified opportunity → won job → payment/revenue', () => {
    const records = buildRevenueAttributionRecords({
      firstPartyEvidence: [googleLead()],
      downstream: {
        reviews: [{
          id: 'rev-1',
          payload: {
            prospect_id: 'prospect-1',
            originating_agent_action_id: 'wt-1',
            qualification_status: 'QUALIFIED_BY_OPERATOR',
            opportunityCreationReady: true,
          },
        }],
        opportunities: [{
          id: 'opp-1',
          prospect_id: 'prospect-1',
          stage: 'won',
          estimated_value_cents: 50000,
          attribution_metadata: {
            external: { gclid: 'gclid-abc', campaign_id: '1001' },
            lineage: {
              qualification_review_id: 'rev-1',
              originating_walkthrough_action_id: 'wt-1',
              prospect_id: 'prospect-1',
            },
          },
        }],
        prospects: [{ id: 'prospect-1', setter_status: 'booked', booked_at: '2026-11-10T00:00:00.000Z' }],
        jobs: [{ id: 'job-1', opportunity_id: 'opp-1', status: 'completed', quoted_amount_cents: 50000 }],
        payments: [{ id: 'pay-1', job_id: 'job-1', status: 'succeeded', amount_cents: 50000, refunded_amount_cents: 0 }],
        outcomes: [{
          id: 'out-1',
          prospect_id: 'prospect-1',
          opportunity_id: 'opp-1',
          job_id: 'job-1',
          collected_revenue_cents: 50000,
          outcome_status: 'paid',
        }],
        commissions: [],
      },
    });
    assert.equal(records.length, 1);
    const row = records[0];
    assert.equal(row.googleAttributed, true);
    assert.equal(row.attributionConfidence, ATTRIBUTION_CONFIDENCE.GOOGLE_CONFIRMED);
    assert.equal(row.qualification.linkageStatus, LINKAGE_STATUS.LINKED);
    assert.equal(row.opportunity.linkageStatus, LINKAGE_STATUS.LINKED);
    assert.equal(row.opportunity.stage, 'won');
    assert.equal(row.lifecycle.wonBooked, true);
    assert.equal(row.revenue.linkageStatus, LINKAGE_STATUS.LINKED);
    assert.equal(row.revenue.recognizedRevenueCents, 50000);
    assert.equal(row.revenue.evidenceStatus, REVENUE_EVIDENCE_STATUS.KNOWN);
    assert.equal(row.acquisition.gclidPresent, true);
    assert.equal(row.opportunity.attributionMetadataExternal.gclid, 'gclid-abc');
  });

  it('2. Google lead with no downstream opportunity', () => {
    const records = buildRevenueAttributionRecords({
      firstPartyEvidence: [googleLead()],
      downstream: {
        reviews: [],
        opportunities: [],
        prospects: [{ id: 'prospect-1', setter_status: 'new' }],
        jobs: [],
        payments: [],
        outcomes: [],
        commissions: [],
      },
    });
    const row = records[0];
    assert.equal(row.opportunity.linkageStatus, LINKAGE_STATUS.ABSENT);
    assert.equal(row.revenue.evidenceStatus, REVENUE_EVIDENCE_STATUS.NOT_APPLICABLE);
    assert.equal(row.revenue.recognizedRevenueCents, null);
    assert.equal(row.lifecycle.wonBooked, false);
  });

  it('3. Opportunity exists but revenue linkage unresolved (won without job)', () => {
    const records = buildRevenueAttributionRecords({
      firstPartyEvidence: [googleLead()],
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
        jobs: [],
        payments: [],
        outcomes: [],
        commissions: [],
      },
    });
    const row = records[0];
    assert.equal(row.opportunity.linkageStatus, LINKAGE_STATUS.LINKED);
    assert.equal(row.revenue.linkageStatus, LINKAGE_STATUS.UNRESOLVED);
    assert.equal(row.revenue.evidenceStatus, REVENUE_EVIDENCE_STATUS.UNKNOWN);
    assert.equal(row.revenue.recognizedRevenueCents, null);
    assert.ok(row.unresolvedReasons.includes('won_or_booked_opportunity_missing_revenue_job'));
  });

  it('4. Deterministically linked opportunity with genuine zero revenue', () => {
    const records = buildRevenueAttributionRecords({
      firstPartyEvidence: [googleLead()],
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
          stage: 'quoted',
          attribution_metadata: {
            lineage: {
              qualification_review_id: 'rev-1',
              originating_walkthrough_action_id: 'wt-1',
              prospect_id: 'prospect-1',
            },
          },
        }],
        prospects: [{ id: 'prospect-1', setter_status: 'new' }],
        jobs: [],
        payments: [],
        outcomes: [],
        commissions: [],
      },
    });
    const row = records[0];
    assert.equal(row.opportunity.linkageStatus, LINKAGE_STATUS.LINKED);
    assert.equal(row.revenue.evidenceStatus, REVENUE_EVIDENCE_STATUS.KNOWN_ZERO);
    assert.equal(row.revenue.recognizedRevenueCents, 0);
  });

  it('5. Unattributed Anchor lead is not counted as Google', () => {
    const records = buildRevenueAttributionRecords({
      firstPartyEvidence: [unattributedLead()],
      downstream: {
        reviews: [],
        opportunities: [],
        prospects: [{ id: 'prospect-unattr' }],
        jobs: [],
        payments: [],
        outcomes: [],
        commissions: [],
      },
    });
    assert.equal(records[0].googleAttributed, false);
    assert.equal(records[0].attributionConfidence, ATTRIBUTION_CONFIDENCE.UNATTRIBUTED);
    const aggregates = aggregateRevenueAttributionMetrics(records, { spend: 50 });
    assert.equal(aggregates.attributedLeads, 0);
    assert.equal(aggregates.unattributedLeads, 1);
  });

  it('6. Multiple leads/campaigns remain isolated', () => {
    const records = buildRevenueAttributionRecords({
      firstPartyEvidence: [
        googleLead({ evidenceId: 'wt-a', walkthroughActionId: 'wt-a', prospectId: 'p-a', campaignId: '1001', gclid: 'g-a' }),
        googleLead({ evidenceId: 'wt-b', walkthroughActionId: 'wt-b', prospectId: 'p-b', campaignId: '2002', gclid: 'g-b' }),
      ],
      downstream: {
        reviews: [
          { id: 'rev-a', payload: { prospect_id: 'p-a', originating_agent_action_id: 'wt-a', qualification_status: 'QUALIFIED_BY_OPERATOR' } },
          { id: 'rev-b', payload: { prospect_id: 'p-b', originating_agent_action_id: 'wt-b', qualification_status: 'PENDING_REVIEW' } },
        ],
        opportunities: [{
          id: 'opp-a',
          prospect_id: 'p-a',
          stage: 'won',
          attribution_metadata: {
            external: { gclid: 'g-a', campaign_id: '1001' },
            lineage: { qualification_review_id: 'rev-a', originating_walkthrough_action_id: 'wt-a', prospect_id: 'p-a' },
          },
        }],
        prospects: [
          { id: 'p-a', setter_status: 'booked', booked_at: '2026-11-10T00:00:00.000Z' },
          { id: 'p-b', setter_status: 'new' },
        ],
        jobs: [{ id: 'job-a', opportunity_id: 'opp-a', status: 'completed' }],
        payments: [{ id: 'pay-a', job_id: 'job-a', status: 'succeeded', amount_cents: 25000, refunded_amount_cents: 0 }],
        outcomes: [{
          id: 'out-a',
          prospect_id: 'p-a',
          opportunity_id: 'opp-a',
          job_id: 'job-a',
          collected_revenue_cents: 25000,
          outcome_status: 'paid',
        }],
        commissions: [],
      },
    });
    assert.equal(records.length, 2);
    assert.equal(records[0].opportunity.opportunityId, 'opp-a');
    assert.equal(records[0].acquisition.campaignId, '1001');
    assert.equal(records[1].opportunity.linkageStatus, LINKAGE_STATUS.ABSENT);
    assert.equal(records[1].acquisition.campaignId, '2002');
    assert.notEqual(records[0].revenue.recognizedRevenueCents, records[1].revenue.recognizedRevenueCents);
  });

  it('7. Tenant isolation — non-Anchor client refused', async () => {
    const model = await loadRevenueAttributionReadModel({
      clientId: 1,
      firstPartyEvidence: { availability: AVAILABILITY.AVAILABLE, evidence: [googleLead()], observedCount: 1 },
    });
    assert.equal(model.pass, false);
    assert.match(model.error, /tenant 10/);
  });

  it('8. Original acquisition provenance survives downstream lifecycle', () => {
    const records = buildRevenueAttributionRecords({
      firstPartyEvidence: [googleLead({ gclid: 'immutable-gclid' })],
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
          stage: 'booked',
          attribution_metadata: {
            external: { gclid: 'immutable-gclid', campaign_id: '1001' },
            lineage: {
              qualification_review_id: 'rev-1',
              originating_walkthrough_action_id: 'wt-1',
              prospect_id: 'prospect-1',
            },
          },
        }],
        prospects: [{ id: 'prospect-1', setter_status: 'booked', booked_at: '2026-11-12T00:00:00.000Z' }],
        jobs: [{ id: 'job-1', opportunity_id: 'opp-1', status: 'scheduled' }],
        payments: [],
        outcomes: [],
        commissions: [],
      },
    });
    const row = records[0];
    assert.equal(row.acquisition.provenance.walkthroughActionId, 'wt-1');
    assert.equal(row.acquisition.gclidPresent, true);
    assert.equal(row.opportunity.lineage.originating_walkthrough_action_id, 'wt-1');
    assert.equal(row.opportunity.attributionMetadataExternal.gclid, 'immutable-gclid');
  });

  it('9. Unknown does not become zero', () => {
    const records = buildRevenueAttributionRecords({
      firstPartyEvidence: [googleLead()],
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
        jobs: [],
        payments: [],
        outcomes: [],
        commissions: [],
      },
    });
    const aggregates = aggregateRevenueAttributionMetrics(records, { spend: 100 });
    assert.equal(records[0].revenue.recognizedRevenueCents, null);
    assert.equal(records[0].revenue.evidenceStatus, REVENUE_EVIDENCE_STATUS.UNKNOWN);
    assert.equal(aggregates.attributedRevenueCents, 0);
    assert.equal(aggregates.googleLeadsWithUnknownRevenue, 1);
    assert.equal(aggregates.roasStatus, 'UNAVAILABLE');
    assert.equal(aggregates.roas, null);
  });

  it('10. ROAS unavailable when revenue evidence is incomplete', () => {
    const records = buildRevenueAttributionRecords({
      firstPartyEvidence: [
        googleLead({ evidenceId: 'wt-1', walkthroughActionId: 'wt-1', prospectId: 'p-1' }),
        googleLead({ evidenceId: 'wt-2', walkthroughActionId: 'wt-2', prospectId: 'p-2', gclid: 'g2' }),
      ],
      downstream: {
        reviews: [
          { id: 'rev-1', payload: { prospect_id: 'p-1', originating_agent_action_id: 'wt-1', qualification_status: 'QUALIFIED_BY_OPERATOR' } },
          { id: 'rev-2', payload: { prospect_id: 'p-2', originating_agent_action_id: 'wt-2', qualification_status: 'QUALIFIED_BY_OPERATOR' } },
        ],
        opportunities: [
          {
            id: 'opp-1',
            prospect_id: 'p-1',
            stage: 'won',
            attribution_metadata: {
              lineage: { qualification_review_id: 'rev-1', originating_walkthrough_action_id: 'wt-1', prospect_id: 'p-1' },
            },
          },
          {
            id: 'opp-2',
            prospect_id: 'p-2',
            stage: 'won',
            attribution_metadata: {
              lineage: { qualification_review_id: 'rev-2', originating_walkthrough_action_id: 'wt-2', prospect_id: 'p-2' },
            },
          },
        ],
        prospects: [
          { id: 'p-1', setter_status: 'booked' },
          { id: 'p-2', setter_status: 'booked' },
        ],
        jobs: [{ id: 'job-1', opportunity_id: 'opp-1', status: 'completed' }],
        payments: [{ id: 'pay-1', job_id: 'job-1', status: 'succeeded', amount_cents: 40000, refunded_amount_cents: 0 }],
        outcomes: [{
          id: 'out-1',
          prospect_id: 'p-1',
          opportunity_id: 'opp-1',
          job_id: 'job-1',
          collected_revenue_cents: 40000,
          outcome_status: 'paid',
        }],
        commissions: [],
      },
    });
    const aggregates = aggregateRevenueAttributionMetrics(records, { spend: 100 });
    assert.equal(aggregates.attributedRevenueCents, 40000);
    assert.equal(aggregates.googleLeadsWithUnknownRevenue, 1);
    assert.equal(aggregates.roasStatus, 'UNAVAILABLE');
    assert.equal(aggregates.roas, null);
  });

  it('11. ROAS correctly calculated when evidence is complete', () => {
    const records = buildRevenueAttributionRecords({
      firstPartyEvidence: [googleLead()],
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
        payments: [{ id: 'pay-1', job_id: 'job-1', status: 'succeeded', amount_cents: 20000, refunded_amount_cents: 0 }],
        outcomes: [{
          id: 'out-1',
          prospect_id: 'prospect-1',
          opportunity_id: 'opp-1',
          job_id: 'job-1',
          collected_revenue_cents: 20000,
          outcome_status: 'paid',
        }],
        commissions: [],
      },
    });
    const aggregates = aggregateRevenueAttributionMetrics(records, { spend: 100 });
    assert.equal(aggregates.roasStatus, 'AVAILABLE');
    assert.equal(aggregates.roas, 2);
    assert.equal(aggregates.costPerAttributedLead, 100);
    assert.equal(aggregates.costPerWonCustomer, 100);
  });
});

describe('SPEC-PENNY-GADS-006 — visual workspace contract', () => {
  it('exposes funnel metrics and keeps ROAS unknown when coverage incomplete', async () => {
    const model = await loadRevenueAttributionReadModel({
      clientId: ANCHOR_CLIENT_ID,
      firstPartyEvidence: {
        availability: AVAILABILITY.AVAILABLE,
        observedCount: 1,
        evidence: [googleLead()],
        observationWindow: { start: '2026-11-01', end: '2026-11-14' },
      },
      downstream: {
        reviews: [],
        opportunities: [{
          id: 'opp-1',
          prospect_id: 'prospect-1',
          stage: 'won',
          attribution_metadata: {
            lineage: { originating_walkthrough_action_id: 'wt-1', prospect_id: 'prospect-1' },
          },
        }],
        prospects: [{ id: 'prospect-1', setter_status: 'booked' }],
        jobs: [],
        payments: [],
        outcomes: [],
        commissions: [],
        availability: AVAILABILITY.AVAILABLE,
      },
      spend: 80,
    });
    const contract = buildVisualWorkspaceGate6Contract({
      platform: platformFixture({ spend: 80 }),
      firstParty: { availability: AVAILABILITY.AVAILABLE, observedCount: 1, evidence: [googleLead()] },
      attributionReadModel: model,
      observationWindow: { start: '2026-11-01', end: '2026-11-14' },
    });
    const roas = contract.metrics.find((row) => row.metric === 'roas');
    assert.equal(roas.status, METRIC_STATUS.UNKNOWN);
    assert.equal(roas.value, null);
    assert.ok(contract.metrics.find((row) => row.metric === 'attributed_quote_walkthrough_leads'));
    assert.ok(contract.metrics.find((row) => row.metric === 'unresolved_attribution_count'));
    assert.ok(contract.metrics.find((row) => row.metric === 'known_vs_unknown_revenue_coverage'));
    assert.equal(contract.rules.roasRequiresCompleteRevenueCoverage, true);
  });
});

describe('SPEC-PENNY-GADS-006 — Gate 6 orchestrator', () => {
  beforeEach(() => {
    process.env.GOOGLE_ADS_CLIENT_ID = 'cid';
    process.env.GOOGLE_ADS_CLIENT_SECRET = 'sec';
    process.env.GOOGLE_ADS_DEVELOPER_TOKEN = 'dev';
  });

  it('enforces tenant 10 isolation', async () => {
    const report = await runGoogleAdsGate6Audit({ clientId: 2 });
    assert.equal(report.pass, false);
    assert.match(report.error, /tenant 10/);
  });

  it('passes capability with known-zero revenue and no fabricated ROAS collapse', async () => {
    const report = await runGoogleAdsGate6Audit({
      clientId: ANCHOR_CLIENT_ID,
      platformEvidence: platformFixture({ spend: 50 }),
      firstPartyEvidence: {
        availability: AVAILABILITY.AVAILABLE,
        observedCount: 2,
        observationWindow: { start: '2026-11-01', end: '2026-11-14' },
        evidence: [
          googleLead(),
          unattributedLead(),
        ],
      },
      downstream: {
        reviews: [],
        opportunities: [],
        prospects: [
          { id: 'prospect-1', setter_status: 'new' },
          { id: 'prospect-unattr', setter_status: 'new' },
        ],
        jobs: [],
        payments: [],
        outcomes: [],
        commissions: [],
        availability: AVAILABILITY.AVAILABLE,
      },
      expectedCustomerId: '4171164743',
      linkedCustomerId: '4171164743',
      customerIdMatches: true,
      redact: false,
    });
    assert.equal(report.pass, true);
    assert.deepEqual(report.blockers, []);
    assert.ok(report.diagnoses.some((row) => row.code === DIAGNOSIS.DOWNSTREAM_REVENUE_LINKAGE_CAPABLE));
    assert.ok(report.diagnoses.some((row) => row.code === DIAGNOSIS.ADS_TRAFFIC_WITH_ATTRIBUTED_LEADS));
    assert.equal(report.observedData.attributedLeads, 1);
    assert.equal(report.observedData.unattributedLeads, 1);
    assert.equal(report.pulseforgeLinkage.revenueAttribution.classification, 'FULL_REVENUE_ATTRIBUTION');
    assert.equal(report.systemCapability.fuzzyMatchingAuthoritative, false);
  });
});

describe('SPEC-PENNY-GADS-006 — safety', () => {
  it('12. production verifier requires no external shell utilities (node fs scan)', () => {
    const result = assertGate6SourcesExcludeMutateEndpoints({ repoRoot: REPO_ROOT });
    assert.equal(result.ok, true);
    assert.equal(result.method, 'node_fs_read');
  });

  it('13. Gate 006 path contains no Google Ads mutate behavior', () => {
    const result = assertGate6SourcesExcludeMutateEndpoints({ repoRoot: REPO_ROOT });
    assert.equal(result.ok, true);
    assert.ok(result.scannedFiles >= 6);
  });
});
