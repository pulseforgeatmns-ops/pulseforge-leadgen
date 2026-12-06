'use strict';

/**
 * SPEC-PENNY-GADS-005 — fixture reproducing the verified production Milan case
 * (SPEC-OUTCOME-UI-002). IDs match production; values are the verified ones.
 * Contact details are omitted.
 */

const TENANT = 10;
const MILAN_PROSPECT_ID = 'c4d34d78-c8a8-4b52-87dc-d08c802d6c15';
const MILAN_OUTCOME_ID = 'abcd3a11-096d-4ec7-8381-4474810b50b2';
const MILAN_OPPORTUNITY_ID = '58190025-5699-4c26-a2d8-a2a74ac2cb67';
const MILAN_JOB_ID = 'a4e0551a-53b7-4f4c-925e-afc852e45cfa';
const MILAN_RECEIPT_ID = '42d36bab78708f2b8f3bb2fa1c01c6ff';
const MILAN_WALKTHROUGH_ID = '0b5e1f2a-1111-4c3d-9e8f-000000000001';
const MILAN_CUSTOMER_ID = '0b5e1f2a-2222-4c3d-9e8f-000000000002';
const NOW = new Date('2026-12-06T15:00:00.000Z');
const WINDOW = { start: '2026-11-07', end: '2026-12-06' };

function googleAttribution(extraRaw = {}, status = 'deterministic') {
  return {
    raw: {
      gclid: 'Cj0KCQiA-fixture-click-id',
      utm_source: 'google',
      utm_medium: 'cpc',
      landing_page_url: 'https://anchorcleaning.example/walkthrough?gclid=Cj0KCQiA-fixture-click-id',
      ...extraRaw,
    },
    normalized: { lead_source: 'google_ads', attribution_status: status },
    provenance: { sourceKind: 'WALKTHROUGH_FORM_CAPTURE' },
  };
}

function milanBundle() {
  return {
    walkthroughs: [{
      id: MILAN_WALKTHROUGH_ID,
      client_id: TENANT,
      created_at: '2026-11-08T17:20:00.000Z',
      payload: { prospect_id: MILAN_PROSPECT_ID, attribution: googleAttribution() },
    }],
    prospects: [{ id: MILAN_PROSPECT_ID, client_id: TENANT, first_name: 'Milan', last_name: null }],
    customers: [],
    opportunities: [{
      id: MILAN_OPPORTUNITY_ID,
      client_id: TENANT,
      prospect_id: MILAN_PROSPECT_ID,
      customer_id: MILAN_CUSTOMER_ID,
      stage: 'booked',
      source: 'google_ads',
      attribution_status: 'deterministic',
      attribution_metadata: {
        sourceKind: 'WALKTHROUGH_FORM_CAPTURE',
        normalized: { lead_source: 'google_ads', attribution_status: 'deterministic' },
        external: { gclid: 'Cj0KCQiA-fixture-click-id' },
        lineage: { prospect_id: MILAN_PROSPECT_ID, originating_walkthrough_action_id: MILAN_WALKTHROUGH_ID },
      },
      estimated_value_cents: 27500,
      created_at: '2026-12-05T19:02:00.000Z',
      updated_at: '2026-12-05T19:02:01.000Z',
    }],
    jobs: [{
      id: MILAN_JOB_ID,
      client_id: TENANT,
      opportunity_id: MILAN_OPPORTUNITY_ID,
      customer_id: MILAN_CUSTOMER_ID,
      status: 'scheduled',
      quoted_amount_cents: 27500,
      final_amount_cents: null,
      scheduled_start: '2026-11-11T00:00:00.000Z',
      actual_end: null,
      created_at: '2026-12-05T19:02:01.000Z',
    }],
    payments: [],
    outcomes: [{
      id: MILAN_OUTCOME_ID,
      client_id: TENANT,
      customer_id: MILAN_CUSTOMER_ID,
      prospect_id: MILAN_PROSPECT_ID,
      opportunity_id: MILAN_OPPORTUNITY_ID,
      job_id: MILAN_JOB_ID,
      lead_source: 'google_ads',
      attribution_status: 'deterministic',
      outcome_status: 'booked',
      booked_revenue_cents: 27500,
      delivered_revenue_cents: 0,
      collected_revenue_cents: 0,
      refunded_revenue_cents: 0,
      occurred_at: '2026-11-11T00:00:00.000Z',
    }],
    // Wall-clock events written at confirmation time; the receipt's effective date wins.
    stageEvents: [
      { event_id: 'e1', client_id: TENANT, entity_id: MILAN_OPPORTUNITY_ID, event_type: 'opportunity_qualified', occurred_at: '2026-12-05T19:02:00.300Z' },
      { event_id: 'e2', client_id: TENANT, entity_id: MILAN_OPPORTUNITY_ID, event_type: 'opportunity_quoted', occurred_at: '2026-12-05T19:02:00.400Z' },
      { event_id: 'e3', client_id: TENANT, entity_id: MILAN_OPPORTUNITY_ID, event_type: 'opportunity_booked', occurred_at: '2026-12-05T19:02:00.500Z' },
    ],
    receipts: [{
      id: '9f1d0000-0000-4000-8000-000000000003',
      client_id: TENANT,
      confirmed_at: '2026-12-05T19:02:02.000Z',
      receipt_json: {
        receiptId: MILAN_RECEIPT_ID,
        effectiveAt: '2026-11-11',
        requestedOutcome: 'BOOKED',
        after: { lifecycle: 'BOOKED', prospectId: MILAN_PROSPECT_ID, opportunityId: MILAN_OPPORTUNITY_ID, jobId: MILAN_JOB_ID },
      },
      preview_json: {
        proposed: {
          lifecycle: 'BOOKED',
          steps: [
            { action: 'create_opportunity', provenance: { kind: 'DERIVED_FROM_CONFIRMED_OUTCOME' } },
            { action: 'advance_opportunity', from: 'identified', to: 'contacted', provenance: { kind: 'DERIVED_FROM_CONFIRMED_OUTCOME' } },
            { action: 'advance_opportunity', from: 'contacted', to: 'qualified', provenance: { kind: 'DERIVED_FROM_CONFIRMED_OUTCOME' } },
            { action: 'advance_opportunity', from: 'qualified', to: 'quoted', provenance: { kind: 'DERIVED_FROM_CONFIRMED_OUTCOME' } },
            { action: 'advance_opportunity', from: 'quoted', to: 'booked', provenance: { kind: 'OPERATOR_REPORTED' } },
            { action: 'create_job', provenance: { kind: 'OPERATOR_REPORTED' } },
          ],
        },
      },
    }],
  };
}

function anchorPlatform(overrides = {}) {
  return {
    availability: 'AVAILABLE',
    observationWindow: { ...WINDOW, days: 30 },
    account: { customerId: '4171164743', currency: 'USD' },
    aggregates: {
      spend: 152.47,
      impressions: 211,
      clicks: 19,
      platformConversions: 0,
      platformConversionValue: 0,
      ...(overrides.aggregates || {}),
    },
    campaigns: overrides.campaigns || [{
      externalCampaignId: '2233445566',
      name: 'Anchor Commercial Cleaning — Search',
      status: 'ENABLED',
      spend: 152.47,
      impressions: 211,
      clicks: 19,
      platformConversions: 0,
      platformConversionValue: 0,
    }],
    dailyTimeSeries: overrides.dailyTimeSeries || [
      { date: '2026-11-10', externalCampaignId: '2233445566', spend: 50.0, impressions: 70, clicks: 6 },
      { date: '2026-11-11', externalCampaignId: '2233445566', spend: 52.47, impressions: 71, clicks: 7 },
      { date: '2026-11-12', externalCampaignId: '2233445566', spend: 50.0, impressions: 70, clicks: 6 },
    ],
    ...(overrides.top || {}),
  };
}

module.exports = {
  TENANT,
  NOW,
  WINDOW,
  MILAN_PROSPECT_ID,
  MILAN_OUTCOME_ID,
  MILAN_OPPORTUNITY_ID,
  MILAN_JOB_ID,
  MILAN_RECEIPT_ID,
  MILAN_WALKTHROUGH_ID,
  googleAttribution,
  milanBundle,
  anchorPlatform,
};
