'use strict';

/**
 * SPEC-PENNY-GADS-005 — First-party revenue attribution read model.
 * Phase 9 (Milan production acceptance) + Phase 10 (attribution integrity).
 */

const { describe, it } = require('node:test');
const assert = require('node:assert/strict');

const {
  ATTRIBUTION_SCOPE,
  STAGE_EVIDENCE,
  MEASURE_SOURCE,
  QUERIES,
  ratio,
  resolveWindow,
  buildFirstPartyAcquisitionReadModel,
  loadFirstPartyAcquisitionBundle,
} = require('../firstPartyAcquisitionReadModel');
const F = require('./fixtures/milanFirstPartyFixture');

function build({ bundle = F.milanBundle(), platform = F.anchorPlatform(), window = F.WINDOW, tenantId = F.TENANT } = {}) {
  return buildFirstPartyAcquisitionReadModel({ tenantId, bundle, platform, window, now: F.NOW });
}

function clone(value) {
  return JSON.parse(JSON.stringify(value));
}

/** Adds a second, independent subject to a bundle. */
function addSubject(bundle, {
  key, attribution, leadSource = 'google_ads', attributionStatus = 'deterministic', bookedCents = 50000,
  bookedAt = '2026-11-20T00:00:00.000Z', payments = [], walkthrough = true, clientId = F.TENANT, stage = 'booked',
}) {
  const prospectId = `00000000-0000-4000-8000-${String(key).padStart(12, '0')}`;
  const opp = `10000000-0000-4000-8000-${String(key).padStart(12, '0')}`;
  const job = `20000000-0000-4000-8000-${String(key).padStart(12, '0')}`;
  if (walkthrough) {
    bundle.walkthroughs.push({
      id: `30000000-0000-4000-8000-${String(key).padStart(12, '0')}`,
      client_id: clientId,
      created_at: '2026-11-15T10:00:00.000Z',
      payload: { prospect_id: prospectId, attribution },
    });
  }
  bundle.opportunities.push({
    id: opp, client_id: clientId, prospect_id: prospectId, stage, source: leadSource,
    attribution_status: attributionStatus, attribution_metadata: {}, created_at: '2026-11-16T00:00:00.000Z',
  });
  bundle.jobs.push({
    id: job, client_id: clientId, opportunity_id: opp, status: payments.length ? 'completed' : 'scheduled',
    quoted_amount_cents: bookedCents, scheduled_start: bookedAt, actual_end: payments.length ? bookedAt : null,
    created_at: bookedAt,
  });
  bundle.outcomes.push({
    id: `40000000-0000-4000-8000-${String(key).padStart(12, '0')}`, client_id: clientId, prospect_id: prospectId,
    opportunity_id: opp, job_id: job, lead_source: leadSource, attribution_status: attributionStatus,
    outcome_status: payments.length ? 'paid' : 'booked', booked_revenue_cents: bookedCents,
    delivered_revenue_cents: payments.length ? bookedCents : 0,
    collected_revenue_cents: payments.reduce((a, p) => a + p.amount_cents, 0), occurred_at: bookedAt,
  });
  for (const p of payments) bundle.payments.push({ client_id: clientId, job_id: job, status: 'succeeded', ...p });
  return { prospectId, opp, job };
}

describe('SPEC-PENNY-GADS-005 Phase 9 — Milan production acceptance contract', () => {
  it('reports Google platform conversions = 0 AND first-party booked = 1 / $275 independently', () => {
    const m = build();
    assert.equal(m.platform.platformConversions, 0);
    assert.equal(m.platform.platformConversionValueCents, 0);
    assert.equal(m.platform.source, MEASURE_SOURCE.GOOGLE_PLATFORM);
    assert.equal(m.firstParty.booked, 1);
    assert.equal(m.firstParty.bookedRevenueCents.cents, 27500);
    assert.equal(m.firstParty.source, MEASURE_SOURCE.PULSEFORGE_FIRST_PARTY);
    assert.equal(m.metrics.bookedCustomers.value, 1);
    assert.equal(m.metrics.bookedRevenueCents.cents, 27500);
    assert.equal(m.platform.platformConversionsAreBusinessOutcomes, false);
    assert.equal(m.integrity.platformConversionsSubstitutedForOutcomes, false);
  });

  it('does not treat the two measures as contradictory (observation, not error)', () => {
    const m = build();
    const gap = m.observations.find((o) => o.id === 'platform_vs_first_party');
    assert.ok(gap);
    assert.equal(gap.kind, 'measurement_gap');
    assert.equal(gap.statement, 'Google reports zero platform conversions, while Pulseforge has 1 deterministically attributed booked customer.');
    assert.equal(gap.evidence.independentMeasures, true);
    assert.equal(m.observations.find((o) => o.id === 'google_ads_booked_revenue').statement,
      'Google Ads has generated $275 in booked revenue from deterministically attributed first-party outcomes.');
    assert.equal(m.observations.find((o) => o.id === 'campaign_attribution_unavailable').statement,
      'Campaign-level revenue attribution is unavailable; channel attribution is deterministic.');
    assert.ok(m.observations.every((o) => o.readOnly === true && o.mutationProposed === false));
  });

  it('resolves Milan as google_ads / deterministic / channel scope with the production ids', () => {
    const m = build();
    const row = m.ledger.rows[0];
    assert.equal(m.ledger.count, 1);
    assert.equal(row.label, 'Milan');
    assert.equal(row.prospectId, F.MILAN_PROSPECT_ID);
    assert.equal(row.acquisitionSource, 'google_ads');
    assert.equal(row.attributionStatus, 'deterministic');
    assert.equal(row.attributionScope, ATTRIBUTION_SCOPE.CHANNEL_DETERMINISTIC);
    assert.equal(row.campaignId, null);
    assert.equal(row.lifecycle, 'BOOKED');
    assert.deepEqual(row.bookedValue, { cents: 27500, status: 'KNOWN' });
    assert.equal(row.effectiveDate, '2026-11-11');
    assert.equal(row.effectiveStage, 'booked');
    assert.deepEqual(row.provenance.refs.opportunityIds, [F.MILAN_OPPORTUNITY_ID]);
    assert.deepEqual(row.provenance.refs.jobIds, [F.MILAN_JOB_ID]);
    assert.deepEqual(row.provenance.refs.outcomeIds, [F.MILAN_OUTCOME_ID]);
    assert.deepEqual(row.provenance.refs.receiptIds, [F.MILAN_RECEIPT_ID]);
  });

  it('preserves click provenance without exposing raw click ids', () => {
    const m = build();
    const cp = m.ledger.rows[0].provenance.clickProvenance;
    assert.equal(cp.gclidPresent, true);
    assert.equal(cp.landingPagePath, '/walkthrough');
    assert.equal(cp.rawClickIdsExposed, false);
    assert.equal(cp.sourceKind, 'WALKTHROUGH_FORM_CAPTURE');
    assert.doesNotMatch(JSON.stringify(m.ledger), /Cj0KCQiA-fixture-click-id/);
  });

  it('uses the effective BOOKED date (2026-11-11), not the confirmation wall clock', () => {
    const m = build({ window: { start: '2026-11-11', end: '2026-11-11' } });
    assert.equal(m.metrics.bookedCustomers.value, 1);
    assert.equal(m.metrics.bookedRevenueCents.cents, 27500);
    const dec = build({ window: { start: '2026-12-05', end: '2026-12-05' } });
    assert.equal(dec.metrics.bookedCustomers.value, 0);
    assert.equal(dec.metrics.bookedRevenueCents.cents, 0);
  });

  it('computes Booked ROAS from first-party booked revenue and platform spend', () => {
    const m = build();
    assert.equal(m.metrics.adSpendCents.value, 15247);
    assert.equal(m.metrics.bookedRoas.status, 'AVAILABLE');
    assert.ok(Math.abs(m.metrics.bookedRoas.value - 27500 / 15247) < 1e-9);
    assert.equal(m.metrics.costPerBookedCustomerCents.value, 15247);
  });
});

describe('SPEC-PENNY-GADS-005 Phase 10 — attribution integrity contracts', () => {
  it('1. channel-level deterministic attribution does not become campaign-level without evidence', () => {
    const bundle = F.milanBundle();
    bundle.walkthroughs[0].payload.attribution = F.googleAttribution({ utm_campaign: 'spring_promo' });
    const m = build({ bundle });
    assert.equal(m.records[0].attribution.scope, ATTRIBUTION_SCOPE.CHANNEL_DETERMINISTIC);
    assert.ok(m.records[0].attribution.reasons.includes('utm_campaign_has_no_exact_platform_match'));
    const campaign = m.campaignPerformance.campaigns[0];
    assert.equal(campaign.firstParty.bookedCustomers, 0);
    assert.equal(campaign.firstParty.bookedRevenue.cents, 0);
    assert.equal(campaign.bookedRoas.value, 0);
    assert.equal(m.campaignPerformance.campaignLevelAttributionAvailable, false);
    assert.equal(m.campaignPerformance.channelLevelOnly.bookedRevenue.cents, 27500);
    assert.equal(m.campaignPerformance.channelLevelOnly.allocatedToCampaigns, false);
    assert.equal(m.integrity.proportionalCampaignAllocation, false);
  });

  it('1b. a stored Google campaign id yields campaign_deterministic and joins the platform campaign exactly', () => {
    const bundle = F.milanBundle();
    bundle.walkthroughs[0].payload.attribution = F.googleAttribution({ campaign_id: '2233445566' });
    const m = build({ bundle });
    assert.equal(m.records[0].attribution.scope, ATTRIBUTION_SCOPE.CAMPAIGN_DETERMINISTIC);
    assert.equal(m.records[0].attribution.campaignName, 'Anchor Commercial Cleaning — Search');
    const campaign = m.campaignPerformance.campaigns[0];
    assert.equal(campaign.firstParty.bookedCustomers, 1);
    assert.equal(campaign.firstParty.bookedRevenue.cents, 27500);
    assert.equal(campaign.cacCents.value, 15247);
    assert.equal(m.campaignPerformance.channelLevelOnly.subjects, 0);
  });

  it('1c. a campaign id absent from platform evidence is reported separately, never re-assigned', () => {
    const bundle = F.milanBundle();
    bundle.walkthroughs[0].payload.attribution = F.googleAttribution({ campaign_id: '9999999999' });
    const m = build({ bundle });
    assert.equal(m.campaignPerformance.campaigns[0].firstParty.bookedCustomers, 0);
    assert.deepEqual(m.campaignPerformance.campaignIdNotInPlatformEvidence.campaignIds, ['9999999999']);
    assert.equal(m.campaignPerformance.campaignIdNotInPlatformEvidence.bookedRevenue.cents, 27500);
  });

  it('2. inferred attribution is labelled inferred and excluded from deterministic metrics', () => {
    const bundle = F.milanBundle();
    addSubject(bundle, { key: 2, attribution: F.googleAttribution({}, 'inferred'), attributionStatus: 'inferred' });
    addSubject(bundle, {
      key: 3,
      attribution: F.googleAttribution({ utm_campaign: 'Anchor Commercial Cleaning — Search' }, 'inferred'),
      attributionStatus: 'inferred',
    });
    const m = build({ bundle });
    const scopes = m.records.map((r) => r.attribution.scope).sort();
    assert.deepEqual(scopes, [ATTRIBUTION_SCOPE.CAMPAIGN_INFERRED, ATTRIBUTION_SCOPE.CHANNEL_DETERMINISTIC, ATTRIBUTION_SCOPE.CHANNEL_INFERRED].sort());
    assert.equal(m.metrics.bookedCustomers.value, 1);
    assert.equal(m.metrics.bookedRevenueCents.cents, 27500);
    assert.equal(m.campaignPerformance.campaigns[0].firstParty.bookedCustomers, 0);
    assert.equal(m.campaignPerformance.inferred.subjects, 2);
    assert.equal(m.campaignPerformance.inferred.bookedRevenue.cents, 100000);
    assert.equal(m.funnel.stages.find((s) => s.stage === 'booked').inferredAttributionCount, 2);
    assert.equal(m.firstParty.inferred, 2);
  });

  it('3. unattributed revenue remains unattributed', () => {
    const bundle = F.milanBundle();
    addSubject(bundle, { key: 4, attribution: undefined, walkthrough: false, leadSource: 'unknown', attributionStatus: 'unattributed', bookedCents: 90000 });
    const m = build({ bundle });
    assert.equal(m.byScope[ATTRIBUTION_SCOPE.UNATTRIBUTED].bookedRevenue.cents, 90000);
    assert.equal(m.metrics.bookedRevenueCents.cents, 27500);
    const row = m.ledger.rows.find((r) => r.attributionScope === ATTRIBUTION_SCOPE.UNATTRIBUTED);
    assert.equal(row.acquisitionSource, 'unattributed');
    assert.ok(m.observations.some((o) => o.id === 'unattributed_revenue'));
  });

  it('4. booked revenue is not counted as collected revenue', () => {
    const m = build();
    assert.equal(m.metrics.bookedRevenueCents.cents, 27500);
    assert.equal(m.metrics.collectedRevenueCents.cents, 0);
    assert.equal(m.metrics.completedRevenueCents.cents, 0);
    assert.equal(m.ledger.rows[0].collectedValue.cents, 0);
    assert.equal(m.timeSeries.points.reduce((a, p) => a + p.collectedRevenueCents, 0), 0);
    assert.equal(m.timeSeries.points.reduce((a, p) => a + p.bookedRevenueCents, 0), 27500);
    assert.match(m.metrics.terminology.bookedRevenue, /Not money received/);
  });

  it('4b. collected revenue is dated by payment receipt, net of refunds', () => {
    const bundle = F.milanBundle();
    addSubject(bundle, {
      key: 5, attribution: F.googleAttribution(), bookedCents: 40000, bookedAt: '2026-11-01T00:00:00.000Z',
      payments: [{ id: 'p-5', amount_cents: 40000, refunded_amount_cents: 5000, received_at: '2026-11-25T12:00:00.000Z' }],
    });
    const m = build({ bundle });
    // Booked before the window, collected inside it.
    assert.equal(m.metrics.bookedRevenueCents.cents, 27500);
    assert.equal(m.metrics.collectedRevenueCents.cents, 35000);
    assert.equal(m.firstParty.paid, 1);
  });

  it('5. derived lifecycle states remain distinguishable from observed states', () => {
    const m = build();
    const stages = m.records[0].stages;
    assert.equal(stages.captured.evidence, STAGE_EVIDENCE.OBSERVED);
    assert.equal(stages.qualified.evidence, STAGE_EVIDENCE.DERIVED_FROM_CONFIRMED_OUTCOME);
    assert.equal(stages.quoted.evidence, STAGE_EVIDENCE.DERIVED_FROM_CONFIRMED_OUTCOME);
    assert.equal(stages.booked.evidence, STAGE_EVIDENCE.OBSERVED);
    const funnel = Object.fromEntries(m.funnel.stages.map((s) => [s.stage, s]));
    assert.deepEqual(funnel.qualified.evidence, { observed: 0, derivedFromConfirmedOutcome: 1, derivedFromLaterState: 0 });
    assert.deepEqual(funnel.booked.evidence, { observed: 1, derivedFromConfirmedOutcome: 0, derivedFromLaterState: 0 });
  });

  it('5b. stages implied only by later state are DERIVED_FROM_LATER_STATE and dated by that later stage', () => {
    const bundle = F.milanBundle();
    bundle.receipts = [];
    bundle.stageEvents = [];
    const m = build({ bundle });
    const stages = m.records[0].stages;
    assert.equal(stages.qualified.evidence, STAGE_EVIDENCE.DERIVED_FROM_LATER_STATE);
    assert.equal(stages.booked.evidence, STAGE_EVIDENCE.OBSERVED);
    assert.equal(stages.booked.source, 'revenue_jobs');
    assert.equal(stages.qualified.at, stages.booked.at);
  });

  it('6. duplicate outcome / walkthrough / payment records cannot double-count revenue', () => {
    const bundle = F.milanBundle();
    bundle.outcomes.push(clone(bundle.outcomes[0]));
    bundle.outcomes.push({ ...clone(bundle.outcomes[0]), id: 'dup-projection-same-job' });
    bundle.jobs.push(clone(bundle.jobs[0]));
    bundle.walkthroughs.push({ ...clone(bundle.walkthroughs[0]), id: 'second-walkthrough-same-prospect', created_at: '2026-11-09T10:00:00.000Z' });
    bundle.receipts.push(clone(bundle.receipts[0]));
    const m = build({ bundle });
    assert.equal(m.records.length, 1);
    assert.equal(m.metrics.capturedLeads.value, 1);
    assert.equal(m.metrics.bookedCustomers.value, 1);
    assert.equal(m.metrics.bookedRevenueCents.cents, 27500);
    assert.equal(m.ledger.rows[0].bookedValue.cents, 27500);
    assert.ok(m.integrity.duplicateRowsIgnored >= 4);

    const paid = F.milanBundle();
    const s = addSubject(paid, {
      key: 6, attribution: F.googleAttribution(), bookedCents: 20000,
      payments: [{ id: 'pay-6', amount_cents: 20000, received_at: '2026-11-21T00:00:00.000Z' }],
    });
    paid.payments.push({ id: 'pay-6', client_id: F.TENANT, job_id: s.job, status: 'succeeded', amount_cents: 20000, received_at: '2026-11-21T00:00:00.000Z' });
    assert.equal(build({ bundle: paid }).metrics.collectedRevenueCents.cents, 20000);
  });

  it('7. tenant isolation: foreign-tenant rows are rejected and counted', () => {
    const bundle = F.milanBundle();
    addSubject(bundle, { key: 7, attribution: F.googleAttribution(), clientId: 2, bookedCents: 999900 });
    const m = build({ bundle });
    assert.equal(m.records.length, 1);
    assert.equal(m.metrics.bookedRevenueCents.cents, 27500);
    assert.ok(m.integrity.crossTenantRowsRejected >= 4);
    assert.equal(m.tenantId, F.TENANT);
    const other = build({ bundle: F.milanBundle(), tenantId: 2 });
    assert.equal(other.records.length, 0);
    assert.equal(other.metrics.bookedRevenueCents.cents, 0);
    assert.throws(() => buildFirstPartyAcquisitionReadModel({ tenantId: 0, bundle: {} }), /tenantId/);
  });

  it('7b. the loader is one READ ONLY transaction and every statement is tenant-bound', async () => {
    const statements = [];
    const pool = {
      async connect() {
        return {
          async query(sql, params = []) {
            statements.push({ sql, params });
            if (/to_regclass/.test(sql)) return { rows: [{ receipts: true, stageEvents: true }] };
            if (/FROM agent_actions/.test(sql)) return { rows: F.milanBundle().walkthroughs };
            return { rows: [] };
          },
          release() {},
        };
      },
    };
    const { bundle } = await loadFirstPartyAcquisitionBundle({ pool, tenantId: 10 });
    assert.equal(bundle.walkthroughs.length, 1);
    assert.equal(statements[0].sql, 'BEGIN TRANSACTION READ ONLY');
    assert.equal(statements.at(-1).sql, 'COMMIT');
    for (const { sql, params } of statements) {
      assert.doesNotMatch(sql, /\b(INSERT|UPDATE|DELETE|TRUNCATE|ALTER|CREATE|DROP)\b/i);
      if (/\bFROM\b/i.test(sql) && !/to_regclass/.test(sql)) {
        assert.match(sql, /client_id = \$1/);
        assert.equal(params[0], 10);
      }
    }
    for (const sql of Object.values(QUERIES)) assert.match(sql, /WHERE client_id = \$1/);
    await assert.rejects(loadFirstPartyAcquisitionBundle({ pool, tenantId: 'x' }), /tenantId/);
  });

  it('8. zero / unavailable denominators produce null, UNAVAILABLE ratios', () => {
    assert.deepEqual(ratio(100, 0), { value: null, status: 'UNAVAILABLE', reason: 'denominator_zero' });
    assert.deepEqual(ratio(100, null), { value: null, status: 'UNAVAILABLE', reason: 'denominator_unavailable' });
    assert.deepEqual(ratio(null, 5), { value: null, status: 'UNAVAILABLE', reason: 'numerator_unavailable' });

    const zeroSpend = build({ platform: F.anchorPlatform({ aggregates: { spend: 0 } }) });
    assert.equal(zeroSpend.metrics.bookedRoas.value, null);
    assert.equal(zeroSpend.metrics.bookedRoas.status, 'UNAVAILABLE');
    assert.equal(zeroSpend.metrics.collectedRoas.value, null);

    const noLeads = build({ bundle: { walkthroughs: [], opportunities: [], jobs: [], payments: [], outcomes: [] } });
    assert.equal(noLeads.metrics.costPerCapturedLeadCents.value, null);
    assert.equal(noLeads.metrics.costPerCapturedLeadCents.reason, 'denominator_zero');
    assert.equal(noLeads.metrics.costPerBookedCustomerCents.value, null);

    const noPlatform = build({ platform: { availability: 'ERROR', error: 'auth failed' } });
    assert.equal(noPlatform.platform.spendCents, null);
    assert.equal(noPlatform.metrics.costPerBookedCustomerCents.status, 'UNAVAILABLE');
    assert.equal(noPlatform.metrics.bookedRoas.value, null);
    assert.equal(noPlatform.funnel.stages[0].value, null);
    assert.ok(noPlatform.timeSeries.points.every((p) => p.spendCents === null));
    assert.ok(noPlatform.observations.some((o) => o.id === 'platform_unavailable'));
    assert.equal(noPlatform.metrics.bookedRevenueCents.cents, 27500);
    for (const value of JSON.stringify(build()).match(/Infinity|NaN/g) || []) assert.fail(`found ${value}`);
  });

  it('9. Google platform conversions and Pulseforge business outcomes stay independent', () => {
    const highPlatform = build({ platform: F.anchorPlatform({ aggregates: { platformConversions: 7, platformConversionValue: 1400 } }) });
    assert.equal(highPlatform.platform.platformConversions, 7);
    assert.equal(highPlatform.metrics.bookedCustomers.value, 1);
    assert.equal(highPlatform.metrics.bookedRevenueCents.cents, 27500);
    assert.equal(highPlatform.observations.some((o) => o.id === 'platform_vs_first_party'), false);

    const noOutcomes = build({ bundle: { walkthroughs: [], opportunities: [], jobs: [], payments: [], outcomes: [] },
      platform: F.anchorPlatform({ aggregates: { platformConversions: 3, platformConversionValue: 600 } }) });
    assert.equal(noOutcomes.metrics.bookedCustomers.value, 0);
    assert.equal(noOutcomes.metrics.bookedRevenueCents.cents, 0);
    assert.equal(noOutcomes.platform.platformConversions, 3);
    assert.equal(noOutcomes.metrics.platformConversions.isBusinessOutcome, false);
    const fp = noOutcomes.funnel.stages.filter((s) => s.source === MEASURE_SOURCE.PULSEFORGE_FIRST_PARTY);
    assert.ok(fp.every((s) => s.value === 0));
  });

  it('funnel keeps platform and first-party stages in separate, labelled event systems', () => {
    const m = build();
    assert.deepEqual(m.funnel.stages.map((s) => s.stage),
      ['impressions', 'clicks', 'captured', 'qualified', 'quoted', 'booked', 'completed', 'paid']);
    assert.deepEqual(m.funnel.stages.slice(0, 2).map((s) => s.source), [MEASURE_SOURCE.GOOGLE_PLATFORM, MEASURE_SOURCE.GOOGLE_PLATFORM]);
    assert.ok(m.funnel.stages.slice(2).every((s) => s.source === MEASURE_SOURCE.PULSEFORGE_FIRST_PARTY));
    assert.equal(m.funnel.stages[0].value, 211);
    assert.equal(m.funnel.stages[1].value, 19);
  });

  it('window: day buckets up to 45 days, week buckets beyond, max range clamped', () => {
    assert.equal(resolveWindow({ start: '2026-11-07', end: '2026-12-06' }).bucket, 'day');
    const wide = resolveWindow({ start: '2026-01-01', end: '2026-12-06' });
    assert.equal(wide.bucket, 'week');
    assert.equal(resolveWindow({ start: '2020-01-01', end: '2026-12-06' }).days, 400);
    assert.deepEqual(
      [resolveWindow({ days: 7 }, F.NOW).start, resolveWindow({ days: 7 }, F.NOW).end],
      ['2026-11-30', '2026-12-06']
    );
    const weekly = build({ window: { start: '2026-09-01', end: '2026-12-06' } });
    assert.equal(weekly.timeSeries.bucket, 'week');
    assert.equal(weekly.timeSeries.points.reduce((a, p) => a + p.bookedRevenueCents, 0), 27500);
    assert.equal(weekly.timeSeries.points.reduce((a, p) => a + (p.spendCents || 0), 0), 15247);
  });
});
