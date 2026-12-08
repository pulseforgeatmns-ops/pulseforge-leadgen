'use strict';

const { describe, it } = require('node:test');
const assert = require('node:assert/strict');
const { buildDiagnosticBaselines, shiftDay } = require('../diagnosticBaselineSignificance');

const ID = '24371561008';
const START = '2026-08-05';
const END = '2026-12-08';
const available = { state: 'available' };

function rows({ omit = [], today = 999, prior = 50, current = 20 } = {}) {
  const list = [];
  for (let date = START; date <= END; date = shiftDay(date, 1)) {
    if (omit.includes(date)) continue;
    const impressions = date === END ? today : date >= '2026-11-25' ? current : date >= '2026-11-11' && date <= '2026-11-23' ? prior : 40;
    list.push({ campaignId: ID, date, impressions, clicks: Math.floor(impressions / 10), conversions: 0, costMicros: impressions * 1000 });
  }
  return list;
}

function bundle({ dailyRows = rows(), sourceState = 'available', truncated = false, partial = true, campaignStatus = 'ENABLED', historyStart = START } = {}) {
  return {
    contract: 'penny_diagnostic_evidence_v1', tenantId: 10, identity: { established: true, customerId: '4171164743' }, account: { customerId: '4171164743', identityVerified: true },
    reportingTimeZone: { timeZone: 'America/New_York', source: 'google_ads_account_time_zone' },
    window: { start: '2026-11-25', end: END, days: 14, timeZone: 'America/New_York', includesPartialDay: partial, reportingToday: END },
    historyCoverage: { collectedDays: 126, requestedStart: historyStart, satisfied: { priorPeriod: true, trailingMedian: true } },
    sources: {
      daily_metrics: { state: sourceState, truncated, rows: dailyRows, fields: { campaignId: available, date: available, impressions: available, clicks: available, conversions: available, costMicros: available }, windowCoverage: { requested: { start: historyStart, end: END }, earliestRowDate: dailyRows[0]?.date || null } },
      campaign_serving: { state: 'available', truncated: false, rows: [{ campaignId: ID, status: campaignStatus, primaryStatus: 'ELIGIBLE' }], fields: { status: available, primaryStatus: available } },
      account_status: { state: 'available', truncated: false, rows: [{ status: 'ENABLED' }], fields: { status: available } },
      billing_status: { state: 'available', truncated: false, rows: [{ status: 'APPROVED' }], fields: { paymentDeclineWarning: { state: 'unsupported' } } },
      conversion_actions: { state: 'available', rows: [], fields: { tagStatus: { state: 'unsupported' } } },
    },
    operationalSignals: [],
  };
}

describe('GADS-009 PR 2: observed baselines and four separate judgments', () => {
  it('excludes the partial reporting day, compares disjoint equivalent-length periods, and keeps median statistics honest', () => {
    const result = buildDiagnosticBaselines(bundle(), { campaignId: ID });
    assert.deepEqual(result.window.effective, { start: '2026-11-25', end: '2026-12-07', days: 13 });
    assert.equal(result.window.equivalentElapsedTime, 'unavailable_from_daily_rows');
    const m = result.metrics.impressions;
    assert.equal(m.current.value, 260); // the 999-impression partial day was excluded
    assert.equal(m.prior.value, 650);
    assert.equal(m.prior.start, '2026-11-11');
    assert.equal(m.prior.end, '2026-11-23');
    assert.equal(m.trailingMedian.state, 'available');
    assert.equal(m.comparisons.prior.statisticalConfidence.state, 'supported_decline');
    assert.equal(m.comparisons.prior.operationalSignificance.state, 'material');
    assert.equal(m.comparisons.prior.economicImpact.state, 'not_quantifiable');
    assert.equal(m.comparisons.prior.evidenceSufficiency.state, 'sufficient_for_comparison');
    assert.equal(m.comparisons.trailingMedian.statisticalConfidence.state, 'inconclusive_reference_distribution');
    assert.equal(result.metrics.costMicros.comparisons.prior.statisticalConfidence.state, 'not_assessed_non_count_metric');
    assert.equal(result.history.activationDate, null);
    assert.deepEqual(result.evidenceLimits, { billingWarning: 'unsupported', conversionTagHealth: 'unsupported', lastConversionReceivedAt: 'unavailable' });
    assert.ok(result.limitations.includes('billingWarning:unsupported'));
  });

  it('does not turn requested coverage or the earliest returned row into observed coverage or activation', () => {
    const observed = rows().filter((r) => r.date >= '2026-09-29');
    const result = buildDiagnosticBaselines(bundle({ dailyRows: observed }), { campaignId: ID });
    assert.equal(result.history.requested.satisfied.trailingMedian, true);
    assert.equal(result.history.observed.earliestRowDate, '2026-09-29');
    assert.equal(result.history.activationDate, null);
    assert.equal(result.metrics.impressions.trailingMedian.state, 'baseline_insufficient');
    assert.equal(result.metrics.impressions.comparisons.trailingMedian.evidenceSufficiency.state, 'insufficient');
    assert.ok(result.metrics.impressions.trailingMedian.reasons.includes('daily_rows_missing_without_confirmed_zero'));
  });

  it('reports insufficient request depth even when rows supplied outside the requested interval look complete', () => {
    const result = buildDiagnosticBaselines(bundle({ historyStart: '2026-10-01' }), { campaignId: ID });
    assert.equal(result.metrics.impressions.current.state, 'available');
    assert.equal(result.metrics.impressions.trailingMedian.state, 'baseline_insufficient');
    assert.ok(result.metrics.impressions.trailingMedian.reasons.includes('requested_history_does_not_cover_period'));
  });

  it('requires independently verified zero-day evidence for a missing row; unverified assertions have no effect', () => {
    const day = '2026-11-12';
    const input = bundle({ dailyRows: rows({ omit: [day] }) });
    const without = buildDiagnosticBaselines(input, { campaignId: ID, confirmedZeroDays: [{ campaignId: ID, date: day, verified: false, source: 'other', evidenceId: 'x' }] });
    assert.equal(without.metrics.impressions.prior.state, 'baseline_insufficient');
    assert.deepEqual(without.metrics.impressions.prior.coverage.missingDays, [day]);
    const withProof = buildDiagnosticBaselines(input, { campaignId: ID, confirmedZeroDays: [{ campaignId: ID, date: day, verified: true, source: 'independent_daily_ledger', evidenceId: 'day-12' }] });
    assert.equal(withProof.metrics.impressions.prior.state, 'available');
    assert.equal(withProof.metrics.impressions.prior.coverage.confirmedZeros, 1);
    assert.equal(withProof.metrics.impressions.prior.value, 600);
  });

  it('marks periods before an independently verified campaign activation as insufficient', () => {
    const result = buildDiagnosticBaselines(bundle(), { campaignId: ID, activationEvidence: { campaignId: ID, date: '2026-11-20', verified: true, source: 'campaign_creation_record', evidenceId: 'record-1' } });
    assert.equal(result.history.activationDate, '2026-11-20');
    assert.equal(result.metrics.impressions.current.state, 'available');
    assert.equal(result.metrics.impressions.prior.state, 'baseline_insufficient');
    assert.ok(result.metrics.impressions.prior.reasons.includes('period_precedes_verified_activation'));
  });

  it('refuses a truncated or stale source and never treats a duplicate date as additive', () => {
    const truncated = buildDiagnosticBaselines(bundle({ truncated: true }), { campaignId: ID });
    assert.equal(truncated.metrics.clicks.current.state, 'baseline_insufficient');
    const stale = buildDiagnosticBaselines(bundle({ sourceState: 'stale' }), { campaignId: ID });
    assert.equal(stale.metrics.clicks.current.state, 'baseline_insufficient');
    const doubled = rows();
    doubled.push({ ...doubled.find((r) => r.date === '2026-11-26') });
    const duplicate = buildDiagnosticBaselines(bundle({ dailyRows: doubled }), { campaignId: ID });
    assert.equal(duplicate.metrics.impressions.current.state, 'baseline_insufficient');
    assert.deepEqual(duplicate.metrics.impressions.current.coverage.duplicateDays, ['2026-11-26']);
  });

  it('refuses a verified zero that contradicts an observed nonzero row', () => {
    const result = buildDiagnosticBaselines(bundle(), { campaignId: ID, confirmedZeroDays: [{ campaignId: ID, date: '2026-11-26', verified: true, source: 'ledger', evidenceId: 'contradiction' }] });
    assert.equal(result.metrics.impressions.current.state, 'baseline_insufficient');
    assert.ok(result.metrics.impressions.current.reasons.includes('confirmed_zero_conflicts_with_provider_row'));
  });

  it('does not diagnose deterioration when active campaign status is unavailable', () => {
    const input = bundle();
    input.sources.campaign_serving.state = 'unavailable';
    const result = buildDiagnosticBaselines(input, { campaignId: ID });
    assert.equal(result.metrics.impressions.comparisons.prior.statisticalConfidence.state, 'not_applicable_inactive_campaign');
    assert.ok(result.limitations.includes('campaign_active_status_not_established'));
  });

  it('requires the canonical identity and account-local reporting zone before comparisons', () => {
    const wrongAccount = bundle();
    wrongAccount.identity.customerId = '9999999999';
    assert.throws(() => buildDiagnosticBaselines(wrongAccount, { campaignId: ID }), /canonical verified/);
    const fallbackZone = bundle();
    fallbackZone.reportingTimeZone.source = 'tenant';
    const result = buildDiagnosticBaselines(fallbackZone, { campaignId: ID });
    assert.equal(result.metrics.impressions.current.state, 'baseline_insufficient');
    assert.ok(result.metrics.impressions.current.reasons.includes('account_reporting_time_zone_not_established'));
  });

  it('keeps a paused campaign out of deterioration judgments', () => {
    const result = buildDiagnosticBaselines(bundle({ campaignStatus: 'PAUSED' }), { campaignId: ID });
    assert.equal(result.metrics.impressions.comparisons.prior.statisticalConfidence.state, 'not_applicable_inactive_campaign');
    assert.ok(result.limitations.includes('campaign_inactive_no_deterioration_finding'));
  });

  it('does not compare a one-day window consisting only of a partial day', () => {
    const input = bundle();
    input.window.start = END;
    input.window.days = 1;
    const result = buildDiagnosticBaselines(input, { campaignId: ID });
    assert.equal(result.window.effective, null);
    assert.equal(result.metrics.impressions.current.state, 'baseline_insufficient');
    assert.ok(result.limitations.includes('no_complete_day_in_current_window'));
  });

  it('reports direct hard failures without a statistical volume gate but not unsupported billing/tracking claims', () => {
    const input = bundle({ dailyRows: rows({ current: 0, prior: 0 }) });
    input.sources.campaign_serving.rows[0].primaryStatus = 'NOT_ELIGIBLE';
    input.sources.ad_policy_status = { state: 'available', truncated: false, fields: { approvalStatus: available }, rows: [{ campaignId: ID, adId: '7', status: 'ENABLED', approvalStatus: 'DISAPPROVED' }] };
    const result = buildDiagnosticBaselines(input, { campaignId: ID });
    assert.deepEqual(result.hardFailures.map((f) => f.kind), ['campaign_not_eligible', 'ad_disapproved']);
    for (const failure of result.hardFailures) {
      assert.equal(failure.statisticalConfidence.state, 'not_required');
      assert.equal(failure.operationalSignificance.state, 'hard_failure');
      assert.equal(failure.evidenceSufficiency.state, 'sufficient_direct_observation');
      assert.equal(failure.economicImpact.state, 'not_quantifiable');
    }
    assert.equal(result.hardFailures.some((f) => /billing|tracking/.test(f.kind)), false);
  });

  it('returns an inconclusive statistical verdict for a sparse conversion sample', () => {
    const result = buildDiagnosticBaselines(bundle(), { campaignId: ID });
    const conversion = result.metrics.conversions.comparisons.prior;
    assert.equal(conversion.statisticalConfidence.state, 'inconclusive');
    assert.equal(conversion.operationalSignificance.state, 'not_assessed_without_business_context');
  });
});
