'use strict';

/** GADS-009 PR 2: pure baseline and significance functions within Penny's canonical package. */
const { STATE, requiredHistoryDays } = require('./diagnosticEvidenceContract');

const SPEC = 'SPEC-PENNY-GADS-009';
const METRICS = Object.freeze({
  impressions: { materiality: 0.20, minimum: 100 },
  clicks: { materiality: 0.20, minimum: 30 },
  conversions: { materiality: null, minimum: 0 },
  costMicros: { materiality: null, minimum: 0 },
});

function shiftDay(day, offset) {
  const d = new Date(`${day}T00:00:00Z`);
  if (!/^\d{4}-\d{2}-\d{2}$/.test(day) || Number.isNaN(d.getTime()) || d.toISOString().slice(0, 10) !== day) throw new RangeError('invalid calendar day');
  d.setUTCDate(d.getUTCDate() + offset);
  return d.toISOString().slice(0, 10);
}

function days(start, end) {
  const result = [];
  for (let day = start; day <= end; day = shiftDay(day, 1)) {
    result.push(day);
    if (result.length > 400) throw new RangeError('window exceeds GADS-008 maximum');
  }
  return result;
}

function median(values) {
  const sorted = values.slice().sort((a, b) => a - b);
  const n = sorted.length;
  return n % 2 ? sorted[(n - 1) / 2] : (sorted[n / 2 - 1] + sorted[n / 2]) / 2;
}

function observedZeroSet(entries, campaignId) {
  const accepted = new Map();
  for (const e of Array.isArray(entries) ? entries : []) {
    if (String(e.campaignId) !== campaignId || e.verified !== true || !e.source || !e.evidenceId) continue;
    try { shiftDay(e.date, 0); accepted.set(e.date, { source: e.source, evidenceId: e.evidenceId }); } catch (_) { /* malformed assertions are not evidence */ }
  }
  return accepted;
}

function campaignStatus(bundle, campaignId) {
  const source = bundle.sources && bundle.sources.campaign_serving;
  if (!source || source.state !== STATE.AVAILABLE || source.truncated) return { status: 'unknown' };
  const row = (source.rows || []).find((r) => String(r.campaignId) === campaignId);
  if (!row || source.fields?.status?.state !== STATE.AVAILABLE || !row.status) return { status: 'unknown' };
  return { status: row.status, row };
}

function periodEvidence({ start, end, rowMap, zeroDays, activationDate, source, metric, zoneVerified }) {
  const expected = days(start, end);
  const missing = [];
  const duplicates = [];
  const conflictingZeros = [];
  const beforeActivation = [];
  let value = 0;
  let observedRows = 0;
  let confirmedZeros = 0;
  for (const date of expected) {
    if (activationDate && date < activationDate) { beforeActivation.push(date); continue; }
    const rows = rowMap.get(date) || [];
    if (rows.length > 1) { duplicates.push(date); continue; }
    if (rows.length === 1) {
      const n = rows[0][metric];
      if (typeof n !== 'number' || !Number.isFinite(n) || n < 0) { missing.push(date); continue; }
      if (zeroDays.has(date) && n !== 0) { conflictingZeros.push(date); continue; }
      value += n;
      observedRows += 1;
    } else if (zeroDays.has(date)) {
      confirmedZeros += 1;
    } else {
      missing.push(date);
    }
  }
  const requested = source?.windowCoverage?.requested;
  const requestCoversPeriod = !!requested && requested.start <= start && requested.end >= end;
  const sourceUsable = source?.state === STATE.AVAILABLE && !source.truncated && source.fields?.[metric]?.state === STATE.AVAILABLE
    && source.fields?.campaignId?.state === STATE.AVAILABLE && source.fields?.date?.state === STATE.AVAILABLE;
  const complete = zoneVerified && sourceUsable && requestCoversPeriod && missing.length === 0 && duplicates.length === 0 && conflictingZeros.length === 0 && beforeActivation.length === 0;
  const reasons = [];
  if (!zoneVerified) reasons.push('account_reporting_time_zone_not_established');
  if (!sourceUsable) reasons.push('source_or_field_unavailable');
  if (!requestCoversPeriod) reasons.push('requested_history_does_not_cover_period');
  if (beforeActivation.length) reasons.push('period_precedes_verified_activation');
  if (missing.length) reasons.push('daily_rows_missing_without_confirmed_zero');
  if (duplicates.length) reasons.push('duplicate_campaign_day_rows');
  if (conflictingZeros.length) reasons.push('confirmed_zero_conflicts_with_provider_row');
  return {
    start, end, days: expected.length, state: complete ? 'available' : 'baseline_insufficient',
    value: complete ? value : null,
    coverage: { requested: requestCoversPeriod, observedRows, confirmedZeros, missingDays: missing, duplicateDays: duplicates, conflictingZeroDays: conflictingZeros, beforeActivationDays: beforeActivation },
    reasons,
  };
}

function compareCounts(current, baseline, metric, config = {}) {
  const threshold = config.materiality ?? METRICS[metric].materiality;
  const minimum = config.minimum ?? METRICS[metric].minimum;
  if (!current || current.state !== 'available' || !baseline || baseline.state !== 'available') {
    return {
      metric, statisticalConfidence: { state: 'unavailable', method: 'count_ratio_interval' },
      operationalSignificance: { state: 'unknown' }, economicImpact: { state: 'not_quantifiable', reason: 'validated_unit_economics_not_in_pr2' },
      evidenceSufficiency: { state: 'insufficient', reasons: [...new Set([...(current?.reasons || []), ...(baseline?.reasons || [])])] },
    };
  }
  const a = current.value;
  const b = baseline.value;
  const ratio = b === 0 ? (a === 0 ? null : Infinity) : a / b;
  // Haldane correction keeps zero counts finite. This is a conservative screening interval,
  // not proof of causality or a substitute for the hypothesis tests in PR 3.
  const logRatio = Math.log((a + 0.5) / (b + 0.5));
  const se = Math.sqrt(1 / (a + 0.5) + 1 / (b + 0.5));
  const interval = [Math.exp(logRatio - 1.96 * se), Math.exp(logRatio + 1.96 * se)];
  const enoughTraffic = metric === 'conversions' || Math.max(a, b) >= minimum;
  // A median of eight periods is a reference level, not an independent count. The
  // count-ratio interval applies only to the disjoint prior equivalent period.
  const statistical = metric === 'costMicros' ? 'not_assessed_non_count_metric'
    : config.baselineKind === 'trailing_median' ? 'inconclusive_reference_distribution'
    : !enoughTraffic ? 'inconclusive_low_volume' : interval[1] < 1 ? 'supported_decline' : interval[0] > 1 ? 'supported_increase' : 'inconclusive';
  const material = threshold == null ? 'not_assessed_without_business_context' : !enoughTraffic || ratio == null ? 'unknown' : Math.abs(ratio - 1) >= threshold ? 'material' : 'not_material';
  return {
    metric, current: a, baseline: b, ratio,
    statisticalConfidence: metric === 'costMicros'
      ? { state: statistical, method: 'none', note: 'aggregate spend is not a count sample' }
      : config.baselineKind === 'trailing_median'
      ? { state: statistical, method: 'eight_period_median_reference', note: 'median is not an independent count; no count-ratio p-value' }
      : { state: statistical, method: 'count_ratio_interval', interval95: interval, note: 'screening only; independent equal-duration count approximation' },
    operationalSignificance: { state: material, relativeThreshold: threshold, minimumVolume: minimum },
    economicImpact: { state: 'not_quantifiable', reason: 'validated_unit_economics_not_in_pr2' },
    evidenceSufficiency: { state: 'sufficient_for_comparison', reasons: [] },
  };
}

function hardFailureFindings(bundle, campaignId) {
  const findings = [];
  const add = (kind, sourceId, evidence, affectedCampaignId = null) => findings.push({
    kind, sourceId, evidence, campaignId: affectedCampaignId,
    statisticalConfidence: { state: 'not_required', reason: 'direct_hard_failure_bypasses_volume_threshold' },
    operationalSignificance: { state: 'hard_failure' },
    economicImpact: { state: 'not_quantifiable', reason: 'validated_unit_economics_not_in_pr2' },
    evidenceSufficiency: { state: 'sufficient_direct_observation', reasons: [] },
  });
  for (const signal of bundle.operationalSignals || []) {
    if (['account_not_enabled', 'account_suspended'].includes(signal.kind)) add(signal.kind, signal.sourceId, signal);
  }
  const account = bundle.sources?.account_status;
  if (account?.state === STATE.AVAILABLE && !account.truncated && account.fields?.status?.state === STATE.AVAILABLE) {
    for (const row of account.rows || []) if (row.status === 'SUSPENDED') add('account_suspended', 'account_status', { status: row.status });
  }
  const campaign = bundle.sources?.campaign_serving;
  if (campaign?.state === STATE.AVAILABLE && !campaign.truncated && campaign.fields?.primaryStatus?.state === STATE.AVAILABLE) {
    for (const row of campaign.rows || []) if (String(row.campaignId) === campaignId && row.status === 'ENABLED' && row.primaryStatus === 'NOT_ELIGIBLE') {
      add('campaign_not_eligible', 'campaign_serving', { primaryStatus: row.primaryStatus }, campaignId);
    }
  }
  const ads = bundle.sources?.ad_policy_status;
  if (ads?.state === STATE.AVAILABLE && !ads.truncated && ads.fields?.approvalStatus?.state === STATE.AVAILABLE) {
    for (const row of ads.rows || []) if (String(row.campaignId) === campaignId && row.status === 'ENABLED' && row.approvalStatus === 'DISAPPROVED') {
      add('ad_disapproved', 'ad_policy_status', { adId: row.adId, approvalStatus: row.approvalStatus }, campaignId);
    }
  }
  return findings;
}

/** Pure PR 2 entrypoint. It consumes PR 1's bundle; it never collects, persists or dispatches. */
function buildDiagnosticBaselines(bundle, { campaignId, confirmedZeroDays = [], activationEvidence = null, metricRules = {} } = {}) {
  if (!bundle || bundle.contract !== 'penny_diagnostic_evidence_v1' || !bundle.identity?.established || !bundle.account?.identityVerified
    || !bundle.tenantId || !bundle.window || String(bundle.identity.customerId) !== String(bundle.account.customerId)) {
    throw new Error('canonical verified tenant, account and window required');
  }
  const id = String(campaignId || '');
  if (!/^\d+$/.test(id)) throw new Error('campaignId required');
  const source = bundle.sources?.daily_metrics;
  const window = bundle.window;
  const zoneVerified = bundle.reportingTimeZone?.source === 'google_ads_account_time_zone' && bundle.reportingTimeZone.timeZone === window.timeZone;
  const partialDayExcluded = window.includesPartialDay === true;
  const end = partialDayExcluded ? shiftDay(window.end, -1) : window.end;
  const effectiveDays = end < window.start ? [] : days(window.start, end);
  const activationDate = activationEvidence?.verified === true && String(activationEvidence.campaignId) === id && activationEvidence.evidenceId && activationEvidence.source
    ? shiftDay(activationEvidence.date, 0) : null;
  const zeros = observedZeroSet(confirmedZeroDays, id);
  const rowMap = new Map();
  for (const row of source?.rows || []) if (String(row.campaignId) === id && typeof row.date === 'string') {
    try { shiftDay(row.date, 0); } catch (_) { continue; }
    if (!rowMap.has(row.date)) rowMap.set(row.date, []);
    rowMap.get(row.date).push(row);
  }
  const serving = campaignStatus(bundle, id);
  const inactive = serving.status !== 'ENABLED';
  const evidenceLimits = {
    billingWarning: bundle.sources?.billing_status?.fields?.paymentDeclineWarning?.state || STATE.UNAVAILABLE,
    conversionTagHealth: bundle.sources?.conversion_actions?.fields?.tagStatus?.state || STATE.UNAVAILABLE,
    lastConversionReceivedAt: bundle.sources?.conversion_actions?.fields?.lastConversionReceivedAt?.state || STATE.UNAVAILABLE,
  };
  const limitations = [];
  if (partialDayExcluded) limitations.push('partial_reporting_day_excluded; equivalent_elapsed_time_unavailable_from_daily_rows');
  if (!zoneVerified) limitations.push('account_reporting_time_zone_not_established');
  if (!activationDate) limitations.push('campaign_activation_date_unknown');
  for (const [field, state] of Object.entries(evidenceLimits)) if (state !== STATE.AVAILABLE) limitations.push(`${field}:${state}`);
  if (serving.status === 'PAUSED' || serving.status === 'REMOVED') limitations.push('campaign_inactive_no_deterioration_finding');
  else if (inactive) limitations.push('campaign_active_status_not_established');
  if (!effectiveDays.length) limitations.push('no_complete_day_in_current_window');
  const required = effectiveDays.length ? requiredHistoryDays(effectiveDays.length) : null;
  const metrics = {};
  for (const metric of Object.keys(METRICS)) {
    const period = (s, e) => periodEvidence({ start: s, end: e, rowMap, zeroDays: zeros, activationDate, source, metric, zoneVerified });
    const current = effectiveDays.length ? period(window.start, end) : { state: 'baseline_insufficient', value: null, reasons: ['no_complete_day_in_current_window'] };
    const prior = effectiveDays.length ? period(shiftDay(window.start, -required.shiftDays), shiftDay(end, -required.shiftDays))
      : { state: 'baseline_insufficient', value: null, reasons: ['no_complete_day_in_current_window'] };
    const trailing = effectiveDays.length ? Array.from({ length: 8 }, (_, i) => period(shiftDay(window.start, -(i + 1) * required.shiftDays), shiftDay(end, -(i + 1) * required.shiftDays))) : [];
    const completeTrailing = trailing.length === 8 && trailing.every((p) => p.state === 'available');
    const trailingMedian = {
      state: completeTrailing ? 'available' : 'baseline_insufficient',
      value: completeTrailing ? median(trailing.map((p) => p.value)) : null,
      periods: trailing,
      reasons: completeTrailing ? [] : [...new Set(trailing.flatMap((p) => p.reasons))],
    };
    const config = metricRules[metric] || {};
    const inactiveResult = {
      metric, statisticalConfidence: { state: 'not_applicable_inactive_campaign' },
      operationalSignificance: { state: 'not_applicable' },
      economicImpact: { state: 'not_quantifiable', reason: 'inactive_campaign' },
      evidenceSufficiency: { state: 'not_applicable', reasons: [serving.status === 'unknown' ? 'campaign_active_status_not_established' : 'campaign_inactive_no_deterioration_finding'] },
    };
    metrics[metric] = { current, prior, trailingMedian,
      comparisons: { prior: inactive ? inactiveResult : compareCounts(current, prior, metric, config),
        trailingMedian: inactive ? inactiveResult : compareCounts(current, trailingMedian, metric, { ...config, baselineKind: 'trailing_median' }) },
    };
  }
  return {
    spec: SPEC, contract: 'penny_diagnostic_baselines_v1', tenantId: bundle.tenantId, account: bundle.account, campaignId: id,
    reportingTimeZone: bundle.reportingTimeZone, window: { requested: window, effective: effectiveDays.length ? { start: window.start, end, days: effectiveDays.length } : null, partialDayExcluded, equivalentElapsedTime: partialDayExcluded ? 'unavailable_from_daily_rows' : 'not_needed' },
    history: { requested: bundle.historyCoverage || null, observed: source?.windowCoverage || null, requiredForEffectiveWindow: required, activationDate, activationEvidence: activationDate ? { source: activationEvidence.source, evidenceId: activationEvidence.evidenceId } : null },
    metrics, hardFailures: hardFailureFindings(bundle, id), evidenceLimits, limitations,
  };
}

module.exports = { SPEC, METRICS, shiftDay, buildDiagnosticBaselines, compareCounts, hardFailureFindings };
