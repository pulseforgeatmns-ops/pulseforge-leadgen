'use strict';

/**
 * SPEC-PENNY-GADS-007 — Deterministic acquisition funnel metrics.
 * ZERO != UNKNOWN. Never invents denominators.
 */

const SPEC = 'SPEC-PENNY-GADS-007';

const METRIC_KIND = Object.freeze({
  OBSERVED: 'OBSERVED',
  DERIVED: 'DERIVED',
});

const COVERAGE = Object.freeze({
  KNOWN: 'KNOWN',
  KNOWN_ZERO: 'KNOWN_ZERO',
  UNKNOWN: 'UNKNOWN',
  NOT_APPLICABLE: 'NOT_APPLICABLE',
});

function asNumber(value) {
  if (value == null || value === '') return null;
  const n = Number(value);
  return Number.isFinite(n) ? n : null;
}

function rate(numerator, denominator) {
  const n = asNumber(numerator);
  const d = asNumber(denominator);
  if (n == null || d == null || d <= 0) {
    return { value: null, coverage: COVERAGE.UNKNOWN, kind: METRIC_KIND.DERIVED };
  }
  return {
    value: n / d,
    coverage: n === 0 ? COVERAGE.KNOWN_ZERO : COVERAGE.KNOWN,
    kind: METRIC_KIND.DERIVED,
  };
}

function costPer(spend, count) {
  const s = asNumber(spend);
  const c = asNumber(count);
  if (s == null || c == null || c <= 0) {
    return { value: null, coverage: COVERAGE.UNKNOWN, kind: METRIC_KIND.DERIVED };
  }
  return {
    value: s / c,
    coverage: COVERAGE.KNOWN,
    kind: METRIC_KIND.DERIVED,
  };
}

function node(name, value, coverage, extras = {}) {
  return {
    name,
    value: value == null ? null : value,
    coverage: coverage || (value == null ? COVERAGE.UNKNOWN : (value === 0 ? COVERAGE.KNOWN_ZERO : COVERAGE.KNOWN)),
    kind: extras.kind || METRIC_KIND.OBSERVED,
    ...extras,
  };
}

function edge(from, to, conversion, dropOff) {
  return {
    from,
    to,
    conversionRate: conversion.value,
    conversionCoverage: conversion.coverage,
    dropOffCount: dropOff,
    kind: METRIC_KIND.DERIVED,
  };
}

/**
 * Build the spend → revenue funnel from platform + Gate 6 attribution aggregates.
 */
function buildPerformanceFunnel(input = {}) {
  const platform = input.platform || {};
  const aggregates = input.attributionAggregates || {};
  const agg = platform.aggregates || {};

  const spend = asNumber(agg.spend);
  const impressions = asNumber(agg.impressions);
  const clicks = asNumber(agg.clicks);
  const attributedLeads = asNumber(aggregates.attributedLeads);
  const qualified = asNumber(aggregates.attributedQualifiedOpportunities);
  const won = asNumber(aggregates.attributedWonBooked);
  const revenueDollars = aggregates.attributedRevenueDollars != null
    ? asNumber(aggregates.attributedRevenueDollars)
    : (aggregates.attributedRevenueCents != null
      ? asNumber(aggregates.attributedRevenueCents) / 100
      : null);
  const revenueCoverage = aggregates.attributedRevenueCoverage === 'COMPLETE'
    ? (revenueDollars === 0 ? COVERAGE.KNOWN_ZERO : COVERAGE.KNOWN)
    : aggregates.googleLeadsWithUnknownRevenue > 0
      ? COVERAGE.UNKNOWN
      : (revenueDollars == null ? COVERAGE.UNKNOWN : COVERAGE.KNOWN);

  const nodes = [
    node('spend', spend, spend == null ? COVERAGE.UNKNOWN : (spend === 0 ? COVERAGE.KNOWN_ZERO : COVERAGE.KNOWN), {
      unit: 'currency',
    }),
    node('impressions', impressions, impressions == null ? COVERAGE.UNKNOWN : COVERAGE.KNOWN),
    node('clicks', clicks, clicks == null ? COVERAGE.UNKNOWN : COVERAGE.KNOWN),
    node('attributedLeads', attributedLeads, attributedLeads == null ? COVERAGE.UNKNOWN : COVERAGE.KNOWN),
    node('qualifiedOpportunities', qualified, qualified == null ? COVERAGE.UNKNOWN : COVERAGE.KNOWN),
    node('wonBooked', won, won == null ? COVERAGE.UNKNOWN : COVERAGE.KNOWN),
    node('revenue', revenueDollars, revenueCoverage, { unit: 'currency' }),
  ];

  const ctr = rate(clicks, impressions);
  const clickToLead = rate(attributedLeads, clicks);
  const leadToQualified = rate(qualified, attributedLeads);
  const opportunityToWon = rate(won, qualified);
  const leadToWon = rate(won, attributedLeads);
  const cpc = costPer(spend, clicks);
  const cpl = costPer(spend, attributedLeads);
  const cpq = costPer(spend, qualified);
  const cac = costPer(spend, won);

  let roas = { value: null, coverage: COVERAGE.UNKNOWN, kind: METRIC_KIND.DERIVED, status: 'UNKNOWN' };
  if (aggregates.roasStatus === 'AVAILABLE' && spend != null && spend > 0 && revenueDollars != null) {
    roas = {
      value: revenueDollars / spend,
      coverage: revenueDollars === 0 ? COVERAGE.KNOWN_ZERO : COVERAGE.KNOWN,
      kind: METRIC_KIND.DERIVED,
      status: 'AVAILABLE',
    };
  } else if (aggregates.roasStatus === 'UNAVAILABLE' || revenueCoverage === COVERAGE.UNKNOWN) {
    roas = { value: null, coverage: COVERAGE.UNKNOWN, kind: METRIC_KIND.DERIVED, status: 'UNAVAILABLE' };
  } else if (aggregates.roasStatus === 'NOT_APPLICABLE' || spend === 0) {
    roas = { value: null, coverage: COVERAGE.NOT_APPLICABLE, kind: METRIC_KIND.DERIVED, status: 'NOT_APPLICABLE' };
  }

  const edges = [
    edge('impressions', 'clicks', ctr, impressions != null && clicks != null ? Math.max(0, impressions - clicks) : null),
    edge('clicks', 'attributedLeads', clickToLead, clicks != null && attributedLeads != null ? Math.max(0, clicks - attributedLeads) : null),
    edge('attributedLeads', 'qualifiedOpportunities', leadToQualified, attributedLeads != null && qualified != null ? Math.max(0, attributedLeads - qualified) : null),
    edge('qualifiedOpportunities', 'wonBooked', opportunityToWon, qualified != null && won != null ? Math.max(0, qualified - won) : null),
    edge('attributedLeads', 'wonBooked', leadToWon, attributedLeads != null && won != null ? Math.max(0, attributedLeads - won) : null),
  ];

  return {
    spec: SPEC,
    kind: 'acquisition_funnel',
    nodes,
    edges,
    rates: {
      impressionToClick: ctr,
      clickToAttributedLead: clickToLead,
      leadToQualifiedOpportunity: leadToQualified,
      opportunityToWon: opportunityToWon,
      leadToWon,
    },
    costs: {
      costPerClick: cpc,
      costPerAttributedLead: cpl,
      costPerQualifiedOpportunity: cpq,
      costPerWonCustomer: cac,
    },
    revenue: {
      attributedRevenue: revenueDollars,
      coverage: revenueCoverage,
      roas,
    },
    rules: {
      zeroVsUnknown: 'ZERO != UNKNOWN. Missing coverage never becomes 0.',
    },
  };
}

module.exports = {
  SPEC,
  METRIC_KIND,
  COVERAGE,
  rate,
  costPer,
  buildPerformanceFunnel,
};
