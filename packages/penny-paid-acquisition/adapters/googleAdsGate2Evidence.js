'use strict';

/**
 * SPEC-PENNY-GADS-005 Gate 2 — Extended read-only Google Ads evidence (no mutate).
 */

const axios = require('axios');
const {
  gaqlSearchAll,
  googleAdsToken,
  resolveObservationWindow,
  resolveGoogleAdsApiVersion,
  requiredGoogleAdsEnv,
  googleAdsDeveloperTokenWarnings,
} = require('./googleAds');
const {
  AVAILABILITY,
  UNAVAILABLE_REASON,
  PLATFORM,
  CHANNEL_BY_PLATFORM,
  platformProvenance,
  unavailableEvidence,
} = require('../types');

const SPEC = 'SPEC-PENNY-GADS-005';
const DEFAULT_WINDOW_DAYS = 30;

/**
 * PENNY-GADS-008 campaign scopes. `operational` (default, unchanged for every
 * existing consumer) reads ENABLED + PAUSED campaigns. `historical` reads every
 * campaign with activity in the window — REMOVED included — plus the account's
 * own totals, time zone and conversion-date conversions, so historical
 * economics are complete and reconcilable. Read-only either way.
 */
const CAMPAIGN_SCOPE = Object.freeze({ OPERATIONAL: 'operational', HISTORICAL: 'historical' });

function campaignStatusClause(scope) {
  return scope === CAMPAIGN_SCOPE.HISTORICAL
    ? "campaign.status IN ('ENABLED', 'PAUSED', 'REMOVED')"
    : "campaign.status IN ('ENABLED', 'PAUSED')";
}

function firstRowMetrics(rows) {
  const row = (rows || [])[0] || {};
  return { customer: row.customer || {}, metrics: row.metrics || {} };
}

/** Account-level totals for the window (one row; the date segment is filtered, not selected). */
function normalizeAccountTotalsRows(rows) {
  if (!rows || !rows.length) return null;
  const sum = (pick) => rows.reduce((acc, r) => acc + (Number(pick(r.metrics || {})) || 0), 0);
  const read = (m, a, b) => (m[a] != null ? m[a] : m[b]);
  const anyConversions = rows.some((r) => read(r.metrics || {}, 'conversions', 'conversions') != null);
  return {
    spend: microsToCurrency(sum((m) => read(m, 'costMicros', 'cost_micros'))),
    impressions: sum((m) => m.impressions),
    clicks: sum((m) => m.clicks),
    platformConversions: anyConversions ? Math.round(sum((m) => m.conversions) * 1000) / 1000 : null,
    allConversions: rows.some((r) => read(r.metrics || {}, 'allConversions', 'all_conversions') != null)
      ? Math.round(sum((m) => read(m, 'allConversions', 'all_conversions')) * 1000) / 1000
      : null,
  };
}

function asText(value) {
  return value == null ? '' : String(value).trim();
}

function microsToCurrency(value) {
  const n = Number(value);
  if (!Number.isFinite(n)) return null;
  return Math.round((n / 1_000_000) * 100) / 100;
}

function roundMoney(value) {
  return Math.round(value * 100) / 100;
}

function campaignDateClause(window) {
  if (window.label === 'LAST_7_DAYS' && window.start == null) {
    return 'segments.date DURING LAST_7_DAYS';
  }
  return `segments.date BETWEEN '${window.start}' AND '${window.end}'`;
}

function conversionValueFromMetrics(metrics = {}) {
  if (metrics.conversionsValue == null && metrics.conversions_value == null) return null;
  const raw = metrics.conversionsValue != null ? metrics.conversionsValue : metrics.conversions_value;
  const n = Number(raw);
  return Number.isFinite(n) ? Math.round(n * 100) / 100 : null;
}

function normalizeCampaignDailyRow(row) {
  const campaign = row.campaign || {};
  const metrics = row.metrics || {};
  const date = asText(row.segments?.date);
  const impressions = Number(metrics.impressions || 0);
  const clicks = Number(metrics.clicks || 0);
  const spend = microsToCurrency(metrics.costMicros ?? metrics.cost_micros);
  const conversionsRaw = metrics.conversions;
  const platformConversions = conversionsRaw != null ? Number(conversionsRaw) : null;
  return {
    date,
    externalCampaignId: campaign.id != null ? String(campaign.id) : null,
    name: campaign.name || 'Unknown',
    status: campaign.status || 'UNKNOWN',
    advertisingChannelType: campaign.advertisingChannelType || campaign.advertising_channel_type || null,
    impressions,
    clicks,
    ctr: metrics.ctr != null ? Number(metrics.ctr) : (impressions > 0 ? clicks / impressions : null),
    averageCpc: microsToCurrency(metrics.averageCpc ?? metrics.average_cpc),
    spend,
    platformConversions,
    platformConversionValue: conversionValueFromMetrics(metrics),
    conversionReadStatus: conversionsRaw != null ? 'OK' : 'UNAVAILABLE',
    costPerPlatformConversion: microsToCurrency(metrics.costPerConversion ?? metrics.cost_per_conversion),
  };
}

function aggregateCampaignTotals(dailyRows, context = {}) {
  const byId = new Map();
  for (const row of dailyRows) {
    const id = row.externalCampaignId;
    if (!id) continue;
    const existing = byId.get(id);
    if (!existing) {
      byId.set(id, {
        externalCampaignId: id,
        name: row.name,
        status: row.status,
        advertisingChannelType: row.advertisingChannelType,
        spend: row.spend || 0,
        impressions: row.impressions || 0,
        clicks: row.clicks || 0,
        platformConversions: row.platformConversions,
        platformConversionValue: row.platformConversionValue,
        conversionReadStatus: row.conversionReadStatus,
        budget: null,
      });
      continue;
    }
    existing.spend = roundMoney((existing.spend || 0) + (row.spend || 0));
    existing.impressions += row.impressions || 0;
    existing.clicks += row.clicks || 0;
    if (row.platformConversions != null) {
      existing.platformConversions = (existing.platformConversions || 0) + row.platformConversions;
      existing.conversionReadStatus = 'OK';
    }
    const cv = row.platformConversionValue;
    if (cv != null) {
      existing.platformConversionValue = roundMoney((existing.platformConversionValue || 0) + cv);
    }
  }
  const campaigns = [...byId.values()].map((row) => ({
    ...row,
    ctr: row.impressions > 0 ? row.clicks / row.impressions : null,
    averageCpc: row.clicks > 0 && row.spend != null ? roundMoney(row.spend / row.clicks) : null,
    costPerPlatformConversion: row.platformConversions > 0 && row.spend != null
      ? roundMoney(row.spend / row.platformConversions)
      : null,
    budget: context.budgetByCampaignId?.get(row.externalCampaignId) || null,
  }));
  return campaigns;
}

function splitAggregatesByCampaignStatus(campaigns) {
  const enabled = [];
  const paused = [];
  const other = [];
  for (const row of campaigns) {
    const status = asText(row.status).toUpperCase();
    if (status === 'ENABLED') enabled.push(row);
    else if (status === 'PAUSED') paused.push(row);
    else other.push(row);
  }
  const sum = (rows, field) => rows.reduce((acc, r) => {
    const v = r[field];
    if (v == null) return acc;
    return acc + v;
  }, 0);
  const pack = (rows) => ({
    campaignCount: rows.length,
    spend: roundMoney(sum(rows, 'spend')),
    impressions: sum(rows, 'impressions'),
    clicks: sum(rows, 'clicks'),
    platformConversions: rows.some((r) => r.conversionReadStatus !== 'OK')
      ? null
      : sum(rows, 'platformConversions'),
    platformConversionValue: rows.some((r) => r.platformConversionValue == null && r.conversionReadStatus === 'OK')
      ? null
      : roundMoney(sum(rows, 'platformConversionValue')),
  });
  return {
    ENABLED: pack(enabled),
    PAUSED: pack(paused),
    OTHER: pack(other),
  };
}

function normalizeKeywordPerformanceRow(row) {
  const keyword = row.adGroupCriterion?.keyword || row.ad_group_criterion?.keyword || {};
  const quality = row.adGroupCriterion?.qualityInfo || row.ad_group_criterion?.quality_info || {};
  const metrics = row.metrics || {};
  const matchType = keyword.matchType || keyword.match_type || null;
  const conversionsRaw = metrics.conversions;
  return {
    text: keyword.text || '',
    matchType,
    campaignId: row.campaign?.id != null ? String(row.campaign.id) : null,
    campaignName: row.campaign?.name || '',
    campaignStatus: row.campaign?.status || 'UNKNOWN',
    adGroupName: row.adGroup?.name || row.ad_group?.name || '',
    impressions: Number(metrics.impressions || 0),
    clicks: Number(metrics.clicks || 0),
    spend: microsToCurrency(metrics.costMicros ?? metrics.cost_micros),
    platformConversions: conversionsRaw != null ? Number(conversionsRaw) : null,
    conversionReadStatus: conversionsRaw != null ? 'OK' : 'UNAVAILABLE',
    qualityScore: quality.qualityScore != null ? Number(quality.qualityScore)
      : quality.quality_score != null ? Number(quality.quality_score) : null,
  };
}

function normalizeSearchTermRow(row) {
  const view = row.searchTermView || row.search_term_view || {};
  const metrics = row.metrics || {};
  return {
    searchTerm: view.searchTerm || view.search_term || '',
    campaignId: row.campaign?.id != null ? String(row.campaign.id) : null,
    campaignName: row.campaign?.name || '',
    campaignStatus: row.campaign?.status || 'UNKNOWN',
    keywordText: row.adGroupCriterion?.keyword?.text
      || row.ad_group_criterion?.keyword?.text
      || null,
    impressions: Number(metrics.impressions || 0),
    clicks: Number(metrics.clicks || 0),
    spend: microsToCurrency(metrics.costMicros ?? metrics.cost_micros),
    platformConversions: metrics.conversions != null ? Number(metrics.conversions) : null,
  };
}

function normalizeConversionActionRow(row) {
  const action = row.conversionAction || row.conversion_action || {};
  const settings = action.attributionModelSettings || action.attribution_model_settings || {};
  const metrics = row.metrics || {};
  const conversionsRaw = metrics.conversions;
  return {
    id: action.id != null ? String(action.id) : null,
    name: action.name || '',
    status: action.status || 'UNKNOWN',
    type: action.type || null,
    category: action.category || null,
    primaryForGoal: action.primaryForGoal ?? action.primary_for_goal ?? null,
    includeInConversionsMetric: action.includeInConversionsMetric ?? action.include_in_conversions_metric ?? null,
    origin: action.origin || null,
    countingType: action.countingType || action.counting_type || null,
    attributionModel: settings.attributionModel || settings.attribution_model || null,
    recentConversions: conversionsRaw != null ? Number(conversionsRaw) : null,
    recentConversionValue: conversionValueFromMetrics(metrics),
    conversionMetricsReadStatus: conversionsRaw != null ? 'OK' : 'NOT_QUERIED',
  };
}

const CONVERSION_TRACKING_STATE = Object.freeze({
  CONFIGURED_AND_REPORTING: 'CONFIGURED_AND_REPORTING',
  CONFIGURED_NO_RECENT_CONVERSIONS: 'CONFIGURED_NO_RECENT_CONVERSIONS',
  CONFIGURED_BUT_INCOMPLETE: 'CONFIGURED_BUT_INCOMPLETE',
  NOT_CONFIGURED: 'NOT_CONFIGURED',
  UNKNOWN: 'UNKNOWN',
});

function classifyConversionTrackingState(conversionActions, accountAggregates) {
  if (!conversionActions?.length) return CONVERSION_TRACKING_STATE.NOT_CONFIGURED;
  const hasEnabled = conversionActions.some((row) => asText(row.status).toUpperCase() === 'ENABLED');
  if (!hasEnabled) return CONVERSION_TRACKING_STATE.CONFIGURED_BUT_INCOMPLETE;
  const recentFromActions = conversionActions.some((row) => (row.recentConversions || 0) > 0);
  const platformConversions = accountAggregates?.platformConversions;
  if (platformConversions == null) {
    return recentFromActions
      ? CONVERSION_TRACKING_STATE.CONFIGURED_AND_REPORTING
      : CONVERSION_TRACKING_STATE.UNKNOWN;
  }
  if (platformConversions > 0 || recentFromActions) {
    return CONVERSION_TRACKING_STATE.CONFIGURED_AND_REPORTING;
  }
  return CONVERSION_TRACKING_STATE.CONFIGURED_NO_RECENT_CONVERSIONS;
}

function inferQuoteLeadConversionAction(conversionActions) {
  if (!conversionActions?.length) return null;
  const patterns = /quote|lead|walkthrough|facility|assessment|form|submit|request/i;
  const matches = conversionActions.filter((row) => patterns.test(row.name));
  return {
    matchCount: matches.length,
    matches: matches.map((row) => ({ id: row.id, name: row.name, status: row.status })),
  };
}

function accountAggregatesFromCampaigns(campaigns) {
  const conversionReadFailed = campaigns.some((row) => row.conversionReadStatus !== 'OK')
    && campaigns.some((row) => (row.spend || 0) > 0);
  return {
    spend: roundMoney(campaigns.reduce((sum, row) => sum + (row.spend || 0), 0)),
    impressions: campaigns.reduce((sum, row) => sum + (row.impressions || 0), 0),
    clicks: campaigns.reduce((sum, row) => sum + (row.clicks || 0), 0),
    platformConversions: conversionReadFailed
      ? null
      : campaigns.reduce((sum, row) => sum + (row.platformConversions || 0), 0),
    platformConversionValue: conversionReadFailed
      ? null
      : roundMoney(campaigns.reduce((sum, row) => sum + (row.platformConversionValue || 0), 0)),
    conversionReadStatus: conversionReadFailed ? 'UNAVAILABLE' : 'OK',
    zeroVsUnknown: conversionReadFailed
      ? 'UNKNOWN'
      : 'ZERO_IS_OBSERVED',
  };
}

const ACCOUNT_IDENTITY_GAQL = `
          SELECT customer.id, customer.time_zone, customer.currency_code
          FROM customer
        `;

/**
 * PENNY-GADS-008: the linked account's time zone and currency, read before the
 * reporting window is chosen so its boundaries are account-local from the
 * start. Read-only (OAuth token + googleAds:search). Never throws.
 */
async function readGoogleAdsAccountIdentity(input = {}) {
  const account = input.account;
  const http = input.http || axios;
  const versionInfo = resolveGoogleAdsApiVersion();
  if (!versionInfo.supported || requiredGoogleAdsEnv().length || !account?.refresh_token) {
    return { availability: AVAILABILITY.UNAVAILABLE, timeZone: null, currency: null };
  }
  try {
    const token = await googleAdsToken(account.refresh_token, http);
    const customerId = asText(account.account_id).replace(/-/g, '');
    const { customer } = firstRowMetrics(await gaqlSearchAll(customerId, ACCOUNT_IDENTITY_GAQL, token, http,
      { apiVersion: versionInfo.version, account }));
    return {
      availability: AVAILABILITY.AVAILABLE,
      timeZone: asText(customer.timeZone || customer.time_zone) || null,
      currency: asText(customer.currencyCode || customer.currency_code) || null,
    };
  } catch (err) {
    return { availability: AVAILABILITY.ERROR, timeZone: null, currency: null, error: asText(err.message) };
  }
}

/**
 * Extended read-only Google Ads evidence for Gate 2 attribution audit.
 */
async function readGoogleAdsGate2PlatformEvidence(input = {}) {
  const account = input.account;
  const window = resolveObservationWindow(input, input.windowDays ?? DEFAULT_WINDOW_DAYS);
  const http = input.http || axios;
  const versionInfo = resolveGoogleAdsApiVersion();

  if (!versionInfo.supported) {
    return {
      ...unavailableEvidence(PLATFORM.GOOGLE_ADS, UNAVAILABLE_REASON.API_ERROR),
      spec: SPEC,
      availability: AVAILABILITY.UNAVAILABLE,
      error: `Unsupported Google Ads API version: ${versionInfo.configured}`,
    };
  }

  const missingEnv = requiredGoogleAdsEnv();
  if (missingEnv.length || !account?.refresh_token) {
    return {
      ...unavailableEvidence(PLATFORM.GOOGLE_ADS, UNAVAILABLE_REASON.MISSING_CREDENTIALS),
      spec: SPEC,
      availability: AVAILABILITY.UNAVAILABLE,
      error: missingEnv.length
        ? `Missing env: ${missingEnv.join(', ')}`
        : 'Missing refresh_token on ad account',
    };
  }

  try {
    const token = await googleAdsToken(account.refresh_token, http);
    const customerId = asText(account.account_id).replace(/-/g, '');
    const dateClause = campaignDateClause(window);
    const apiOpts = { apiVersion: versionInfo.version, account };

    const campaignScope = input.campaignScope === CAMPAIGN_SCOPE.HISTORICAL
      ? CAMPAIGN_SCOPE.HISTORICAL
      : CAMPAIGN_SCOPE.OPERATIONAL;
    const dailyRowsRaw = await gaqlSearchAll(customerId, `
      SELECT
        campaign.id, campaign.name, campaign.status,
        campaign.advertising_channel_type,
        segments.date,
        metrics.impressions, metrics.clicks, metrics.ctr,
        metrics.average_cpc, metrics.conversions, metrics.conversions_value,
        metrics.cost_per_conversion, metrics.cost_micros
      FROM campaign
      WHERE ${campaignStatusClause(campaignScope)}
        AND ${dateClause}
    `, token, http, apiOpts);

    const budgetRows = await gaqlSearchAll(customerId, `
      SELECT campaign.id, campaign_budget.amount_micros
      FROM campaign
      WHERE campaign.status IN ('ENABLED', 'PAUSED')
    `, token, http, apiOpts);
    const budgetByCampaignId = new Map(
      budgetRows.map((row) => [
        String(row.campaign?.id),
        microsToCurrency(row.campaignBudget?.amountMicros ?? row.campaign_budget?.amount_micros),
      ])
    );

    const dailySeries = dailyRowsRaw.map(normalizeCampaignDailyRow);
    const campaigns = aggregateCampaignTotals(dailySeries, { budgetByCampaignId });
    const aggregatesByStatus = splitAggregatesByCampaignStatus(campaigns);
    const aggregates = accountAggregatesFromCampaigns(campaigns);

    let keywords = [];
    let searchTerms = [];
    let conversionActions = [];
    const partialFailures = [];

    // PENNY-GADS-008 historical scope: account identity, totals, conversion-date conversions.
    let accountTimeZone = null;
    let accountCurrency = null;
    let accountTotals = null;
    let conversionsByConversionDate = null;
    if (campaignScope === CAMPAIGN_SCOPE.HISTORICAL) {
      try {
        const { customer } = firstRowMetrics(await gaqlSearchAll(customerId, ACCOUNT_IDENTITY_GAQL, token, http, apiOpts));
        accountTimeZone = asText(customer.timeZone || customer.time_zone) || null;
        accountCurrency = asText(customer.currencyCode || customer.currency_code) || null;
      } catch (err) {
        partialFailures.push({ area: 'customer_identity', message: asText(err.message) });
      }
      try {
        accountTotals = normalizeAccountTotalsRows(await gaqlSearchAll(customerId, `
          SELECT metrics.cost_micros, metrics.impressions, metrics.clicks,
                 metrics.conversions, metrics.all_conversions
          FROM customer
          WHERE ${dateClause}
        `, token, http, apiOpts));
      } catch (err) {
        partialFailures.push({ area: 'customer_totals', message: asText(err.message) });
      }
      try {
        const rows = await gaqlSearchAll(customerId, `
          SELECT metrics.conversions_by_conversion_date, metrics.all_conversions_by_conversion_date
          FROM customer
          WHERE ${dateClause}
        `, token, http, apiOpts);
        const pick = (m, a, b) => (m[a] != null ? m[a] : m[b]);
        const total = (a, b) => (rows.some((r) => pick(r.metrics || {}, a, b) != null)
          ? Math.round(rows.reduce((acc, r) => acc + (Number(pick(r.metrics || {}, a, b)) || 0), 0) * 1000) / 1000
          : null);
        conversionsByConversionDate = {
          dateBasis: 'ad_conversion_date',
          conversions: total('conversionsByConversionDate', 'conversions_by_conversion_date'),
          allConversions: total('allConversionsByConversionDate', 'all_conversions_by_conversion_date'),
        };
      } catch (err) {
        partialFailures.push({ area: 'customer_conversions_by_conversion_date', message: asText(err.message) });
      }
    }

    const searchCampaigns = campaigns.filter(
      (row) => asText(row.advertisingChannelType).toUpperCase() === 'SEARCH'
    );
    if (searchCampaigns.length) {
      try {
        const keywordRows = await gaqlSearchAll(customerId, `
          SELECT
            ad_group_criterion.keyword.text,
            ad_group_criterion.keyword.match_type,
            ad_group_criterion.quality_info.quality_score,
            campaign.id, campaign.name, campaign.status,
            ad_group.name,
            metrics.impressions, metrics.clicks, metrics.cost_micros, metrics.conversions
          FROM keyword_view
          WHERE ${dateClause}
            AND campaign.status IN ('ENABLED', 'PAUSED')
          LIMIT 500
        `, token, http, apiOpts);
        keywords = keywordRows.map(normalizeKeywordPerformanceRow).filter((row) => row.text);
      } catch (err) {
        partialFailures.push({ area: 'keyword_view', message: asText(err.message) });
      }

      try {
        const termRows = await gaqlSearchAll(customerId, `
          SELECT
            search_term_view.search_term,
            campaign.id, campaign.name, campaign.status,
            ad_group_criterion.keyword.text,
            metrics.impressions, metrics.clicks, metrics.cost_micros, metrics.conversions
          FROM search_term_view
          WHERE ${dateClause}
            AND campaign.status IN ('ENABLED', 'PAUSED')
          LIMIT 500
        `, token, http, apiOpts);
        searchTerms = termRows.map(normalizeSearchTermRow).filter((row) => row.searchTerm);
      } catch (err) {
        partialFailures.push({ area: 'search_term_view', message: asText(err.message) });
      }
    }

    try {
      const actionConfigRows = await gaqlSearchAll(customerId, `
        SELECT
          conversion_action.id,
          conversion_action.name,
          conversion_action.status,
          conversion_action.type,
          conversion_action.category,
          conversion_action.primary_for_goal,
          conversion_action.include_in_conversions_metric,
          conversion_action.origin,
          conversion_action.counting_type,
          conversion_action.attribution_model_settings.attribution_model
        FROM conversion_action
      `, token, http, apiOpts);
      conversionActions = actionConfigRows.map((row) => normalizeConversionActionRow(row));

      try {
        const actionMetricRows = await gaqlSearchAll(customerId, `
          SELECT
            conversion_action.id,
            metrics.conversions,
            metrics.conversions_value
          FROM conversion_action
          WHERE ${dateClause}
        `, token, http, apiOpts);
        const metricsById = new Map(
          actionMetricRows.map((row) => {
            const normalized = normalizeConversionActionRow(row);
            return [normalized.id, normalized];
          })
        );
        conversionActions = conversionActions.map((row) => {
          const metrics = metricsById.get(row.id);
          if (!metrics) return row;
          return {
            ...row,
            recentConversions: metrics.recentConversions,
            recentConversionValue: metrics.recentConversionValue,
            conversionMetricsReadStatus: metrics.conversionMetricsReadStatus,
          };
        });
      } catch (err) {
        partialFailures.push({ area: 'conversion_action_metrics', message: asText(err.message) });
      }
    } catch (err) {
      partialFailures.push({ area: 'conversion_action', message: asText(err.message) });
    }

    const conversionTrackingState = classifyConversionTrackingState(conversionActions, aggregates);
    const quoteLeadConversionAction = inferQuoteLeadConversionAction(conversionActions);
    const observedAt = new Date().toISOString();

    return {
      spec: SPEC,
      platform: PLATFORM.GOOGLE_ADS,
      channel: CHANNEL_BY_PLATFORM[PLATFORM.GOOGLE_ADS],
      availability: AVAILABILITY.AVAILABLE,
      observationWindow: window,
      apiVersion: versionInfo.version,
      campaignScope,
      ...(campaignScope === CAMPAIGN_SCOPE.HISTORICAL
        ? {
          accountTimeZone,
          account: { customerId, currency: accountCurrency || undefined },
          accountTotals,
          conversionsByConversionDate,
          platformConversionsDateBasis: 'ad_interaction_date',
        }
        : {}),
      campaigns,
      aggregatesByStatus,
      aggregates,
      dailyTimeSeries: dailySeries,
      keywords,
      searchTerms,
      conversionActions,
      conversionTrackingState,
      quoteLeadConversionAction,
      partialFailures,
      googleAdsMutateEndpointsUsed: false,
      warnings: googleAdsDeveloperTokenWarnings(),
      provenance: platformProvenance(PLATFORM.GOOGLE_ADS, {
        accountLinkedId: account.id || null,
        apiVersion: versionInfo.version,
        observedAt,
      }),
    };
  } catch (err) {
    return {
      ...unavailableEvidence(PLATFORM.GOOGLE_ADS, UNAVAILABLE_REASON.API_ERROR),
      spec: SPEC,
      availability: AVAILABILITY.ERROR,
      error: asText(err.message),
    };
  }
}

module.exports = {
  SPEC,
  DEFAULT_WINDOW_DAYS,
  CAMPAIGN_SCOPE,
  campaignStatusClause,
  normalizeAccountTotalsRows,
  CONVERSION_TRACKING_STATE,
  normalizeCampaignDailyRow,
  aggregateCampaignTotals,
  splitAggregatesByCampaignStatus,
  normalizeKeywordPerformanceRow,
  normalizeSearchTermRow,
  normalizeConversionActionRow,
  classifyConversionTrackingState,
  inferQuoteLeadConversionAction,
  accountAggregatesFromCampaigns,
  readGoogleAdsGate2PlatformEvidence,
  readGoogleAdsAccountIdentity,
};