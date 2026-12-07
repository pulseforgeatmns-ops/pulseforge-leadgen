'use strict';

/**
 * SPEC-PENNY-GADS-009 (PR 1) — Declarative registry of read-only diagnostic
 * evidence sources.
 *
 * Every source names its Google Ads resource, the fields it asks for and the
 * fields it knows the provider does NOT expose (`declaredUnsupported`). Those
 * are reported as `unsupported` on every run so a consumer can never mistake
 * "not collected" for "healthy".
 *
 * Read-only by construction: queries are SELECT-only GAQL over the resources in
 * `ALLOWED_RESOURCES`; the transport guard in diagnosticEvidenceCollector.js
 * refuses anything else.
 */

const { FRESHNESS_BOUND_MS } = require('./diagnosticEvidenceContract');

const ALLOWED_RESOURCES = Object.freeze([
  'customer',
  'campaign',
  'ad_group',
  'ad_group_ad',
  'ad_group_criterion',
  'conversion_action',
  'change_event',
  'billing_setup',
  'account_budget',
]);

const CAMPAIGN_STATUSES = "('ENABLED', 'PAUSED', 'REMOVED')";

/**
 * A field: `name` is the stable output key, `path` the GAQL path.
 * `ctx` supplies the windows: { start, end, historyStart, changeStart, changeEnd } (YYYY-MM-DD).
 */
const SOURCES = Object.freeze([
  {
    id: 'account_status',
    label: 'Account status and tracking configuration',
    resource: 'customer',
    kind: 'STATE',
    from: 'customer',
    where: () => '',
    keyFields: ['id'],
    fields: [
      { name: 'id', path: 'customer.id' },
      { name: 'descriptiveName', path: 'customer.descriptive_name' },
      { name: 'status', path: 'customer.status' },
      { name: 'timeZone', path: 'customer.time_zone' },
      { name: 'currencyCode', path: 'customer.currency_code' },
      { name: 'testAccount', path: 'customer.test_account' },
      { name: 'autoTaggingEnabled', path: 'customer.auto_tagging_enabled' },
      { name: 'finalUrlSuffix', path: 'customer.final_url_suffix' },
      { name: 'trackingUrlTemplate', path: 'customer.tracking_url_template' },
    ],
    declaredUnsupported: {},
    rowSemantics: 'one_row_per_account',
  },
  {
    id: 'campaign_serving',
    label: 'Campaign serving status and reasons',
    resource: 'campaign',
    kind: 'STATE',
    from: 'campaign',
    where: () => `campaign.status IN ${CAMPAIGN_STATUSES}`,
    keyFields: ['campaignId'],
    fields: [
      { name: 'campaignId', path: 'campaign.id' },
      { name: 'name', path: 'campaign.name' },
      { name: 'status', path: 'campaign.status' },
      { name: 'servingStatus', path: 'campaign.serving_status' },
      { name: 'primaryStatus', path: 'campaign.primary_status' },
      { name: 'primaryStatusReasons', path: 'campaign.primary_status_reasons' },
      { name: 'advertisingChannelType', path: 'campaign.advertising_channel_type' },
      { name: 'startDate', path: 'campaign.start_date' },
      { name: 'endDate', path: 'campaign.end_date' },
      { name: 'biddingStrategyType', path: 'campaign.bidding_strategy_type' },
      { name: 'budgetAmountMicros', path: 'campaign_budget.amount_micros' },
    ],
    declaredUnsupported: {},
    rowSemantics: 'one_row_per_campaign_including_paused_and_removed',
  },
  {
    id: 'ad_group_serving',
    label: 'Ad group status',
    resource: 'ad_group',
    kind: 'STATE',
    from: 'ad_group',
    where: () => "ad_group.status IN ('ENABLED', 'PAUSED')",
    keyFields: ['adGroupId'],
    fields: [
      { name: 'adGroupId', path: 'ad_group.id' },
      { name: 'campaignId', path: 'campaign.id' },
      { name: 'name', path: 'ad_group.name' },
      { name: 'status', path: 'ad_group.status' },
      { name: 'type', path: 'ad_group.type' },
    ],
    declaredUnsupported: {},
    rowSemantics: 'one_row_per_non_removed_ad_group',
  },
  {
    id: 'ad_policy_status',
    label: 'Ad approval and policy status',
    resource: 'ad_group_ad',
    kind: 'STATE',
    from: 'ad_group_ad',
    where: () => "ad_group_ad.status IN ('ENABLED', 'PAUSED')",
    keyFields: ['adId'],
    fields: [
      { name: 'adId', path: 'ad_group_ad.ad.id' },
      { name: 'adGroupId', path: 'ad_group.id' },
      { name: 'campaignId', path: 'campaign.id' },
      { name: 'status', path: 'ad_group_ad.status' },
      { name: 'approvalStatus', path: 'ad_group_ad.policy_summary.approval_status' },
      { name: 'reviewStatus', path: 'ad_group_ad.policy_summary.review_status' },
      { name: 'policyTopicEntries', path: 'ad_group_ad.policy_summary.policy_topic_entries' },
    ],
    declaredUnsupported: {},
    rowSemantics: 'one_row_per_non_removed_ad',
  },
  {
    id: 'keyword_serving',
    label: 'Keyword eligibility and serving status',
    resource: 'ad_group_criterion',
    kind: 'STATE',
    from: 'ad_group_criterion',
    where: () => "ad_group_criterion.type = 'KEYWORD' AND ad_group_criterion.negative = FALSE AND ad_group_criterion.status IN ('ENABLED', 'PAUSED')",
    keyFields: ['criterionId', 'adGroupId'],
    fields: [
      { name: 'criterionId', path: 'ad_group_criterion.criterion_id' },
      { name: 'adGroupId', path: 'ad_group.id' },
      { name: 'campaignId', path: 'campaign.id' },
      { name: 'keywordText', path: 'ad_group_criterion.keyword.text' },
      { name: 'matchType', path: 'ad_group_criterion.keyword.match_type' },
      { name: 'status', path: 'ad_group_criterion.status' },
      { name: 'approvalStatus', path: 'ad_group_criterion.approval_status' },
      { name: 'systemServingStatus', path: 'ad_group_criterion.system_serving_status' },
      { name: 'qualityScore', path: 'ad_group_criterion.quality_info.quality_score' },
    ],
    declaredUnsupported: {},
    rowSemantics: 'one_row_per_non_removed_positive_keyword',
  },
  {
    id: 'impression_share',
    label: 'Impression share and lost share, by campaign',
    resource: 'campaign',
    kind: 'METRICS',
    from: 'campaign',
    where: (ctx) => `campaign.status IN ${CAMPAIGN_STATUSES} AND segments.date BETWEEN '${ctx.start}' AND '${ctx.end}'`,
    keyFields: ['campaignId'],
    fields: [
      { name: 'campaignId', path: 'campaign.id' },
      { name: 'impressions', path: 'metrics.impressions' },
      { name: 'searchImpressionShare', path: 'metrics.search_impression_share' },
      { name: 'searchBudgetLostImpressionShare', path: 'metrics.search_budget_lost_impression_share' },
      { name: 'searchRankLostImpressionShare', path: 'metrics.search_rank_lost_impression_share' },
      { name: 'searchTopImpressionShare', path: 'metrics.search_top_impression_share' },
    ],
    declaredUnsupported: {},
    // A campaign with no activity in the window returns no row: absence is not a zero share.
    rowSemantics: 'rows_only_for_campaigns_with_activity_in_window',
    windowed: 'recent',
  },
  {
    id: 'daily_metrics',
    label: 'Daily campaign metrics (history for baselines)',
    resource: 'campaign',
    kind: 'METRICS',
    from: 'campaign',
    where: (ctx) => `campaign.status IN ${CAMPAIGN_STATUSES} AND segments.date BETWEEN '${ctx.historyStart}' AND '${ctx.end}'`,
    keyFields: ['campaignId', 'date'],
    fields: [
      { name: 'campaignId', path: 'campaign.id' },
      { name: 'date', path: 'segments.date' },
      { name: 'impressions', path: 'metrics.impressions' },
      { name: 'clicks', path: 'metrics.clicks' },
      { name: 'costMicros', path: 'metrics.cost_micros' },
      { name: 'conversions', path: 'metrics.conversions' },
    ],
    declaredUnsupported: {},
    // Google omits days with no activity. A missing day is "no row", not an observed zero.
    rowSemantics: 'rows_only_for_days_with_activity_missing_day_is_not_an_observed_zero',
    windowed: 'history',
  },
  {
    id: 'conversion_actions',
    label: 'Conversion action configuration',
    resource: 'conversion_action',
    kind: 'STATE',
    from: 'conversion_action',
    where: () => "conversion_action.status IN ('ENABLED', 'HIDDEN')",
    keyFields: ['id'],
    fields: [
      { name: 'id', path: 'conversion_action.id' },
      { name: 'name', path: 'conversion_action.name' },
      { name: 'status', path: 'conversion_action.status' },
      { name: 'type', path: 'conversion_action.type' },
      { name: 'category', path: 'conversion_action.category' },
      { name: 'includeInConversionsMetric', path: 'conversion_action.include_in_conversions_metric' },
      { name: 'primaryForGoal', path: 'conversion_action.primary_for_goal' },
      { name: 'countingType', path: 'conversion_action.counting_type' },
    ],
    declaredUnsupported: {
      // The Ads UI shows a "recording / no recent conversions" tag status. No GAQL field for it is
      // requested here; treat it as not exposed until production verification shows otherwise.
      tagStatus: 'conversion_tag_recording_status_not_requested_no_known_field',
      lastConversionReceivedAt: 'last_received_timestamp_not_requested_no_known_field',
    },
    rowSemantics: 'one_row_per_enabled_or_hidden_conversion_action',
  },
  {
    id: 'conversion_activity',
    label: 'Conversions by conversion action in the window',
    resource: 'customer',
    kind: 'METRICS',
    from: 'customer',
    where: (ctx) => `segments.date BETWEEN '${ctx.start}' AND '${ctx.end}'`,
    keyFields: ['conversionAction'],
    fields: [
      { name: 'conversionAction', path: 'segments.conversion_action' },
      { name: 'conversionActionName', path: 'segments.conversion_action_name' },
      { name: 'conversions', path: 'metrics.all_conversions' },
    ],
    declaredUnsupported: {},
    rowSemantics: 'rows_only_for_actions_with_conversions_in_window',
    windowed: 'recent',
  },
  {
    id: 'change_history',
    label: 'Account change history (operator, client type and changed fields; no user identity)',
    resource: 'change_event',
    kind: 'HISTORY',
    from: 'change_event',
    where: (ctx) => `change_event.change_date_time >= '${ctx.changeStart} 00:00:00' AND change_event.change_date_time <= '${ctx.changeEnd} 23:59:59'`,
    orderBy: 'change_event.change_date_time DESC',
    keyFields: ['changeDateTime', 'changeResourceName'],
    fields: [
      { name: 'changeDateTime', path: 'change_event.change_date_time' },
      { name: 'changeResourceType', path: 'change_event.change_resource_type' },
      { name: 'changeResourceName', path: 'change_event.change_resource_name' },
      { name: 'resourceChangeOperation', path: 'change_event.resource_change_operation' },
      { name: 'clientType', path: 'change_event.client_type' },
      { name: 'changedFields', path: 'change_event.changed_fields' },
    ],
    declaredUnsupported: {
      // Deliberately not requested: the changer's email is personal data and is not needed to diagnose.
      userEmail: 'deliberately_not_collected_personal_data',
    },
    // The API retains only about 30 days and caps the window; a quiet period is not proof of no change before it.
    rowSemantics: 'rows_for_changes_in_retained_window_only',
    windowed: 'change',
    retentionDays: 30,
  },
  {
    id: 'billing_status',
    label: 'Billing setup and account budget',
    resource: 'billing_setup',
    kind: 'STATE',
    from: 'billing_setup',
    where: () => '',
    keyFields: ['id'],
    fields: [
      { name: 'id', path: 'billing_setup.id' },
      { name: 'status', path: 'billing_setup.status' },
      { name: 'startDateTime', path: 'billing_setup.start_date_time' },
    ],
    declaredUnsupported: {
      // The Ads API reports the billing setup's lifecycle, not the payments-profile warnings an
      // advertiser sees in the UI. Silence here is NOT proof that billing is healthy.
      paymentMethodStatus: 'payments_profile_state_not_exposed_by_google_ads_api',
      paymentDeclineWarning: 'billing_warning_banner_not_exposed_by_google_ads_api',
      promotionalCreditBalance: 'promotional_credit_balance_not_exposed_by_google_ads_api',
      promotionalCreditExpiry: 'promotional_credit_expiry_not_exposed_by_google_ads_api',
    },
    rowSemantics: 'billing_setup_lifecycle_only',
    silentOnProblems: true,
  },
  {
    id: 'account_budget',
    label: 'Account budget (invoiced accounts only)',
    resource: 'account_budget',
    kind: 'STATE',
    from: 'account_budget',
    where: () => '',
    keyFields: ['id'],
    fields: [
      { name: 'id', path: 'account_budget.id' },
      { name: 'status', path: 'account_budget.status' },
      { name: 'adjustedSpendingLimitMicros', path: 'account_budget.adjusted_spending_limit_micros' },
      { name: 'amountServedMicros', path: 'account_budget.amount_served_micros' },
    ],
    declaredUnsupported: {},
    // Card-paid accounts have no account budget; an empty result is not evidence about funds.
    rowSemantics: 'rows_exist_for_invoiced_accounts_only_empty_is_not_evidence',
    silentOnProblems: true,
  },
]);

const SOURCE_BY_ID = Object.freeze(Object.fromEntries(SOURCES.map((s) => [s.id, s])));

function freshnessBoundFor(source, overrides = {}) {
  if (overrides[source.id] != null) return overrides[source.id];
  return FRESHNESS_BOUND_MS[source.kind];
}

module.exports = {
  ALLOWED_RESOURCES,
  SOURCES,
  SOURCE_BY_ID,
  freshnessBoundFor,
};
