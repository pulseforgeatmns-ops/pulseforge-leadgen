'use strict';

/**
 * SPEC-PENNY-GADS-009 (PR 1) — Declarative registry of read-only diagnostic
 * evidence sources.
 *
 * Every source names its Google Ads resource, the fields it asks for (each
 * with a `kind` that says how an OMITTED value must be read), what an empty
 * result means, and the fields it knows the provider does NOT expose
 * (`declaredUnsupported`). Those are reported as `unsupported` on every run so
 * a consumer can never mistake "not collected" for "healthy".
 *
 * Read-only by construction: queries are SELECT-only GAQL over the resources in
 * `ALLOWED_RESOURCES`; the transport guard in diagnosticEvidenceCollector.js
 * refuses anything else.
 */

const { FRESHNESS_BOUND_MS, FIELD_KIND: K, EMPTY_RESULT } = require('./diagnosticEvidenceContract');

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

/** The account identity read: always performed first, never optional, never part of `sourceIds`. */
const IDENTITY_QUERY = 'SELECT customer.id, customer.time_zone FROM customer';

/**
 * A field: `name` is the stable output key, `path` the GAQL path, `kind` how omission is read.
 * `companion` (repeated fields only) names the status field that must have been returned for
 * "no entries" to mean anything.
 * `ctx` supplies the windows: { start, end, historyStart, changeStart, changeEnd } (YYYY-MM-DD,
 * already in the reporting time zone).
 */
const SOURCES = Object.freeze([
  {
    id: 'account_status',
    label: 'Account status and tracking configuration',
    resource: 'customer',
    kind: 'STATE',
    from: 'customer',
    where: () => '',
    fields: [
      { name: 'id', path: 'customer.id', kind: K.ID },
      { name: 'descriptiveName', path: 'customer.descriptive_name', kind: K.TEXT },
      { name: 'status', path: 'customer.status', kind: K.ENUM },
      { name: 'timeZone', path: 'customer.time_zone', kind: K.TEXT },
      { name: 'currencyCode', path: 'customer.currency_code', kind: K.TEXT },
      { name: 'testAccount', path: 'customer.test_account', kind: K.BOOL },
      { name: 'autoTaggingEnabled', path: 'customer.auto_tagging_enabled', kind: K.BOOL },
      { name: 'finalUrlSuffix', path: 'customer.final_url_suffix', kind: K.TEXT },
      { name: 'trackingUrlTemplate', path: 'customer.tracking_url_template', kind: K.TEXT },
    ],
    declaredUnsupported: {},
    emptyResult: EMPTY_RESULT.ENTITIES_ABSENT,
    rowSemantics: 'one_row_per_account',
  },
  {
    id: 'campaign_serving',
    label: 'Campaign serving status and reasons',
    resource: 'campaign',
    kind: 'STATE',
    from: 'campaign',
    where: () => `campaign.status IN ${CAMPAIGN_STATUSES}`,
    fields: [
      { name: 'campaignId', path: 'campaign.id', kind: K.ID },
      { name: 'name', path: 'campaign.name', kind: K.TEXT },
      { name: 'status', path: 'campaign.status', kind: K.ENUM },
      { name: 'servingStatus', path: 'campaign.serving_status', kind: K.ENUM },
      { name: 'primaryStatus', path: 'campaign.primary_status', kind: K.ENUM },
      { name: 'primaryStatusReasons', path: 'campaign.primary_status_reasons', kind: K.REPEATED, companion: 'primaryStatus' },
      { name: 'advertisingChannelType', path: 'campaign.advertising_channel_type', kind: K.ENUM },
      { name: 'startDate', path: 'campaign.start_date', kind: K.TEXT },
      { name: 'endDate', path: 'campaign.end_date', kind: K.TEXT },
      { name: 'biddingStrategyType', path: 'campaign.bidding_strategy_type', kind: K.ENUM },
      { name: 'budgetAmountMicros', path: 'campaign_budget.amount_micros', kind: K.MICROS },
    ],
    declaredUnsupported: {},
    emptyResult: EMPTY_RESULT.ENTITIES_ABSENT,
    rowSemantics: 'one_row_per_campaign_including_paused_and_removed',
  },
  {
    id: 'ad_group_serving',
    label: 'Ad group status',
    resource: 'ad_group',
    kind: 'STATE',
    from: 'ad_group',
    where: () => "ad_group.status IN ('ENABLED', 'PAUSED')",
    fields: [
      { name: 'adGroupId', path: 'ad_group.id', kind: K.ID },
      { name: 'campaignId', path: 'campaign.id', kind: K.ID },
      { name: 'name', path: 'ad_group.name', kind: K.TEXT },
      { name: 'status', path: 'ad_group.status', kind: K.ENUM },
      { name: 'type', path: 'ad_group.type', kind: K.ENUM },
    ],
    declaredUnsupported: {},
    emptyResult: EMPTY_RESULT.ENTITIES_ABSENT,
    rowSemantics: 'one_row_per_non_removed_ad_group',
  },
  {
    id: 'ad_policy_status',
    label: 'Ad approval and policy status',
    resource: 'ad_group_ad',
    kind: 'STATE',
    from: 'ad_group_ad',
    where: () => "ad_group_ad.status IN ('ENABLED', 'PAUSED')",
    fields: [
      { name: 'adId', path: 'ad_group_ad.ad.id', kind: K.ID },
      { name: 'adGroupId', path: 'ad_group.id', kind: K.ID },
      { name: 'campaignId', path: 'campaign.id', kind: K.ID },
      { name: 'status', path: 'ad_group_ad.status', kind: K.ENUM },
      { name: 'approvalStatus', path: 'ad_group_ad.policy_summary.approval_status', kind: K.ENUM },
      { name: 'reviewStatus', path: 'ad_group_ad.policy_summary.review_status', kind: K.ENUM },
      { name: 'policyTopicEntries', path: 'ad_group_ad.policy_summary.policy_topic_entries', kind: K.REPEATED, companion: 'approvalStatus' },
    ],
    declaredUnsupported: {},
    emptyResult: EMPTY_RESULT.ENTITIES_ABSENT,
    rowSemantics: 'one_row_per_non_removed_ad',
  },
  {
    id: 'keyword_serving',
    label: 'Keyword eligibility and serving status',
    resource: 'ad_group_criterion',
    kind: 'STATE',
    from: 'ad_group_criterion',
    where: () => "ad_group_criterion.type = 'KEYWORD' AND ad_group_criterion.negative = FALSE AND ad_group_criterion.status IN ('ENABLED', 'PAUSED')",
    fields: [
      { name: 'criterionId', path: 'ad_group_criterion.criterion_id', kind: K.ID },
      { name: 'adGroupId', path: 'ad_group.id', kind: K.ID },
      { name: 'campaignId', path: 'campaign.id', kind: K.ID },
      { name: 'keywordText', path: 'ad_group_criterion.keyword.text', kind: K.TEXT },
      { name: 'matchType', path: 'ad_group_criterion.keyword.match_type', kind: K.ENUM },
      { name: 'status', path: 'ad_group_criterion.status', kind: K.ENUM },
      { name: 'approvalStatus', path: 'ad_group_criterion.approval_status', kind: K.ENUM },
      { name: 'systemServingStatus', path: 'ad_group_criterion.system_serving_status', kind: K.ENUM },
      // Quality score exists only with enough data; an absent score is unknown, never 0.
      { name: 'qualityScore', path: 'ad_group_criterion.quality_info.quality_score', kind: K.NULLABLE },
    ],
    declaredUnsupported: {},
    emptyResult: EMPTY_RESULT.ENTITIES_ABSENT,
    rowSemantics: 'one_row_per_non_removed_positive_keyword',
  },
  {
    id: 'impression_share',
    label: 'Impression share and lost share, by campaign',
    resource: 'campaign',
    kind: 'METRICS',
    from: 'campaign',
    where: (ctx) => `campaign.status IN ${CAMPAIGN_STATUSES} AND segments.date BETWEEN '${ctx.start}' AND '${ctx.end}'`,
    fields: [
      { name: 'campaignId', path: 'campaign.id', kind: K.ID },
      { name: 'impressions', path: 'metrics.impressions', kind: K.COUNTER },
      // Shares are optional doubles: an omitted share is "not available", never zero.
      { name: 'searchImpressionShare', path: 'metrics.search_impression_share', kind: K.NULLABLE },
      { name: 'searchBudgetLostImpressionShare', path: 'metrics.search_budget_lost_impression_share', kind: K.NULLABLE },
      { name: 'searchRankLostImpressionShare', path: 'metrics.search_rank_lost_impression_share', kind: K.NULLABLE },
      { name: 'searchTopImpressionShare', path: 'metrics.search_top_impression_share', kind: K.NULLABLE },
    ],
    declaredUnsupported: {},
    // A campaign with no activity in the window returns no row: that is an observed fact about activity.
    emptyResult: EMPTY_RESULT.NO_ACTIVITY_IN_WINDOW,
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
    fields: [
      { name: 'campaignId', path: 'campaign.id', kind: K.ID },
      { name: 'date', path: 'segments.date', kind: K.ID },
      { name: 'impressions', path: 'metrics.impressions', kind: K.COUNTER },
      { name: 'clicks', path: 'metrics.clicks', kind: K.COUNTER },
      { name: 'costMicros', path: 'metrics.cost_micros', kind: K.COUNTER },
      { name: 'conversions', path: 'metrics.conversions', kind: K.COUNTER },
      { name: 'searchImpressionShare', path: 'metrics.search_impression_share', kind: K.NULLABLE },
      { name: 'searchBudgetLostImpressionShare', path: 'metrics.search_budget_lost_impression_share', kind: K.NULLABLE },
      { name: 'searchRankLostImpressionShare', path: 'metrics.search_rank_lost_impression_share', kind: K.NULLABLE },
    ],
    declaredUnsupported: {},
    // Google omits days with no activity. A missing day is "no row", not an observed zero.
    emptyResult: EMPTY_RESULT.NO_ACTIVITY_IN_WINDOW,
    rowSemantics: 'rows_only_for_days_with_activity_missing_day_is_not_an_observed_zero',
    windowed: 'history',
    maxRows: 50000,
  },
  {
    id: 'conversion_actions',
    label: 'Conversion action configuration',
    resource: 'conversion_action',
    kind: 'STATE',
    from: 'conversion_action',
    where: () => "conversion_action.status IN ('ENABLED', 'HIDDEN')",
    fields: [
      { name: 'id', path: 'conversion_action.id', kind: K.ID },
      { name: 'name', path: 'conversion_action.name', kind: K.TEXT },
      { name: 'status', path: 'conversion_action.status', kind: K.ENUM },
      { name: 'type', path: 'conversion_action.type', kind: K.ENUM },
      { name: 'category', path: 'conversion_action.category', kind: K.ENUM },
      { name: 'includeInConversionsMetric', path: 'conversion_action.include_in_conversions_metric', kind: K.BOOL },
      { name: 'primaryForGoal', path: 'conversion_action.primary_for_goal', kind: K.BOOL },
      { name: 'countingType', path: 'conversion_action.counting_type', kind: K.ENUM },
    ],
    declaredUnsupported: {
      // The Ads UI shows a "recording / no recent conversions" tag status. No GAQL field for it is
      // requested here; treat it as not exposed until production verification shows otherwise.
      tagStatus: 'conversion_tag_recording_status_not_requested_no_known_field',
      lastConversionReceivedAt: 'last_received_timestamp_not_requested_no_known_field',
    },
    emptyResult: EMPTY_RESULT.ENTITIES_ABSENT,
    rowSemantics: 'one_row_per_enabled_or_hidden_conversion_action',
  },
  {
    id: 'conversion_activity',
    label: 'Conversions by conversion action in the window',
    resource: 'customer',
    kind: 'METRICS',
    from: 'customer',
    where: (ctx) => `segments.date BETWEEN '${ctx.start}' AND '${ctx.end}'`,
    fields: [
      { name: 'conversionAction', path: 'segments.conversion_action', kind: K.ID },
      { name: 'conversionActionName', path: 'segments.conversion_action_name', kind: K.TEXT },
      { name: 'conversions', path: 'metrics.all_conversions', kind: K.COUNTER },
    ],
    declaredUnsupported: {},
    emptyResult: EMPTY_RESULT.NO_ACTIVITY_IN_WINDOW,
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
    fields: [
      { name: 'changeDateTime', path: 'change_event.change_date_time', kind: K.TIMESTAMP },
      { name: 'changeResourceType', path: 'change_event.change_resource_type', kind: K.ENUM },
      { name: 'changeResourceName', path: 'change_event.change_resource_name', kind: K.ID },
      { name: 'resourceChangeOperation', path: 'change_event.resource_change_operation', kind: K.ENUM },
      { name: 'clientType', path: 'change_event.client_type', kind: K.ENUM },
      { name: 'changedFields', path: 'change_event.changed_fields', kind: K.TEXT },
    ],
    declaredUnsupported: {
      // Deliberately not requested: the changer's email is personal data and is not needed to diagnose.
      userEmail: 'deliberately_not_collected_personal_data',
    },
    // The API retains only about 30 days and caps the window; "no changes" is an observation only within it.
    emptyResult: EMPTY_RESULT.NONE_IN_RETAINED_WINDOW,
    rowSemantics: 'rows_for_changes_in_retained_window_only',
    windowed: 'change',
  },
  {
    id: 'billing_status',
    label: 'Billing setup and account budget',
    resource: 'billing_setup',
    kind: 'STATE',
    from: 'billing_setup',
    where: () => '',
    fields: [
      { name: 'id', path: 'billing_setup.id', kind: K.ID },
      { name: 'status', path: 'billing_setup.status', kind: K.ENUM },
      { name: 'startDateTime', path: 'billing_setup.start_date_time', kind: K.TIMESTAMP },
    ],
    declaredUnsupported: {
      // The Ads API reports the billing setup's lifecycle, not the payments-profile warnings an
      // advertiser sees in the UI. Silence here is NOT proof that billing is healthy.
      paymentMethodStatus: 'payments_profile_state_not_exposed_by_google_ads_api',
      paymentDeclineWarning: 'billing_warning_banner_not_exposed_by_google_ads_api',
      promotionalCreditBalance: 'promotional_credit_balance_not_exposed_by_google_ads_api',
      promotionalCreditExpiry: 'promotional_credit_expiry_not_exposed_by_google_ads_api',
    },
    emptyResult: EMPTY_RESULT.NOT_EVIDENCE,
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
    fields: [
      { name: 'id', path: 'account_budget.id', kind: K.ID },
      { name: 'status', path: 'account_budget.status', kind: K.ENUM },
      { name: 'adjustedSpendingLimitMicros', path: 'account_budget.adjusted_spending_limit_micros', kind: K.MICROS },
      { name: 'amountServedMicros', path: 'account_budget.amount_served_micros', kind: K.MICROS },
    ],
    declaredUnsupported: {},
    // Card-paid accounts have no account budget; an empty result is not evidence about funds.
    emptyResult: EMPTY_RESULT.NOT_EVIDENCE,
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
  IDENTITY_QUERY,
  SOURCES,
  SOURCE_BY_ID,
  freshnessBoundFor,
};
