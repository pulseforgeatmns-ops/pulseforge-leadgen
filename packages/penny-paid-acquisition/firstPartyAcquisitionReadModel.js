'use strict';

/**
 * SPEC-PENNY-GADS-005 (First-Party Revenue Attribution + Visual Acquisition
 * Workspace) — canonical first-party acquisition read model.
 *
 * Joins Google Ads PLATFORM evidence with Pulseforge FIRST-PARTY acquisition,
 * lifecycle and revenue evidence while keeping them separate measures:
 *
 *   - Google platform conversions are never read as Pulseforge outcomes.
 *   - Pulseforge outcomes are never read as Google platform conversions.
 *   - Channel-level attribution never becomes campaign-level attribution
 *     without a stored, deterministic campaign identifier.
 *   - Inferred attribution is labelled inferred and never merged into the
 *     deterministic measures. Unattributed revenue stays unattributed.
 *   - Booked, completed (delivered) and collected revenue are distinct.
 *   - Each lifecycle stage carries its own event date and whether it was
 *     OBSERVED or DERIVED (from a confirmed outcome, or from later state).
 *   - One subject per prospect (customer / opportunity fallback); jobs,
 *     outcomes and payments are de-duplicated by id, so revenue cannot be
 *     double-counted through multiple walkthroughs or multiple join paths.
 *   - Ratios with a zero/unavailable denominator are null + UNAVAILABLE.
 *
 * Pure functions over an explicit bundle; the loader below is READ ONLY and
 * tenant-scoped. Nothing here mutates Google Ads or Pulseforge state.
 *
 * PENNY-GADS-008 (read model v2, additive):
 *   - Reporting day boundaries use the linked Google Ads account's time zone
 *     (platform `customer.time_zone`, else `clients.timezone`, else UTC — the
 *     basis is always disclosed). Stored timestamps are never rewritten; only
 *     the calendar day a timestamp is counted in changes. Google's own
 *     `segments.date` is already account-local, so platform and first-party
 *     days now share one calendar.
 *   - Date semantics come from the originating field and its provenance, never
 *     from the clock value alone (see DATE_SEMANTICS / dateSemanticsFor*):
 *     system-written timestamps are instants (converted, midnight UTC included);
 *     operator effective dates (receipt effectiveAt and the job/payment fields a
 *     confirmed receipt wrote) keep their calendar day; an unlinked manual value
 *     stored at exactly 00:00:00Z is legacy-ambiguous — counted on its stored
 *     date, never given an invented time, and disclosed.
 *   - Each record carries an `attributionClass`: deterministic_campaign,
 *     deterministic_channel, inferred or unknown.
 *   - Historical economics include every campaign with activity in the period,
 *     REMOVED included, kept apart from the current-operational and
 *     optimization-eligible scopes; account totals are reconciled against the
 *     campaign sum.
 */

const { classifyLeadSource, sanitizeAttributionFields } = require('../../lib/walkthroughAttribution');

const SPEC = 'SPEC-PENNY-GADS-005';
const SPEC_REVISION = 'PENNY-GADS-008';
const READ_MODEL = 'penny_first_party_acquisition_v2';
/** v1 → v2: account-time-zone day boundaries, attributionClass, historical scopes, reconciliation. */
const READ_MODEL_COMPATIBLE_WITH = Object.freeze(['penny_first_party_acquisition_v1']);
const UTC = 'UTC';
const GOOGLE_ADS = 'google_ads';
const DEFAULT_WINDOW_DAYS = 30;
const MAX_WINDOW_DAYS = 400;
const DAILY_BUCKET_MAX_DAYS = 45;
const DEFAULT_ROW_LIMIT = 5000;

const MEASURE_SOURCE = Object.freeze({
  GOOGLE_PLATFORM: 'google_ads_platform',
  PULSEFORGE_FIRST_PARTY: 'pulseforge_first_party',
});

const ATTRIBUTION_SCOPE = Object.freeze({
  CAMPAIGN_DETERMINISTIC: 'campaign_deterministic',
  CHANNEL_DETERMINISTIC: 'channel_deterministic',
  CAMPAIGN_INFERRED: 'campaign_inferred',
  CHANNEL_INFERRED: 'channel_inferred',
  NON_GOOGLE: 'non_google',
  UNATTRIBUTED: 'unattributed',
});

const DETERMINISTIC_GOOGLE_SCOPES = Object.freeze(new Set([
  ATTRIBUTION_SCOPE.CAMPAIGN_DETERMINISTIC,
  ATTRIBUTION_SCOPE.CHANNEL_DETERMINISTIC,
]));
const INFERRED_GOOGLE_SCOPES = Object.freeze(new Set([
  ATTRIBUTION_SCOPE.CAMPAIGN_INFERRED,
  ATTRIBUTION_SCOPE.CHANNEL_INFERRED,
]));

const STAGE_EVIDENCE = Object.freeze({
  OBSERVED: 'OBSERVED',
  DERIVED_FROM_CONFIRMED_OUTCOME: 'DERIVED_FROM_CONFIRMED_OUTCOME',
  DERIVED_FROM_LATER_STATE: 'DERIVED_FROM_LATER_STATE',
});

const LIFECYCLE_STAGES = Object.freeze(['captured', 'qualified', 'quoted', 'booked', 'completed', 'paid']);
const PLATFORM_STAGES = Object.freeze(['impressions', 'clicks']);

const RATIO_STATUS = Object.freeze({ AVAILABLE: 'AVAILABLE', UNAVAILABLE: 'UNAVAILABLE' });
const MONEY_STATUS = Object.freeze({ KNOWN: 'KNOWN', KNOWN_ZERO: 'KNOWN_ZERO', UNKNOWN: 'UNKNOWN', PARTIAL: 'PARTIAL' });

const OPP_STAGE_RANK = Object.freeze({
  identified: 0, contacted: 1, qualified: 2, quoted: 3, booked: 4, won: 4,
});
const LIFECYCLE_RANK = Object.freeze({ qualified: 2, quoted: 3, booked: 4 });
const OPP_EVENT_STAGE = Object.freeze({
  opportunity_qualified: 'qualified',
  opportunity_quoted: 'quoted',
  opportunity_booked: 'booked',
  opportunity_won: 'booked',
});
const COLLECTED_PAYMENT_STATUSES = Object.freeze(new Set(['succeeded', 'partially_refunded', 'refunded']));
const DETERMINISTIC_STATUSES = Object.freeze(new Set(['deterministic', 'confirmed']));
const NON_ATTRIBUTION_SOURCES = Object.freeze(new Set(['', 'unknown', 'direct', 'manual', 'none', 'operator_reported_service']));
const GOOGLE_CAMPAIGN_ID = /^\d{5,20}$/;

/** PENNY-GADS-008 attribution classes (one per record). */
const ATTRIBUTION_CLASS = Object.freeze({
  DETERMINISTIC_CAMPAIGN: 'deterministic_campaign',
  DETERMINISTIC_CHANNEL: 'deterministic_channel',
  INFERRED: 'inferred',
  UNKNOWN: 'unknown',
});

/** Which business date each measure is counted on (never mixed). */
const DATE_BASIS = Object.freeze({
  AD_INTERACTION: 'ad_interaction_date',
  AD_CONVERSION: 'ad_conversion_date',
  LIFECYCLE: 'first_party_lifecycle_date',
  PAYMENT_COLLECTION: 'payment_collection_date',
});

/** How a stored date value is interpreted (PENNY-GADS-008 A). */
const DATE_SEMANTICS = Object.freeze({
  EVENT_INSTANT: 'event_instant',
  OPERATOR_CALENDAR_DATE: 'operator_calendar_date',
  LEGACY_AMBIGUOUS: 'legacy_ambiguous_date',
});

const TIME_ZONE_SOURCE = Object.freeze({
  GOOGLE_ADS_ACCOUNT: 'google_ads_account_time_zone',
  TENANT: 'tenant_time_zone',
  UTC_FALLBACK: 'utc_fallback',
});

// ---------------------------------------------------------------------------
// primitives

function asText(value) {
  return value == null ? '' : String(value).trim();
}

function asNumber(value) {
  if (value == null || value === '') return null;
  const n = Number(value);
  return Number.isFinite(n) ? n : null;
}

function iso(value) {
  if (!value) return null;
  if (value instanceof Date) return Number.isNaN(value.getTime()) ? null : value.toISOString();
  const text = asText(value);
  if (!text) return null;
  if (/^\d{4}-\d{2}-\d{2}$/.test(text)) return `${text}T00:00:00.000Z`;
  const parsed = new Date(text);
  return Number.isNaN(parsed.getTime()) ? null : parsed.toISOString();
}

// ---------------------------------------------------------------------------
// reporting time zone (PENNY-GADS-008)

const dayFormatters = new Map();

function isValidTimeZone(tz) {
  const text = asText(tz);
  if (!text) return false;
  try {
    new Intl.DateTimeFormat('en-US', { timeZone: text });
    return true;
  } catch (_) {
    return false;
  }
}

function dayFormatter(tz) {
  if (!dayFormatters.has(tz)) {
    dayFormatters.set(tz, new Intl.DateTimeFormat('en-CA', {
      timeZone: tz, year: 'numeric', month: '2-digit', day: '2-digit',
    }));
  }
  return dayFormatters.get(tz);
}

function zonedDay(date, tz) {
  const parts = dayFormatter(tz).formatToParts(date);
  const get = (type) => parts.find((p) => p.type === type)?.value;
  return `${get('year')}-${get('month')}-${get('day')}`;
}

/**
 * Reporting time zone: Google Ads account → tenant → UTC. Invalid zone names
 * are skipped, never guessed.
 */
function resolveReportingTimeZone({ accountTimeZone = null, tenantTimeZone = null } = {}) {
  if (isValidTimeZone(accountTimeZone)) {
    return { timeZone: asText(accountTimeZone), source: TIME_ZONE_SOURCE.GOOGLE_ADS_ACCOUNT };
  }
  if (isValidTimeZone(tenantTimeZone)) {
    return { timeZone: asText(tenantTimeZone), source: TIME_ZONE_SOURCE.TENANT };
  }
  return { timeZone: UTC, source: TIME_ZONE_SOURCE.UTC_FALLBACK };
}

/**
 * The calendar day a stored value is counted in, in `tz`, given its date
 * semantics. The stored value is never changed.
 *   - date-only text is a calendar date;
 *   - operator calendar dates keep the date the operator entered (the date
 *     input is persisted as YYYY-MM-DDT00:00:00Z);
 *   - legacy-ambiguous values are counted on their stored date (no time of day
 *     is invented for them);
 *   - event instants — including one at exactly 00:00:00Z — are converted.
 */
function dayOf(value, tz = UTC, semantics = DATE_SEMANTICS.EVENT_INSTANT) {
  if (typeof value === 'string' && /^\d{4}-\d{2}-\d{2}$/.test(value.trim())) return value.trim();
  const at = iso(value);
  if (!at) return null;
  if (semantics === DATE_SEMANTICS.OPERATOR_CALENDAR_DATE || semantics === DATE_SEMANTICS.LEGACY_AMBIGUOUS) {
    return at.slice(0, 10);
  }
  if (!tz || tz === UTC) return at.slice(0, 10);
  return zonedDay(new Date(at), tz);
}

function isStoredDateForm(value) {
  if (typeof value === 'string' && /^\d{4}-\d{2}-\d{2}$/.test(value.trim())) return true;
  const at = iso(value);
  return Boolean(at && at.endsWith('T00:00:00.000Z'));
}

/**
 * Semantics of an operator-supplied effective date (receipt effectiveAt, or a
 * job/payment column a confirmed receipt wrote from it). The operator form is a
 * date input, persisted as YYYY-MM-DDT00:00:00Z; a value carrying a time of day
 * was supplied as an explicit instant.
 */
function operatorDateSemantics(value) {
  if (!value) return null;
  return isStoredDateForm(value) ? DATE_SEMANTICS.OPERATOR_CALENDAR_DATE : DATE_SEMANTICS.EVENT_INSTANT;
}

/**
 * Semantics of a job/payment/outcome date column. Provenance decides:
 * receipt-linked → operator date; provider-sourced (payment provider or
 * external payment id) → instant; otherwise a value with a time of day is an
 * instant and a bare 00:00:00Z value is legacy-ambiguous.
 */
function storedDateSemantics(value, { operatorLinked = false, providerSourced = false } = {}) {
  if (!value) return null;
  if (operatorLinked) return operatorDateSemantics(value);
  if (providerSourced) return DATE_SEMANTICS.EVENT_INSTANT;
  return isStoredDateForm(value) ? DATE_SEMANTICS.LEGACY_AMBIGUOUS : DATE_SEMANTICS.EVENT_INSTANT;
}

function earliest(values) {
  const sorted = values.map(iso).filter(Boolean).sort();
  return sorted[0] || null;
}

function dollarsToCents(value) {
  const n = asNumber(value);
  return n == null ? null : Math.round(n * 100);
}

/** Safe ratio: zero / unavailable denominators never yield Infinity or a fabricated 0. */
function ratio(numerator, denominator, { reasonPrefix = '' } = {}) {
  const n = asNumber(numerator);
  const d = asNumber(denominator);
  if (n == null) return { value: null, status: RATIO_STATUS.UNAVAILABLE, reason: `${reasonPrefix}numerator_unavailable` };
  if (d == null) return { value: null, status: RATIO_STATUS.UNAVAILABLE, reason: `${reasonPrefix}denominator_unavailable` };
  if (d === 0) return { value: null, status: RATIO_STATUS.UNAVAILABLE, reason: `${reasonPrefix}denominator_zero` };
  return { value: n / d, status: RATIO_STATUS.AVAILABLE, reason: null };
}

// ---------------------------------------------------------------------------
// window

function resolveWindow(input = {}, now = new Date(), reporting = null) {
  const zone = reporting && reporting.timeZone ? reporting : { timeZone: UTC, source: TIME_ZONE_SOURCE.UTC_FALLBACK };
  const start = asText(input.start);
  const end = asText(input.end);
  const valid = (d) => /^\d{4}-\d{2}-\d{2}$/.test(d) && !Number.isNaN(new Date(`${d}T00:00:00Z`).getTime());
  let s;
  let e;
  if (valid(start) && valid(end)) {
    s = start;
    e = end;
  } else {
    const days = Math.min(Math.max(Number(input.days) || DEFAULT_WINDOW_DAYS, 1), MAX_WINDOW_DAYS);
    // "Today" is the reporting zone's today, not UTC's.
    const endDate = new Date(`${dayOf(now, zone.timeZone)}T00:00:00Z`);
    const startDate = new Date(endDate);
    startDate.setUTCDate(startDate.getUTCDate() - (days - 1));
    s = startDate.toISOString().slice(0, 10);
    e = endDate.toISOString().slice(0, 10);
  }
  if (s > e) [s, e] = [e, s];
  let days = Math.round((Date.parse(`${e}T00:00:00Z`) - Date.parse(`${s}T00:00:00Z`)) / 86400000) + 1;
  if (days > MAX_WINDOW_DAYS) {
    const startDate = new Date(`${e}T00:00:00Z`);
    startDate.setUTCDate(startDate.getUTCDate() - (MAX_WINDOW_DAYS - 1));
    s = startDate.toISOString().slice(0, 10);
    days = MAX_WINDOW_DAYS;
  }
  return {
    start: s,
    end: e,
    days,
    label: `${s}..${e}`,
    bucket: days <= DAILY_BUCKET_MAX_DAYS ? 'day' : 'week',
    inclusive: true,
    timeZone: zone.timeZone,
    timeZoneSource: zone.source,
    dateBasis: zone.timeZone === UTC
      ? 'UTC calendar date of each stage\'s own event date'
      : `${zone.timeZone} calendar date of each stage's own event date`,
    dateBases: {
      platform: `${DATE_BASIS.AD_INTERACTION} (Google Ads segments.date, account time zone)`,
      platformConversionsByConversionDate: DATE_BASIS.AD_CONVERSION,
      lifecycle: DATE_BASIS.LIFECYCLE,
      collectedRevenue: DATE_BASIS.PAYMENT_COLLECTION,
    },
  };
}

function inWindow(at, window, semantics = DATE_SEMANTICS.EVENT_INSTANT) {
  const day = dayOf(at, window.timeZone, semantics);
  return Boolean(day && day >= window.start && day <= window.end);
}

// ---------------------------------------------------------------------------
// tenant isolation for injected bundles

function scopeRows(rows, tenantId, counters, name) {
  const out = [];
  for (const row of Array.isArray(rows) ? rows : []) {
    if (!row) continue;
    if (row.client_id != null && Number(row.client_id) !== tenantId) {
      counters.crossTenantRowsRejected += 1;
      counters.rejectedBySource[name] = (counters.rejectedBySource[name] || 0) + 1;
      continue;
    }
    out.push(row);
  }
  return out;
}

function dedupeById(rows, counters, name, keyFn = (r) => r.id) {
  const map = new Map();
  for (const row of rows) {
    const key = asText(keyFn(row));
    if (!key) continue;
    if (map.has(key)) {
      counters.duplicateRowsIgnored += 1;
      counters.duplicatesBySource[name] = (counters.duplicatesBySource[name] || 0) + 1;
      const prev = map.get(key);
      // Keep the most recently updated projection for the same identity.
      if (iso(row.updated_at) && (!iso(prev.updated_at) || iso(row.updated_at) > iso(prev.updated_at))) {
        map.set(key, row);
      }
      continue;
    }
    map.set(key, row);
  }
  return [...map.values()];
}

function groupBy(rows, keyFn) {
  const map = new Map();
  for (const row of rows) {
    const key = asText(keyFn(row));
    if (!key) continue;
    if (!map.has(key)) map.set(key, []);
    map.get(key).push(row);
  }
  return map;
}

// ---------------------------------------------------------------------------
// attribution

function landingPagePath(url) {
  const text = asText(url);
  if (!text) return null;
  try {
    return new URL(text, 'https://placeholder.invalid').pathname || '/';
  } catch (_) {
    return null;
  }
}

function attributionFromWalkthrough(row) {
  const attribution = row?.payload?.attribution || {};
  const raw = sanitizeAttributionFields(attribution.raw || {}) || {};
  const normalized = attribution.normalized && Object.keys(attribution.normalized).length
    ? attribution.normalized
    : classifyLeadSource(raw);
  return {
    basis: 'walkthrough_first_touch',
    leadSource: asText(normalized.lead_source).toLowerCase(),
    status: asText(normalized.attribution_status).toLowerCase(),
    raw,
    sourceKind: asText(attribution.provenance?.sourceKind || attribution.sourceKind) || 'walkthrough_request',
    capturedAt: iso(attribution.captured_at || attribution.provenance?.captured_at || row.created_at),
    acquiredAt: iso(normalized.acquired_at) || null,
    acquiredAtBasis: asText(normalized.acquired_at_basis) || null,
    evidenceId: row.id,
  };
}

function attributionFromOpportunity(opp) {
  const meta = opp?.attribution_metadata || {};
  const raw = sanitizeAttributionFields(meta.external || meta.raw || {}) || {};
  const normalized = meta.normalized || {};
  return {
    basis: 'opportunity_attribution',
    leadSource: asText(normalized.lead_source || opp.source).toLowerCase(),
    status: asText(normalized.attribution_status || opp.attribution_status).toLowerCase(),
    raw,
    sourceKind: asText(meta.sourceKind) || 'opportunities',
    capturedAt: iso(meta.captured_at || raw.captured_at) || null,
    acquiredAt: iso(normalized.acquired_at) || null,
    acquiredAtBasis: asText(normalized.acquired_at_basis) || null,
    evidenceId: opp.id,
  };
}

function attributionFromOutcome(outcome) {
  return {
    basis: 'revenue_outcome_attribution',
    leadSource: asText(outcome.lead_source).toLowerCase(),
    status: asText(outcome.attribution_status).toLowerCase(),
    raw: {},
    sourceKind: 'revenue_outcomes',
    capturedAt: null,
    evidenceId: outcome.id,
  };
}

function hasAttributionSignal(attr) {
  return Boolean(attr && !NON_ATTRIBUTION_SOURCES.has(attr.leadSource));
}

function classifyScope(attr, platformCampaignsById, platformCampaignsByName) {
  const leadSource = attr?.leadSource || '';
  const status = attr?.status || '';
  const reasons = [];
  if (!attr || NON_ATTRIBUTION_SOURCES.has(leadSource) || status === 'unattributed' || status === 'disputed') {
    if (status === 'disputed') reasons.push('attribution_disputed');
    return { scope: ATTRIBUTION_SCOPE.UNATTRIBUTED, channel: null, reasons };
  }
  if (leadSource !== GOOGLE_ADS) {
    return { scope: ATTRIBUTION_SCOPE.NON_GOOGLE, channel: leadSource, reasons };
  }

  const deterministic = DETERMINISTIC_STATUSES.has(status);
  const campaignId = asText(attr.raw?.campaign_id);
  const utmCampaign = asText(attr.raw?.utm_campaign);
  const base = { channel: GOOGLE_ADS, channelDeterministic: deterministic };

  const aliasConflict = asText(attr.raw?.campaign_id_conflict) === 'true';
  if (aliasConflict) reasons.push('conflicting_campaign_id_aliases');
  if (deterministic && GOOGLE_CAMPAIGN_ID.test(campaignId) && !aliasConflict) {
    const platformCampaign = platformCampaignsById.get(campaignId) || null;
    return {
      ...base,
      scope: ATTRIBUTION_SCOPE.CAMPAIGN_DETERMINISTIC,
      campaignId,
      campaignName: platformCampaign?.name || null,
      campaignInPlatformEvidence: Boolean(platformCampaign),
      campaignEvidence: 'stored_google_campaign_id',
      reasons,
    };
  }
  if (campaignId && !GOOGLE_CAMPAIGN_ID.test(campaignId)) reasons.push('stored_campaign_id_not_a_google_campaign_id');

  const nameMatch = utmCampaign ? platformCampaignsByName.get(utmCampaign.toLowerCase()) : null;
  if (nameMatch || (!deterministic && !aliasConflict && GOOGLE_CAMPAIGN_ID.test(campaignId))) {
    const platformCampaign = nameMatch || platformCampaignsById.get(campaignId) || null;
    return {
      ...base,
      scope: ATTRIBUTION_SCOPE.CAMPAIGN_INFERRED,
      campaignId: platformCampaign?.externalCampaignId || (GOOGLE_CAMPAIGN_ID.test(campaignId) ? campaignId : null),
      campaignName: platformCampaign?.name || null,
      campaignInPlatformEvidence: Boolean(platformCampaign),
      campaignEvidence: nameMatch ? 'utm_campaign_name_matches_platform_campaign_name' : 'campaign_id_on_inferred_channel',
      reasons,
    };
  }
  if (utmCampaign) reasons.push('utm_campaign_has_no_exact_platform_match');
  return {
    ...base,
    scope: deterministic ? ATTRIBUTION_SCOPE.CHANNEL_DETERMINISTIC : ATTRIBUTION_SCOPE.CHANNEL_INFERRED,
    campaignId: null,
    campaignName: null,
    campaignInPlatformEvidence: false,
    campaignEvidence: 'none',
    reasons: [...reasons, 'no_trustworthy_stored_campaign_identifier'],
  };
}

function clickProvenance(attr) {
  const raw = attr?.raw || {};
  return {
    gclidPresent: Boolean(asText(raw.gclid)),
    gbraidPresent: Boolean(asText(raw.gbraid)),
    wbraidPresent: Boolean(asText(raw.wbraid)),
    landingPagePath: landingPagePath(raw.landing_page_url),
    capturedAt: attr?.capturedAt || null,
    sourceKind: attr?.sourceKind || null,
    attributionBasis: attr?.basis || null,
    rawClickIdsExposed: false,
  };
}

// ---------------------------------------------------------------------------
// operator outcome receipts → per-opportunity stage provenance

function receiptStepStage(step) {
  const action = asText(step?.action);
  if (action === 'advance_opportunity') {
    const to = asText(step.to).toLowerCase();
    if (to === 'qualified') return 'qualified';
    if (to === 'quoted') return 'quoted';
    if (to === 'booked' || to === 'won') return 'booked';
    return null;
  }
  if (action === 'create_job') return 'booked';
  if (action === 'complete_job') return 'completed';
  if (action === 'record_payment') return 'paid';
  return null;
}

function receiptStageIndex(receipts) {
  const byOpportunity = new Map();
  for (const row of receipts) {
    const receipt = row.receipt_json || {};
    const opportunityId = asText(receipt.after?.opportunityId);
    if (!opportunityId) continue;
    const steps = row.preview_json?.proposed?.steps || receipt.steps || [];
    const at = iso(receipt.effectiveAt) || iso(receipt.confirmedAt) || iso(row.confirmed_at);
    const dateSemantics = receipt.effectiveAt
      ? operatorDateSemantics(receipt.effectiveAt)
      : DATE_SEMANTICS.EVENT_INSTANT;
    if (!byOpportunity.has(opportunityId)) byOpportunity.set(opportunityId, {});
    const stages = byOpportunity.get(opportunityId);
    for (const step of steps) {
      const stage = receiptStepStage(step);
      if (!stage) continue;
      const kind = asText(step.provenance?.kind);
      const evidence = kind === 'DERIVED_FROM_CONFIRMED_OUTCOME'
        ? STAGE_EVIDENCE.DERIVED_FROM_CONFIRMED_OUTCOME
        : STAGE_EVIDENCE.OBSERVED;
      const existing = stages[stage];
      // An observed report of a stage beats a derived one.
      if (existing && existing.evidence === STAGE_EVIDENCE.OBSERVED) continue;
      stages[stage] = {
        evidence,
        at,
        dateSemantics,
        reportedBy: kind === 'OBSERVED_BY_SYSTEM' ? 'system' : 'operator',
        source: 'operator_outcome_receipts',
        receiptId: asText(receipt.receiptId) || asText(row.id) || null,
      };
    }
  }
  return byOpportunity;
}

/**
 * Which job / payment date columns a confirmed operator receipt wrote from its
 * effective date (canonical provenance: receipt_json.after.jobId and per-step
 * entityIds). Only receipts that carry an effective date contribute.
 */
function operatorDatedEntities(receipts) {
  const jobs = new Set();
  const payments = new Set();
  const paymentInstantsByJob = new Map();
  for (const row of receipts) {
    const receipt = row.receipt_json || {};
    if (!receipt.effectiveAt) continue;
    const effective = iso(receipt.effectiveAt);
    const proposed = row.preview_json?.proposed?.steps || [];
    const committed = Array.isArray(receipt.steps) ? receipt.steps : [];
    const afterJob = asText(receipt.after?.jobId);
    for (const step of [...proposed, ...committed]) {
      const action = asText(step?.action);
      const jobId = asText(step?.entityIds?.jobId) || afterJob;
      if ((action === 'create_job' || action === 'complete_job') && jobId) jobs.add(jobId);
      if (action === 'record_payment') {
        const paymentId = asText(step?.entityIds?.paymentId);
        if (paymentId) payments.add(paymentId);
        else if (jobId && effective) {
          if (!paymentInstantsByJob.has(jobId)) paymentInstantsByJob.set(jobId, new Set());
          paymentInstantsByJob.get(jobId).add(effective);
        }
      }
    }
  }
  return { jobs, payments, paymentInstantsByJob };
}

function jobDateSemantics(job, value, ctx) {
  return storedDateSemantics(value, { operatorLinked: ctx.operatorDated.jobs.has(asText(job?.id)) });
}

function paymentDateSemantics(payment, value, ctx) {
  const id = asText(payment.id);
  const linked = ctx.operatorDated.payments.has(id)
    || Boolean(ctx.operatorDated.paymentInstantsByJob.get(asText(payment.job_id))?.has(iso(value)));
  const providerSourced = Boolean(asText(payment.external_payment_id))
    || (Boolean(asText(payment.provider)) && asText(payment.provider).toLowerCase() !== 'manual');
  return storedDateSemantics(value, { operatorLinked: linked, providerSourced });
}

function outcomeDateSemantics(outcome, ctx) {
  // revenue_outcomes.occurred_at is projected from the job's dates.
  return storedDateSemantics(outcome?.occurred_at, { operatorLinked: ctx.operatorDated.jobs.has(asText(outcome?.job_id)) });
}

function earliestDated(candidates) {
  return candidates
    .filter((c) => c && c.at)
    .map((c) => ({ at: iso(c.at), dateSemantics: c.dateSemantics }))
    .filter((c) => c.at)
    .sort((a, b) => a.at.localeCompare(b.at))[0] || { at: null, dateSemantics: null };
}

// ---------------------------------------------------------------------------
// stages + money

function emptyStage() {
  return { reached: false, at: null, dateSemantics: null, evidence: null, source: null, reportedBy: null, receiptId: null };
}

function pickEarlier(current, candidate) {
  if (!candidate) return current;
  if (!current || !current.reached) return candidate;
  if (!current.at) return candidate.at ? candidate : current;
  if (candidate.at && candidate.at < current.at) return candidate;
  return current;
}

function opportunityStages(opp, ctx) {
  const stages = {};
  const receipt = ctx.receiptsByOpportunity.get(asText(opp.id)) || {};
  const events = ctx.eventsByOpportunity.get(asText(opp.id)) || [];
  const jobs = ctx.jobsByOpportunity.get(asText(opp.id)) || [];
  const rank = OPP_STAGE_RANK[asText(opp.stage).toLowerCase()];

  for (const stage of ['qualified', 'quoted', 'booked']) {
    if (receipt[stage]) {
      stages[stage] = { reached: true, ...receipt[stage] };
      continue;
    }
    const event = events
      .filter((e) => OPP_EVENT_STAGE[asText(e.event_type)] === stage)
      .sort((a, b) => (iso(a.occurred_at) || '').localeCompare(iso(b.occurred_at) || ''))[0];
    if (event) {
      stages[stage] = {
        reached: true, at: iso(event.occurred_at), dateSemantics: DATE_SEMANTICS.EVENT_INSTANT, evidence: STAGE_EVIDENCE.OBSERVED,
        source: 'revenue_events', reportedBy: 'system', receiptId: null,
      };
      continue;
    }
    if (stage === 'booked' && jobs.length) {
      stages.booked = {
        reached: true,
        at: earliest(jobs.map((j) => j.created_at)),
        dateSemantics: DATE_SEMANTICS.EVENT_INSTANT,
        evidence: STAGE_EVIDENCE.OBSERVED,
        source: 'revenue_jobs',
        reportedBy: 'system',
        receiptId: null,
      };
      continue;
    }
    if (rank != null && rank >= LIFECYCLE_RANK[stage]) {
      stages[stage] = {
        reached: true, at: null, evidence: STAGE_EVIDENCE.DERIVED_FROM_LATER_STATE,
        source: 'opportunities.stage', reportedBy: 'system', receiptId: null,
      };
    }
  }

  const completedJobs = jobs.filter((j) => asText(j.status).toLowerCase() === 'completed' || j.actual_end);
  if (receipt.completed) {
    stages.completed = { reached: true, ...receipt.completed };
  } else if (completedJobs.length) {
    stages.completed = {
      reached: true,
      ...earliestDated(completedJobs.map((j) => (j.actual_end
        ? { at: j.actual_end, dateSemantics: jobDateSemantics(j, j.actual_end, ctx) }
        : { at: j.updated_at, dateSemantics: DATE_SEMANTICS.EVENT_INSTANT }))),
      evidence: STAGE_EVIDENCE.OBSERVED, source: 'revenue_jobs', reportedBy: 'system', receiptId: null,
    };
  }

  const payments = jobs.flatMap((j) => ctx.paymentsByJob.get(asText(j.id)) || [])
    .filter((p) => COLLECTED_PAYMENT_STATUSES.has(asText(p.status).toLowerCase()));
  if (receipt.paid) {
    stages.paid = { reached: true, ...receipt.paid };
  } else if (payments.length) {
    stages.paid = {
      reached: true,
      ...earliestDated(payments.map((p) => (p.received_at
        ? { at: p.received_at, dateSemantics: paymentDateSemantics(p, p.received_at, ctx) }
        : { at: p.created_at, dateSemantics: DATE_SEMANTICS.EVENT_INSTANT }))),
      evidence: STAGE_EVIDENCE.OBSERVED, source: 'revenue_payments', reportedBy: 'system', receiptId: null,
    };
  }
  return stages;
}

function fillDerivedDates(stages) {
  // A stage derived from later state takes the date of the earliest later stage
  // that was reached, so it never lands in a window its evidence cannot support.
  let next = null;
  for (let i = LIFECYCLE_STAGES.length - 1; i >= 0; i -= 1) {
    const stage = stages[LIFECYCLE_STAGES[i]];
    if (!stage?.reached) continue;
    if (!stage.at && next) {
      stage.at = next.at;
      stage.dateSemantics = next.dateSemantics;
    }
    if (stage.at && (!next || stage.at < next.at)) next = { at: stage.at, dateSemantics: stage.dateSemantics };
  }
}

function jobMoney(job, outcome, payments, booked0, ctx) {
  const bookedAt = booked0?.at || null;
  const booked = outcome && asNumber(outcome.booked_revenue_cents) != null
    ? { cents: asNumber(outcome.booked_revenue_cents), basis: 'revenue_outcomes.booked_revenue_cents' }
    : (asNumber(job.quoted_amount_cents) != null
      ? { cents: asNumber(job.quoted_amount_cents), basis: 'revenue_jobs.quoted_amount_cents' }
      : { cents: null, basis: null });

  const jobCompleted = asText(job.status).toLowerCase() === 'completed' || Boolean(job.actual_end);
  const deliveredCents = outcome ? asNumber(outcome.delivered_revenue_cents) : null;
  let completed = null;
  if (jobCompleted || (deliveredCents != null && deliveredCents > 0)) {
    const cents = deliveredCents != null ? deliveredCents : asNumber(job.final_amount_cents);
    completed = {
      cents,
      at: iso(job.actual_end) || iso(outcome?.occurred_at),
      dateSemantics: job.actual_end ? jobDateSemantics(job, job.actual_end, ctx) : outcomeDateSemantics(outcome, ctx),
      basis: deliveredCents != null ? 'revenue_outcomes.delivered_revenue_cents' : 'revenue_jobs.final_amount_cents',
    };
  }

  const collectedEvents = [];
  const succeeded = payments.filter((p) => COLLECTED_PAYMENT_STATUSES.has(asText(p.status).toLowerCase()));
  if (succeeded.length) {
    for (const p of succeeded) {
      const amount = asNumber(p.amount_cents);
      if (amount == null) continue;
      collectedEvents.push({
        cents: Math.max(0, amount - (asNumber(p.refunded_amount_cents) || 0)),
        at: iso(p.received_at) || iso(p.created_at),
        dateSemantics: p.received_at ? paymentDateSemantics(p, p.received_at, ctx) : DATE_SEMANTICS.EVENT_INSTANT,
        paymentId: p.id,
        basis: 'revenue_payments',
      });
    }
  } else if (outcome && asNumber(outcome.collected_revenue_cents) > 0) {
    collectedEvents.push({
      cents: asNumber(outcome.collected_revenue_cents),
      at: iso(outcome.occurred_at),
      dateSemantics: outcomeDateSemantics(outcome, ctx),
      paymentId: null,
      basis: 'revenue_outcomes.collected_revenue_cents',
    });
  }

  return {
    jobId: job.id,
    outcomeId: outcome?.id || null,
    outcomeStatus: outcome?.outcome_status || null,
    booked: { ...booked, at: bookedAt, dateSemantics: booked0?.dateSemantics || null },
    completed,
    collected: {
      events: collectedEvents,
      // No payments and no outcome projection → unknown, never $0.
      known: Boolean(outcome) || succeeded.length > 0 || payments.length > 0,
    },
  };
}

// ---------------------------------------------------------------------------
// subjects

function subjectKeyForProspect(prospectId) {
  return `prospect:${prospectId}`;
}

/**
 * Canonical customer → prospect links (an opportunity or outcome that names
 * both). A later opportunity or outcome that only names the customer resolves
 * to the same subject, so the original acquisition stays attached to repeat
 * work without copying attribution onto it. A customer linked to two different
 * prospects is ambiguous and is not resolved.
 */
function customerProspectLinks(bundle) {
  const links = new Map();
  const ambiguous = new Set();
  const note = (customerId, prospectId) => {
    const c = asText(customerId);
    const p = asText(prospectId);
    if (!c || !p) return;
    if (links.has(c) && links.get(c) !== p) ambiguous.add(c);
    else links.set(c, p);
  };
  for (const opp of bundle.opportunities) note(opp.customer_id, opp.prospect_id);
  for (const outcome of bundle.outcomes) note(outcome.customer_id, outcome.prospect_id);
  for (const c of ambiguous) links.delete(c);
  return { links, ambiguous };
}

function buildSubjects(bundle, ctx) {
  const subjects = new Map();
  const { links: prospectByCustomer } = ctx.customerLinks;
  const ensure = (key) => {
    if (!subjects.has(key)) {
      subjects.set(key, {
        key,
        prospectId: null,
        customerId: null,
        walkthroughs: [],
        opportunities: [],
        orphanOutcomes: [],
      });
    }
    return subjects.get(key);
  };

  for (const row of bundle.walkthroughs) {
    const prospectId = asText(row.payload?.prospect_id);
    const key = prospectId ? subjectKeyForProspect(prospectId) : `walkthrough:${row.id}`;
    const s = ensure(key);
    if (prospectId) s.prospectId = prospectId;
    s.walkthroughs.push(row);
  }
  for (const opp of bundle.opportunities) {
    const prospectId = asText(opp.prospect_id) || prospectByCustomer.get(asText(opp.customer_id)) || '';
    const key = prospectId
      ? subjectKeyForProspect(prospectId)
      : (asText(opp.customer_id) ? `customer:${opp.customer_id}` : `opportunity:${opp.id}`);
    const s = ensure(key);
    if (prospectId) s.prospectId = prospectId;
    if (opp.customer_id) s.customerId = asText(opp.customer_id);
    s.opportunities.push(opp);
  }
  const knownOpportunityIds = new Set(bundle.opportunities.map((o) => asText(o.id)));
  for (const outcome of bundle.outcomes) {
    if (knownOpportunityIds.has(asText(outcome.opportunity_id))) continue;
    const job = ctx.jobsById.get(asText(outcome.job_id));
    if (job && knownOpportunityIds.has(asText(job.opportunity_id))) continue;
    const prospectId = asText(outcome.prospect_id) || prospectByCustomer.get(asText(outcome.customer_id)) || '';
    const key = prospectId ? subjectKeyForProspect(prospectId) : `customer:${outcome.customer_id || outcome.id}`;
    const s = ensure(key);
    if (prospectId) s.prospectId = prospectId;
    s.orphanOutcomes.push(outcome);
  }
  return [...subjects.values()];
}

function resolveSubjectAttribution(subject, ctx) {
  const walkthroughs = [...subject.walkthroughs].sort(
    (a, b) => (iso(a.created_at) || '').localeCompare(iso(b.created_at) || '')
  );
  const candidates = [];
  if (walkthroughs.length) candidates.push(attributionFromWalkthrough(walkthroughs[0]));
  for (const opp of subject.opportunities) candidates.push(attributionFromOpportunity(opp));
  for (const outcome of subject.orphanOutcomes) candidates.push(attributionFromOutcome(outcome));

  const primary = candidates.find(hasAttributionSignal) || candidates[0] || null;
  const conflicts = [];
  for (const other of candidates) {
    if (other === primary || !hasAttributionSignal(other) || !primary) continue;
    if (other.leadSource !== primary.leadSource) {
      conflicts.push({ basis: other.basis, leadSource: other.leadSource, evidenceId: other.evidenceId });
    }
  }
  const classified = classifyScope(primary, ctx.platformCampaignsById, ctx.platformCampaignsByName);
  // Campaign-level claim needs channel agreement; a conflicting first-party
  // source downgrades it to channel scope rather than guessing.
  if (conflicts.length && classified.scope === ATTRIBUTION_SCOPE.CAMPAIGN_DETERMINISTIC) {
    classified.scope = ATTRIBUTION_SCOPE.CHANNEL_DETERMINISTIC;
    classified.reasons = [...(classified.reasons || []), 'conflicting_first_party_source'];
  }
  return {
    channel: classified.channel || null,
    leadSource: primary?.leadSource || null,
    attributionStatus: primary?.status || null,
    scope: classified.scope,
    channelDeterministic: Boolean(classified.channelDeterministic),
    campaignId: classified.campaignId || null,
    campaignName: classified.campaignName || null,
    campaignInPlatformEvidence: Boolean(classified.campaignInPlatformEvidence),
    campaignEvidence: classified.campaignEvidence || 'none',
    reasons: classified.reasons || [],
    conflicts,
    clickProvenance: clickProvenance(primary),
    campaignVerification: campaignVerificationOf(classified, ctx),
    attributionClass: attributionClassOf(classified.scope, primary?.status, campaignVerificationOf(classified, ctx)),
    originalAcquisition: primary
      ? {
        basis: primary.basis,
        evidenceId: primary.evidenceId,
        acquiredAt: primary.acquiredAt || null,
        acquiredAtBasis: primary.acquiredAtBasis || null,
        capturedAt: primary.capturedAt || null,
      }
      : null,
  };
}

/**
 * Campaign claim vs corroborated campaign evidence. A stored campaign id is a
 * captured CLAIM; it is VERIFIED only when the linked Google Ads account's
 * evidence for the period contains that exact campaign id.
 */
const CAMPAIGN_VERIFICATION = Object.freeze({
  VERIFIED: 'verified_in_linked_account',
  NOT_FOUND: 'claim_not_found_in_linked_account',
  PLATFORM_UNAVAILABLE: 'claim_unverified_platform_unavailable',
  NO_CLAIM: 'no_campaign_claim',
});

function campaignVerificationOf(classified, ctx) {
  if (!classified.campaignId) return CAMPAIGN_VERIFICATION.NO_CLAIM;
  if (!ctx.platformAvailable) return CAMPAIGN_VERIFICATION.PLATFORM_UNAVAILABLE;
  return ctx.platformCampaignsById.has(classified.campaignId)
    ? CAMPAIGN_VERIFICATION.VERIFIED
    : CAMPAIGN_VERIFICATION.NOT_FOUND;
}

/**
 * PENNY-GADS-008 class. Campaign names alone never yield deterministic_campaign
 * (classifyScope only grants campaign_deterministic for a stored, deterministic
 * Google campaign id). Non-Google sources are channel-level at best.
 */
function attributionClassOf(scope, status, verification = CAMPAIGN_VERIFICATION.VERIFIED) {
  switch (scope) {
    // A captured campaign claim is promoted only when the linked account corroborates it.
    case ATTRIBUTION_SCOPE.CAMPAIGN_DETERMINISTIC:
      return verification === CAMPAIGN_VERIFICATION.VERIFIED
        ? ATTRIBUTION_CLASS.DETERMINISTIC_CAMPAIGN
        : ATTRIBUTION_CLASS.DETERMINISTIC_CHANNEL;
    case ATTRIBUTION_SCOPE.CHANNEL_DETERMINISTIC: return ATTRIBUTION_CLASS.DETERMINISTIC_CHANNEL;
    case ATTRIBUTION_SCOPE.CAMPAIGN_INFERRED:
    case ATTRIBUTION_SCOPE.CHANNEL_INFERRED: return ATTRIBUTION_CLASS.INFERRED;
    case ATTRIBUTION_SCOPE.NON_GOOGLE:
      return DETERMINISTIC_STATUSES.has(asText(status).toLowerCase())
        ? ATTRIBUTION_CLASS.DETERMINISTIC_CHANNEL
        : ATTRIBUTION_CLASS.INFERRED;
    default: return ATTRIBUTION_CLASS.UNKNOWN;
  }
}

function buildSubjectRecord(subject, ctx) {
  const attribution = resolveSubjectAttribution(subject, ctx);
  const stages = Object.fromEntries(LIFECYCLE_STAGES.map((s) => [s, emptyStage()]));

  if (subject.walkthroughs.length) {
    stages.captured = {
      reached: true,
      at: earliest(subject.walkthroughs.map((w) => w.created_at)),
      dateSemantics: DATE_SEMANTICS.EVENT_INSTANT,
      evidence: STAGE_EVIDENCE.OBSERVED,
      source: 'agent_actions.walkthrough_request',
      reportedBy: 'system',
      receiptId: null,
    };
  }

  const jobs = [];
  const bookedAtByOpportunity = new Map();
  for (const opp of subject.opportunities) {
    const oppStages = opportunityStages(opp, ctx);
    for (const stage of ['qualified', 'quoted', 'booked', 'completed', 'paid']) {
      if (oppStages[stage]) stages[stage] = pickEarlier(stages[stage], oppStages[stage]);
    }
    bookedAtByOpportunity.set(asText(opp.id), oppStages.booked?.at
      ? { at: oppStages.booked.at, dateSemantics: oppStages.booked.dateSemantics || DATE_SEMANTICS.EVENT_INSTANT }
      : null);
    for (const job of ctx.jobsByOpportunity.get(asText(opp.id)) || []) jobs.push(job);
  }

  const anyLaterStage = ['qualified', 'quoted', 'booked', 'completed', 'paid'].some((s) => stages[s].reached)
    || subject.orphanOutcomes.length > 0;
  if (!stages.captured.reached && anyLaterStage) {
    stages.captured = {
      reached: true, at: earliest(subject.opportunities.map((o) => o.created_at)),
      dateSemantics: DATE_SEMANTICS.EVENT_INSTANT,
      evidence: STAGE_EVIDENCE.DERIVED_FROM_LATER_STATE,
      source: 'opportunities.created_at', reportedBy: 'system', receiptId: null,
    };
  }

  // Money: de-duplicated by job id (revenue_outcomes are unique per job).
  const seenJobs = new Set();
  const money = [];
  for (const job of jobs) {
    const jobId = asText(job.id);
    if (seenJobs.has(jobId)) continue;
    seenJobs.add(jobId);
    const outcome = ctx.outcomeByJob.get(jobId) || null;
    const payments = ctx.paymentsByJob.get(jobId) || [];
    const booked = bookedAtByOpportunity.get(asText(job.opportunity_id))
      || (job.scheduled_start
        ? { at: iso(job.scheduled_start), dateSemantics: jobDateSemantics(job, job.scheduled_start, ctx) }
        : { at: iso(job.created_at), dateSemantics: DATE_SEMANTICS.EVENT_INSTANT });
    money.push(jobMoney(job, outcome, payments, booked, ctx));
  }
  for (const outcome of subject.orphanOutcomes) {
    const jobId = asText(outcome.job_id);
    if (jobId && seenJobs.has(jobId)) continue;
    if (jobId) seenJobs.add(jobId);
    const job = ctx.jobsById.get(jobId) || { id: jobId || null, status: null };
    const payments = jobId ? (ctx.paymentsByJob.get(jobId) || []) : [];
    const orphanBooked = job.scheduled_start
      ? { at: iso(job.scheduled_start), dateSemantics: jobDateSemantics(job, job.scheduled_start, ctx) }
      : { at: iso(outcome.occurred_at), dateSemantics: outcomeDateSemantics(outcome, ctx) };
    money.push(jobMoney(job, outcome, payments, orphanBooked, ctx));
    const status = asText(outcome.outcome_status).toLowerCase();
    if (!stages.booked.reached && status !== 'cancelled') {
      stages.booked = {
        reached: true, ...orphanBooked,
        evidence: STAGE_EVIDENCE.OBSERVED, source: 'revenue_outcomes', reportedBy: 'system', receiptId: null,
      };
    }
  }

  // A booked job implies the earlier funnel stages; mark them derived when no
  // independent evidence recorded them.
  for (const stage of ['qualified', 'quoted']) {
    if (!stages[stage].reached && (stages.booked.reached || stages.completed.reached || stages.paid.reached)) {
      stages[stage] = {
        reached: true, at: null, dateSemantics: null, evidence: STAGE_EVIDENCE.DERIVED_FROM_LATER_STATE,
        source: 'later_lifecycle_state', reportedBy: 'system', receiptId: null,
      };
    }
  }
  if (!stages.booked.reached && (stages.completed.reached || stages.paid.reached)) {
    stages.booked = {
      reached: true, at: null, evidence: STAGE_EVIDENCE.DERIVED_FROM_LATER_STATE,
      source: 'later_lifecycle_state', reportedBy: 'system', receiptId: null,
    };
  }
  fillDerivedDates(stages);

  const opportunityIds = subject.opportunities.map((o) => asText(o.id));
  const terminal = subject.opportunities.map((o) => asText(o.stage).toLowerCase())
    .find((stage) => stage === 'lost' || stage === 'cancelled') || null;
  const currentStage = [...LIFECYCLE_STAGES].reverse().find((s) => stages[s].reached) || null;

  return {
    subjectKey: subject.key,
    label: ctx.labelFor(subject),
    prospectId: subject.prospectId,
    customerId: subject.customerId,
    attribution,
    stages,
    currentStage,
    terminalState: terminal,
    money,
    refs: {
      walkthroughActionIds: subject.walkthroughs.map((w) => w.id),
      opportunityIds,
      jobIds: money.map((m) => m.jobId).filter(Boolean),
      outcomeIds: money.map((m) => m.outcomeId).filter(Boolean),
      receiptIds: [...new Set(LIFECYCLE_STAGES.map((s) => stages[s].receiptId).filter(Boolean))],
    },
  };
}

// ---------------------------------------------------------------------------
// windowed money per record

function windowedMoney(record, window) {
  let bookedCents = 0;
  let bookedUnknown = 0;
  let bookedJobs = 0;
  let completedCents = 0;
  let completedUnknown = 0;
  let completedJobs = 0;
  let collectedCents = 0;
  let collectedEvents = 0;
  for (const m of record.money) {
    if (m.booked.at && inWindow(m.booked.at, window, m.booked.dateSemantics) && asText(m.outcomeStatus).toLowerCase() !== 'cancelled') {
      bookedJobs += 1;
      if (m.booked.cents == null) bookedUnknown += 1;
      else bookedCents += m.booked.cents;
    }
    if (m.completed && m.completed.at && inWindow(m.completed.at, window, m.completed.dateSemantics)) {
      completedJobs += 1;
      if (m.completed.cents == null) completedUnknown += 1;
      else completedCents += m.completed.cents;
    }
    for (const event of m.collected.events) {
      if (event.at && inWindow(event.at, window, event.dateSemantics)) {
        collectedCents += event.cents;
        collectedEvents += 1;
      }
    }
  }
  return {
    bookedCents, bookedUnknown, bookedJobs,
    completedCents, completedUnknown, completedJobs,
    collectedCents, collectedEvents,
  };
}

function moneyMeasure(cents, unknownCount, contributingCount) {
  if (unknownCount > 0) {
    return { cents: contributingCount > unknownCount ? cents : null, status: MONEY_STATUS.PARTIAL, unknownCount };
  }
  return { cents, status: cents === 0 ? MONEY_STATUS.KNOWN_ZERO : MONEY_STATUS.KNOWN, unknownCount: 0 };
}

// ---------------------------------------------------------------------------
// platform normalisation

function normalizePlatform(platform, window) {
  const available = Boolean(platform) && asText(platform.availability || 'AVAILABLE').toUpperCase() === 'AVAILABLE'
    && platform.aggregates != null;
  const agg = available ? platform.aggregates : {};
  const campaigns = available && Array.isArray(platform.campaigns) ? platform.campaigns : [];
  const daily = available && Array.isArray(platform.dailyTimeSeries) ? platform.dailyTimeSeries : null;
  const spend = available ? asNumber(agg.spend) : null;
  const impressions = available ? asNumber(agg.impressions) : null;
  const clicks = available ? asNumber(agg.clicks) : null;
  const platformWindow = platform?.observationWindow || null;
  const windowMatches = Boolean(platformWindow
    && asText(platformWindow.start) === window.start && asText(platformWindow.end) === window.end);
  return {
    source: MEASURE_SOURCE.GOOGLE_PLATFORM,
    availability: available ? 'AVAILABLE' : (asText(platform?.availability) || 'UNAVAILABLE'),
    unavailableReason: available ? null : (asText(platform?.error || platform?.reason) || 'platform_evidence_unavailable'),
    accountCustomerId: platform?.account?.customerId || platform?.account?.externalAccountId || null,
    currency: platform?.account?.currency || 'USD',
    observationWindow: platformWindow,
    windowMatchesRequest: available ? windowMatches : null,
    spendCents: dollarsToCents(spend),
    impressions,
    clicks,
    ctr: ratio(clicks, impressions),
    cpcCents: ratio(dollarsToCents(spend), clicks),
    platformConversions: available ? asNumber(agg.platformConversions) : null,
    platformConversionValueCents: available ? dollarsToCents(agg.platformConversionValue) : null,
    platformConversionsAreBusinessOutcomes: false,
    accountTimeZone: available ? (asText(platform.accountTimeZone) || null) : null,
    campaignScope: available ? (asText(platform.campaignScope) || 'operational') : null,
    accountTotals: available ? normalizeAccountTotals(platform.accountTotals) : null,
    platformConversionsByConversionDate: available && platform.conversionsByConversionDate
      ? asNumber(platform.conversionsByConversionDate.conversions)
      : null,
    campaigns: campaigns.map((c) => ({
      externalCampaignId: asText(c.externalCampaignId) || null,
      name: c.name || null,
      status: c.status || null,
      currentlyOperational: asText(c.status).toUpperCase() === 'ENABLED',
      optimizationEligible: Boolean(c.status) && asText(c.status).toUpperCase() !== 'REMOVED',
      spendCents: dollarsToCents(c.spend),
      impressions: asNumber(c.impressions),
      clicks: asNumber(c.clicks),
      platformConversions: asNumber(c.platformConversions),
      platformConversionValueCents: dollarsToCents(c.platformConversionValue),
    })),
    daily: daily
      ? daily.map((d) => ({
        date: asText(d.date),
        externalCampaignId: asText(d.externalCampaignId) || null,
        spendCents: dollarsToCents(d.spend),
        impressions: asNumber(d.impressions),
        clicks: asNumber(d.clicks),
      }))
      : null,
  };
}

function normalizeAccountTotals(totals) {
  if (!totals || typeof totals !== 'object') return null;
  return {
    spendCents: dollarsToCents(totals.spend),
    impressions: asNumber(totals.impressions),
    clicks: asNumber(totals.clicks),
    platformConversions: asNumber(totals.platformConversions),
    allConversions: asNumber(totals.allConversions),
  };
}

const RECONCILIATION_STATUS = Object.freeze({
  RECONCILED: 'RECONCILED',
  MISMATCH: 'MISMATCH',
  UNAVAILABLE: 'UNAVAILABLE',
});

/**
 * Historical / current-operational / optimization-eligible scopes over the
 * platform campaigns, and the account ↔ campaign reconciliation. Spend is
 * reconciled in whole cents; conversions to 1/1000 (Google reports fractions).
 */
function buildPlatformScopes(platform) {
  const pack = (rows) => ({
    campaignCount: rows.length,
    spendCents: rows.reduce((acc, c) => acc + (c.spendCents || 0), 0),
    impressions: rows.reduce((acc, c) => acc + (c.impressions || 0), 0),
    clicks: rows.reduce((acc, c) => acc + (c.clicks || 0), 0),
    platformConversions: rows.some((c) => c.platformConversions == null)
      ? null
      : Math.round(rows.reduce((acc, c) => acc + c.platformConversions, 0) * 1000) / 1000,
    externalCampaignIds: rows.map((c) => c.externalCampaignId),
  });
  const historicalScopeComplete = platform.campaignScope === 'historical';
  const historical = pack(platform.campaigns);
  const scopes = {
    historical: {
      ...historical,
      includesRemovedCampaigns: historicalScopeComplete,
      complete: historicalScopeComplete,
      note: historicalScopeComplete
        ? 'Every campaign with activity in the period, REMOVED included'
        : 'Platform evidence read with the operational status filter (ENABLED, PAUSED); REMOVED campaigns are not included',
    },
    currentOperational: { ...pack(platform.campaigns.filter((c) => c.currentlyOperational)), statuses: ['ENABLED'] },
    optimizationEligible: { ...pack(platform.campaigns.filter((c) => c.optimizationEligible)), statuses: ['ENABLED', 'PAUSED'] },
    removed: pack(platform.campaigns.filter((c) => asText(c.status).toUpperCase() === 'REMOVED')),
  };
  const account = platform.accountTotals;
  let reconciliation;
  if (platform.availability !== 'AVAILABLE' || !account) {
    reconciliation = { status: RECONCILIATION_STATUS.UNAVAILABLE, reason: platform.availability !== 'AVAILABLE' ? 'platform_unavailable' : 'account_totals_not_read' };
  } else {
    const diffs = [];
    const cmp = (field, a, b, tolerance = 0) => {
      if (a == null || b == null) return;
      if (Math.abs(a - b) > tolerance) diffs.push({ field, account: a, campaignSum: b, difference: Math.round((a - b) * 1000) / 1000 });
    };
    cmp('spendCents', account.spendCents, historical.spendCents, 1);
    cmp('impressions', account.impressions, historical.impressions);
    cmp('clicks', account.clicks, historical.clicks);
    cmp('platformConversions', account.platformConversions, historical.platformConversions, 0.001);
    reconciliation = {
      status: diffs.length ? RECONCILIATION_STATUS.MISMATCH : RECONCILIATION_STATUS.RECONCILED,
      account,
      campaignSum: {
        spendCents: historical.spendCents,
        impressions: historical.impressions,
        clicks: historical.clicks,
        platformConversions: historical.platformConversions,
      },
      differences: diffs,
      basis: historicalScopeComplete ? 'historical (all campaign statuses)' : 'operational status filter',
      note: diffs.length && !historicalScopeComplete
        ? 'Account totals include campaigns outside the operational filter (e.g. REMOVED)'
        : null,
    };
  }
  return { scopes, reconciliation };
}

// ---------------------------------------------------------------------------
// funnel, metrics, campaigns, series, ledger, observations

function stageCounts(records, stage, window) {
  let observed = 0;
  let derivedFromOutcome = 0;
  let derivedFromLater = 0;
  for (const r of records) {
    const s = r.stages[stage];
    if (!s?.reached || !inWindow(s.at, window, s.dateSemantics)) continue;
    if (s.evidence === STAGE_EVIDENCE.OBSERVED) observed += 1;
    else if (s.evidence === STAGE_EVIDENCE.DERIVED_FROM_CONFIRMED_OUTCOME) derivedFromOutcome += 1;
    else derivedFromLater += 1;
  }
  return {
    count: observed + derivedFromOutcome + derivedFromLater,
    observed,
    derivedFromConfirmedOutcome: derivedFromOutcome,
    derivedFromLaterState: derivedFromLater,
  };
}

function buildFunnel(platform, deterministic, inferred, window) {
  const platformStage = (name, value) => ({
    stage: name,
    source: MEASURE_SOURCE.GOOGLE_PLATFORM,
    value: platform.availability === 'AVAILABLE' ? value : null,
    availability: platform.availability,
    eventSystem: 'Google Ads reporting (segments.date)',
  });
  const stages = [
    platformStage('impressions', platform.impressions),
    platformStage('clicks', platform.clicks),
    ...LIFECYCLE_STAGES.map((stage) => {
      const counts = stageCounts(deterministic, stage, window);
      const inferredCounts = stageCounts(inferred, stage, window);
      return {
        stage,
        source: MEASURE_SOURCE.PULSEFORGE_FIRST_PARTY,
        value: counts.count,
        availability: 'AVAILABLE',
        evidence: {
          observed: counts.observed,
          derivedFromConfirmedOutcome: counts.derivedFromConfirmedOutcome,
          derivedFromLaterState: counts.derivedFromLaterState,
        },
        inferredAttributionCount: inferredCounts.count,
        eventSystem: 'Pulseforge first-party lifecycle (stage event date)',
      };
    }),
  ];
  return {
    channel: GOOGLE_ADS,
    attributionBasis: 'channel_deterministic (campaign_deterministic ∪ channel_deterministic)',
    stages,
    rules: {
      separateEventSystems: true,
      platformStagesSource: MEASURE_SOURCE.GOOGLE_PLATFORM,
      lifecycleStagesSource: MEASURE_SOURCE.PULSEFORGE_FIRST_PARTY,
      eventDated: 'Each stage counts subjects whose own stage date falls in the window; a later stage can exceed an earlier one when the earlier event fell before the window.',
      inferredNotMerged: true,
    },
  };
}

function sumWindowed(records, window) {
  const totals = {
    bookedCents: 0, bookedUnknown: 0, bookedJobs: 0,
    completedCents: 0, completedUnknown: 0, completedJobs: 0,
    collectedCents: 0, collectedEvents: 0,
  };
  for (const r of records) {
    const m = windowedMoney(r, window);
    for (const key of Object.keys(totals)) totals[key] += m[key];
  }
  return totals;
}

function buildCommercialMetrics(platform, deterministic, window) {
  const captured = stageCounts(deterministic, 'captured', window).count;
  const qualified = stageCounts(deterministic, 'qualified', window).count;
  const booked = stageCounts(deterministic, 'booked', window).count;
  const totals = sumWindowed(deterministic, window);
  const bookedRevenue = moneyMeasure(totals.bookedCents, totals.bookedUnknown, totals.bookedJobs);
  const completedRevenue = moneyMeasure(totals.completedCents, totals.completedUnknown, totals.completedJobs);
  const collectedRevenue = { cents: totals.collectedCents, status: totals.collectedCents === 0 ? MONEY_STATUS.KNOWN_ZERO : MONEY_STATUS.KNOWN, unknownCount: 0 };
  const spendCents = platform.spendCents;
  const roas = (revenue) => (revenue.status === MONEY_STATUS.PARTIAL
    ? { value: null, status: RATIO_STATUS.UNAVAILABLE, reason: 'revenue_partially_unknown' }
    : ratio(revenue.cents, spendCents));

  return {
    channel: GOOGLE_ADS,
    attributionBasis: 'channel_deterministic',
    window,
    adSpendCents: { value: spendCents, source: MEASURE_SOURCE.GOOGLE_PLATFORM, availability: platform.availability },
    capturedLeads: { value: captured, source: MEASURE_SOURCE.PULSEFORGE_FIRST_PARTY },
    costPerCapturedLeadCents: ratio(spendCents, captured),
    qualifiedLeads: { value: qualified, source: MEASURE_SOURCE.PULSEFORGE_FIRST_PARTY },
    costPerQualifiedLeadCents: ratio(spendCents, qualified),
    bookedCustomers: { value: booked, source: MEASURE_SOURCE.PULSEFORGE_FIRST_PARTY },
    costPerBookedCustomerCents: ratio(spendCents, booked),
    bookedRevenueCents: { ...bookedRevenue, source: MEASURE_SOURCE.PULSEFORGE_FIRST_PARTY, dateBasis: 'booked effective date' },
    bookedRoas: roas(bookedRevenue),
    completedRevenueCents: { ...completedRevenue, source: MEASURE_SOURCE.PULSEFORGE_FIRST_PARTY, dateBasis: 'job completion date' },
    collectedRevenueCents: { ...collectedRevenue, source: MEASURE_SOURCE.PULSEFORGE_FIRST_PARTY, dateBasis: 'payment received date' },
    collectedRoas: roas(collectedRevenue),
    platformConversions: { value: platform.platformConversions, source: MEASURE_SOURCE.GOOGLE_PLATFORM, isBusinessOutcome: false },
    platformConversionValueCents: { value: platform.platformConversionValueCents, source: MEASURE_SOURCE.GOOGLE_PLATFORM, isBusinessOutcome: false },
    terminology: {
      bookedRevenue: 'Value of work booked. Not money received.',
      completedRevenue: 'Value of work delivered. Not money received.',
      collectedRevenue: 'Money actually received (net of refunds).',
    },
  };
}

function aggregateGroup(records, window) {
  const totals = sumWindowed(records, window);
  return {
    subjects: records.length,
    capturedLeads: stageCounts(records, 'captured', window).count,
    bookedCustomers: stageCounts(records, 'booked', window).count,
    bookedRevenue: moneyMeasure(totals.bookedCents, totals.bookedUnknown, totals.bookedJobs),
    completedRevenue: moneyMeasure(totals.completedCents, totals.completedUnknown, totals.completedJobs),
    collectedRevenueCents: totals.collectedCents,
  };
}

function buildCampaignPerformance(platform, records, window) {
  const deterministicCampaign = records.filter((r) => r.attribution.scope === ATTRIBUTION_SCOPE.CAMPAIGN_DETERMINISTIC);
  const byCampaign = groupBy(deterministicCampaign, (r) => r.attribution.campaignId);
  const platformIds = new Set(platform.campaigns.map((c) => c.externalCampaignId));

  const campaigns = platform.campaigns.map((c) => {
    const group = byCampaign.get(asText(c.externalCampaignId)) || [];
    const agg = aggregateGroup(group, window);
    const bookedRoas = agg.bookedRevenue.status === MONEY_STATUS.PARTIAL
      ? { value: null, status: RATIO_STATUS.UNAVAILABLE, reason: 'revenue_partially_unknown' }
      : ratio(agg.bookedRevenue.cents, c.spendCents);
    return {
      externalCampaignId: c.externalCampaignId,
      name: c.name,
      status: c.status,
      currentlyOperational: c.currentlyOperational,
      optimizationEligible: c.optimizationEligible,
      attributionScope: ATTRIBUTION_SCOPE.CAMPAIGN_DETERMINISTIC,
      platform: {
        source: MEASURE_SOURCE.GOOGLE_PLATFORM,
        spendCents: c.spendCents,
        impressions: c.impressions,
        clicks: c.clicks,
        platformConversions: c.platformConversions,
      },
      firstParty: {
        source: MEASURE_SOURCE.PULSEFORGE_FIRST_PARTY,
        capturedLeads: agg.capturedLeads,
        bookedCustomers: agg.bookedCustomers,
        bookedRevenue: agg.bookedRevenue,
        collectedRevenueCents: agg.collectedRevenueCents,
      },
      cacCents: ratio(c.spendCents, agg.bookedCustomers),
      bookedRoas,
      collectedRoas: ratio(agg.collectedRevenueCents, c.spendCents),
    };
  });

  const channelOnly = records.filter((r) => r.attribution.scope === ATTRIBUTION_SCOPE.CHANNEL_DETERMINISTIC);
  const unmatched = deterministicCampaign.filter((r) => !platformIds.has(asText(r.attribution.campaignId)));
  const inferred = records.filter((r) => INFERRED_GOOGLE_SCOPES.has(r.attribution.scope));

  const { scopes, reconciliation } = buildPlatformScopes(platform);
  return {
    campaigns,
    scopes,
    accountReconciliation: reconciliation,
    campaignLevelAttributionAvailable: deterministicCampaign.length > 0,
    channelLevelOnly: {
      attributionScope: ATTRIBUTION_SCOPE.CHANNEL_DETERMINISTIC,
      label: 'Google Ads — channel attribution (campaign not proven)',
      ...aggregateGroup(channelOnly, window),
      allocatedToCampaigns: false,
    },
    campaignIdNotInPlatformEvidence: {
      ...aggregateGroup(unmatched, window),
      campaignIds: [...new Set(unmatched.map((r) => r.attribution.campaignId))],
    },
    inferred: {
      attributionScope: 'inferred',
      label: 'Google Ads — inferred attribution (not counted as deterministic)',
      ...aggregateGroup(inferred, window),
    },
    rules: {
      noProportionalAllocation: true,
      campaignJoin: 'exact stored Google campaign id = platform campaign id',
    },
  };
}

function bucketKey(dateText, bucket) {
  if (!dateText) return null;
  if (bucket === 'day') return dateText;
  const d = new Date(`${dateText}T00:00:00Z`);
  const dow = (d.getUTCDay() + 6) % 7; // Monday = 0
  d.setUTCDate(d.getUTCDate() - dow);
  return d.toISOString().slice(0, 10);
}

function buildTimeSeries(platform, deterministic, window) {
  const keys = [];
  const seen = new Set();
  const cursor = new Date(`${window.start}T00:00:00Z`);
  const endMs = Date.parse(`${window.end}T00:00:00Z`);
  while (cursor.getTime() <= endMs) {
    const key = bucketKey(cursor.toISOString().slice(0, 10), window.bucket);
    if (!seen.has(key)) {
      seen.add(key);
      keys.push(key);
    }
    cursor.setUTCDate(cursor.getUTCDate() + 1);
  }
  const spendAvailable = platform.availability === 'AVAILABLE' && Array.isArray(platform.daily);
  const points = new Map(keys.map((k) => [k, {
    bucketStart: k,
    spendCents: spendAvailable ? 0 : null,
    bookedRevenueCents: 0,
    collectedRevenueCents: 0,
  }]));
  if (spendAvailable) {
    for (const d of platform.daily) {
      if (!d.date || d.date < window.start || d.date > window.end) continue;
      const p = points.get(bucketKey(d.date, window.bucket));
      if (p && d.spendCents != null) p.spendCents += d.spendCents;
    }
  }
  for (const r of deterministic) {
    for (const m of r.money) {
      if (m.booked.at && m.booked.cents != null && inWindow(m.booked.at, window, m.booked.dateSemantics)
        && asText(m.outcomeStatus).toLowerCase() !== 'cancelled') {
        const p = points.get(bucketKey(dayOf(m.booked.at, window.timeZone, m.booked.dateSemantics), window.bucket));
        if (p) p.bookedRevenueCents += m.booked.cents;
      }
      for (const e of m.collected.events) {
        if (!e.at || !inWindow(e.at, window, e.dateSemantics)) continue;
        const p = points.get(bucketKey(dayOf(e.at, window.timeZone, e.dateSemantics), window.bucket));
        if (p) p.collectedRevenueCents += e.cents;
      }
    }
  }
  return {
    bucket: window.bucket,
    series: [
      { key: 'spendCents', label: 'Google Ads spend', source: MEASURE_SOURCE.GOOGLE_PLATFORM, availability: spendAvailable ? 'AVAILABLE' : 'UNAVAILABLE' },
      { key: 'bookedRevenueCents', label: 'Booked revenue', source: MEASURE_SOURCE.PULSEFORGE_FIRST_PARTY, dateBasis: 'booked effective date' },
      { key: 'collectedRevenueCents', label: 'Collected revenue', source: MEASURE_SOURCE.PULSEFORGE_FIRST_PARTY, dateBasis: 'payment received date' },
    ],
    points: keys.map((k) => points.get(k)),
    attributionBasis: 'channel_deterministic',
    rules: { bookedAndCollectedSeparate: true, singleUnitAxis: 'USD cents' },
  };
}

function buildLedger(records, window) {
  const rows = records
    .filter((r) => r.stages.qualified.reached || r.money.length > 0 || r.terminalState)
    .map((r) => {
      const effective = [...LIFECYCLE_STAGES].reverse().map((s) => r.stages[s]).find((s) => s.reached && s.at);
      const sum = (pick) => {
        let cents = 0;
        let unknown = false;
        let any = false;
        for (const m of r.money) {
          const v = pick(m);
          if (v === undefined) continue;
          any = true;
          if (v == null) unknown = true;
          else cents += v;
        }
        if (!any) return { cents: null, status: MONEY_STATUS.UNKNOWN };
        return unknown ? { cents: null, status: MONEY_STATUS.PARTIAL } : { cents, status: cents === 0 ? MONEY_STATUS.KNOWN_ZERO : MONEY_STATUS.KNOWN };
      };
      const collectedKnown = r.money.some((m) => m.collected.known);
      const collectedCents = r.money.reduce((acc, m) => acc + m.collected.events.reduce((a, e) => a + e.cents, 0), 0);
      return {
        subjectKey: r.subjectKey,
        label: r.label,
        prospectId: r.prospectId,
        acquisitionSource: r.attribution.scope === ATTRIBUTION_SCOPE.UNATTRIBUTED
          ? 'unattributed'
          : (r.attribution.channel || r.attribution.leadSource || 'unattributed'),
        attributionScope: r.attribution.scope,
        attributionClass: r.attribution.attributionClass,
        campaignVerification: r.attribution.campaignVerification,
        attributionStatus: r.attribution.attributionStatus,
        campaignId: r.attribution.campaignId,
        campaignName: r.attribution.campaignName,
        lifecycle: r.terminalState ? r.terminalState.toUpperCase() : (r.currentStage || 'captured').toUpperCase(),
        stages: r.stages,
        bookedValue: sum((m) => (asText(m.outcomeStatus).toLowerCase() === 'cancelled' ? undefined : m.booked.cents)),
        completedValue: sum((m) => (m.completed ? m.completed.cents : undefined)),
        collectedValue: collectedKnown || collectedCents > 0
          ? { cents: collectedCents, status: collectedCents === 0 ? MONEY_STATUS.KNOWN_ZERO : MONEY_STATUS.KNOWN }
          : { cents: null, status: MONEY_STATUS.UNKNOWN },
        effectiveDate: effective ? dayOf(effective.at, window.timeZone, effective.dateSemantics) : null,
        effectiveDateSemantics: effective ? effective.dateSemantics || null : null,
        effectiveStage: effective ? LIFECYCLE_STAGES.find((s) => r.stages[s] === effective) : null,
        inWindow: LIFECYCLE_STAGES.some((s) => r.stages[s].reached && inWindow(r.stages[s].at, window, r.stages[s].dateSemantics)),
        provenance: {
          clickProvenance: r.attribution.clickProvenance,
          campaignEvidence: r.attribution.campaignEvidence,
          attributionReasons: r.attribution.reasons,
          attributionConflicts: r.attribution.conflicts,
          refs: r.refs,
        },
      };
    })
    .sort((a, b) => (b.effectiveDate || '').localeCompare(a.effectiveDate || '') || a.subjectKey.localeCompare(b.subjectKey));
  return { rows, count: rows.length };
}

function summarizeDateSemantics(records) {
  const counts = Object.fromEntries(Object.values(DATE_SEMANTICS).map((k) => [k, 0]));
  const legacy = [];
  for (const r of records) {
    const values = [
      ...LIFECYCLE_STAGES.map((st) => r.stages[st]).filter((st) => st.reached && st.at),
      ...r.money.flatMap((m) => [m.booked, m.completed, ...m.collected.events]).filter((v) => v && v.at),
    ];
    for (const v of values) {
      if (counts[v.dateSemantics] != null) counts[v.dateSemantics] += 1;
    }
    if (values.some((v) => v.dateSemantics === DATE_SEMANTICS.LEGACY_AMBIGUOUS)) legacy.push(r.subjectKey);
  }
  return {
    counts,
    legacyAmbiguousSubjects: legacy,
    legacyAmbiguousPolicy: 'Counted on the stored calendar date; no time of day is inferred. Provenance (operator receipt or payment provider) is absent, so the value may be an operator date or an event at 00:00:00Z.',
  };
}

function formatUsd(cents) {
  if (cents == null) return 'unavailable';
  const dollars = cents / 100;
  return `$${dollars.toLocaleString('en-US', { minimumFractionDigits: dollars % 1 ? 2 : 0, maximumFractionDigits: 2 })}`;
}

function buildObservations({ platform, metrics, campaignPerformance, byScope }) {
  const out = [];
  const add = (id, kind, statement, evidence) => out.push({ id, kind, statement, evidence, readOnly: true, mutationProposed: false });
  const booked = metrics.bookedRevenueCents;
  const bookedCustomers = metrics.bookedCustomers.value;

  if (booked.status !== MONEY_STATUS.PARTIAL && booked.cents > 0) {
    add('google_ads_booked_revenue', 'first_party_value',
      `Google Ads has generated ${formatUsd(booked.cents)} in booked revenue from deterministically attributed first-party outcomes.`,
      { bookedRevenueCents: booked.cents, bookedCustomers, attributionBasis: 'channel_deterministic' });
  }
  if (platform.availability === 'AVAILABLE' && platform.platformConversions != null && bookedCustomers > 0
    && platform.platformConversions < bookedCustomers) {
    const word = bookedCustomers === 1 ? 'customer' : 'customers';
    const platformText = platform.platformConversions === 0 ? 'zero' : String(platform.platformConversions);
    add('platform_vs_first_party', 'measurement_gap',
      `Google reports ${platformText} platform conversions, while Pulseforge has ${bookedCustomers} deterministically attributed booked ${word}.`,
      { platformConversions: platform.platformConversions, firstPartyBookedCustomers: bookedCustomers, independentMeasures: true });
  }
  if (bookedCustomers > 0 || (byScope[ATTRIBUTION_SCOPE.CHANNEL_DETERMINISTIC]?.subjects || 0) > 0) {
    if (!campaignPerformance.campaignLevelAttributionAvailable) {
      add('campaign_attribution_unavailable', 'attribution_scope',
        'Campaign-level revenue attribution is unavailable; channel attribution is deterministic.',
        { channelDeterministicSubjects: byScope[ATTRIBUTION_SCOPE.CHANNEL_DETERMINISTIC]?.subjects || 0, campaignDeterministicSubjects: 0 });
    }
  }
  if (booked.cents > 0 && metrics.collectedRevenueCents.cents === 0) {
    add('booked_not_collected', 'revenue_stage',
      `None of the ${formatUsd(booked.cents)} booked from Google Ads has been collected yet in this window.`,
      { bookedRevenueCents: booked.cents, collectedRevenueCents: 0 });
  }
  if (platform.availability !== 'AVAILABLE') {
    add('platform_unavailable', 'data_coverage',
      'Google Ads platform evidence is unavailable for this window, so spend-based ratios are unavailable.',
      { platformAvailability: platform.availability, reason: platform.unavailableReason });
  }
  const unattributed = byScope[ATTRIBUTION_SCOPE.UNATTRIBUTED];
  if (unattributed && unattributed.bookedRevenue.cents > 0) {
    add('unattributed_revenue', 'data_coverage',
      `${formatUsd(unattributed.bookedRevenue.cents)} of booked revenue in this window is unattributed and is not credited to Google Ads.`,
      { unattributedBookedRevenueCents: unattributed.bookedRevenue.cents });
  }
  return out;
}

// ---------------------------------------------------------------------------
// main builder

function prospectLabel(prospect, customer) {
  const display = asText(customer?.display_name);
  if (display) return display;
  const first = asText(prospect?.first_name);
  const lastInitial = asText(prospect?.last_name).slice(0, 1);
  if (first) return lastInitial ? `${first} ${lastInitial}.` : first;
  return null;
}

/**
 * Build the canonical read model from an explicit, tenant-scoped bundle.
 *
 * @param {object} input
 * @param {number} input.tenantId
 * @param {object} input.bundle  { walkthroughs, opportunities, jobs, payments, outcomes, stageEvents, receipts, prospects, customers }
 * @param {object} [input.platform] Google Ads platform evidence (Gate 2 / read path shape)
 * @param {object} [input.window] { start, end } or { days }
 * @param {Date}   [input.now]
 */
function buildFirstPartyAcquisitionReadModel(input = {}) {
  const tenantId = Number(input.tenantId);
  if (!Number.isSafeInteger(tenantId) || tenantId <= 0) {
    throw Object.assign(new Error('A valid tenantId is required'), { code: 'TENANT_REQUIRED' });
  }
  const reporting = resolveReportingTimeZone({
    accountTimeZone: input.platform && asText(input.platform.availability || 'AVAILABLE').toUpperCase() === 'AVAILABLE'
      ? input.platform.accountTimeZone
      : null,
  tenantTimeZone: input.tenantTimeZone ?? null,
  });
  const window = resolveWindow(input.window || {}, input.now || new Date(), reporting);
  const raw = input.bundle || {};
  const integrity = {
    crossTenantRowsRejected: 0,
    rejectedBySource: {},
    duplicateRowsIgnored: 0,
    duplicatesBySource: {},
  };
  const take = (name) => dedupeById(scopeRows(raw[name], tenantId, integrity, name), integrity, name);
  const bundle = {
    walkthroughs: take('walkthroughs'),
    opportunities: take('opportunities'),
    jobs: take('jobs'),
    payments: take('payments'),
    outcomes: dedupeById(take('outcomes'), integrity, 'outcomes_by_job', (r) => r.job_id || r.id),
    stageEvents: dedupeById(scopeRows(raw.stageEvents, tenantId, integrity, 'stageEvents'), integrity, 'stageEvents',
      (r) => r.event_id || `${r.entity_id}:${r.event_type}:${iso(r.occurred_at)}`),
    receipts: take('receipts'),
    prospects: take('prospects'),
    customers: take('customers'),
  };

  const platform = normalizePlatform(input.platform, window);
  const prospectsById = new Map(bundle.prospects.map((p) => [asText(p.id), p]));
  const customersById = new Map(bundle.customers.map((c) => [asText(c.id), c]));
  const ctx = {
    jobsById: new Map(bundle.jobs.map((j) => [asText(j.id), j])),
    jobsByOpportunity: groupBy(bundle.jobs, (j) => j.opportunity_id),
    paymentsByJob: groupBy(bundle.payments, (p) => p.job_id),
    outcomeByJob: new Map(bundle.outcomes.map((o) => [asText(o.job_id), o])),
    eventsByOpportunity: groupBy(bundle.stageEvents, (e) => e.entity_id),
    receiptsByOpportunity: receiptStageIndex(bundle.receipts),
    operatorDated: operatorDatedEntities(bundle.receipts),
    customerLinks: customerProspectLinks(bundle),
    platformCampaignsById: new Map(platform.campaigns.filter((c) => c.externalCampaignId).map((c) => [c.externalCampaignId, c])),
    platformAvailable: platform.availability === 'AVAILABLE',
    platformCampaignsByName: new Map(platform.campaigns.filter((c) => c.name).map((c) => [asText(c.name).toLowerCase(), c])),
    labelFor: (subject) => prospectLabel(prospectsById.get(asText(subject.prospectId)), customersById.get(asText(subject.customerId)))
      || (subject.prospectId ? `Prospect ${subject.prospectId.slice(0, 8)}` : subject.key),
  };

  const records = buildSubjects(bundle, ctx).map((s) => buildSubjectRecord(s, ctx));
  const deterministic = records.filter((r) => DETERMINISTIC_GOOGLE_SCOPES.has(r.attribution.scope));
  const inferred = records.filter((r) => INFERRED_GOOGLE_SCOPES.has(r.attribution.scope));

  const byScope = {};
  for (const scope of Object.values(ATTRIBUTION_SCOPE)) {
    byScope[scope] = aggregateGroup(records.filter((r) => r.attribution.scope === scope), window);
  }

  const funnel = buildFunnel(platform, deterministic, inferred, window);
  const metrics = buildCommercialMetrics(platform, deterministic, window);
  const campaignPerformance = buildCampaignPerformance(platform, records, window);
  const timeSeries = buildTimeSeries(platform, deterministic, window);
  const ledger = buildLedger(records, window);
  const observations = buildObservations({ platform, metrics, campaignPerformance, byScope });

  return {
    spec: SPEC,
    specRevision: SPEC_REVISION,
    readModel: READ_MODEL,
    readModelCompatibleWith: READ_MODEL_COMPATIBLE_WITH,
    readOnly: true,
    googleAdsMutation: false,
    tenantId,
    window,
    reportingTimeZone: { timeZone: window.timeZone, source: window.timeZoneSource },
    generatedAt: (input.now || new Date()).toISOString(),
    platform: {
      source: platform.source,
      availability: platform.availability,
      unavailableReason: platform.unavailableReason,
      accountCustomerId: platform.accountCustomerId,
      currency: platform.currency,
      observationWindow: platform.observationWindow,
      windowMatchesRequest: platform.windowMatchesRequest,
      spendCents: platform.spendCents,
      impressions: platform.impressions,
      clicks: platform.clicks,
      ctr: platform.ctr,
      cpcCents: platform.cpcCents,
      platformConversions: platform.platformConversions,
      platformConversionValueCents: platform.platformConversionValueCents,
      platformConversionsAreBusinessOutcomes: false,
      platformConversionsByConversionDate: platform.platformConversionsByConversionDate,
      platformConversionsDateBasis: DATE_BASIS.AD_INTERACTION,
      accountTimeZone: platform.accountTimeZone,
      campaignScope: platform.campaignScope,
      campaignCount: platform.campaigns.length,
      accountReconciliation: campaignPerformance.accountReconciliation,
    },
    firstParty: {
      source: MEASURE_SOURCE.PULSEFORGE_FIRST_PARTY,
      channel: GOOGLE_ADS,
      attributionBasis: 'channel_deterministic',
      capturedLeads: metrics.capturedLeads.value,
      qualified: stageCounts(deterministic, 'qualified', window).count,
      quoted: stageCounts(deterministic, 'quoted', window).count,
      booked: metrics.bookedCustomers.value,
      completed: stageCounts(deterministic, 'completed', window).count,
      paid: stageCounts(deterministic, 'paid', window).count,
      bookedRevenueCents: metrics.bookedRevenueCents,
      completedRevenueCents: metrics.completedRevenueCents,
      collectedRevenueCents: metrics.collectedRevenueCents,
      inferred: byScope[ATTRIBUTION_SCOPE.CHANNEL_INFERRED].subjects + byScope[ATTRIBUTION_SCOPE.CAMPAIGN_INFERRED].subjects,
    },
    byScope,
    byAttributionClass: Object.fromEntries(Object.values(ATTRIBUTION_CLASS).map((cls) => [
      cls, aggregateGroup(records.filter((r) => r.attribution.attributionClass === cls), window),
    ])),
    funnel,
    metrics,
    campaignPerformance,
    timeSeries,
    ledger,
    observations,
    records,
    integrity: {
      ...integrity,
      platformConversionsSubstitutedForOutcomes: false,
      outcomesSubstitutedForPlatformConversions: false,
      proportionalCampaignAllocation: false,
      revenueDedupedBy: 'revenue_jobs.id (revenue_outcomes unique per job) and revenue_payments.id',
      subjectIdentity: 'prospect_id → customer_id → opportunity_id',
      dateSemantics: summarizeDateSemantics(records),
      customerProspectLinksAmbiguous: ctx.customerLinks.ambiguous.size,
    },
  };
}

// ---------------------------------------------------------------------------
// loader (READ ONLY, tenant-scoped)

const QUERIES = Object.freeze({
  walkthroughs: `SELECT id, client_id, payload, created_at
                   FROM agent_actions
                  WHERE client_id = $1 AND action_type = 'walkthrough_request'
                  ORDER BY created_at ASC
                  LIMIT $2`,
  opportunities: `SELECT id, client_id, prospect_id, customer_id, stage, source, attribution_status,
                         attribution_metadata, estimated_value_cents, closed_at, created_at, updated_at
                    FROM opportunities
                   WHERE client_id = $1 AND archived_at IS NULL
                   ORDER BY created_at ASC
                   LIMIT $2`,
  jobs: `SELECT id, client_id, opportunity_id, customer_id, status, quoted_amount_cents, final_amount_cents,
                scheduled_start, actual_end, created_at, updated_at
           FROM revenue_jobs
          WHERE client_id = $1
          ORDER BY created_at ASC
          LIMIT $2`,
  payments: `SELECT id, client_id, job_id, provider, external_payment_id, status, amount_cents, refunded_amount_cents, received_at, created_at
               FROM revenue_payments
              WHERE client_id = $1
              ORDER BY created_at ASC
              LIMIT $2`,
  outcomes: `SELECT id, client_id, customer_id, prospect_id, opportunity_id, job_id, payment_id, lead_source,
                    attribution_status, outcome_status, booked_revenue_cents, delivered_revenue_cents,
                    collected_revenue_cents, refunded_revenue_cents, occurred_at, created_at, updated_at
               FROM revenue_outcomes
              WHERE client_id = $1
              ORDER BY occurred_at ASC
              LIMIT $2`,
  stageEvents: `SELECT event_id, client_id, entity_id, event_type, occurred_at
                  FROM revenue_events
                 WHERE client_id = $1 AND entity_type = 'opportunity'
                   AND event_type IN ('opportunity_qualified','opportunity_quoted','opportunity_booked','opportunity_won')
                 ORDER BY occurred_at ASC
                 LIMIT $2`,
  receipts: `SELECT id, client_id, receipt_json, preview_json, confirmed_at
               FROM operator_outcome_receipts
              WHERE client_id = $1 AND status = 'confirmed'
              ORDER BY confirmed_at ASC
              LIMIT $2`,
  customers: `SELECT id, client_id, display_name
                FROM customers
               WHERE client_id = $1
               LIMIT $2`,
  prospects: `SELECT id, client_id, first_name, last_name
                FROM prospects
               WHERE client_id = $1 AND id = ANY($2::uuid[])`,
});

/** PENNY-GADS-008: the tenant's own row, keyed by its id (clients has no client_id). */
const TENANT_TIME_ZONE_SQL = `SELECT timezone FROM clients WHERE id = $1`;
const TENANT_TIME_ZONE_COLUMN_SQL = `SELECT 1 AS present FROM information_schema.columns
  WHERE table_schema = 'public' AND table_name = 'clients' AND column_name = 'timezone'`;

/**
 * The tenant's configured time zone (fallback reporting zone), in its own
 * READ ONLY transaction. Returns { timeZone, availability }; never throws for
 * an absent column.
 */
async function loadTenantTimeZone({ pool, tenantId } = {}) {
  const id = Number(tenantId);
  if (!Number.isSafeInteger(id) || id <= 0) throw Object.assign(new Error('A valid tenantId is required'), { code: 'TENANT_REQUIRED' });
  if (!pool || typeof pool.connect !== 'function') {
    throw Object.assign(new Error('Database pool is unavailable'), { code: 'POOL_UNAVAILABLE' });
  }
  const client = await pool.connect();
  try {
    await client.query('BEGIN TRANSACTION READ ONLY');
    const column = await client.query(TENANT_TIME_ZONE_COLUMN_SQL);
    let timeZone = null;
    if (column.rows.length) {
      const row = (await client.query(TENANT_TIME_ZONE_SQL, [id])).rows[0];
      timeZone = row && row.timezone ? String(row.timezone) : null;
    }
    await client.query('COMMIT');
    return { timeZone, availability: column.rows.length ? 'AVAILABLE' : 'COLUMN_ABSENT' };
  } catch (err) {
    try { await client.query('ROLLBACK'); } catch (_) { /* ignore */ }
    throw err;
  } finally {
    client.release();
  }
}

const OPTIONAL_TABLES = Object.freeze({
  receipts: 'operator_outcome_receipts',
  stageEvents: 'revenue_events',
});

/**
 * Load the first-party bundle in one READ ONLY transaction. Every statement
 * is tenant-scoped by client_id; no statement writes.
 */
async function loadFirstPartyAcquisitionBundle({ pool, tenantId, limit = DEFAULT_ROW_LIMIT } = {}) {
  const id = Number(tenantId);
  if (!Number.isSafeInteger(id) || id <= 0) throw Object.assign(new Error('A valid tenantId is required'), { code: 'TENANT_REQUIRED' });
  if (!pool || typeof pool.connect !== 'function') {
    throw Object.assign(new Error('Database pool is unavailable'), { code: 'POOL_UNAVAILABLE' });
  }
  const client = await pool.connect();
  const availability = {};
  try {
    await client.query('BEGIN TRANSACTION READ ONLY');
    const present = await client.query(
      `SELECT to_regclass('public.operator_outcome_receipts') IS NOT NULL AS receipts,
              to_regclass('public.revenue_events') IS NOT NULL AS "stageEvents"`
    );
    const presentRow = present.rows[0] || {};
    const bundle = {};
    for (const name of ['walkthroughs', 'opportunities', 'jobs', 'payments', 'outcomes', 'stageEvents', 'receipts', 'customers']) {
      if (OPTIONAL_TABLES[name] && !presentRow[name]) {
        bundle[name] = [];
        availability[name] = 'TABLE_ABSENT';
        continue;
      }
      const result = await client.query(QUERIES[name], [id, limit]);
      bundle[name] = result.rows || [];
      availability[name] = bundle[name].length >= limit ? 'TRUNCATED' : 'AVAILABLE';
    }
    const prospectIds = [...new Set([
      ...bundle.walkthroughs.map((w) => asText(w.payload?.prospect_id)),
      ...bundle.opportunities.map((o) => asText(o.prospect_id)),
      ...bundle.outcomes.map((o) => asText(o.prospect_id)),
    ].filter((v) => /^[0-9a-f-]{36}$/i.test(v)))];
    bundle.prospects = prospectIds.length
      ? (await client.query(QUERIES.prospects, [id, prospectIds])).rows || []
      : [];
    availability.prospects = 'AVAILABLE';
    await client.query('COMMIT');
    return { bundle, availability };
  } catch (err) {
    try { await client.query('ROLLBACK'); } catch (_) { /* ignore */ }
    throw err;
  } finally {
    client.release();
  }
}

module.exports = {
  SPEC,
  SPEC_REVISION,
  READ_MODEL,
  READ_MODEL_COMPATIBLE_WITH,
  ATTRIBUTION_CLASS,
  CAMPAIGN_VERIFICATION,
  DATE_SEMANTICS,
  DATE_BASIS,
  TIME_ZONE_SOURCE,
  RECONCILIATION_STATUS,
  dayOf,
  inWindow,
  operatorDateSemantics,
  storedDateSemantics,
  resolveReportingTimeZone,
  attributionClassOf,
  buildPlatformScopes,
  MEASURE_SOURCE,
  ATTRIBUTION_SCOPE,
  STAGE_EVIDENCE,
  LIFECYCLE_STAGES,
  PLATFORM_STAGES,
  RATIO_STATUS,
  MONEY_STATUS,
  QUERIES,
  ratio,
  resolveWindow,
  classifyScope,
  buildFirstPartyAcquisitionReadModel,
  loadFirstPartyAcquisitionBundle,
  loadTenantTimeZone,
  TENANT_TIME_ZONE_SQL,
};
