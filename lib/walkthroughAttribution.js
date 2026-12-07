/**
 * Anchor walkthrough first-party attribution — sanitize, merge, normalize.
 * sourceKind is always FIRST_PARTY_ATTRIBUTION (never PLATFORM_API).
 */

const SOURCE_KIND = 'FIRST_PARTY_ATTRIBUTION';

const ATTRIBUTION_FIELD_KEYS = Object.freeze([
  'campaign_id',
  'ad_group_id',
  'ad_id',
  'ad_account_id',
  'gclid',
  'gbraid',
  'wbraid',
  'oppref',
  'opref',
  'utm_source',
  'utm_medium',
  'utm_campaign',
  'utm_content',
  'utm_term',
  'landing_page_url',
  'referrer',
  // PENNY-GADS-008: which URL parameter carried the campaign id, and when the
  // visitor first landed (client clock; never trusted over the server clock).
  'campaign_id_param',
  'campaign_id_conflict',
  'landed_at',
]);

/**
 * PENNY-GADS-008 — URL parameters accepted as the Google campaign id, in
 * precedence order. `campaign_id` is the documented final-URL-suffix key
 * (`campaign_id={campaignid}`); `campaignid` is the bare ValueTrack name;
 * `gad_campaignid` is accepted if Google auto-tagging appends it.
 */
const CAMPAIGN_ID_PARAMS = Object.freeze(['campaign_id', 'campaignid', 'gad_campaignid']);

/** Identifier fields: accepted only as strings, never numbers (no coercion). */
const ID_FIELD_KEYS = Object.freeze(['campaign_id', 'ad_group_id', 'ad_id', 'ad_account_id']);

// Same shape the read model accepts (5–20 digits); no leading zero, never coerced to a number.
const GOOGLE_CAMPAIGN_ID = /^[1-9][0-9]{4,19}$/;

/** Allowed future clock skew for a client-reported landing time. */
const LANDED_AT_MAX_FUTURE_SKEW_MS = 5 * 60 * 1000;
/** A landing time older than this (relative to submission) is ignored. */
const LANDED_AT_MAX_AGE_MS = 90 * 24 * 60 * 60 * 1000;

const ATTRIBUTION_SCOPE = Object.freeze({
  DETERMINISTIC_CAMPAIGN: 'deterministic_campaign',
  DETERMINISTIC_CHANNEL: 'deterministic_channel',
  INFERRED: 'inferred',
  UNKNOWN: 'unknown',
});

const MAX_LENGTHS = Object.freeze({
  campaign_id: 128,
  ad_group_id: 128,
  ad_id: 128,
  ad_account_id: 128,
  gclid: 256,
  gbraid: 256,
  wbraid: 256,
  oppref: 256,
  opref: 256,
  utm_source: 128,
  utm_medium: 128,
  utm_campaign: 256,
  utm_content: 256,
  utm_term: 256,
  landing_page_url: 2048,
  referrer: 2048,
  campaign_id_param: 32,
  campaign_id_conflict: 8,
  landed_at: 40,
});

const SEARCH_ENGINE_HOSTS = /(?:^|\.)((?:google|bing|yahoo|duckduckgo)\.[a-z.]+)$/i;

function cleanAttributionString(value, max) {
  if (value == null) return '';
  if (typeof value === 'object') return '';
  const text = String(value).replace(/[\0-\x08\x0B\x0C\x0E-\x1F\x7F]/g, '').trim();
  if (!text) return '';
  return text.slice(0, max);
}

function sanitizeAttributionFields(input) {
  if (input == null || typeof input !== 'object' || Array.isArray(input)) {
    return null;
  }
  const out = {};
  for (const key of ATTRIBUTION_FIELD_KEYS) {
    // Identifiers must arrive as strings: a JSON number may already have lost
    // precision (Google ids can exceed 2^53), so it is dropped, not coerced.
    if (ID_FIELD_KEYS.includes(key) && input[key] != null && typeof input[key] !== 'string') continue;
    const cleaned = cleanAttributionString(input[key], MAX_LENGTHS[key]);
    if (cleaned) out[key] = cleaned;
  }
  if (out.campaign_id_param && !CAMPAIGN_ID_PARAMS.includes(out.campaign_id_param)) delete out.campaign_id_param;
  if (out.campaign_id_param && !out.campaign_id) delete out.campaign_id_param;
  if (out.campaign_id_conflict && (out.campaign_id_conflict !== 'true' || !out.campaign_id)) delete out.campaign_id_conflict;
  if (out.landed_at && Number.isNaN(Date.parse(out.landed_at))) delete out.landed_at;
  return Object.keys(out).length ? out : null;
}

/**
 * PENNY-GADS-008 paid-acquisition evidence (mirrored in the Anchor site JS).
 * Paid = an ad-platform click identifier, or an explicit paid medium. A UTM
 * source or campaign name alone, a non-paid medium (email, organic, referral,
 * social) and a bare campaign/ad id are NOT paid evidence.
 */
const PAID_MEDIUM = /^(cpc|ppc|cpm|cpv|paid|paidsearch|paid_search|paid-search|paidsocial|paid_social|paid-social|display)$/;

function hasPaidMedium(raw) {
  return PAID_MEDIUM.test(normalizeUtmMedium(raw && raw.utm_medium));
}

function hasPaidAttributionSignals(raw) {
  if (!raw || typeof raw !== 'object') return false;
  return Boolean(raw.gclid || raw.gbraid || raw.wbraid || raw.oppref || raw.opref || hasPaidMedium(raw));
}

const NON_QUERY_KEYS = new Set(['landing_page_url', 'referrer', 'campaign_id_param', 'campaign_id_conflict', 'landed_at']);

function parseQueryAttribution(search = '') {
  const query = search.startsWith('?') ? search.slice(1) : String(search || '');
  if (!query) return null;
  const params = new URLSearchParams(query);
  const raw = {};
  for (const key of ATTRIBUTION_FIELD_KEYS) {
    if (NON_QUERY_KEYS.has(key) || key === 'campaign_id') continue;
    if (!params.has(key)) continue;
    raw[key] = params.get(key);
  }
  // Every substituted alias is read: the first (by precedence) is the claim,
  // and aliases that disagree mark the claim as conflicting (never resolved
  // by guessing which one is right).
  const claims = [];
  for (const param of CAMPAIGN_ID_PARAMS) {
    const value = params.get(param);
    if (value != null && String(value).trim() && !/^\{.*\}$/.test(String(value).trim())) {
      claims.push({ param, value: String(value).trim() });
    }
  }
  if (claims.length) {
    raw.campaign_id = claims[0].value;
    raw.campaign_id_param = claims[0].param;
    if (new Set(claims.map((c) => c.value)).size > 1) raw.campaign_id_conflict = 'true';
  }
  return sanitizeAttributionFields(raw);
}

function mergeSessionAttribution(existing, incoming) {
  const existingSan = sanitizeAttributionFields(existing);
  const incomingSan = sanitizeAttributionFields(incoming);

  if (!existingSan) {
    return incomingSan;
  }
  if (!incomingSan) {
    return existingSan;
  }

  const existingPaid = hasPaidAttributionSignals(existingSan);
  const incomingPaid = hasPaidAttributionSignals(incomingSan);

  if (existingPaid) {
    // PENNY-GADS-008: the first paid touch is kept whole. Fields from a later
    // click are never mixed into it (a later campaign id must not attach to
    // an earlier click id).
    return existingSan;
  }
  // Every stored touch is one coherent visit: a paid touch replaces an earlier
  // non-paid one whole; otherwise the first visit is kept whole.
  if (incomingPaid) return incomingSan;
  return existingSan;
}

function hostFromUrl(value) {
  try {
    return new URL(value).hostname.toLowerCase();
  } catch (_) {
    return '';
  }
}

function isSearchReferrer(referrer) {
  const host = hostFromUrl(referrer);
  return host ? SEARCH_ENGINE_HOSTS.test(host) : false;
}

function normalizeUtmSource(value) {
  return cleanAttributionString(value, MAX_LENGTHS.utm_source).toLowerCase();
}

function normalizeUtmMedium(value) {
  return cleanAttributionString(value, MAX_LENGTHS.utm_medium).toLowerCase();
}

function classifyLeadSource(raw) {
  const utmSource = normalizeUtmSource(raw.utm_source);
  const utmMedium = normalizeUtmMedium(raw.utm_medium);

  if (raw.gclid || raw.gbraid || raw.wbraid) {
    return { lead_source: 'google_ads', attribution_status: 'deterministic' };
  }
  if (raw.oppref || raw.opref) {
    return { lead_source: 'chatgpt_ads', attribution_status: 'deterministic' };
  }
  // A source alone is not paid evidence (ChatGPT tags organic answer links
  // utm_source=chatgpt.com); a paid medium is required.
  if (/^(openai|chatgpt)(\.com)?$/.test(utmSource) && hasPaidMedium(raw)) {
    return { lead_source: 'chatgpt_ads', attribution_status: 'deterministic' };
  }
  if (utmSource === 'google' && hasPaidMedium(raw)) {
    return { lead_source: 'google_ads', attribution_status: 'deterministic' };
  }
  if (utmSource === 'yelp') {
    return { lead_source: 'yelp', attribution_status: 'deterministic' };
  }
  if (/^(openai|chatgpt)(\.com)?$/.test(utmSource)) {
    return { lead_source: 'referral', attribution_status: 'inferred' };
  }
  if (utmMedium === 'organic' || (isSearchReferrer(raw.referrer) && !hasPaidAttributionSignals(raw))) {
    return { lead_source: 'organic_search', attribution_status: 'inferred' };
  }
  if (raw.referrer && !isSearchReferrer(raw.referrer)) {
    const landingHost = hostFromUrl(raw.landing_page_url);
    const refHost = hostFromUrl(raw.referrer);
    if (refHost && refHost !== landingHost) {
      return { lead_source: 'referral', attribution_status: 'inferred' };
    }
  }
  if (utmSource && !['google', 'yelp', 'openai', 'chatgpt'].includes(utmSource)) {
    return { lead_source: 'unknown', attribution_status: 'inferred' };
  }
  if (
    raw.campaign_id
    || raw.ad_group_id
    || raw.ad_id
    || raw.ad_account_id
    || raw.utm_campaign
    || raw.utm_content
    || raw.utm_term
  ) {
    return { lead_source: 'unknown', attribution_status: 'inferred' };
  }
  if (raw.landing_page_url || raw.referrer) {
    return { lead_source: 'direct', attribution_status: 'unattributed' };
  }
  return { lead_source: 'unknown', attribution_status: 'unattributed' };
}

function clickIdType(raw) {
  if (raw.gclid) return 'gclid';
  if (raw.gbraid) return 'gbraid';
  if (raw.wbraid) return 'wbraid';
  return null;
}

/**
 * PENNY-GADS-008 — attribution scope + confidence for a classified record.
 * A campaign name (utm_campaign) never establishes campaign-level attribution;
 * only a stored numeric Google campaign id on a deterministic Google touch does.
 */
function classifyAttributionScope(raw, classified) {
  const campaignId = raw.campaign_id || '';
  const conflicting = raw.campaign_id_conflict === 'true';
  const campaignIdValid = GOOGLE_CAMPAIGN_ID.test(campaignId) && !conflicting;
  let scope = ATTRIBUTION_SCOPE.UNKNOWN;
  let confidence = 'none';
  let campaignEvidence = 'none';
  if (classified.attribution_status === 'deterministic') {
    if (classified.lead_source === 'google_ads' && campaignIdValid) {
      scope = ATTRIBUTION_SCOPE.DETERMINISTIC_CAMPAIGN;
      confidence = clickIdType(raw) ? 'high' : 'medium';
      campaignEvidence = 'stored_google_campaign_id';
    } else {
      scope = ATTRIBUTION_SCOPE.DETERMINISTIC_CHANNEL;
      confidence = clickIdType(raw) ? 'high' : 'medium';
      if (conflicting) campaignEvidence = 'conflicting_campaign_id_aliases';
      else if (campaignId && !campaignIdValid) campaignEvidence = 'campaign_id_not_a_google_campaign_id';
      else if (raw.utm_campaign) campaignEvidence = 'campaign_name_only_not_deterministic';
    }
  } else if (classified.attribution_status === 'inferred') {
    scope = ATTRIBUTION_SCOPE.INFERRED;
    confidence = 'low';
  }
  return {
    attribution_scope: scope,
    attribution_confidence: confidence,
    campaign_id: scope === ATTRIBUTION_SCOPE.DETERMINISTIC_CAMPAIGN ? campaignId : null,
    campaign_id_valid: campaignId ? campaignIdValid : null,
    campaign_evidence: campaignEvidence,
    // Capture records a CLAIM only. Corroboration against the linked Google
    // Ads account happens in the Penny read model, never at capture.
    campaign_verification: campaignId ? 'captured_claim_unverified' : 'none',
    click_id_type: clickIdType(raw),
  };
}

/** Acquisition time: the client landing time when plausible, else the server observation. */
function resolveAcquiredAt(raw, observedAt) {
  const observedMs = Date.parse(observedAt);
  const landedMs = raw.landed_at ? Date.parse(raw.landed_at) : NaN;
  if (Number.isFinite(landedMs) && Number.isFinite(observedMs)
    && landedMs <= observedMs + LANDED_AT_MAX_FUTURE_SKEW_MS
    && observedMs - landedMs <= LANDED_AT_MAX_AGE_MS) {
    return { acquired_at: new Date(Math.min(landedMs, observedMs)).toISOString(), acquired_at_basis: 'client_landing_time' };
  }
  return {
    acquired_at: observedAt,
    acquired_at_basis: raw.landed_at ? 'server_submission_time_client_landing_rejected' : 'server_submission_time',
  };
}

function normalizeWalkthroughAttribution(rawInput, options = {}) {
  const raw = sanitizeAttributionFields(rawInput);
  if (!raw) return null;

  if (options.serverReferer) {
    const serverReferer = cleanAttributionString(options.serverReferer, MAX_LENGTHS.referrer);
    if (serverReferer) raw.referrer = serverReferer;
  }

  const observedAt = options.observedAt instanceof Date
    ? options.observedAt.toISOString()
    : String(options.observedAt || new Date().toISOString());

  const classified = classifyLeadSource(raw);
  const scope = classifyAttributionScope(raw, classified);
  const acquired = resolveAcquiredAt(raw, observedAt);

  return {
    raw,
    normalized: {
      lead_source: classified.lead_source,
      attribution_status: classified.attribution_status,
      captured_at: observedAt,
      ...scope,
      ...acquired,
      touch_role: 'original_acquisition',
    },
    provenance: {
      sourceKind: SOURCE_KIND,
      clientSubmitted: true,
      readOnly: true,
      observedAt,
    },
  };
}

function buildAttributionRecord(rawInput, options = {}) {
  const record = normalizeWalkthroughAttribution(rawInput, options);
  if (!record) return null;
  if (record.provenance.sourceKind !== SOURCE_KIND) {
    throw new Error('Attribution provenance must remain first-party');
  }
  return record;
}

module.exports = {
  SOURCE_KIND,
  ATTRIBUTION_FIELD_KEYS,
  CAMPAIGN_ID_PARAMS,
  ID_FIELD_KEYS,
  GOOGLE_CAMPAIGN_ID,
  ATTRIBUTION_SCOPE,
  classifyAttributionScope,
  resolveAcquiredAt,
  MAX_LENGTHS,
  cleanAttributionString,
  sanitizeAttributionFields,
  hasPaidAttributionSignals,
  parseQueryAttribution,
  mergeSessionAttribution,
  classifyLeadSource,
  normalizeWalkthroughAttribution,
  buildAttributionRecord,
};
