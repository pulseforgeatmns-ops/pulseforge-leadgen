'use strict';

/**
 * SPEC-PENNY-GADS-009 (PR 1) — Diagnostic evidence contract.
 *
 * Pure vocabulary and helpers shared by the read-only diagnostic evidence
 * collectors. No I/O. Nothing here grants authority: a result only says what
 * was or was not observed, how complete and fresh it is, and where it came from.
 *
 * Core rule: missing evidence is never health. `canAssertNoProblem` is the one
 * place that decides whether "no problem observed" may be stated, and a
 * successful query alone never establishes that a field was observed.
 */

const crypto = require('crypto');

const CONTRACT = 'penny_diagnostic_evidence_v1';
const SPEC = 'SPEC-PENNY-GADS-009';

/** Availability of a source, or of one field inside it. */
const STATE = Object.freeze({
  AVAILABLE: 'available', // read succeeded within the freshness bound
  UNAVAILABLE: 'unavailable', // read failed, or the provider never returned the field
  FORBIDDEN: 'forbidden', // the existing credential's scope does not permit it
  UNSUPPORTED: 'unsupported', // the provider API does not expose it
  STALE: 'stale', // read succeeded but is older than the freshness bound
});

const EVIDENCE_CLASS = Object.freeze({
  OBSERVED: 'OBSERVED',
  OPERATOR_ASSERTED: 'OPERATOR_ASSERTED',
});

const HOUR = 60 * 60 * 1000;
const DAY = 24 * HOUR;

/** Default freshness bounds by source kind (ms). Configurable per call. */
const FRESHNESS_BOUND_MS = Object.freeze({
  STATE: 6 * HOUR,
  METRICS: 6 * HOUR,
  HISTORY: DAY,
  OPERATOR: 7 * DAY,
});

// When several fields fail differently, the most informative failure leads.
const FAILURE_PRIORITY = Object.freeze([
  STATE.FORBIDDEN,
  STATE.UNSUPPORTED,
  STATE.STALE,
  STATE.UNAVAILABLE,
]);

/**
 * What a field's absence from a returned row means. Google Ads responses use
 * protobuf JSON, which omits default-valued scalars (0, false, empty repeated),
 * and omits unset optional values. Omission is therefore ambiguous unless the
 * kind says how to read it.
 */
const FIELD_KIND = Object.freeze({
  ID: 'id', // must be returned; omission means "not returned"
  TEXT: 'text', // omitted => not returned (null), never ''
  ENUM: 'enum', // omitted => UNSPECIFIED/unknown (null), never a status
  NULLABLE: 'nullable', // optional number (shares, quality score); omitted => unknown, NEVER zero
  MICROS: 'micros', // optional money; omitted => unknown, NEVER zero
  TIMESTAMP: 'timestamp', // omitted => not returned
  COUNTER: 'counter', // metric counter in a returned row; omitted => 0 by protobuf default
  BOOL: 'bool', // omitted => false by protobuf default
  REPEATED: 'repeated', // omitted => [] by protobuf default; needs a companion field to mean "none"
});

const DEFAULT_ON_OMISSION = new Set([FIELD_KIND.COUNTER, FIELD_KIND.BOOL, FIELD_KIND.REPEATED]);

/** What an empty (but successful) result means for a source. */
const EMPTY_RESULT = Object.freeze({
  ENTITIES_ABSENT: 'entities_absent', // nothing exists to be healthy; NOT evidence of health
  NO_ACTIVITY_IN_WINDOW: 'no_activity_in_window', // an observed fact about activity
  NONE_IN_RETAINED_WINDOW: 'none_in_retained_window', // an observed fact, only within retention
  NOT_EVIDENCE: 'not_evidence', // proves nothing either way
});

const EMPTY_RESULT_IS_EVIDENCE = new Set([EMPTY_RESULT.NO_ACTIVITY_IN_WINDOW, EMPTY_RESULT.NONE_IN_RETAINED_WINDOW]);

/** Provider failure kinds. Kept apart so a defect or an account condition is never filed as "unsupported". */
const FAILURE_KIND = Object.freeze({
  UNSUPPORTED_FIELD: 'unsupported_field', // a selected field does not exist in this API version
  UNSUPPORTED_RESOURCE: 'unsupported_resource',
  INCOMPATIBLE_QUERY: 'incompatible_query', // fields/segments/metrics valid alone, invalid together
  QUERY_REJECTED: 'query_rejected', // any other query-level rejection (our defect)
  FORBIDDEN: 'forbidden', // credential or role scope
  DEVELOPER_TOKEN: 'developer_token',
  ACCOUNT_NOT_ENABLED: 'account_not_enabled', // operational: customer disabled or not yet enabled
  ACCOUNT_SUSPENDED: 'account_suspended', // operational
  AUTHENTICATION: 'authentication',
  RATE_LIMITED: 'rate_limited',
  PROVIDER_ERROR: 'provider_error',
  READ_FAILED: 'read_failed',
});

const OPERATIONAL_FAILURES = new Set([FAILURE_KIND.ACCOUNT_NOT_ENABLED, FAILURE_KIND.ACCOUNT_SUSPENDED]);

const UNSUPPORTED_FIELD_CODES = new Set(['UNRECOGNIZED_FIELD']);
const UNSUPPORTED_RESOURCE_CODES = new Set(['BAD_RESOURCE_TYPE_IN_FROM_CLAUSE', 'PROHIBITED_RESOURCE_TYPE_IN_FROM_CLAUSE']);
const INCOMPATIBLE_QUERY_CODES = new Set([
  'PROHIBITED_FIELD_COMBINATION_IN_SELECT_CLAUSE',
  'PROHIBITED_FIELD_COMBINATION_IN_ORDER_BY_CLAUSE',
  'PROHIBITED_RESOURCE_TYPE_IN_SELECT_CLAUSE',
  'PROHIBITED_METRIC_IN_SELECT_OR_WHERE_CLAUSE',
  'PROHIBITED_SEGMENT_IN_SELECT_OR_WHERE_CLAUSE',
  'PROHIBITED_SEGMENT_WITH_METRIC_IN_SELECT_OR_WHERE_CLAUSE',
  'CANNOT_SELECT_REMOVED_ENTITIES',
]);
const PERMISSION_CODES = new Set(['USER_PERMISSION_DENIED', 'PERMISSION_DENIED', 'CUSTOMER_NOT_ANALYTICS_ENABLED']);
const DEVELOPER_TOKEN_CODES = new Set([
  'DEVELOPER_TOKEN_PROHIBITED', 'DEVELOPER_TOKEN_NOT_APPROVED', 'DEVELOPER_TOKEN_NOT_ON_ALLOWLIST',
  'INVALID_DEVELOPER_TOKEN',
]);

const SECRET_LIKE = /\b(refresh_token|access_token|client_secret|authorization|developer[-_ ]token)[=:]\s*\S+/gi;
const TOKEN_LIKE = /\b[A-Za-z0-9_\-]{32,}\b/g;

function asText(value) {
  return value == null ? '' : String(value).trim();
}

/** Bounded, secret-free provider text safe to keep in evidence. */
function sanitizeProviderMessage(message, max = 240) {
  return asText(message).replace(SECRET_LIKE, '$1=[redacted]').replace(TOKEN_LIKE, '[redacted]').slice(0, max);
}

/** Collects `{ group, code, message }` triples from a Google Ads REST error body. */
function googleAdsErrorEntries(err) {
  const data = err && err.response && err.response.data;
  const details = data && data.error && Array.isArray(data.error.details) ? data.error.details : [];
  const entries = [];
  for (const detail of details) {
    for (const item of (detail && detail.errors) || []) {
      const ec = item.errorCode || {};
      const group = Object.keys(ec)[0] || null;
      entries.push({ group, code: group ? asText(ec[group]) : '', message: asText(item.message) });
    }
  }
  if (data && data.error && data.error.status) {
    entries.push({ group: 'status', code: asText(data.error.status), message: asText(data.error.message) });
  }
  return entries;
}

/**
 * Classify a failed read. Never throws, never reports a failure as healthy.
 * Provider codes and a sanitized message are always preserved.
 * @returns {{ state: string, kind: string, reason: string, operational: boolean,
 *   httpStatus: number|null, providerCodes: {group:string|null,code:string}[], providerMessage: string }}
 */
function classifyReadFailure(err) {
  const httpStatus = err && err.response && Number.isFinite(Number(err.response.status)) ? Number(err.response.status) : null;
  const entries = googleAdsErrorEntries(err);
  const providerCodes = entries.filter((e) => e.code).map((e) => ({ group: e.group, code: e.code }));
  const providerMessage = sanitizeProviderMessage(
    (entries.find((e) => e.message) || {}).message
    || (err && err.googleAdsAuth && err.googleAdsAuth.publicMessage)
    || (err && err.message)
  );
  const has = (set, group) => entries.some((e) => set.has(e.code) && (!group || e.group === group));
  const made = (state, kind, reason) => ({
    state, kind, reason, operational: OPERATIONAL_FAILURES.has(kind), httpStatus, providerCodes, providerMessage,
  });

  // Account conditions come first: they must never be reduced to a credential-scope failure.
  if (entries.some((e) => e.code === 'CUSTOMER_NOT_ENABLED')) {
    return made(STATE.UNAVAILABLE, FAILURE_KIND.ACCOUNT_NOT_ENABLED, 'customer_account_not_enabled_or_deactivated');
  }
  if (entries.some((e) => e.code === 'ACTION_NOT_PERMITTED_FOR_SUSPENDED_ACCOUNT')) {
    return made(STATE.UNAVAILABLE, FAILURE_KIND.ACCOUNT_SUSPENDED, 'customer_account_suspended');
  }
  if (has(DEVELOPER_TOKEN_CODES)) return made(STATE.FORBIDDEN, FAILURE_KIND.DEVELOPER_TOKEN, 'developer_token_not_permitted');
  if (has(PERMISSION_CODES) || entries.some((e) => e.group === 'authorizationError')) {
    return made(STATE.FORBIDDEN, FAILURE_KIND.FORBIDDEN, 'credential_scope_does_not_permit_read');
  }
  if (entries.some((e) => e.group === 'queryError')) {
    if (has(UNSUPPORTED_RESOURCE_CODES, 'queryError')) return made(STATE.UNSUPPORTED, FAILURE_KIND.UNSUPPORTED_RESOURCE, 'provider_api_does_not_expose_resource');
    if (has(UNSUPPORTED_FIELD_CODES, 'queryError')) return made(STATE.UNSUPPORTED, FAILURE_KIND.UNSUPPORTED_FIELD, 'provider_api_does_not_expose_field');
    if (has(INCOMPATIBLE_QUERY_CODES, 'queryError')) return made(STATE.UNAVAILABLE, FAILURE_KIND.INCOMPATIBLE_QUERY, 'incompatible_query_combination');
    return made(STATE.UNAVAILABLE, FAILURE_KIND.QUERY_REJECTED, 'query_rejected_by_provider');
  }
  if (httpStatus === 403) return made(STATE.FORBIDDEN, FAILURE_KIND.FORBIDDEN, 'credential_scope_does_not_permit_read');
  if (httpStatus === 429 || entries.some((e) => e.group === 'quotaError' || e.code === 'RESOURCE_EXHAUSTED' || e.code === 'RESOURCE_TEMPORARILY_EXHAUSTED')) {
    return made(STATE.UNAVAILABLE, FAILURE_KIND.RATE_LIMITED, 'rate_limited');
  }
  if (httpStatus === 401 || (err && err.googleAdsAuth) || entries.some((e) => e.group === 'authenticationError')) {
    const out = made(STATE.UNAVAILABLE, FAILURE_KIND.AUTHENTICATION, 'authentication_failed');
    if (err && err.googleAdsAuth && err.googleAdsAuth.kind) out.providerCodes = [{ group: 'oauth', code: String(err.googleAdsAuth.kind) }, ...out.providerCodes];
    return out;
  }
  if (httpStatus && httpStatus >= 500) return made(STATE.UNAVAILABLE, FAILURE_KIND.PROVIDER_ERROR, 'provider_error');
  return made(STATE.UNAVAILABLE, FAILURE_KIND.READ_FAILED, 'read_failed');
}

/** Field paths named in a query error, e.g. "Unrecognized field in the query: 'a.b'". */
function fieldPathsNamedInError(err) {
  const paths = new Set();
  for (const entry of googleAdsErrorEntries(err)) {
    for (const m of entry.message.matchAll(/'([a-z_]+(?:\.[a-z_]+)+)'/gi)) paths.add(m[1]);
  }
  return [...paths];
}

/**
 * Freshness is evaluated against the read time, never against "now" alone.
 * @returns {{ fresh: boolean, ageMs: number|null, boundMs: number }}
 */
function classifyFreshness({ retrievedAt, now, boundMs }) {
  const t = Date.parse(retrievedAt);
  const n = now instanceof Date ? now.getTime() : Date.parse(now);
  if (!Number.isFinite(t) || !Number.isFinite(n)) return { fresh: false, ageMs: null, boundMs };
  const ageMs = Math.max(0, n - t);
  return { fresh: ageMs <= boundMs, ageMs, boundMs };
}

function queryFingerprint(query) {
  return crypto.createHash('sha256').update(String(query).replace(/\s+/g, ' ').trim()).digest('hex').slice(0, 16);
}

/** `declared: true` marks a field the provider is known not to expose; it never decides a source's state. */
function fieldResult(state, { reason = null, evidenceClass = EVIDENCE_CLASS.OBSERVED, declared = false, kind = null, coverage = null } = {}) {
  const out = { state, reason, evidenceClass };
  if (declared) out.declared = true;
  if (kind) out.kind = kind;
  if (coverage) out.coverage = coverage;
  return out;
}

function summarizeRequested(fields) {
  const states = fields.map((f) => f.state);
  const counts = {};
  for (const s of Object.values(STATE)) counts[s] = states.filter((x) => x === s).length;
  const available = counts[STATE.AVAILABLE];
  if (!states.length) return { state: STATE.UNAVAILABLE, partial: false, counts, reason: 'no_fields_declared' };
  if (available === states.length) return { state: STATE.AVAILABLE, partial: false, counts, reason: null };
  if (available > 0) return { state: STATE.AVAILABLE, partial: true, counts, reason: 'some_fields_not_available' };
  const lead = FAILURE_PRIORITY.find((s) => counts[s] > 0) || STATE.UNAVAILABLE;
  const leading = fields.find((f) => f.state === lead);
  return { state: lead, partial: false, counts, reason: (leading && leading.reason) || null };
}

/** Roll field states up to a single source state. A mixed source stays available but is flagged `partial`. */
function summarizeFieldStates(fieldStates) {
  const all = Object.values(fieldStates);
  const base = summarizeRequested(all.filter((f) => !f.declared));
  // Permanently unsupported fields mean the source can never answer everything.
  if (all.some((f) => f.declared) && base.state === STATE.AVAILABLE) base.partial = true;
  return base;
}

/**
 * Re-evaluate freshness on a stored result. Returns a new object; an available
 * result older than its bound becomes `stale` (fields too), so a bundle that
 * is consumed later can never present old state as current.
 */
function applyFreshness(source, { now, boundMs } = {}) {
  const bound = boundMs != null ? boundMs : source.freshness && source.freshness.boundMs;
  const f = classifyFreshness({ retrievedAt: source.provenance && source.provenance.retrievedAt, now, boundMs: bound });
  const next = JSON.parse(JSON.stringify(source));
  next.freshness = { retrievedAt: source.provenance && source.provenance.retrievedAt || null, ageMs: f.ageMs, boundMs: bound, fresh: f.fresh };
  if (!f.fresh && (next.state === STATE.AVAILABLE)) {
    next.state = STATE.STALE;
    next.reason = 'older_than_freshness_bound';
    for (const key of Object.keys(next.fields || {})) {
      if (next.fields[key].state === STATE.AVAILABLE) {
        next.fields[key] = { ...next.fields[key], state: STATE.STALE, reason: 'older_than_freshness_bound' };
      }
    }
  }
  return next;
}

/**
 * The only sanctioned way to say "no problem was observed".
 *
 * A successful query is not enough. Every named field must be AVAILABLE, the
 * source must be able to report problems at all, the result must not be
 * truncated, there must be entities to observe (or an empty result that is
 * itself evidence), and the field must have been returned for every row unless
 * its kind documents a protobuf default (counter, bool, repeated). A repeated
 * field meaning "none" additionally needs its companion status returned.
 */
function canAssertNoProblem(bundle, sourceId, fieldNames) {
  const source = bundle && bundle.sources && bundle.sources[sourceId];
  if (!source) return { allowed: false, reason: 'source_not_collected' };
  if (source.state !== STATE.AVAILABLE) return { allowed: false, reason: `source_${source.state}` };
  const names = Array.isArray(fieldNames) && fieldNames.length ? fieldNames : null;
  if (!names) return { allowed: false, reason: 'fields_must_be_named' };
  if (source.truncated) return { allowed: false, reason: 'source_truncated' };
  if (source.silentOnProblems) return { allowed: false, reason: 'source_cannot_report_problems' };
  if (source.windowCoverage && source.windowCoverage.complete === false) return { allowed: false, reason: 'window_coverage_incomplete' };
  if (!source.rowCount && !EMPTY_RESULT_IS_EVIDENCE.has(source.emptyResultMeaning)) {
    return { allowed: false, reason: 'empty_result_is_not_evidence_of_health' };
  }
  for (const name of names) {
    const field = source.fields && source.fields[name];
    if (!field) return { allowed: false, reason: `field_not_declared:${name}` };
    if (field.state !== STATE.AVAILABLE) return { allowed: false, reason: `field_${field.state}:${name}` };
    if (field.declared) return { allowed: false, reason: `field_unsupported:${name}` };
    if (source.rowCount) {
      const cov = field.coverage || { rows: source.rowCount, returned: 0, complete: false };
      if (!DEFAULT_ON_OMISSION.has(field.kind) && !cov.complete) return { allowed: false, reason: `field_not_returned_for_every_row:${name}` };
      if (field.kind === FIELD_KIND.REPEATED) {
        const companion = source.fields[field.companion];
        const ccov = companion && companion.coverage;
        if (!companion || companion.state !== STATE.AVAILABLE || !ccov || !ccov.complete) {
          return { allowed: false, reason: `repeated_field_needs_returned_companion:${name}` };
        }
      }
    }
  }
  return { allowed: true, reason: null };
}

/**
 * History needed for both baseline methods (spec section 5), for a recent window of `windowDays`.
 *  - Weekday alignment shifts a period by whole weeks: shift = 7 * ceil(windowDays / 7), so a
 *    comparison period never overlaps the window and keeps its weekday mix.
 *  - Prior equivalent period: one shift back.
 *  - Eight-week trailing median: eight equal-length sub-periods, each a further shift back.
 * Days needed back from the end of the window = windowDays + shifts * shift.
 */
function requiredHistoryDays(windowDays, { subPeriods = 8 } = {}) {
  const L = Math.max(1, Math.floor(Number(windowDays) || 0));
  const shift = 7 * Math.ceil(L / 7);
  return {
    windowDays: L,
    shiftDays: shift,
    priorPeriod: L + shift,
    trailingMedian: L + subPeriods * shift,
    requiredDays: L + subPeriods * shift,
    subPeriods,
  };
}

module.exports = {
  CONTRACT,
  SPEC,
  STATE,
  EVIDENCE_CLASS,
  FRESHNESS_BOUND_MS,
  FIELD_KIND,
  DEFAULT_ON_OMISSION,
  EMPTY_RESULT,
  EMPTY_RESULT_IS_EVIDENCE,
  FAILURE_KIND,
  OPERATIONAL_FAILURES,
  classifyReadFailure,
  sanitizeProviderMessage,
  fieldPathsNamedInError,
  classifyFreshness,
  queryFingerprint,
  fieldResult,
  summarizeFieldStates,
  applyFreshness,
  canAssertNoProblem,
  requiredHistoryDays,
};
