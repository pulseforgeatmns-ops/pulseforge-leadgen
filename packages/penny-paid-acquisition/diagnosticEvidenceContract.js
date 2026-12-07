'use strict';

/**
 * SPEC-PENNY-GADS-009 (PR 1) — Diagnostic evidence contract.
 *
 * Pure vocabulary and helpers shared by the read-only diagnostic evidence
 * collectors. No I/O. Nothing here grants authority: a result only says what
 * was or was not observed, how fresh it is and where it came from.
 *
 * Core rule: missing evidence is never health. `canAssertNoProblem` is the one
 * place that decides whether "no problem observed" may be stated.
 */

const crypto = require('crypto');

const CONTRACT = 'penny_diagnostic_evidence_v1';
const SPEC = 'SPEC-PENNY-GADS-009';

/** Availability of a source, or of one field inside it. */
const STATE = Object.freeze({
  AVAILABLE: 'available', // read succeeded within the freshness bound
  UNAVAILABLE: 'unavailable', // read failed, or returned nothing it should have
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
  STATE: 6 * HOUR, // serving, approval, billing, configuration state
  METRICS: 6 * HOUR, // windowed performance metrics
  HISTORY: DAY, // change history
  OPERATOR: 7 * DAY, // an operator's own statement about something off-platform
});

// When several fields fail differently, the most informative failure leads.
const FAILURE_PRIORITY = Object.freeze([
  STATE.FORBIDDEN,
  STATE.UNSUPPORTED,
  STATE.STALE,
  STATE.UNAVAILABLE,
]);

const UNSUPPORTED_QUERY_ERRORS = new Set([
  'UNRECOGNIZED_FIELD',
  'PROHIBITED_FIELD_COMBINATION_IN_SELECT_CLAUSE',
  'PROHIBITED_RESOURCE_TYPE_IN_SELECT_CLAUSE',
  'PROHIBITED_RESOURCE_TYPE_IN_FROM_CLAUSE',
  'BAD_RESOURCE_TYPE_IN_FROM_CLAUSE',
  'PROHIBITED_METRIC_IN_SELECT_OR_WHERE_CLAUSE',
  'PROHIBITED_SEGMENT_IN_SELECT_OR_WHERE_CLAUSE',
  'CANNOT_SELECT_REMOVED_ENTITIES',
]);

const FORBIDDEN_AUTH_ERRORS = new Set([
  'USER_PERMISSION_DENIED',
  'CUSTOMER_NOT_ENABLED',
  'ACTION_NOT_PERMITTED_FOR_SUSPENDED_ACCOUNT',
  'DEVELOPER_TOKEN_PROHIBITED',
  'PERMISSION_DENIED',
]);

function asText(value) {
  return value == null ? '' : String(value).trim();
}

/** Collects `{ code, message }` pairs from a Google Ads REST error body. */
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
 * @returns {{ state: string, reason: string, status: number|null, codes: string[] }}
 */
function classifyReadFailure(err) {
  const status = err && err.response && Number.isFinite(Number(err.response.status))
    ? Number(err.response.status) : null;
  const entries = googleAdsErrorEntries(err);
  const codes = entries.map((e) => e.code).filter(Boolean);

  if (entries.some((e) => FORBIDDEN_AUTH_ERRORS.has(e.code) || e.group === 'authorizationError')
    || status === 403
    || codes.includes('PERMISSION_DENIED')) {
    return { state: STATE.FORBIDDEN, reason: 'credential_scope_does_not_permit_read', status, codes };
  }
  if (entries.some((e) => e.group === 'queryError' && UNSUPPORTED_QUERY_ERRORS.has(e.code))) {
    return { state: STATE.UNSUPPORTED, reason: 'provider_api_does_not_expose_field_or_resource', status, codes };
  }
  if (status === 429 || codes.includes('RESOURCE_EXHAUSTED') || codes.includes('RESOURCE_TEMPORARILY_EXHAUSTED')) {
    return { state: STATE.UNAVAILABLE, reason: 'rate_limited', status, codes };
  }
  if (status === 401 || (err && err.googleAdsAuth)) {
    return { state: STATE.UNAVAILABLE, reason: 'authentication_failed', status, codes };
  }
  if (status && status >= 500) {
    return { state: STATE.UNAVAILABLE, reason: 'provider_error', status, codes };
  }
  return { state: STATE.UNAVAILABLE, reason: 'read_failed', status, codes };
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
function fieldResult(state, { reason = null, evidenceClass = EVIDENCE_CLASS.OBSERVED, declared = false } = {}) {
  return declared ? { state, reason, evidenceClass, declared: true } : { state, reason, evidenceClass };
}

/** Roll field states up to a single source state. A mixed source stays available but is flagged `partial`. */
function summarizeFieldStates(fieldStates) {
  const all = Object.values(fieldStates);
  const requested = all.filter((f) => !f.declared);
  const hasDeclaredGap = all.some((f) => f.declared);
  const base = summarizeRequested(requested);
  // Permanently unsupported fields mean the source can never answer everything.
  if (hasDeclaredGap && base.state === STATE.AVAILABLE) base.partial = true;
  return base;
}

function summarizeRequested(fields) {
  const fieldStates = fields;
  const states = fieldStates.map((f) => f.state);
  const counts = {};
  for (const s of Object.values(STATE)) counts[s] = states.filter((x) => x === s).length;
  const available = counts[STATE.AVAILABLE];
  if (!states.length) return { state: STATE.UNAVAILABLE, partial: false, counts, reason: 'no_fields_declared' };
  if (available === states.length) return { state: STATE.AVAILABLE, partial: false, counts, reason: null };
  if (available > 0) return { state: STATE.AVAILABLE, partial: true, counts, reason: 'some_fields_not_available' };
  const lead = FAILURE_PRIORITY.find((s) => counts[s] > 0) || STATE.UNAVAILABLE;
  const leading = fieldStates.find((f) => f.state === lead);
  return { state: lead, partial: false, counts, reason: (leading && leading.reason) || null };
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
 * Every named field must be AVAILABLE and the source must be able to report
 * problems at all. Absence of rows, of a warning, or of an error is never enough.
 */
function canAssertNoProblem(bundle, sourceId, fieldNames) {
  const source = bundle && bundle.sources && bundle.sources[sourceId];
  if (!source) return { allowed: false, reason: 'source_not_collected' };
  if (source.state !== STATE.AVAILABLE) return { allowed: false, reason: `source_${source.state}` };
  const names = Array.isArray(fieldNames) && fieldNames.length ? fieldNames : null;
  if (!names) return { allowed: false, reason: 'fields_must_be_named' };
  for (const name of names) {
    const field = source.fields && source.fields[name];
    if (!field) return { allowed: false, reason: `field_not_declared:${name}` };
    if (field.state !== STATE.AVAILABLE) return { allowed: false, reason: `field_${field.state}:${name}` };
  }
  if (source.truncated) return { allowed: false, reason: 'source_truncated' };
  // Some sources cannot report problems at all (e.g. billing): silence is not health.
  if (source.silentOnProblems) return { allowed: false, reason: 'source_cannot_report_problems' };
  return { allowed: true, reason: null };
}

module.exports = {
  CONTRACT,
  SPEC,
  STATE,
  EVIDENCE_CLASS,
  FRESHNESS_BOUND_MS,
  classifyReadFailure,
  fieldPathsNamedInError,
  classifyFreshness,
  queryFingerprint,
  fieldResult,
  summarizeFieldStates,
  applyFreshness,
  canAssertNoProblem,
};
