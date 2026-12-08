'use strict';

/**
 * SPEC-PENNY-GADS-009 (PR 1) — Read-only diagnostic evidence collector.
 *
 * Library only: not wired into any cron, route, agent roster or Max path yet.
 * It collects serving, eligibility, billing, tracking, impression-share,
 * history and change evidence for the tenant's own linked Google Ads account,
 * and reports for every source AND every field exactly one of
 * available / unavailable / forbidden / unsupported / stale.
 *
 * Guarantees (each covered by tests):
 *  - Read-only: the transport guard admits only the OAuth token request and
 *    `googleAds:search` with a SELECT over an allow-listed resource, within a
 *    request budget. The database is touched only through the existing READ
 *    ONLY account resolver and the GADS-008 READ ONLY tenant time-zone loader.
 *  - Account identity first, always: tenant ownership of the linked account is
 *    positively established, then the account's own id and time zone are read
 *    back BEFORE any window is built or any other source is read. If identity
 *    cannot be established nothing else is collected, whatever `sourceIds` says.
 *  - One reporting calendar: the account time zone, tenant fallback and window
 *    come from the GADS-008 implementation (`resolveReportingTimeZone`,
 *    `resolveWindow`, `dayOf`). This module has no calendar logic of its own.
 *  - A successful query does not establish a field: omission is read per field
 *    kind (protobuf default-value omission), and coverage is recorded per field.
 *  - Provider failures keep their codes and are never collapsed into
 *    "credential scope"; field removal is bounded, recorded and never hides an
 *    account or permission condition.
 *  - No credential expansion: the existing refresh token is used as is.
 */

const axios = require('axios');
const {
  gaqlSearchAll,
  googleAdsToken,
  resolveGoogleAdsApiVersion,
  requiredGoogleAdsEnv,
} = require('./adapters/googleAds');
const { resolveAdAccountsForClientReadOnly } = require('./accountResolution');
const {
  resolveReportingTimeZone,
  resolveWindow,
  loadTenantTimeZone,
  dayOf,
  TIME_ZONE_SOURCE,
} = require('./firstPartyAcquisitionReadModel');
const {
  CONTRACT,
  SPEC,
  STATE,
  EVIDENCE_CLASS,
  FRESHNESS_BOUND_MS,
  FIELD_KIND,
  DEFAULT_ON_OMISSION,
  FAILURE_KIND,
  classifyReadFailure,
  fieldPathsNamedInError,
  classifyFreshness,
  queryFingerprint,
  fieldResult,
  summarizeFieldStates,
  applyFreshness,
  requiredHistoryDays,
} = require('./diagnosticEvidenceContract');
const {
  ALLOWED_RESOURCES, IDENTITY_QUERY, SOURCES, freshnessBoundFor,
} = require('./diagnosticEvidenceSources');

const DEFAULT_MAX_ROWS = 5000;
const MAX_HISTORY_DAYS = 730;
const MAX_RECENT_WINDOW_DAYS = 400; // must equal GADS-008 resolveWindow's cap (asserted in tests)
const CHANGE_RETENTION_DAYS = 30;
const MAX_FIELD_REMOVALS = 4;
const DEFAULT_MAX_SEARCH_REQUESTS = 80;
const TOKEN_URL = 'https://oauth2.googleapis.com/token';
const SEARCH_URL = /^https:\/\/googleads\.googleapis\.com\/v\d+\/customers\/\d+\/googleAds:search$/;
const OPERATOR_STATEMENT_MAX = 500;
const REAL_DATE = /^\d{4}-\d{2}-\d{2}$/;

function asText(value) {
  return value == null ? '' : String(value).trim();
}

function invalidWindow(message, extra = {}) {
  return Object.assign(new RangeError(message), { code: 'INVALID_WINDOW', ...extra });
}

// ── Transport guard ─────────────────────────────────────────────────────────

class ReadOnlyViolation extends Error {
  constructor(message, code = 'READ_ONLY_VIOLATION') {
    super(message);
    this.name = 'ReadOnlyViolation';
    this.code = code;
  }
}

/** Throws unless the request is the OAuth token refresh or a SELECT-only search over an allowed resource. */
function assertReadOnlyRequest(url, body) {
  const target = asText(url);
  if (target === TOKEN_URL) {
    if (!body || body.grant_type !== 'refresh_token') throw new ReadOnlyViolation('only a refresh_token grant is permitted');
    return 'token';
  }
  if (!SEARCH_URL.test(target)) throw new ReadOnlyViolation(`request target is not permitted: ${target.split('?')[0].slice(0, 80)}`);
  const extra = Object.keys(body || {}).filter((k) => k !== 'query' && k !== 'pageToken');
  if (extra.length) throw new ReadOnlyViolation(`search body fields not permitted: ${extra.join(',')}`);
  const query = asText(body && body.query);
  if (!/^SELECT\s/i.test(query)) throw new ReadOnlyViolation('only SELECT queries are permitted');
  if (query.includes(';')) throw new ReadOnlyViolation('query must be a single statement');
  const froms = [...query.matchAll(/\bFROM\s+([a-z_]+)/gi)].map((m) => m[1].toLowerCase());
  if (froms.length !== 1 || !ALLOWED_RESOURCES.includes(froms[0])) {
    throw new ReadOnlyViolation(`resource is not allow-listed: ${froms.join(',') || 'none'}`);
  }
  return 'search';
}

/** Wraps an http client so only permitted requests, within a request budget, can be forwarded. Exposes `post` only. */
function createReadOnlyHttp(http, audit, { maxSearchRequests = DEFAULT_MAX_SEARCH_REQUESTS } = {}) {
  return {
    async post(url, body, config) {
      let kind;
      try {
        kind = assertReadOnlyRequest(url, body);
        if (kind === 'search' && audit.searchRequests >= maxSearchRequests) {
          throw new ReadOnlyViolation(`request budget of ${maxSearchRequests} searches exhausted`, 'REQUEST_BUDGET_EXCEEDED');
        }
      } catch (err) {
        audit.rejectedRequests += 1;
        throw err;
      }
      if (kind === 'token') audit.tokenRequests += 1; else audit.searchRequests += 1;
      return http.post(url, body, config);
    },
  };
}

function isGuardFailure(err) {
  return err && (err.code === 'READ_ONLY_VIOLATION' || err.code === 'REQUEST_BUDGET_EXCEEDED');
}

// ── Row handling ────────────────────────────────────────────────────────────

function camel(segment) {
  return segment.replace(/_([a-z])/g, (_, c) => c.toUpperCase());
}

/** Reads a GAQL path from a row (camelCase or snake_case); returns null when the value was not returned. */
function readPath(row, path) {
  let cur = row;
  for (const segment of path.split('.')) {
    if (cur == null || typeof cur !== 'object') return null;
    cur = Object.prototype.hasOwnProperty.call(cur, camel(segment)) ? cur[camel(segment)] : cur[segment];
  }
  return cur === undefined ? null : cur;
}

function coerce(path, value) {
  if (value == null) return null;
  if (/^metrics\./.test(path) || /_micros$/.test(path)) {
    const n = Number(value);
    return Number.isFinite(n) ? n : null;
  }
  return value;
}

/** Value to use when a field was NOT returned, by kind. Unknown stays unknown; only protobuf defaults become values. */
function valueWhenOmitted(kind) {
  if (kind === FIELD_KIND.COUNTER) return 0;
  if (kind === FIELD_KIND.BOOL) return false;
  if (kind === FIELD_KIND.REPEATED) return [];
  return null;
}

function buildQuery(source, fields, ctx, maxRows) {
  const where = source.where(ctx);
  return [
    `SELECT ${fields.map((f) => f.path).join(', ')}`,
    `FROM ${source.from}`,
    where ? `WHERE ${where}` : '',
    source.orderBy ? `ORDER BY ${source.orderBy}` : '',
    `LIMIT ${maxRows + 1}`,
  ].filter(Boolean).join(' ');
}

// ── Windows (GADS-008 owns the calendar; this only validates and extends it) ─

function shiftDate(isoDate, days) {
  const d = new Date(`${isoDate}T00:00:00Z`);
  d.setUTCDate(d.getUTCDate() + days);
  return d.toISOString().slice(0, 10);
}

function isRealDate(text) {
  if (!REAL_DATE.test(text)) return false;
  const d = new Date(`${text}T00:00:00Z`);
  return !Number.isNaN(d.getTime()) && d.toISOString().slice(0, 10) === text;
}

/** Rejects a malformed explicit window before any I/O. Never repairs, swaps, caps or falls back. */
function validateWindowInput(input) {
  if (input.windowDays != null) {
    const n = input.windowDays;
    if (!Number.isInteger(n) || n < 1 || n > MAX_RECENT_WINDOW_DAYS) {
      throw invalidWindow(`windowDays must be an integer from 1 to ${MAX_RECENT_WINDOW_DAYS}`, { reason: 'window_days_invalid' });
    }
  }
  if (input.window == null) return null;
  const w = input.window;
  if (typeof w !== 'object' || Array.isArray(w)) throw invalidWindow('window must be { start, end }', { reason: 'window_shape_invalid' });
  const start = asText(w.start);
  const end = asText(w.end);
  if (!isRealDate(start) || !isRealDate(end)) throw invalidWindow('window.start and window.end must be real YYYY-MM-DD dates', { reason: 'window_date_invalid' });
  if (start > end) throw invalidWindow('window.start is after window.end', { reason: 'window_reversed' });
  const days = Math.round((Date.parse(`${end}T00:00:00Z`) - Date.parse(`${start}T00:00:00Z`)) / 86400000) + 1;
  if (days > MAX_RECENT_WINDOW_DAYS) throw invalidWindow(`window is longer than ${MAX_RECENT_WINDOW_DAYS} days`, { reason: 'window_too_long' });
  if (input.windowDays != null && input.windowDays !== days) throw invalidWindow('windowDays contradicts window', { reason: 'window_days_conflict' });
  return { start, end };
}

// ── Source runner ───────────────────────────────────────────────────────────

function emptySourceResult(source, { state, reason, provenanceBase, now, bound, failure = null }) {
  const fields = {};
  for (const f of source.fields) {
    fields[f.name] = fieldResult(state, { reason, kind: f.kind });
    if (f.companion) fields[f.name].companion = f.companion;
  }
  for (const [name, why] of Object.entries(source.declaredUnsupported || {})) fields[name] = fieldResult(STATE.UNSUPPORTED, { reason: why, declared: true });
  const summary = summarizeFieldStates(fields);
  return {
    id: source.id,
    label: source.label,
    state: summary.state,
    partial: summary.partial,
    reason: summary.reason || reason,
    evidenceClass: EVIDENCE_CLASS.OBSERVED,
    silentOnProblems: Boolean(source.silentOnProblems),
    rowSemantics: source.rowSemantics,
    emptyResultMeaning: source.emptyResult,
    fields,
    rowCount: 0,
    rows: [],
    truncated: false,
    limitations: [],
    failure,
    fieldRemovals: [],
    attempts: [],
    provenance: { ...provenanceBase, resource: source.resource, retrievedAt: now.toISOString(), queryFingerprint: null },
    freshness: { retrievedAt: now.toISOString(), ageMs: 0, boundMs: bound, fresh: true },
  };
}

function failureRecord(f) {
  return {
    kind: f.kind,
    reason: f.reason,
    operational: f.operational,
    httpStatus: f.httpStatus,
    providerCodes: f.providerCodes,
    providerMessage: f.providerMessage,
  };
}

async function runSource(source, run) {
  const { customerId, tenantId, token, http, apiVersion, account, ctx, maxRows, bounds, clock, reportingTimeZone } = run;
  const startedAt = clock();
  const bound = freshnessBoundFor(source, bounds);
  // An explicit caller cap is a HARD bound on every source (a source's own larger default never overrides it).
  const rowCap = run.explicitMaxRows ? Math.min(source.maxRows || maxRows, maxRows) : (source.maxRows || maxRows);
  const provenanceBase = { system: 'google_ads_api', apiVersion, customerId, tenantId };
  const windowOf = () => {
    if (source.windowed === 'recent') return { start: ctx.start, end: ctx.end, timeZone: reportingTimeZone.timeZone, timeZoneSource: reportingTimeZone.source };
    if (source.windowed === 'history') return { start: ctx.historyStart, end: ctx.end, timeZone: reportingTimeZone.timeZone, timeZoneSource: reportingTimeZone.source };
    if (source.windowed === 'change') return { start: ctx.changeStart, end: ctx.changeEnd };
    return null;
  };

  let fields = source.fields.slice();
  const removals = [];
  const attempts = [];
  let rows = null;
  let query = null;
  let failure = null;

  for (let attempt = 0; fields.length; attempt += 1) {
    query = buildQuery(source, fields, ctx, rowCap);
    try {
      rows = await gaqlSearchAll(customerId, query, token, http, { apiVersion, account });
      attempts.push({ attempt, queryFingerprint: queryFingerprint(query), outcome: 'ok' });
      failure = null;
      break;
    } catch (err) {
      if (isGuardFailure(err)) throw err; // a guard failure is a defect or an exhausted budget, never a "result"
      failure = classifyReadFailure(err);
      attempts.push({ attempt, queryFingerprint: queryFingerprint(query), outcome: 'failed', kind: failure.kind, providerCodes: failure.providerCodes });
      // Only an explicit "unrecognized field" error removes fields, and only the ones the provider names.
      if (failure.kind !== FAILURE_KIND.UNSUPPORTED_FIELD) break;
      const named = new Set(fieldPathsNamedInError(err));
      const bad = fields.filter((f) => named.has(f.path));
      if (!bad.length) { failure = { ...failure, kind: FAILURE_KIND.QUERY_REJECTED, state: STATE.UNAVAILABLE, reason: 'unsupported_field_not_identified' }; break; }
      if (removals.length + bad.length > MAX_FIELD_REMOVALS) { failure = { ...failure, kind: FAILURE_KIND.QUERY_REJECTED, state: STATE.UNAVAILABLE, reason: 'too_many_field_removals' }; break; }
      for (const f of bad) removals.push({ name: f.name, path: f.path, providerCodes: failure.providerCodes, providerMessage: failure.providerMessage });
      fields = fields.filter((f) => !bad.includes(f));
      failure = null;
      rows = null;
    }
  }

  const base = emptySourceResult(source, { state: STATE.UNAVAILABLE, reason: 'not_read', provenanceBase, now: startedAt, bound });
  base.provenance.queryFingerprint = query ? queryFingerprint(query) : null;
  const win = windowOf();
  if (win) base.provenance.window = win;
  base.attempts = attempts;
  base.fieldRemovals = removals;

  if (rows == null) {
    const why = failure || { state: STATE.UNAVAILABLE, kind: FAILURE_KIND.READ_FAILED, reason: 'no_field_could_be_requested', operational: false, httpStatus: null, providerCodes: [], providerMessage: '' };
    const failed = emptySourceResult(source, {
      state: why.state, reason: why.reason, provenanceBase: { ...provenanceBase, ...base.provenance }, now: startedAt, bound, failure: failureRecord(why),
    });
    failed.attempts = attempts;
    failed.fieldRemovals = removals;
    failed.provenance.queryFingerprint = base.provenance.queryFingerprint;
    if (win) failed.provenance.window = win;
    return failed;
  }

  const truncated = rows.length > rowCap;
  const kept = truncated ? rows.slice(0, rowCap) : rows;
  const returned = Object.fromEntries(fields.map((f) => [f.name, 0]));
  base.rows = kept.map((row) => {
    const out = {};
    const omitted = [];
    for (const f of fields) {
      const raw = readPath(row, f.path);
      const present = f.kind === FIELD_KIND.REPEATED ? Array.isArray(raw) : raw !== null;
      if (present) { out[f.name] = coerce(f.path, raw); returned[f.name] += 1; } else { out[f.name] = valueWhenOmitted(f.kind); omitted.push(f.name); }
    }
    // Which values were genuinely returned, and which are defaults or unknowns standing in for omission.
    if (omitted.length) out._omitted = omitted;
    return out;
  });
  base.rowCount = base.rows.length;
  base.truncated = truncated;
  if (truncated) base.limitations.push(`truncated_at_${rowCap}_rows`);

  for (const f of fields) {
    const total = base.rowCount;
    const coverage = { rows: total, returned: returned[f.name], omitted: total - returned[f.name], complete: total > 0 && returned[f.name] === total };
    const neverReturned = total > 0 && returned[f.name] === 0 && !DEFAULT_ON_OMISSION.has(f.kind);
    base.fields[f.name] = fieldResult(neverReturned ? STATE.UNAVAILABLE : STATE.AVAILABLE, {
      reason: neverReturned ? 'never_returned_by_provider' : null, kind: f.kind, coverage,
    });
    if (f.companion) base.fields[f.name].companion = f.companion;
  }
  for (const r of removals) {
    base.fields[r.name] = fieldResult(STATE.UNSUPPORTED, { reason: 'provider_rejected_field', kind: source.fields.find((f) => f.name === r.name).kind });
    base.fields[r.name].providerCodes = r.providerCodes;
  }

  if (source.id === 'change_history' && ctx.changeWindowClamped) base.limitations.push(`window_clamped_to_${CHANGE_RETENTION_DAYS}_day_retention`);
  if (source.windowed === 'recent' || source.windowed === 'history') {
    if (reportingTimeZone.source !== TIME_ZONE_SOURCE.GOOGLE_ADS_ACCOUNT) base.limitations.push('window_not_account_local');
  }
  if (source.id === 'daily_metrics') {
    const dates = base.rows.map((r) => asText(r.date)).filter(Boolean).sort();
    base.windowCoverage = {
      requested: { start: ctx.historyStart, end: ctx.end },
      earliestRowDate: dates[0] || null,
      latestRowDate: dates[dates.length - 1] || null,
      daysWithRows: new Set(dates).size,
      basis: 'days_without_activity_have_no_rows',
      complete: !truncated,
    };
  }

  const summary = summarizeFieldStates(base.fields);
  base.state = summary.state;
  base.partial = summary.partial;
  base.reason = summary.reason;
  base.coverageIncomplete = Object.values(base.fields).some((f) => f.coverage && !f.coverage.complete && base.rowCount > 0);
  return base;
}

// ── Operator-asserted evidence (off-platform facts, e.g. a billing warning) ──

function normalizeOperatorEvidence(entries, now) {
  const accepted = [];
  const rejected = [];
  for (const entry of Array.isArray(entries) ? entries : []) {
    const statement = asText(entry && entry.statement);
    const observedAt = asText(entry && entry.observedAt);
    const topic = asText(entry && entry.topic);
    if (!topic || !statement || !Number.isFinite(Date.parse(observedAt)) || statement.length > OPERATOR_STATEMENT_MAX) {
      rejected.push({ topic: topic || null, reason: 'invalid_operator_evidence' });
      continue;
    }
    const f = classifyFreshness({ retrievedAt: observedAt, now, boundMs: FRESHNESS_BOUND_MS.OPERATOR });
    accepted.push({
      topic,
      statement,
      observedAt,
      evidenceClass: EVIDENCE_CLASS.OPERATOR_ASSERTED,
      state: f.fresh ? STATE.AVAILABLE : STATE.STALE,
      freshness: { ageMs: f.ageMs, boundMs: f.boundMs, fresh: f.fresh },
      note: 'An operator statement, not an observation of the provider. It never substitutes for an API field.',
    });
  }
  return { accepted, rejected };
}

// ── Bundle ──────────────────────────────────────────────────────────────────

function finalizeBundle(parts) {
  const {
    tenantId, customerId = null, identity, now, windows = null, reportingTimeZone = null, historyCoverage = null,
    sources, audit, operator, noRead = null, operationalSignals = [], rejectedAccounts = [], extraLimitations = [],
  } = parts;
  const limitations = [...extraLimitations];
  if (noRead) limitations.push(`no_google_ads_read_performed:${noRead}`);
  if (!identity.established) limitations.push('account_identity_not_established');
  // Truncation is reported once, loudly: which sources, which fields, and what may no longer be concluded.
  const truncated = Object.values(sources).filter((src) => src.truncated).map((src) => ({
    sourceId: src.id,
    rowCap: Number((/truncated_at_(\d+)_rows/.exec((src.limitations || []).join(' ')) || [])[1]) || null,
    affectedFields: Object.keys(src.fields || {}),
    effect: 'rows_beyond_cap_not_observed; no_healthy_or_absence_conclusion_permitted_for_these_fields',
  }));
  for (const t of truncated) limitations.push(`source_truncated:${t.sourceId}`);
  return {
    contract: CONTRACT,
    spec: SPEC,
    tenantId,
    account: { platform: 'google_ads', customerId, identityVerified: identity.established },
    identity,
    reportingTimeZone,
    collectedAt: now.toISOString(),
    window: windows,
    historyCoverage,
    sources,
    operatorEvidence: operator.accepted,
    rejectedOperatorEvidence: operator.rejected,
    operationalSignals,
    rejectedAccounts,
    requestAudit: { ...audit, mutateRequests: 0 },
    truncation: { any: truncated.length > 0, sources: truncated },
    limitations,
  };
}

function unavailableBundle({ tenantId, reason, state = STATE.UNAVAILABLE, now, audit, customerId = null, operator, failure = null, rejectedAccounts = [], identity, apiVersion = null }) {
  const sources = {};
  for (const source of SOURCES) {
    sources[source.id] = emptySourceResult(source, {
      state, reason,
      provenanceBase: { system: 'google_ads_api', apiVersion, customerId, tenantId },
      now, bound: freshnessBoundFor(source, {}), failure: failure ? failureRecord(failure) : null,
    });
  }
  const operationalSignals = failure && failure.operational
    ? [{ sourceId: 'identity', kind: failure.kind, reason: failure.reason, providerCodes: failure.providerCodes }] : [];
  return finalizeBundle({
    tenantId, customerId, now, sources, audit, operator, noRead: reason, operationalSignals, rejectedAccounts,
    identity: identity || { established: false, reason, failure: failure ? failureRecord(failure) : null },
  });
}

/** Flat source/field availability view, for operators and tests. */
function buildCapabilityMatrix(bundle) {
  return Object.values(bundle.sources).map((s) => ({
    sourceId: s.id,
    state: s.state,
    partial: s.partial,
    reason: s.reason,
    silentOnProblems: s.silentOnProblems,
    emptyResultMeaning: s.emptyResultMeaning,
    fields: Object.fromEntries(Object.entries(s.fields).map(([k, v]) => [k, v.state])),
    failure: s.failure || null,
    fieldRemovals: (s.fieldRemovals || []).map((r) => ({ name: r.name, providerCodes: r.providerCodes })),
  }));
}

// ── Ownership and identity ──────────────────────────────────────────────────

/**
 * Ownership is positively established or the collection is refused. A row with a missing or
 * different client_id is never implicitly accepted, and one such row makes the whole result
 * untrustworthy (the resolver was asked to scope by tenant).
 */
function vetAccounts(accounts, tenantId) {
  const accepted = [];
  const rejected = [];
  let ownershipProblem = false;
  for (const a of Array.isArray(accounts) ? accounts : []) {
    if (asText(a && a.platform).toLowerCase() !== 'google_ads') { rejected.push({ reason: 'platform_not_google_ads' }); continue; }
    if (a.client_id == null || asText(a.client_id) === '') { rejected.push({ reason: 'tenant_ownership_missing' }); ownershipProblem = true; continue; }
    if (Number(a.client_id) !== tenantId) { rejected.push({ reason: 'tenant_ownership_mismatch' }); ownershipProblem = true; continue; }
    if (a.is_active === false) { rejected.push({ reason: 'account_inactive' }); continue; }
    const id = asText(a.account_id).replace(/-/g, '');
    if (!/^\d{6,12}$/.test(id)) { rejected.push({ reason: 'account_id_invalid' }); continue; }
    accepted.push({ ...a, _customerId: id });
  }
  return { accepted, rejected, ownershipProblem };
}

async function readIdentity({ customerId, token, http, apiVersion, account }) {
  let rows;
  try {
    rows = await gaqlSearchAll(customerId, IDENTITY_QUERY, token, http, { apiVersion, account });
  } catch (err) {
    if (isGuardFailure(err)) throw err;
    const failure = classifyReadFailure(err);
    return { established: false, reason: failure.operational ? failure.reason : 'ACCOUNT_IDENTITY_NOT_ESTABLISHED', failure };
  }
  if (rows.length !== 1) return { established: false, reason: rows.length ? 'identity_ambiguous' : 'identity_row_missing', failure: null };
  const seen = asText(readPath(rows[0], 'customer.id')).replace(/-/g, '');
  if (!seen) return { established: false, reason: 'identity_id_missing', failure: null };
  if (seen !== customerId) return { established: false, reason: 'ACCOUNT_IDENTITY_MISMATCH', failure: null };
  return { established: true, customerId: seen, timeZone: asText(readPath(rows[0], 'customer.time_zone')) || null };
}

async function resolveTenantTimeZone(input, tenantId) {
  const loader = input.loadTenantTimeZone || (input.pool ? loadTenantTimeZone : null);
  if (!loader) return { timeZone: null, availability: 'NOT_LOADED' };
  try {
    const r = await loader({ pool: input.pool, tenantId });
    return { timeZone: (r && r.timeZone) || null, availability: (r && r.availability) || 'AVAILABLE' };
  } catch (_) {
    return { timeZone: null, availability: 'ERROR' };
  }
}

/**
 * Collect diagnostic evidence for ONE tenant's linked Google Ads account.
 *
 * @param {object} input
 * @param {number} input.tenantId       positive integer; the only account selector
 * @param {object} [input.pool]         pg pool (READ ONLY transactions only)
 * @param {Function} [input.resolveAccounts] injectable `({clientId, platform}) => rows`
 * @param {Function} [input.loadTenantTimeZone] injectable `({pool, tenantId}) => {timeZone, availability}`
 * @param {object} [input.http]         injectable http client (token + search only)
 * @param {{start:string,end:string}} [input.window] explicit recent window, validated, account-local dates
 * @param {number} [input.windowDays]   recent window length when no explicit window (default per GADS-008)
 * @param {number} [input.historyDays]  at least this much daily history (never less than both baselines need)
 * @param {number} [input.maxRows]      per-source row cap (default 5000)
 * @param {number} [input.maxSearchRequests] request budget (default 80)
 * @param {Date} [input.now]
 * @param {object} [input.freshnessBoundsMs] per-source overrides
 * @param {object[]} [input.operatorEvidence]
 * @param {string[]} [input.sourceIds]  subset of sources; identity is read regardless
 */
async function collectDiagnosticEvidence(input = {}) {
  const tenantId = Number(input.tenantId);
  if (!Number.isInteger(tenantId) || tenantId <= 0) {
    const err = new TypeError('tenantId must be a positive integer');
    err.code = 'INVALID_TENANT';
    throw err;
  }
  const explicitWindow = validateWindowInput(input); // before any I/O
  const now = input.now instanceof Date ? input.now : new Date();
  const clock = input.clock || (() => (input.now instanceof Date ? input.now : new Date()));
  const audit = { tokenRequests: 0, searchRequests: 0, rejectedRequests: 0 };
  const operator = normalizeOperatorEvidence(input.operatorEvidence, now);
  const common = { tenantId, now, audit, operator };

  const resolve = input.resolveAccounts
    || ((q) => resolveAdAccountsForClientReadOnly({ clientId: q.clientId, platform: q.platform, pool: input.pool }));
  let accounts;
  try {
    accounts = await resolve({ clientId: tenantId, platform: 'google_ads' });
  } catch (_) {
    return unavailableBundle({ ...common, reason: 'account_resolution_failed' });
  }
  const vetted = vetAccounts(accounts, tenantId);
  const rejectedAccounts = vetted.rejected;
  if (vetted.ownershipProblem) return unavailableBundle({ ...common, reason: 'TENANT_OWNERSHIP_UNVERIFIED', rejectedAccounts });
  const distinct = [...new Set(vetted.accepted.map((a) => a._customerId))];
  if (!distinct.length) return unavailableBundle({ ...common, reason: 'NO_LINKED_ACCOUNT', rejectedAccounts });
  if (distinct.length > 1) return unavailableBundle({ ...common, reason: 'MULTIPLE_LINKED_ACCOUNTS', rejectedAccounts });
  const customerId = distinct[0];
  const account = vetted.accepted.find((a) => a._customerId === customerId);

  const version = resolveGoogleAdsApiVersion();
  if (!version.supported) return unavailableBundle({ ...common, customerId, reason: 'unsupported_api_version', rejectedAccounts });
  if (requiredGoogleAdsEnv().length || !account.refresh_token) {
    return unavailableBundle({ ...common, customerId, reason: 'MISSING_CREDENTIALS', rejectedAccounts });
  }

  const http = createReadOnlyHttp(input.http || axios, audit, { maxSearchRequests: input.maxSearchRequests });
  let token;
  try {
    token = await googleAdsToken(account.refresh_token, http);
  } catch (err) {
    if (isGuardFailure(err)) throw err;
    const failure = classifyReadFailure(err);
    return unavailableBundle({ ...common, customerId, state: failure.state, reason: failure.reason, failure, rejectedAccounts, apiVersion: version.version });
  }

  // 1. Identity: mandatory, first, independent of `sourceIds`. Nothing else runs without it.
  const identity = await readIdentity({ customerId, token, http, apiVersion: version.version, account });
  if (!identity.established) {
    return unavailableBundle({
      ...common, customerId, reason: identity.reason, failure: identity.failure, rejectedAccounts, identity, apiVersion: version.version,
      state: identity.failure ? identity.failure.state : STATE.UNAVAILABLE,
    });
  }

  // 2. Reporting calendar: the GADS-008 resolution (account zone, then tenant, then UTC), before any window exists.
  const tenantZone = await resolveTenantTimeZone(input, tenantId);
  const reporting = resolveReportingTimeZone({ accountTimeZone: identity.timeZone, tenantTimeZone: tenantZone.timeZone });
  const accountZoneUsable = resolveReportingTimeZone({ accountTimeZone: identity.timeZone }).source === TIME_ZONE_SOURCE.GOOGLE_ADS_ACCOUNT;
  const tenantZoneUsable = resolveReportingTimeZone({ tenantTimeZone: tenantZone.timeZone }).source === TIME_ZONE_SOURCE.TENANT;
  const disagreement = accountZoneUsable && tenantZoneUsable && identity.timeZone !== tenantZone.timeZone;
  const reportingTimeZone = {
    timeZone: reporting.timeZone,
    source: reporting.source,
    accountTimeZone: identity.timeZone,
    accountTimeZoneState: accountZoneUsable ? STATE.AVAILABLE : (identity.timeZone ? STATE.UNAVAILABLE : STATE.UNAVAILABLE),
    accountTimeZoneReason: accountZoneUsable ? null : (identity.timeZone ? 'invalid_time_zone_name' : 'time_zone_not_returned'),
    tenantTimeZone: tenantZone.timeZone,
    tenantTimeZoneAvailability: tenantZone.availability,
    disagreement,
  };
  const extraLimitations = [];
  if (disagreement) extraLimitations.push('account_and_tenant_time_zones_differ_account_used');
  if (reporting.source !== TIME_ZONE_SOURCE.GOOGLE_ADS_ACCOUNT) extraLimitations.push(`reporting_time_zone_fallback:${reporting.source}`);

  const recent = resolveWindow(explicitWindow || (input.windowDays != null ? { days: input.windowDays } : {}), now, reporting);
  const reportingToday = dayOf(now, reporting.timeZone);
  if (explicitWindow && recent.end > reportingToday) {
    throw invalidWindow('window.end is after today in the reporting time zone', { reason: 'window_in_future', reportingToday });
  }

  // 3. History depth from what both baseline methods need for THIS window, bounded by a stated cap.
  const need = requiredHistoryDays(recent.days);
  const requestedDepth = Number.isInteger(input.historyDays) && input.historyDays > 0 ? input.historyDays : 0;
  const depth = Math.min(Math.max(need.requiredDays, requestedDepth), MAX_HISTORY_DAYS);
  const historyStart = shiftDate(recent.end, -(depth - 1));
  const retained = shiftDate(recent.end, -(CHANGE_RETENTION_DAYS - 1));
  const changeStart = historyStart > retained ? historyStart : retained;
  const windows = {
    start: recent.start,
    end: recent.end,
    days: recent.days,
    timeZone: reporting.timeZone,
    timeZoneSource: reporting.source,
    reportingToday,
    includesPartialDay: recent.end === reportingToday,
    historyStart,
    historyDays: depth,
    changeStart,
    changeEnd: recent.end,
    changeWindowClamped: changeStart !== historyStart,
  };
  if (windows.includesPartialDay) extraLimitations.push('window_ends_on_a_partial_day');

  const wanted = Array.isArray(input.sourceIds) && input.sourceIds.length
    ? SOURCES.filter((s) => input.sourceIds.includes(s.id)) : SOURCES.slice();
  const run = {
    customerId, tenantId, token, http, apiVersion: version.version, account, reportingTimeZone,
    ctx: windows, maxRows: Number.isInteger(input.maxRows) && input.maxRows > 0 ? input.maxRows : DEFAULT_MAX_ROWS,
    explicitMaxRows: Number.isInteger(input.maxRows) && input.maxRows > 0,
    bounds: input.freshnessBoundsMs || {}, clock,
  };

  const sources = {};
  const operationalSignals = [];
  let stopped = null;
  for (const source of wanted) {
    if (stopped) {
      sources[source.id] = emptySourceResult(source, {
        state: STATE.UNAVAILABLE, reason: `collection_stopped:${stopped.reason}`,
        provenanceBase: { system: 'google_ads_api', apiVersion: version.version, customerId, tenantId },
        now: clock(), bound: freshnessBoundFor(source, run.bounds),
      });
      continue;
    }
    sources[source.id] = await runSource(source, run);
    const f = sources[source.id].failure;
    if (f && f.operational) {
      stopped = f;
      operationalSignals.push({ sourceId: source.id, kind: f.kind, reason: f.reason, providerCodes: f.providerCodes });
    }
    if (source.id === 'account_status' && sources.account_status.state === STATE.AVAILABLE && sources.account_status.rows[0]) {
      const seen = asText(sources.account_status.rows[0].id).replace(/-/g, '');
      if (seen && seen !== customerId) {
        return unavailableBundle({ ...common, customerId, reason: 'ACCOUNT_IDENTITY_MISMATCH', rejectedAccounts, apiVersion: version.version });
      }
    }
  }

  const checkedAt = clock();
  for (const id of Object.keys(sources)) sources[id] = applyFreshness(sources[id], { now: checkedAt });

  const daily = sources.daily_metrics;
  const earliest = daily && daily.windowCoverage ? daily.windowCoverage.earliestRowDate : null;
  const historyCoverage = {
    requiredDays: need,
    collectedDays: depth,
    requestedStart: historyStart,
    limitedByCap: depth < need.requiredDays,
    cap: MAX_HISTORY_DAYS,
    // A truncated daily series is an incomplete one: neither baseline is satisfied by it.
    truncated: !!(daily && daily.truncated),
    satisfied: {
      priorPeriod: depth >= need.priorPeriod && !(daily && daily.truncated) && !!daily && daily.state === STATE.AVAILABLE,
      trailingMedian: depth >= need.trailingMedian && !(daily && daily.truncated) && !!daily && daily.state === STATE.AVAILABLE,
    },
    observed: daily && daily.state === STATE.AVAILABLE ? {
      earliestRowDate: earliest,
      spansTrailingMedianRequirement: earliest == null ? null : earliest <= shiftDate(recent.end, -(need.trailingMedian - 1)),
      basis: 'earliest_row_is_not_proof_of_activation_date',
    } : null,
  };

  if (historyCoverage.truncated) extraLimitations.push('history_truncated_baselines_not_established');
  return finalizeBundle({
    ...common, customerId, identity, windows, reportingTimeZone, historyCoverage, sources, operationalSignals, rejectedAccounts, extraLimitations,
  });
}

module.exports = {
  collectDiagnosticEvidence,
  buildCapabilityMatrix,
  assertReadOnlyRequest,
  createReadOnlyHttp,
  ReadOnlyViolation,
  readPath,
  validateWindowInput,
  vetAccounts,
  DEFAULT_MAX_ROWS,
  MAX_HISTORY_DAYS,
  MAX_RECENT_WINDOW_DAYS,
  DEFAULT_MAX_SEARCH_REQUESTS,
};
