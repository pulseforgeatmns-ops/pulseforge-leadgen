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
 *    `googleAds:search` with a SELECT over an allow-listed resource. No other
 *    request can leave this module, and the database is touched only through
 *    the existing READ ONLY account resolver.
 *  - Tenant isolation: the account comes only from the tenant's own
 *    `ad_accounts` row; a foreign row, several accounts, or a customer-id
 *    mismatch yields unavailable evidence, never another tenant's data.
 *  - Never infer health: failure to read is reported as such; see
 *    `canAssertNoProblem` in diagnosticEvidenceContract.js.
 *  - No credential expansion: the existing refresh token is used as is.
 */

const axios = require('axios');
const {
  gaqlSearchAll,
  googleAdsToken,
  resolveGoogleAdsApiVersion,
  requiredGoogleAdsEnv,
  observationWindowFromDays,
} = require('./adapters/googleAds');
const { resolveAdAccountsForClientReadOnly } = require('./accountResolution');
const {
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
} = require('./diagnosticEvidenceContract');
const { ALLOWED_RESOURCES, SOURCES, freshnessBoundFor } = require('./diagnosticEvidenceSources');

const DEFAULT_MAX_ROWS = 5000;
const DEFAULT_HISTORY_DAYS = 84; // 12 weeks: the 8-week median plus a comparison period
const CHANGE_RETENTION_DAYS = 30;
const TOKEN_URL = 'https://oauth2.googleapis.com/token';
const SEARCH_URL = /^https:\/\/googleads\.googleapis\.com\/v\d+\/customers\/\d+\/googleAds:search$/;
const OPERATOR_STATEMENT_MAX = 500;

function asText(value) {
  return value == null ? '' : String(value).trim();
}

// ── Transport guard ─────────────────────────────────────────────────────────

class ReadOnlyViolation extends Error {
  constructor(message) {
    super(message);
    this.name = 'ReadOnlyViolation';
    this.code = 'READ_ONLY_VIOLATION';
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

/** Wraps an http client so that only permitted requests can be forwarded. Exposes `post` only. */
function createReadOnlyHttp(http, audit) {
  return {
    async post(url, body, config) {
      let kind;
      try {
        kind = assertReadOnlyRequest(url, body);
      } catch (err) {
        audit.rejectedRequests += 1;
        throw err;
      }
      if (kind === 'token') audit.tokenRequests += 1; else audit.searchRequests += 1;
      return http.post(url, body, config);
    },
  };
}

// ── Row handling ────────────────────────────────────────────────────────────

function camel(segment) {
  return segment.replace(/_([a-z])/g, (_, c) => c.toUpperCase());
}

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

// ── Windows ─────────────────────────────────────────────────────────────────

function shiftDate(isoDate, days) {
  const d = new Date(`${isoDate}T00:00:00Z`);
  d.setUTCDate(d.getUTCDate() + days);
  return d.toISOString().slice(0, 10);
}

function resolveWindows(input, now) {
  const given = input.window && input.window.start && input.window.end ? input.window : null;
  const base = given || observationWindowFromDays(input.windowDays || 30, { now });
  const start = asText(base.start);
  const end = asText(base.end);
  const historyDays = Number.isInteger(input.historyDays) && input.historyDays > 0 ? input.historyDays : DEFAULT_HISTORY_DAYS;
  const historyStart = shiftDate(end, -(historyDays - 1)) < start ? shiftDate(end, -(historyDays - 1)) : start;
  const retained = shiftDate(end, -(CHANGE_RETENTION_DAYS - 1));
  const changeStart = historyStart > retained ? historyStart : retained;
  return {
    start, end, historyStart, changeStart, changeEnd: end,
    changeWindowClamped: changeStart !== historyStart,
    timezone: base.timezone || 'UTC',
  };
}

// ── Source runner ───────────────────────────────────────────────────────────

function emptySourceResult(source, { state, reason, provenanceBase, now, bound }) {
  const fields = {};
  for (const f of source.fields) fields[f.name] = fieldResult(state, { reason });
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
    fields,
    rowCount: 0,
    rows: [],
    truncated: false,
    limitations: [],
    provenance: { ...provenanceBase, resource: source.resource, retrievedAt: now.toISOString(), queryFingerprint: null },
    freshness: { retrievedAt: now.toISOString(), ageMs: 0, boundMs: bound, fresh: true },
  };
}

async function runSource(source, run) {
  const { customerId, tenantId, token, http, apiVersion, account, ctx, maxRows, bounds, clock } = run;
  const startedAt = clock();
  const bound = freshnessBoundFor(source, bounds);
  const provenanceBase = { system: 'google_ads_api', apiVersion, customerId, tenantId };

  let fields = source.fields.slice();
  const dropped = [];
  let rows = null;
  let query = null;
  let failure = null;

  for (let attempt = 0; attempt <= source.fields.length && fields.length; attempt += 1) {
    query = buildQuery(source, fields, ctx, maxRows);
    try {
      rows = await gaqlSearchAll(customerId, query, token, http, { apiVersion, account });
      failure = null;
      break;
    } catch (err) {
      if (err && err.code === 'READ_ONLY_VIOLATION') throw err; // a guard failure is a defect, never a "result"
      failure = classifyReadFailure(err);
      if (failure.state !== STATE.UNSUPPORTED) break;
      const named = new Set(fieldPathsNamedInError(err));
      const bad = fields.filter((f) => named.has(f.path));
      if (!bad.length) break; // the resource itself is unsupported
      dropped.push(...bad.map((f) => ({ field: f, reason: failure.reason })));
      fields = fields.filter((f) => !bad.includes(f));
      failure = null;
      rows = null;
    }
  }

  const base = emptySourceResult(source, { state: STATE.UNAVAILABLE, reason: 'not_read', provenanceBase, now: startedAt, bound });
  base.provenance.queryFingerprint = query ? queryFingerprint(query) : null;
  if (ctx && source.windowed === 'recent') base.provenance.window = { start: ctx.start, end: ctx.end };
  if (ctx && source.windowed === 'history') base.provenance.window = { start: ctx.historyStart, end: ctx.end };
  if (ctx && source.windowed === 'change') base.provenance.window = { start: ctx.changeStart, end: ctx.changeEnd };

  if (rows == null) {
    const why = failure || { state: STATE.UNAVAILABLE, reason: 'no_field_could_be_requested' };
    return emptySourceResult(source, { state: why.state, reason: why.reason, provenanceBase: { ...provenanceBase, ...base.provenance }, now: startedAt, bound });
  }

  for (const f of fields) base.fields[f.name] = fieldResult(STATE.AVAILABLE);
  for (const d of dropped) base.fields[d.field.name] = fieldResult(STATE.UNSUPPORTED, { reason: d.reason });
  const truncated = rows.length > maxRows;
  const kept = truncated ? rows.slice(0, maxRows) : rows;
  base.rows = kept.map((row) => {
    const out = {};
    for (const f of fields) out[f.name] = coerce(f.path, readPath(row, f.path));
    return out;
  });
  base.rowCount = base.rows.length;
  base.truncated = truncated;
  if (truncated) base.limitations.push(`truncated_at_${maxRows}_rows`);
  if (source.id === 'change_history' && ctx.changeWindowClamped) base.limitations.push(`window_clamped_to_${CHANGE_RETENTION_DAYS}_day_retention`);
  const summary = summarizeFieldStates(base.fields);
  base.state = summary.state;
  base.partial = summary.partial;
  base.reason = summary.reason;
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

function unavailableBundle({ tenantId, reason, state = STATE.UNAVAILABLE, now, windows, audit, customerId = null, operator }) {
  const sources = {};
  for (const source of SOURCES) {
    sources[source.id] = emptySourceResult(source, {
      state, reason,
      provenanceBase: { system: 'google_ads_api', apiVersion: null, customerId, tenantId },
      now, bound: freshnessBoundFor(source, {}),
    });
  }
  return finalizeBundle({ tenantId, customerId, identityVerified: false, now, windows, sources, audit, operator, noRead: reason });
}

function finalizeBundle({ tenantId, customerId, identityVerified, now, windows, sources, audit, operator, noRead = null }) {
  const limitations = [];
  if (noRead) limitations.push(`no_google_ads_read_performed:${noRead}`);
  if (!identityVerified) limitations.push('account_identity_not_verified_by_readback');
  return {
    contract: CONTRACT,
    spec: SPEC,
    tenantId,
    account: { platform: 'google_ads', customerId, identityVerified },
    collectedAt: now.toISOString(),
    window: windows ? { start: windows.start, end: windows.end, historyStart: windows.historyStart, timezone: windows.timezone } : null,
    sources,
    operatorEvidence: operator.accepted,
    rejectedOperatorEvidence: operator.rejected,
    requestAudit: { ...audit, mutateRequests: 0 },
    limitations,
  };
}

/** Flat source/field availability view, for operators and tests. */
function buildCapabilityMatrix(bundle) {
  return Object.values(bundle.sources).map((s) => ({
    sourceId: s.id,
    state: s.state,
    partial: s.partial,
    reason: s.reason,
    silentOnProblems: s.silentOnProblems,
    fields: Object.fromEntries(Object.entries(s.fields).map(([k, v]) => [k, v.state])),
  }));
}

/**
 * Collect diagnostic evidence for ONE tenant's linked Google Ads account.
 *
 * @param {object} input
 * @param {number} input.tenantId       positive integer; the only account selector
 * @param {object} [input.pool]         pg pool (READ ONLY transactions only)
 * @param {Function} [input.resolveAccounts] injectable `({clientId, platform}) => rows`
 * @param {object} [input.http]         injectable http client (token + search only)
 * @param {{start:string,end:string}} [input.window] recent window, account-local YYYY-MM-DD
 * @param {number} [input.historyDays]  daily-series depth (default 84)
 * @param {number} [input.maxRows]      per-source row cap (default 5000)
 * @param {Date} [input.now]
 * @param {object} [input.freshnessBoundsMs] per-source overrides
 * @param {object[]} [input.operatorEvidence]
 * @param {string[]} [input.sourceIds]  subset of sources
 */
async function collectDiagnosticEvidence(input = {}) {
  const tenantId = Number(input.tenantId);
  if (!Number.isInteger(tenantId) || tenantId <= 0) {
    const err = new TypeError('tenantId must be a positive integer');
    err.code = 'INVALID_TENANT';
    throw err;
  }
  const now = input.now instanceof Date ? input.now : new Date();
  const clock = input.clock || (() => (input.now instanceof Date ? input.now : new Date()));
  const windows = resolveWindows(input, now);
  const audit = { tokenRequests: 0, searchRequests: 0, rejectedRequests: 0 };
  const operator = normalizeOperatorEvidence(input.operatorEvidence, now);
  const common = { tenantId, now, windows, audit, operator };

  const resolve = input.resolveAccounts
    || ((q) => resolveAdAccountsForClientReadOnly({ clientId: q.clientId, platform: q.platform, pool: input.pool }));
  let accounts = [];
  try {
    accounts = await resolve({ clientId: tenantId, platform: 'google_ads' });
  } catch (_) {
    return unavailableBundle({ ...common, reason: 'account_resolution_failed' });
  }
  // Defence in depth: never trust a resolver to have scoped by tenant.
  const own = (accounts || []).filter((a) => String(a.platform || 'google_ads').toLowerCase() === 'google_ads'
    && a.is_active !== false
    && (a.client_id == null || Number(a.client_id) === tenantId));
  const distinct = [...new Set(own.map((a) => asText(a.account_id).replace(/-/g, '')))].filter(Boolean);
  if (!distinct.length) return unavailableBundle({ ...common, reason: 'NO_LINKED_ACCOUNT' });
  if (distinct.length > 1) return unavailableBundle({ ...common, reason: 'MULTIPLE_LINKED_ACCOUNTS' });
  const account = own.find((a) => asText(a.account_id).replace(/-/g, '') === distinct[0]);
  const customerId = distinct[0];

  const version = resolveGoogleAdsApiVersion();
  if (!version.supported) return unavailableBundle({ ...common, customerId, reason: 'unsupported_api_version' });
  if (requiredGoogleAdsEnv().length || !account.refresh_token) {
    return unavailableBundle({ ...common, customerId, reason: 'MISSING_CREDENTIALS' });
  }

  const http = createReadOnlyHttp(input.http || axios, audit);
  let token;
  try {
    token = await googleAdsToken(account.refresh_token, http);
  } catch (err) {
    if (err && err.code === 'READ_ONLY_VIOLATION') throw err;
    const failure = classifyReadFailure(err);
    return unavailableBundle({ ...common, customerId, state: failure.state, reason: failure.reason });
  }

  const wanted = Array.isArray(input.sourceIds) && input.sourceIds.length
    ? SOURCES.filter((s) => input.sourceIds.includes(s.id)) : SOURCES.slice();
  // The identity read goes first so a mismatch stops everything else.
  wanted.sort((a, b) => (a.id === 'account_status' ? -1 : 0) - (b.id === 'account_status' ? -1 : 0));

  const run = {
    customerId, tenantId, token, http, apiVersion: version.version, account,
    ctx: windows, maxRows: Number.isInteger(input.maxRows) && input.maxRows > 0 ? input.maxRows : DEFAULT_MAX_ROWS,
    bounds: input.freshnessBoundsMs || {}, clock,
  };
  const sources = {};
  let identityVerified = false;
  for (const source of wanted) {
    sources[source.id] = await runSource(source, run);
    if (source.id === 'account_status' && sources.account_status.state === STATE.AVAILABLE) {
      const seen = asText((sources.account_status.rows[0] || {}).id).replace(/-/g, '');
      if (seen && seen !== customerId) {
        return unavailableBundle({ ...common, customerId, reason: 'ACCOUNT_IDENTITY_MISMATCH' });
      }
      identityVerified = Boolean(seen);
    }
  }

  const checkedAt = clock();
  for (const id of Object.keys(sources)) sources[id] = applyFreshness(sources[id], { now: checkedAt });
  return finalizeBundle({ ...common, customerId, identityVerified, sources });
}

module.exports = {
  collectDiagnosticEvidence,
  buildCapabilityMatrix,
  assertReadOnlyRequest,
  createReadOnlyHttp,
  ReadOnlyViolation,
  readPath,
  resolveWindows,
  DEFAULT_MAX_ROWS,
  DEFAULT_HISTORY_DAYS,
};
