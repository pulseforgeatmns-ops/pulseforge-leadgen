'use strict';

/**
 * SPEC-PENNY-GADS-009 PR 1 — diagnostic evidence collectors.
 * Covers: availability states (source and field), freshness, provenance,
 * tenant isolation, structural read-only enforcement, no health inference,
 * and "not wired into production" boundaries.
 */

const { describe, it, beforeEach, afterEach } = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');

const {
  STATE,
  FAILURE_KIND,
  FRESHNESS_BOUND_MS,
  requiredHistoryDays,
  sanitizeProviderMessage,
  classifyReadFailure,
  fieldPathsNamedInError,
  classifyFreshness,
  summarizeFieldStates,
  applyFreshness,
  canAssertNoProblem,
  fieldResult,
} = require('../diagnosticEvidenceContract');
const {
  collectDiagnosticEvidence,
  buildCapabilityMatrix,
  assertReadOnlyRequest,
  createReadOnlyHttp,
  readPath,
  validateWindowInput,
  vetAccounts,
  MAX_RECENT_WINDOW_DAYS,
  MAX_HISTORY_DAYS,
} = require('../diagnosticEvidenceCollector');
const { resolveReportingTimeZone, resolveWindow } = require('../firstPartyAcquisitionReadModel');
const { SOURCES, ALLOWED_RESOURCES } = require('../diagnosticEvidenceSources');

const ROOT = path.join(__dirname, '..', '..', '..');
const NOW = new Date('2026-12-07T16:00:00Z');
const WINDOW = { start: '2026-11-10', end: '2026-12-06' };
const SAVED_ENV = {};

beforeEach(() => {
  for (const k of ['GOOGLE_ADS_CLIENT_ID', 'GOOGLE_ADS_CLIENT_SECRET', 'GOOGLE_ADS_API_VERSION']) SAVED_ENV[k] = process.env[k];
  process.env.GOOGLE_ADS_CLIENT_ID = 'test-client';
  process.env.GOOGLE_ADS_CLIENT_SECRET = 'test-secret';
  delete process.env.GOOGLE_ADS_API_VERSION;
});
afterEach(() => {
  for (const [k, v] of Object.entries(SAVED_ENV)) { if (v === undefined) delete process.env[k]; else process.env[k] = v; }
});

// ── fixtures ────────────────────────────────────────────────────────────────

function googleError(status, group, code, message = '') {
  const err = new Error(`${status} ${code}`);
  err.response = { status, data: { error: { code: status, details: [{ errors: [{ errorCode: { [group]: code }, message }] }] } } };
  return err;
}

/** Fake Google transport: routes by FROM resource; records every call. */
function fakeGoogle({ rowsByResource = {}, failures = {}, tokenError = null } = {}) {
  const calls = [];
  return {
    calls,
    async post(url, body) {
      calls.push({ url, body });
      if (url === 'https://oauth2.googleapis.com/token') {
        if (tokenError) throw tokenError;
        return { data: { access_token: 'tok' } };
      }
      const query = body.query;
      const resource = /FROM\s+([a-z_]+)/i.exec(query)[1];
      const fail = failures[resource];
      if (fail) {
        const f = typeof fail === 'function' ? fail(query) : fail;
        if (f) throw f;
      }
      const rows = rowsByResource[resource];
      return { data: { results: typeof rows === 'function' ? rows(query) : (rows || []) } };
    },
  };
}

const ACCOUNT = { id: 'a1', platform: 'google_ads', account_id: '417-116-4743', refresh_token: 'rt', client_id: 10, is_active: true };

function healthyRows({ timeZone = 'America/New_York' } = {}) {
  return {
    customer: (q) => (/customer\.id/.test(q) && !/segments\./.test(q)
      ? [{ customer: { id: '4171164743', descriptiveName: 'Anchor', status: 'ENABLED', timeZone, currencyCode: 'USD', testAccount: false, autoTaggingEnabled: true, finalUrlSuffix: 'campaign_id={campaignid}' } }]
      : [{ segments: { conversionAction: 'customers/1/conversionActions/9', conversionActionName: 'Quote' }, metrics: { allConversions: 2 } }]),
    campaign: (q) => (/search_impression_share/.test(q) && !/metrics\.clicks/.test(q)
      ? [{ campaign: { id: '24371561008' }, metrics: { impressions: '900', searchImpressionShare: 0.31, searchBudgetLostImpressionShare: 0.02, searchRankLostImpressionShare: 0.4 } }]
      : /segments\.date/.test(q)
        ? [{ campaign: { id: '24371561008' }, segments: { date: '2026-12-05' }, metrics: { impressions: '40', clicks: '3', costMicros: '12000000', conversions: 0 } }]
        : [{ campaign: { id: '24371561008', name: 'Residential', status: 'ENABLED', servingStatus: 'SERVING', primaryStatus: 'ELIGIBLE', primaryStatusReasons: [], advertisingChannelType: 'SEARCH' }, campaignBudget: { amountMicros: '20000000' } }]),
    ad_group: [{ adGroup: { id: '1', name: 'AG', status: 'ENABLED', type: 'SEARCH_STANDARD' }, campaign: { id: '24371561008' } }],
    ad_group_ad: [{ adGroupAd: { ad: { id: '5' }, status: 'ENABLED', policySummary: { approvalStatus: 'APPROVED', reviewStatus: 'REVIEWED', policyTopicEntries: [] } }, adGroup: { id: '1' }, campaign: { id: '24371561008' } }],
    ad_group_criterion: [{ adGroupCriterion: { criterionId: '77', keyword: { text: 'office cleaning', matchType: 'PHRASE' }, status: 'ENABLED', approvalStatus: 'APPROVED', systemServingStatus: 'RARELY_SERVED', qualityInfo: { qualityScore: 5 } }, adGroup: { id: '1' }, campaign: { id: '24371561008' } }],
    conversion_action: [{ conversionAction: { id: '9', name: 'Quote', status: 'ENABLED', type: 'WEBPAGE', category: 'SUBMIT_LEAD_FORM', includeInConversionsMetric: true, primaryForGoal: true, countingType: 'ONE_PER_CLICK' } }],
    change_event: [{ changeEvent: { changeDateTime: '2026-12-01 10:00:00', changeResourceType: 'CAMPAIGN', changeResourceName: 'customers/1/campaigns/2', resourceChangeOperation: 'UPDATE', clientType: 'GOOGLE_ADS_WEB_CLIENT', changedFields: 'status' } }],
    billing_setup: [{ billingSetup: { id: '3', status: 'APPROVED', startDateTime: '2026-01-01 00:00:00' } }],
    account_budget: [],
  };
}

function collect(http, extra = {}) {
  return collectDiagnosticEvidence({
    tenantId: 10, now: NOW, window: WINDOW, http,
    resolveAccounts: async () => [ACCOUNT], ...extra,
  });
}

// ── contract ────────────────────────────────────────────────────────────────

describe('GADS-009 contract: failure classification', () => {
  it('maps permission failures to forbidden', () => {
    assert.equal(classifyReadFailure(googleError(403, 'authorizationError', 'USER_PERMISSION_DENIED')).state, STATE.FORBIDDEN);
    assert.equal(classifyReadFailure({ response: { status: 403, data: {} } }).state, STATE.FORBIDDEN);
  });
  it('maps provider-does-not-expose failures to unsupported', () => {
    assert.equal(classifyReadFailure(googleError(400, 'queryError', 'UNRECOGNIZED_FIELD', "Unrecognized field in the query: 'campaign.x'")).state, STATE.UNSUPPORTED);
    assert.equal(classifyReadFailure(googleError(400, 'queryError', 'BAD_RESOURCE_TYPE_IN_FROM_CLAUSE')).state, STATE.UNSUPPORTED);
  });
  it('maps rate limits, auth and server failures to unavailable with a reason', () => {
    assert.deepEqual(['rate_limited', STATE.UNAVAILABLE], [classifyReadFailure({ response: { status: 429 } }).reason, classifyReadFailure({ response: { status: 429 } }).state]);
    assert.equal(classifyReadFailure({ response: { status: 503 } }).reason, 'provider_error');
    assert.equal(classifyReadFailure(new Error('socket hang up')).state, STATE.UNAVAILABLE);
    assert.equal(classifyReadFailure({ googleAdsAuth: { kind: 'x' } }).reason, 'authentication_failed');
  });
  it('extracts field paths named in a query error', () => {
    const err = googleError(400, 'queryError', 'UNRECOGNIZED_FIELD', "Unrecognized field in the query: 'campaign.serving_status'.");
    assert.deepEqual(fieldPathsNamedInError(err), ['campaign.serving_status']);
  });
});

describe('GADS-009 contract: freshness and state roll-up', () => {
  it('is fresh within the bound and stale beyond it, measured from the read time', () => {
    const retrievedAt = new Date(NOW.getTime() - 5 * 3600 * 1000).toISOString();
    assert.equal(classifyFreshness({ retrievedAt, now: NOW, boundMs: FRESHNESS_BOUND_MS.STATE }).fresh, true);
    assert.equal(classifyFreshness({ retrievedAt, now: new Date(NOW.getTime() + 2 * 3600 * 1000), boundMs: FRESHNESS_BOUND_MS.STATE }).fresh, false);
    assert.equal(classifyFreshness({ retrievedAt: 'garbage', now: NOW, boundMs: 1 }).fresh, false);
  });
  it('rolls fields up: all available, partial, or the leading failure', () => {
    const a = fieldResult(STATE.AVAILABLE);
    assert.deepEqual([summarizeFieldStates({ x: a, y: a }).state, summarizeFieldStates({ x: a, y: a }).partial], [STATE.AVAILABLE, false]);
    const mixed = summarizeFieldStates({ x: a, y: fieldResult(STATE.UNSUPPORTED) });
    assert.deepEqual([mixed.state, mixed.partial], [STATE.AVAILABLE, true]);
    assert.equal(summarizeFieldStates({ x: fieldResult(STATE.UNAVAILABLE), y: fieldResult(STATE.FORBIDDEN) }).state, STATE.FORBIDDEN);
    assert.equal(summarizeFieldStates({}).state, STATE.UNAVAILABLE);
  });
});

// ── collector ───────────────────────────────────────────────────────────────

describe('GADS-009 collector: full collection', () => {
  it('collects every source with provenance, freshness, field states and a clean request audit', async () => {
    const http = fakeGoogle({ rowsByResource: healthyRows() });
    const bundle = await collect(http);

    assert.equal(bundle.contract, 'penny_diagnostic_evidence_v1');
    assert.equal(bundle.tenantId, 10);
    assert.deepEqual(bundle.account, { platform: 'google_ads', customerId: '4171164743', identityVerified: true });
    assert.equal(bundle.identity.established, true);
    assert.deepEqual(Object.keys(bundle.sources).sort(), SOURCES.map((s) => s.id).sort());
    assert.equal(bundle.requestAudit.tokenRequests, 1);
    assert.equal(bundle.requestAudit.searchRequests, SOURCES.length + 1); // + the mandatory identity read
    assert.equal(bundle.requestAudit.rejectedRequests, 0);
    assert.equal(bundle.requestAudit.mutateRequests, 0);

    const kw = bundle.sources.keyword_serving;
    assert.equal(kw.state, STATE.AVAILABLE);
    assert.equal(kw.rows[0].systemServingStatus, 'RARELY_SERVED');
    assert.equal(kw.provenance.system, 'google_ads_api');
    assert.match(kw.provenance.queryFingerprint, /^[0-9a-f]{16}$/);
    assert.equal(kw.provenance.customerId, '4171164743');
    assert.equal(kw.provenance.tenantId, 10);
    assert.equal(kw.freshness.fresh, true);

    // Windowed sources carry their window; metrics are numbers.
    assert.deepEqual(bundle.sources.impression_share.provenance.window, { start: '2026-11-10', end: '2026-12-06', timeZone: 'America/New_York', timeZoneSource: 'google_ads_account_time_zone' });
    assert.equal(bundle.sources.impression_share.rows[0].searchImpressionShare, 0.31);
    assert.equal(bundle.window.historyDays, requiredHistoryDays(27).requiredDays);
    assert.equal(bundle.sources.daily_metrics.provenance.window.start, bundle.window.historyStart);
    assert.equal(bundle.sources.daily_metrics.rows[0].impressions, 40);
    assert.ok(bundle.sources.daily_metrics.rowSemantics.includes('not_an_observed_zero'));

    // Change history never asks for the changer's identity.
    const changeQuery = http.calls.find((c) => /FROM change_event/.test(c.body && c.body.query || '')).body.query;
    assert.ok(!/user_email/.test(changeQuery));
    assert.match(changeQuery, /LIMIT \d+/);
    assert.equal(bundle.sources.change_history.fields.userEmail.state, STATE.UNSUPPORTED);
  });

  it('declares billing warnings and credit balances unsupported even when the billing read succeeds', async () => {
    const bundle = await collect(fakeGoogle({ rowsByResource: healthyRows() }));
    const billing = bundle.sources.billing_status;
    assert.equal(billing.fields.status.state, STATE.AVAILABLE);
    for (const f of ['paymentMethodStatus', 'paymentDeclineWarning', 'promotionalCreditBalance', 'promotionalCreditExpiry']) {
      assert.equal(billing.fields[f].state, STATE.UNSUPPORTED, f);
    }
    assert.equal(billing.partial, true);
  });

  it('exposes a capability matrix with a state for every source and field', async () => {
    const bundle = await collect(fakeGoogle({ rowsByResource: healthyRows() }));
    const matrix = buildCapabilityMatrix(bundle);
    assert.equal(matrix.length, SOURCES.length);
    for (const row of matrix) {
      assert.ok(Object.values(STATE).includes(row.state));
      assert.ok(Object.keys(row.fields).length > 0);
      for (const s of Object.values(row.fields)) assert.ok(Object.values(STATE).includes(s));
    }
  });
});

describe('GADS-009 collector: source- and field-level availability', () => {
  it('drops a field the provider rejects, keeps the rest, and flags the source partial', async () => {
    const http = fakeGoogle({
      rowsByResource: healthyRows(),
      failures: {
        campaign: (q) => (/campaign\.serving_status/.test(q)
          ? googleError(400, 'queryError', 'UNRECOGNIZED_FIELD', "Unrecognized field in the query: 'campaign.serving_status'.")
          : null),
      },
    });
    const bundle = await collect(http);
    const s = bundle.sources.campaign_serving;
    assert.equal(s.fields.servingStatus.state, STATE.UNSUPPORTED);
    assert.equal(s.fields.primaryStatus.state, STATE.AVAILABLE);
    assert.equal(s.state, STATE.AVAILABLE);
    assert.equal(s.partial, true);
    assert.ok(!('servingStatus' in s.rows[0]));
  });

  it('reports forbidden for a source the credential may not read, without hiding the others', async () => {
    const bundle = await collect(fakeGoogle({
      rowsByResource: healthyRows(),
      failures: { billing_setup: googleError(403, 'authorizationError', 'USER_PERMISSION_DENIED') },
    }));
    assert.equal(bundle.sources.billing_status.state, STATE.FORBIDDEN);
    assert.equal(bundle.sources.billing_status.rows.length, 0);
    assert.equal(bundle.sources.billing_status.fields.status.state, STATE.FORBIDDEN);
    assert.equal(bundle.sources.keyword_serving.state, STATE.AVAILABLE);
  });

  it('reports a whole unsupported resource, and an unavailable source on a provider error', async () => {
    const bundle = await collect(fakeGoogle({
      rowsByResource: healthyRows(),
      failures: {
        account_budget: googleError(400, 'queryError', 'BAD_RESOURCE_TYPE_IN_FROM_CLAUSE', 'Resource not supported'),
        change_event: { response: { status: 503, data: {} } },
      },
    }));
    assert.equal(bundle.sources.account_budget.state, STATE.UNSUPPORTED);
    assert.equal(bundle.sources.change_history.state, STATE.UNAVAILABLE);
    assert.equal(bundle.sources.change_history.reason, 'provider_error');
  });

  it('marks a bundle stale when it is consumed after the freshness bound', async () => {
    const bundle = await collect(fakeGoogle({ rowsByResource: healthyRows() }));
    const later = new Date(NOW.getTime() + 7 * 3600 * 1000);
    const aged = applyFreshness(bundle.sources.keyword_serving, { now: later });
    assert.equal(aged.state, STATE.STALE);
    assert.equal(aged.fields.systemServingStatus.state, STATE.STALE);
    assert.equal(aged.freshness.fresh, false);
    // The original is untouched, and a stale source can never support "no problem".
    assert.equal(bundle.sources.keyword_serving.state, STATE.AVAILABLE);
    assert.equal(canAssertNoProblem({ sources: { keyword_serving: aged } }, 'keyword_serving', ['systemServingStatus']).allowed, false);
  });

  it('truncates at the row cap and says so', async () => {
    const many = Array.from({ length: 6 }, (_, i) => ({ adGroup: { id: String(i), status: 'ENABLED' }, campaign: { id: '1' } }));
    const bundle = await collect(fakeGoogle({ rowsByResource: { ...healthyRows(), ad_group: many } }), { maxRows: 5 });
    assert.equal(bundle.sources.ad_group_serving.rowCount, 5);
    assert.equal(bundle.sources.ad_group_serving.truncated, true);
    assert.equal(canAssertNoProblem(bundle, 'ad_group_serving', ['status']).reason, 'source_truncated');
  });

  it('clamps change history to the provider retention window and says so', async () => {
    const bundle = await collect(fakeGoogle({ rowsByResource: healthyRows() }));
    assert.ok(bundle.sources.change_history.limitations.some((l) => l.startsWith('window_clamped')));
    assert.equal(bundle.sources.change_history.provenance.window.start, '2026-11-07');
  });
});

describe('GADS-009 never infers health from missing evidence', () => {
  it('refuses "no problem" for failed, empty-but-silent, unsupported and unnamed fields', async () => {
    const bundle = await collect(fakeGoogle({
      rowsByResource: healthyRows(),
      failures: { ad_group_ad: googleError(403, 'authorizationError', 'USER_PERMISSION_DENIED') },
    }));
    // Forbidden ad policy read: absence of disapproval is not evidence.
    assert.equal(canAssertNoProblem(bundle, 'ad_policy_status', ['approvalStatus']).allowed, false);
    // Billing read succeeded but billing cannot report problems: never health.
    assert.equal(canAssertNoProblem(bundle, 'billing_status', ['status']).reason, 'source_cannot_report_problems');
    assert.equal(canAssertNoProblem(bundle, 'account_budget', ['status']).allowed, false);
    // An unsupported field is not a healthy field.
    assert.equal(canAssertNoProblem(bundle, 'billing_status', ['paymentDeclineWarning']).allowed, false);
    // Fields must be named; undeclared fields and uncollected sources are refused.
    assert.equal(canAssertNoProblem(bundle, 'keyword_serving', []).reason, 'fields_must_be_named');
    assert.equal(canAssertNoProblem(bundle, 'keyword_serving', ['nope']).reason, 'field_not_declared:nope');
    assert.equal(canAssertNoProblem(bundle, 'nope', ['x']).reason, 'source_not_collected');
    // A genuinely available field on a source that can report problems is allowed.
    assert.equal(canAssertNoProblem(bundle, 'campaign_serving', ['primaryStatus']).allowed, true);
  });

  it('keeps operator statements separate, labelled and unable to stand in for API fields', async () => {
    const bundle = await collect(fakeGoogle({ rowsByResource: healthyRows() }), {
      operatorEvidence: [
        { topic: 'billing', statement: 'Billing warning shown in the Ads UI', observedAt: '2026-12-06T12:00:00Z' },
        { topic: 'billing', statement: 'old note', observedAt: '2026-11-01T12:00:00Z' },
        { topic: '', statement: 'x', observedAt: '2026-12-06T12:00:00Z' },
      ],
    });
    assert.equal(bundle.operatorEvidence.length, 2);
    assert.equal(bundle.operatorEvidence[0].evidenceClass, 'OPERATOR_ASSERTED');
    assert.equal(bundle.operatorEvidence[0].state, STATE.AVAILABLE);
    assert.equal(bundle.operatorEvidence[1].state, STATE.STALE);
    assert.equal(bundle.rejectedOperatorEvidence.length, 1);
    assert.equal(bundle.sources.billing_status.fields.paymentDeclineWarning.state, STATE.UNSUPPORTED);
  });
});

describe('GADS-009 tenant isolation', () => {
  it('returns unavailable evidence and makes no Google call when the tenant has no linked account', async () => {
    const http = fakeGoogle({ rowsByResource: healthyRows() });
    const bundle = await collect(http, { resolveAccounts: async () => [] });
    assert.equal(http.calls.length, 0);
    assert.equal(bundle.account.customerId, null);
    for (const s of Object.values(bundle.sources)) assert.equal(s.state, STATE.UNAVAILABLE);
    assert.ok(bundle.limitations.includes('no_google_ads_read_performed:NO_LINKED_ACCOUNT'));
  });

  it('ignores accounts belonging to another tenant even if a resolver returns them', async () => {
    const http = fakeGoogle({ rowsByResource: healthyRows() });
    const bundle = await collect(http, { resolveAccounts: async () => [{ ...ACCOUNT, client_id: 1 }] });
    assert.equal(http.calls.length, 0);
    assert.equal(bundle.account.customerId, null);
  });

  it('refuses to guess between several linked accounts', async () => {
    const http = fakeGoogle({ rowsByResource: healthyRows() });
    const bundle = await collect(http, { resolveAccounts: async () => [ACCOUNT, { ...ACCOUNT, id: 'a2', account_id: '999-888-7777' }] });
    assert.equal(http.calls.length, 0);
    assert.ok(bundle.limitations.includes('no_google_ads_read_performed:MULTIPLE_LINKED_ACCOUNTS'));
  });

  it('discards everything when the account read back is not the linked account', async () => {
    const rows = healthyRows();
    rows.customer = [{ customer: { id: '5550001111', status: 'ENABLED', timeZone: 'UTC' } }];
    const bundle = await collect(fakeGoogle({ rowsByResource: rows }));
    for (const s of Object.values(bundle.sources)) { assert.equal(s.rows.length, 0); assert.equal(s.state, STATE.UNAVAILABLE); }
    assert.ok(bundle.limitations.includes('no_google_ads_read_performed:ACCOUNT_IDENTITY_MISMATCH'));
    assert.equal(bundle.account.identityVerified, false);
  });

  it('passes only the requested tenant to the resolver and rejects an invalid tenant id', async () => {
    let seen = null;
    await collect(fakeGoogle({ rowsByResource: healthyRows() }), { resolveAccounts: async (q) => { seen = q; return [ACCOUNT]; } });
    assert.deepEqual(seen, { clientId: 10, platform: 'google_ads' });
    for (const bad of [0, -1, 1.5, 'x', null, undefined]) {
      await assert.rejects(() => collectDiagnosticEvidence({ tenantId: bad, resolveAccounts: async () => [ACCOUNT] }), { code: 'INVALID_TENANT' });
    }
  });

  it('reports unavailable (no read) when credentials are missing or the token request fails', async () => {
    const noToken = await collect(fakeGoogle({ rowsByResource: healthyRows() }), { resolveAccounts: async () => [{ ...ACCOUNT, refresh_token: null }] });
    assert.ok(noToken.limitations.includes('no_google_ads_read_performed:MISSING_CREDENTIALS'));
    const rejected = await collect(fakeGoogle({ tokenError: { response: { status: 400, data: {} } } }));
    for (const s of Object.values(rejected.sources)) assert.equal(s.state, STATE.UNAVAILABLE);
  });
});

describe('GADS-009 structural read-only enforcement', () => {
  it('admits only the token refresh and SELECT searches over allow-listed resources', () => {
    const url = 'https://googleads.googleapis.com/v25/customers/4171164743/googleAds:search';
    assert.equal(assertReadOnlyRequest(url, { query: 'SELECT campaign.id FROM campaign' }), 'search');
    assert.equal(assertReadOnlyRequest('https://oauth2.googleapis.com/token', { grant_type: 'refresh_token' }), 'token');
    const bad = [
      ['https://googleads.googleapis.com/v25/customers/4171164743/googleAds:mutate', { query: 'SELECT campaign.id FROM campaign' }],
      ['https://googleads.googleapis.com/v25/customers/4171164743/campaigns:mutate', {}],
      ['https://googleads.googleapis.com/v25/customers/4171164743/googleAds:searchStream', { query: 'SELECT campaign.id FROM campaign' }],
      [url, { query: 'MUTATE campaign.id FROM campaign' }],
      [url, { query: 'SELECT campaign.id FROM campaign; SELECT customer.id FROM customer' }],
      [url, { query: 'SELECT user_list.id FROM user_list' }],
      [url, { query: 'SELECT campaign.id FROM campaign', validateOnly: false }],
      [url, { query: 'SELECT a FROM campaign WHERE x IN (SELECT y FROM customer)' }],
      ['https://oauth2.googleapis.com/token', { grant_type: 'client_credentials' }],
      ['https://example.com/exfiltrate', { query: 'SELECT campaign.id FROM campaign' }],
    ];
    for (const [u, b] of bad) assert.throws(() => assertReadOnlyRequest(u, b), { code: 'READ_ONLY_VIOLATION' }, `${u} ${JSON.stringify(b)}`);
  });

  it('refuses at the transport and counts the rejection, never forwarding the request', async () => {
    const audit = { tokenRequests: 0, searchRequests: 0, rejectedRequests: 0 };
    const inner = fakeGoogle();
    const guarded = createReadOnlyHttp(inner, audit);
    assert.deepEqual(Object.keys(guarded), ['post']); // no get/put/delete/request surface
    await assert.rejects(() => guarded.post('https://googleads.googleapis.com/v25/customers/1/googleAds:mutate', {}), { code: 'READ_ONLY_VIOLATION' });
    assert.equal(inner.calls.length, 0);
    assert.equal(audit.rejectedRequests, 1);
  });

  it('every registered source is SELECT-only over an allow-listed resource', () => {
    const ctx = { start: '2026-01-01', end: '2026-01-31', historyStart: '2025-12-01', changeStart: '2026-01-01', changeEnd: '2026-01-31' };
    for (const source of SOURCES) {
      assert.ok(ALLOWED_RESOURCES.includes(source.resource), source.id);
      const q = `SELECT ${source.fields.map((f) => f.path).join(', ')} FROM ${source.from} ${source.where(ctx) ? `WHERE ${source.where(ctx)}` : ''}`;
      assert.doesNotThrow(() => assertReadOnlyRequest('https://googleads.googleapis.com/v25/customers/1/googleAds:search', { query: q }), source.id);
      assert.ok(Object.keys(source.declaredUnsupported).every((k) => typeof source.declaredUnsupported[k] === 'string'));
    }
  });

  it('uses the database only through the READ ONLY resolver, and writes nothing', async () => {
    const log = [];
    let client = 0;
    const pool = {
      async query(sql) { log.push({ sql: String(sql), pool: true }); return { rows: [] }; },
      async connect() {
        client += 1;
        let readOnly = false;
        return {
          async query(sql) {
            const text = String(sql).trim();
            if (/^BEGIN/i.test(text)) readOnly = /READ ONLY/i.test(text);
            log.push({ sql: text, readOnly, pool: false });
            if (/to_regclass/.test(text)) return { rows: [{ has_table: true, has_client_id: true }] };
            if (/FROM ad_accounts/.test(text)) return { rows: [ACCOUNT] };
            return { rows: [] };
          },
          release() {},
        };
      },
    };
    const bundle = await collectDiagnosticEvidence({ tenantId: 10, now: NOW, window: WINDOW, pool, http: fakeGoogle({ rowsByResource: healthyRows() }) });
    assert.equal(bundle.account.customerId, '4171164743');
    assert.equal(log.filter((l) => l.pool).length, 0, 'no direct pool.query');
    const MUTATION = /\b(INSERT|UPDATE|DELETE|UPSERT|MERGE|CREATE|ALTER|DROP|TRUNCATE|GRANT|REVOKE|COPY|LOCK|NEXTVAL|SETVAL)\b/i;
    for (const entry of log) assert.ok(!MUTATION.test(entry.sql), entry.sql);
    for (const entry of log.filter((l) => /FROM ad_accounts/.test(l.sql))) assert.equal(entry.readOnly, true);
  });

  it('source files contain no mutate endpoint and no database write or direct query', () => {
    const files = ['diagnosticEvidenceContract.js', 'diagnosticEvidenceSources.js', 'diagnosticEvidenceCollector.js'];
    const MUTATE = /googleAds:mutate|mutateGoogleAds|:mutate\b|\.(put|patch|delete)\(/;
    const SQL = /\b(INSERT\s+INTO|UPDATE\s+\w+\s+SET|DELETE\s+FROM|ALTER\s+TABLE|CREATE\s+TABLE)\b/i;
    for (const f of files) {
      const text = fs.readFileSync(path.join(__dirname, '..', f), 'utf8');
      // The transport guard names the forbidden endpoint only inside its own refusal text.
      const stripped = text.split('\n').filter((l) => !/ReadOnlyViolation\(/.test(l)).join('\n');
      assert.ok(!MUTATE.test(stripped), `${f} references a mutating call`);
      assert.ok(!SQL.test(text), `${f} contains a write statement`);
      assert.ok(!/pool\.query\(|\.connect\(/.test(text), `${f} touches the database directly`);
      assert.ok(!/require\(['"]\.\.\/\.\.\/db|require\(['"]\.\.\/db/.test(text), `${f} imports the shared pool`);
    }
  });
});

describe('GADS-009 integration boundaries (PR 1 adds no parallel Penny architecture)', () => {
  it('is not wired into cron, the dashboard run map, the agent roster or any production module', () => {
    const consumers = [];
    const skip = new Set(['node_modules', '.git', 'tests', 'test', 'docs']);
    (function walk(dir) {
      for (const entry of fs.readdirSync(dir, { withFileTypes: true })) {
        if (skip.has(entry.name)) continue;
        const full = path.join(dir, entry.name);
        if (entry.isDirectory()) { walk(full); continue; }
        if (!/\.(js|cjs|mjs)$/.test(entry.name)) continue;
        if (/diagnosticEvidence(Contract|Collector|Sources)\.js$/.test(entry.name)) continue;
        const text = fs.readFileSync(full, 'utf8');
        // (an unrelated campaignReview helper shares the function name; require the module or the package)
        if (/diagnosticEvidence(Contract|Collector|Sources)|buildDiagnosticCapabilityMatrix/.test(text)
          || (/collectDiagnosticEvidence/.test(text) && /penny-paid-acquisition/.test(text))) consumers.push(path.relative(ROOT, full));
      }
    }(ROOT));
    // PR 2 adds only a pure in-package consumer; production entrypoints remain untouched.
    assert.deepEqual(consumers.sort(), ['packages/penny-paid-acquisition/diagnosticBaselineSignificance.js', 'packages/penny-paid-acquisition/index.js', 'scripts/penny-gads-009/buildLiveVerification.js', 'scripts/penny-gads-009/liveCollectorVerification.js']);
  });

  it('adds no new Penny agent, cron route or scheduled workflow', () => {
    const api = fs.readFileSync(path.join(ROOT, 'routes', 'api.js'), 'utf8');
    const cron = fs.readFileSync(path.join(ROOT, 'routes', 'cron.js'), 'utf8');
    assert.ok(!/penny[_-]?diagnos/i.test(api + cron));
    assert.ok(!fs.existsSync(path.join(ROOT, 'pennyDiagnosticAgent.js')));
    const wf = fs.readFileSync(path.join(ROOT, '.github', 'workflows', 'penny-anchor-daily.yml'), 'utf8');
    assert.ok(!/^\s*schedule:/m.test(wf), 'the paused Penny schedule stays paused');
  });

  it('leaves the acquisition workspace object contract and the existing read-model exports intact', () => {
    const ws = require('../acquisitionWorkspace');
    assert.equal(ws.OBJECT_CONTRACT, 'penny_acquisition_object_v1');
    const pkg = require('..');
    for (const key of ['loadPennyAcquisitionWorkspace', 'selectPennyAcquisitionObjects', 'buildFirstPartyAcquisitionReadModel', 'googleAds']) {
      assert.ok(pkg[key], key);
    }
  });

  it('readPath tolerates camelCase and snake_case rows', () => {
    assert.equal(readPath({ campaignBudget: { amountMicros: '5' } }, 'campaign_budget.amount_micros'), '5');
    assert.equal(readPath({ campaign_budget: { amount_micros: '6' } }, 'campaign_budget.amount_micros'), '6');
    assert.equal(readPath({}, 'campaign.id'), null);
  });
});

// ═══════════════════════════════════════════════════════════════════════════
// Corrective pass (PR 1 review): A time semantics, B evidence integrity,
// C identity, D provider errors, E baseline readiness
// ═══════════════════════════════════════════════════════════════════════════

const tenantZone = (timeZone, availability = 'AVAILABLE') => async () => ({ timeZone, availability });

function collectAt(now, { accountZone = 'America/New_York', tenant = null, extra = {}, http } = {}) {
  const rows = healthyRows({ timeZone: accountZone });
  if (accountZone === undefined || accountZone === null) rows.customer = (q) => [{ customer: { id: '4171164743' } }];
  return collectDiagnosticEvidence({
    tenantId: 10, now, http: http || fakeGoogle({ rowsByResource: rows }),
    resolveAccounts: async () => [ACCOUNT],
    loadTenantTimeZone: tenant === 'throw' ? async () => { throw new Error('x'); } : tenantZone(tenant),
    ...extra,
  });
}

describe('GADS-009 A: account-local reporting semantics (GADS-008 calendar, not a second one)', () => {
  it('chooses "today" in the account zone at the midnight boundary', async () => {
    const before = await collectAt(new Date('2026-12-07T04:59:59Z'));
    const after = await collectAt(new Date('2026-12-07T05:00:00Z'));
    assert.equal(before.window.reportingToday, '2026-12-06');
    assert.equal(before.window.end, '2026-12-06');
    assert.equal(after.window.reportingToday, '2026-12-07');
    assert.equal(after.window.end, '2026-12-07');
    assert.equal(after.window.includesPartialDay, true);
    assert.ok(after.limitations.includes('window_ends_on_a_partial_day'));
  });

  it('holds across both DST transitions (spring forward and fall back)', async () => {
    // 2026-03-08 02:00 EST -> EDT. 03:30Z on the 9th is 23:30 EDT on the 8th.
    assert.equal((await collectAt(new Date('2026-03-09T03:30:00Z'))).window.end, '2026-03-08');
    assert.equal((await collectAt(new Date('2026-03-09T04:30:00Z'))).window.end, '2026-03-09');
    // 2026-11-01 02:00 EDT -> EST. 04:30Z on the 2nd is 23:30 EST on the 1st.
    assert.equal((await collectAt(new Date('2026-11-02T04:30:00Z'))).window.end, '2026-11-01');
    assert.equal((await collectAt(new Date('2026-11-02T05:30:00Z'))).window.end, '2026-11-02');
  });

  it('uses the account zone when it disagrees with the tenant zone, and says so', async () => {
    // 06:30Z: 22:30 on Dec 6 in Los Angeles, 01:30 on Dec 7 in New York.
    const b = await collectAt(new Date('2026-12-07T06:30:00Z'), { accountZone: 'America/Los_Angeles', tenant: 'America/New_York' });
    assert.equal(b.window.end, '2026-12-06');
    assert.equal(b.reportingTimeZone.source, 'google_ads_account_time_zone');
    assert.equal(b.reportingTimeZone.disagreement, true);
    assert.ok(b.limitations.includes('account_and_tenant_time_zones_differ_account_used'));
  });

  it('falls back to the tenant zone, then UTC, and flags windowed sources as not account-local', async () => {
    const tenant = await collectAt(new Date('2026-12-07T06:30:00Z'), { accountZone: null, tenant: 'America/New_York' });
    assert.equal(tenant.reportingTimeZone.source, 'tenant_time_zone');
    assert.equal(tenant.reportingTimeZone.accountTimeZoneState, STATE.UNAVAILABLE);
    assert.equal(tenant.reportingTimeZone.accountTimeZoneReason, 'time_zone_not_returned');
    assert.equal(tenant.window.end, '2026-12-07');
    assert.ok(tenant.limitations.includes('reporting_time_zone_fallback:tenant_time_zone'));
    assert.ok(tenant.sources.impression_share.limitations.includes('window_not_account_local'));

    const utc = await collectAt(new Date('2026-12-07T06:30:00Z'), { accountZone: null, tenant: 'throw' });
    assert.equal(utc.reportingTimeZone.source, 'utc_fallback');
    assert.equal(utc.reportingTimeZone.tenantTimeZoneAvailability, 'ERROR');
    assert.equal(utc.window.end, '2026-12-07');

    const invalid = await collectAt(NOW, { accountZone: 'Mars/Phobos', tenant: 'America/Chicago' });
    assert.equal(invalid.reportingTimeZone.source, 'tenant_time_zone');
    assert.equal(invalid.reportingTimeZone.accountTimeZoneReason, 'invalid_time_zone_name');
  });

  it('is the GADS-008 implementation: same result as resolveWindow for the same inputs, no calendar code of its own', async () => {
    const b = await collectAt(NOW, { tenant: 'America/New_York' });
    const reporting = resolveReportingTimeZone({ accountTimeZone: 'America/New_York', tenantTimeZone: 'America/New_York' });
    const w = resolveWindow({}, NOW, reporting);
    assert.deepEqual([b.window.start, b.window.end, b.window.days], [w.start, w.end, w.days]);
    const explicit = await collectDiagnosticEvidence({ tenantId: 10, now: NOW, window: WINDOW, http: fakeGoogle({ rowsByResource: healthyRows() }), resolveAccounts: async () => [ACCOUNT] });
    const w2 = resolveWindow(WINDOW, NOW, reporting);
    assert.deepEqual([explicit.window.start, explicit.window.end, explicit.window.days], [w2.start, w2.end, w2.days]);
    assert.equal(resolveWindow({ start: '2024-01-01', end: '2026-12-01' }, NOW, reporting).days, MAX_RECENT_WINDOW_DAYS);
    for (const f of ['diagnosticEvidenceCollector.js', 'diagnosticEvidenceContract.js', 'diagnosticEvidenceSources.js']) {
      const text = fs.readFileSync(path.join(__dirname, '..', f), 'utf8');
      assert.ok(!/Intl\.|getTimezoneOffset|toLocale(Date|Time)String|timeZone:\s*['"`]/.test(text), `${f} has its own calendar logic`);
    }
  });

  it('reads identity before any window is built or other source is read', async () => {
    const http = fakeGoogle({ rowsByResource: healthyRows() });
    await collect(http);
    const searches = http.calls.filter((c) => /googleAds:search/.test(c.url));
    assert.equal(searches[0].body.query, 'SELECT customer.id, customer.time_zone FROM customer');
    assert.ok(searches.slice(1).every((c) => c.body.query !== searches[0].body.query));
  });

  it('rejects malformed explicit windows before any I/O, without repairing, swapping or capping them', async () => {
    const bad = [
      { start: '2026-13-01', end: '2026-12-01' },
      { start: '2026-02-30', end: '2026-03-01' },
      { start: '2026-12-02', end: '2026-12-01' },
      { start: '2026-12-01' },
      { start: '2026-12-01', end: 'yesterday' },
      { start: '2024-01-01', end: '2026-12-01' }, // > 400 days
      'last week',
      [],
    ];
    for (const w of bad) {
      const http = fakeGoogle({ rowsByResource: healthyRows() });
      let resolved = false;
      await assert.rejects(() => collectDiagnosticEvidence({ tenantId: 10, now: NOW, window: w, http, resolveAccounts: async () => { resolved = true; return [ACCOUNT]; } }), { code: 'INVALID_WINDOW' }, JSON.stringify(w));
      assert.equal(http.calls.length, 0);
      assert.equal(resolved, false);
    }
    for (const d of [0, -3, 1.5, '7', 401]) assert.throws(() => validateWindowInput({ windowDays: d }), { code: 'INVALID_WINDOW' });
    assert.throws(() => validateWindowInput({ window: WINDOW, windowDays: 5 }), { code: 'INVALID_WINDOW' });
  });

  it('rejects a window that ends after today in the reporting zone', async () => {
    // New York is still on Dec 6 at 04:59Z, so a window ending Dec 7 is in the future there (but not in UTC).
    await assert.rejects(() => collectDiagnosticEvidence({
      tenantId: 10, now: new Date('2026-12-07T04:59:00Z'), window: { start: '2026-12-01', end: '2026-12-07' },
      http: fakeGoogle({ rowsByResource: healthyRows() }), resolveAccounts: async () => [ACCOUNT],
    }), { code: 'INVALID_WINDOW', reason: 'window_in_future', reportingToday: '2026-12-06' });
  });
});

describe('GADS-009 B: a successful query does not establish a field', () => {
  function withRows(over) { return { ...healthyRows(), ...over }; }
  const dailyRow = (metrics, date = '2026-12-05') => ({ campaign: { id: '1' }, segments: { date }, metrics });

  it('keeps an explicit zero apart from a zero that is only a protobuf default', async () => {
    const b = await collect(fakeGoogle({ rowsByResource: withRows({
      campaign: (q) => (/search_impression_share/.test(q) && /segments\.date/.test(q) && /clicks/.test(q)
        ? [dailyRow({ impressions: '10', clicks: '0', costMicros: '0', conversions: 0 }, '2026-12-04'), dailyRow({ impressions: '10' }, '2026-12-05')]
        : healthyRows().campaign(q)),
    }) }));
    const [explicit, omitted] = b.sources.daily_metrics.rows;
    assert.equal(explicit.clicks, 0);
    assert.ok(!(explicit._omitted || []).includes('clicks'));
    assert.equal(omitted.clicks, 0);
    assert.ok(omitted._omitted.includes('clicks'));
    assert.deepEqual([b.sources.daily_metrics.fields.clicks.coverage.returned, b.sources.daily_metrics.fields.clicks.coverage.omitted], [1, 1]);
  });

  it('never turns an omitted share, quality score or money field into zero', async () => {
    const b = await collect(fakeGoogle({ rowsByResource: withRows({
      campaign: (q) => (/search_impression_share/.test(q) && !/clicks/.test(q)
        ? [{ campaign: { id: '1' }, metrics: { impressions: '5' } }] : healthyRows().campaign(q)),
      ad_group_criterion: [{ adGroupCriterion: { criterionId: '1', keyword: { text: 'k' }, status: 'ENABLED', systemServingStatus: 'ELIGIBLE' }, adGroup: { id: '1' }, campaign: { id: '1' } }],
    }) }));
    const share = b.sources.impression_share.rows[0];
    assert.equal(share.searchImpressionShare, null);
    assert.ok(share._omitted.includes('searchImpressionShare'));
    assert.equal(b.sources.keyword_serving.rows[0].qualityScore, null);
    assert.equal(b.sources.impression_share.fields.searchImpressionShare.state, STATE.UNAVAILABLE);
    assert.equal(b.sources.impression_share.fields.searchImpressionShare.reason, 'never_returned_by_provider');
    assert.equal(canAssertNoProblem(b, 'impression_share', ['searchImpressionShare']).allowed, false);
    assert.equal(canAssertNoProblem(b, 'keyword_serving', ['qualityScore']).allowed, false);
  });

  it('distinguishes false from not-returned for booleans, and flags the default', async () => {
    const rows = healthyRows();
    rows.customer = (q) => (/segments\./.test(q) ? [] : [{ customer: { id: '4171164743', timeZone: 'America/New_York', autoTaggingEnabled: false } }]);
    const explicitFalse = await collect(fakeGoogle({ rowsByResource: rows }));
    assert.equal(explicitFalse.sources.account_status.rows[0].autoTaggingEnabled, false);
    assert.ok(!(explicitFalse.sources.account_status.rows[0]._omitted || []).includes('autoTaggingEnabled'));
    rows.customer = (q) => (/segments\./.test(q) ? [] : [{ customer: { id: '4171164743', timeZone: 'America/New_York' } }]);
    const omitted = await collect(fakeGoogle({ rowsByResource: rows }));
    assert.equal(omitted.sources.account_status.rows[0].autoTaggingEnabled, false);
    assert.ok(omitted.sources.account_status.rows[0]._omitted.includes('autoTaggingEnabled'));
  });

  it('reads an empty repeated field as "none" only when its status companion was returned', async () => {
    const ad = (policySummary) => ({ adGroupAd: { ad: { id: '5' }, status: 'ENABLED', policySummary }, adGroup: { id: '1' }, campaign: { id: '1' } });
    const ok = await collect(fakeGoogle({ rowsByResource: withRows({ ad_group_ad: [ad({ approvalStatus: 'APPROVED', reviewStatus: 'REVIEWED' })] }) }));
    assert.equal(ok.sources.ad_policy_status.rows[0].policyTopicEntries.length, 0);
    assert.equal(canAssertNoProblem(ok, 'ad_policy_status', ['approvalStatus', 'policyTopicEntries']).allowed, true);
    // No approval status returned: an empty list proves nothing.
    const noStatus = await collect(fakeGoogle({ rowsByResource: withRows({ ad_group_ad: [ad({})] }) }));
    assert.equal(canAssertNoProblem(noStatus, 'ad_policy_status', ['policyTopicEntries']).allowed, false);
    assert.equal(canAssertNoProblem(noStatus, 'ad_policy_status', ['approvalStatus']).allowed, false);
  });

  it('refuses reassurance from partial coverage: one keyword with no serving status hides a limited keyword', async () => {
    const kw = (id, serving) => ({ adGroupCriterion: { criterionId: id, keyword: { text: `k${id}` }, status: 'ENABLED', ...(serving ? { systemServingStatus: serving } : {}) }, adGroup: { id: '1' }, campaign: { id: '1' } });
    const b = await collect(fakeGoogle({ rowsByResource: withRows({ ad_group_criterion: [kw('1', 'ELIGIBLE'), kw('2', null)] }) }));
    assert.equal(b.sources.keyword_serving.fields.systemServingStatus.coverage.complete, false);
    assert.equal(b.sources.keyword_serving.coverageIncomplete, true);
    assert.match(canAssertNoProblem(b, 'keyword_serving', ['systemServingStatus']).reason, /^field_not_returned_for_every_row/);
    const full = await collect(fakeGoogle({ rowsByResource: withRows({ ad_group_criterion: [kw('1', 'ELIGIBLE'), kw('2', 'RARELY_SERVED')] }) }));
    // Complete coverage permits a statement about the field, but the caller still sees RARELY_SERVED in the rows.
    assert.equal(canAssertNoProblem(full, 'keyword_serving', ['systemServingStatus']).allowed, true);
    assert.ok(full.sources.keyword_serving.rows.some((r) => r.systemServingStatus === 'RARELY_SERVED'));
  });

  it('treats a field never returned for any row as unavailable, not as a successful empty value', async () => {
    const b = await collect(fakeGoogle({ rowsByResource: withRows({
      campaign: (q) => (!/segments\.date/.test(q) ? [{ campaign: { id: '1', name: 'C', status: 'ENABLED' } }] : healthyRows().campaign(q)),
    }) }));
    const s = b.sources.campaign_serving;
    assert.equal(s.fields.primaryStatus.state, STATE.UNAVAILABLE);
    assert.equal(s.fields.primaryStatus.reason, 'never_returned_by_provider');
    assert.equal(s.fields.name.state, STATE.AVAILABLE);
    assert.equal(s.partial, true);
    assert.equal(canAssertNoProblem(b, 'campaign_serving', ['primaryStatus']).allowed, false);
    assert.equal(canAssertNoProblem(b, 'campaign_serving', ['primaryStatusReasons']).allowed, false);
  });

  it('defines empty-result semantics per source: absence of entities is never health', async () => {
    const b = await collect(fakeGoogle({ rowsByResource: withRows({ ad_group_criterion: [], ad_group: [], conversion_action: [], change_event: [], billing_setup: [] }) }));
    for (const [id, field] of [['keyword_serving', 'systemServingStatus'], ['ad_group_serving', 'status'], ['conversion_actions', 'status']]) {
      assert.equal(b.sources[id].emptyResultMeaning, 'entities_absent');
      assert.equal(canAssertNoProblem(b, id, [field]).reason, 'empty_result_is_not_evidence_of_health', id);
    }
    assert.equal(b.sources.billing_status.emptyResultMeaning, 'not_evidence');
    // Observed-none sources: empty IS the observation, within their window.
    assert.equal(b.sources.change_history.emptyResultMeaning, 'none_in_retained_window');
    assert.equal(canAssertNoProblem(b, 'change_history', ['changeDateTime']).allowed, true);
    assert.ok(b.sources.change_history.limitations.some((l) => l.startsWith('window_clamped')));
  });

  it('marks a truncated daily series incomplete and never lets it support a conclusion', async () => {
    const many = Array.from({ length: 4 }, (_, i) => dailyRow({ impressions: '1' }, `2026-12-0${i + 1}`));
    const b = await collect(fakeGoogle({ rowsByResource: withRows({
      campaign: (q) => (/search_impression_share/.test(q) && /clicks/.test(q) ? many : healthyRows().campaign(q)),
    }) }), { maxRows: 3 });
    assert.equal(b.sources.daily_metrics.truncated, true); // an explicit caller cap bounds the series too
    assert.equal(canAssertNoProblem(b, 'daily_metrics', ['impressions']).reason, 'source_truncated');
    const tiny = await collect(fakeGoogle({ rowsByResource: withRows({ ad_group: Array.from({ length: 4 }, (_, i) => ({ adGroup: { id: String(i), status: 'ENABLED' }, campaign: { id: '1' } })) }) }), { maxRows: 3 });
    assert.equal(tiny.sources.ad_group_serving.truncated, true);
    assert.equal(canAssertNoProblem(tiny, 'ad_group_serving', ['status']).reason, 'source_truncated');
    assert.equal(b.sources.daily_metrics.windowCoverage.basis, 'days_without_activity_have_no_rows');
  });
});

describe('GADS-009 C: account identity is mandatory and ownership is positively established', () => {
  const searches = (http) => http.calls.filter((c) => /googleAds:search/.test(c.url));

  it('still reads and enforces identity when sourceIds selects a subset', async () => {
    const http = fakeGoogle({ rowsByResource: healthyRows() });
    const b = await collect(http, { sourceIds: ['keyword_serving'] });
    assert.equal(b.identity.established, true);
    assert.equal(b.account.identityVerified, true);
    assert.deepEqual(Object.keys(b.sources), ['keyword_serving']);
    assert.equal(searches(http)[0].body.query, 'SELECT customer.id, customer.time_zone FROM customer');

    const rows = healthyRows();
    rows.customer = [{ customer: { id: '5550001111', timeZone: 'UTC' } }];
    const mismatch = fakeGoogle({ rowsByResource: rows });
    const m = await collect(mismatch, { sourceIds: ['keyword_serving'] });
    assert.equal(searches(mismatch).length, 1, 'nothing else is collected after an identity mismatch');
    assert.equal(m.identity.established, false);
    assert.equal(m.identity.reason, 'ACCOUNT_IDENTITY_MISMATCH');
    for (const s of Object.values(m.sources)) assert.equal(s.rows.length, 0);
  });

  it('stops when identity cannot be established: unavailable, forbidden, missing id, no row, several rows', async () => {
    const cases = [
      ['unavailable', { failures: { customer: { response: { status: 503, data: {} } } } }],
      ['forbidden', { failures: { customer: googleError(403, 'authorizationError', 'USER_PERMISSION_DENIED') } }],
      ['id missing', { rowsByResource: { customer: [{ customer: { timeZone: 'UTC' } }] } }],
      ['no row', { rowsByResource: { customer: [] } }],
      ['ambiguous', { rowsByResource: { customer: [{ customer: { id: '4171164743' } }, { customer: { id: '4171164743' } }] } }],
    ];
    for (const [label, cfg] of cases) {
      const http = fakeGoogle({ rowsByResource: healthyRows(), ...cfg, ...(cfg.rowsByResource ? { rowsByResource: { ...healthyRows(), ...cfg.rowsByResource } } : {}) });
      const b = await collect(http);
      assert.equal(searches(http).length, 1, `${label}: only the identity read happened`);
      assert.equal(b.identity.established, false, label);
      assert.equal(b.account.identityVerified, false, label);
      assert.equal(b.window, null, `${label}: no window is built without identity`);
      for (const s of Object.values(b.sources)) { assert.notEqual(s.state, STATE.AVAILABLE, label); assert.equal(s.rows.length, 0); }
    }
  });

  it('rejects missing or mismatched tenant ownership instead of accepting it, including mixed resolver output', async () => {
    const http = fakeGoogle({ rowsByResource: healthyRows() });
    const cases = {
      'client_id missing': [{ ...ACCOUNT, client_id: undefined }],
      'client_id null': [{ ...ACCOUNT, client_id: null }],
      'client_id blank': [{ ...ACCOUNT, client_id: '' }],
      'foreign tenant': [{ ...ACCOUNT, client_id: 1 }],
      'mixed own + foreign': [ACCOUNT, { ...ACCOUNT, id: 'a2', account_id: '999-888-7777', client_id: 1 }],
      'mixed own + missing': [ACCOUNT, { ...ACCOUNT, id: 'a3', client_id: undefined }],
    };
    for (const [label, rows] of Object.entries(cases)) {
      const b = await collect(http, { resolveAccounts: async () => rows });
      assert.equal(b.account.customerId, null, label);
      assert.ok(b.limitations.includes('no_google_ads_read_performed:TENANT_OWNERSHIP_UNVERIFIED'), label);
      assert.ok(b.rejectedAccounts.length >= 1, label);
    }
    assert.equal(http.calls.length, 0, 'no Google call for any of them');
  });

  it('ignores non-Google, inactive and malformed account rows without treating them as ownership problems', async () => {
    const rows = [
      { ...ACCOUNT, platform: 'meta_ads', account_id: '111' },
      { ...ACCOUNT, platform: undefined },
      { ...ACCOUNT, is_active: false },
      { ...ACCOUNT, account_id: 'abc/../x' },
    ];
    const b = await collect(fakeGoogle({ rowsByResource: healthyRows() }), { resolveAccounts: async () => rows });
    assert.ok(b.limitations.includes('no_google_ads_read_performed:NO_LINKED_ACCOUNT'));
    assert.deepEqual(b.rejectedAccounts.map((r) => r.reason), ['platform_not_google_ads', 'platform_not_google_ads', 'account_inactive', 'account_id_invalid']);
    assert.equal(vetAccounts([ACCOUNT], 10).accepted.length, 1);
  });
});

describe('GADS-009 D: provider error semantics', () => {
  it('keeps unsupported field, incompatible combination, unsupported resource and rejected query apart', () => {
    const k = (e) => classifyReadFailure(e).kind;
    assert.equal(k(googleError(400, 'queryError', 'UNRECOGNIZED_FIELD', "Unrecognized field 'a.b'")), FAILURE_KIND.UNSUPPORTED_FIELD);
    assert.equal(k(googleError(400, 'queryError', 'PROHIBITED_FIELD_COMBINATION_IN_SELECT_CLAUSE')), FAILURE_KIND.INCOMPATIBLE_QUERY);
    assert.equal(k(googleError(400, 'queryError', 'PROHIBITED_SEGMENT_IN_SELECT_OR_WHERE_CLAUSE')), FAILURE_KIND.INCOMPATIBLE_QUERY);
    assert.equal(k(googleError(400, 'queryError', 'BAD_RESOURCE_TYPE_IN_FROM_CLAUSE')), FAILURE_KIND.UNSUPPORTED_RESOURCE);
    assert.equal(k(googleError(400, 'queryError', 'INVALID_DATE_FORMAT')), FAILURE_KIND.QUERY_REJECTED);
    // Only a genuinely unsupported field/resource is "unsupported"; a bad combination is our query, not the provider's capability.
    assert.equal(classifyReadFailure(googleError(400, 'queryError', 'PROHIBITED_FIELD_COMBINATION_IN_SELECT_CLAUSE')).state, STATE.UNAVAILABLE);
    assert.equal(classifyReadFailure(googleError(400, 'queryError', 'UNRECOGNIZED_FIELD')).state, STATE.UNSUPPORTED);
  });

  it('does not reduce a disabled or suspended account to a credential-scope failure', () => {
    const disabled = classifyReadFailure(googleError(403, 'authorizationError', 'CUSTOMER_NOT_ENABLED', 'The customer account can not be accessed because it is not yet enabled or has been deactivated.'));
    assert.equal(disabled.kind, FAILURE_KIND.ACCOUNT_NOT_ENABLED);
    assert.equal(disabled.operational, true);
    assert.equal(disabled.state, STATE.UNAVAILABLE);
    assert.notEqual(disabled.reason, 'credential_scope_does_not_permit_read');
    const suspended = classifyReadFailure(googleError(403, 'authorizationError', 'ACTION_NOT_PERMITTED_FOR_SUSPENDED_ACCOUNT'));
    assert.equal(suspended.kind, FAILURE_KIND.ACCOUNT_SUSPENDED);
    assert.equal(suspended.operational, true);
    const denied = classifyReadFailure(googleError(403, 'authorizationError', 'USER_PERMISSION_DENIED'));
    assert.equal(denied.kind, FAILURE_KIND.FORBIDDEN);
    assert.equal(denied.state, STATE.FORBIDDEN);
    assert.equal(denied.operational, false);
    assert.equal(classifyReadFailure(googleError(403, 'authorizationError', 'DEVELOPER_TOKEN_NOT_APPROVED')).kind, FAILURE_KIND.DEVELOPER_TOKEN);
  });

  it('preserves provider codes and a sanitized message, never secrets', () => {
    const e = googleError(400, 'queryError', 'UNRECOGNIZED_FIELD', "bad 'campaign.x' refresh_token=1//abcdef0123456789abcdef0123456789abcdef and AbCdEfGhIjKlMnOpQrStUvWxYz0123456789");
    const c = classifyReadFailure(e);
    assert.deepEqual(c.providerCodes, [{ group: 'queryError', code: 'UNRECOGNIZED_FIELD' }]);
    assert.ok(!/abcdef0123456789|AbCdEfGh/.test(c.providerMessage));
    assert.ok(c.providerMessage.length <= 240);
    assert.equal(sanitizeProviderMessage('word '.repeat(100)).length, 240);
    assert.equal(sanitizeProviderMessage('x'.repeat(500)), '[redacted]');
  });

  it('records the code and reason on the source, and an operational failure stops collection and is signalled', async () => {
    const http = fakeGoogle({
      rowsByResource: healthyRows(),
      failures: { campaign: googleError(403, 'authorizationError', 'CUSTOMER_NOT_ENABLED', 'deactivated') },
    });
    const b = await collect(http);
    const failed = b.sources.campaign_serving;
    assert.equal(failed.failure.kind, FAILURE_KIND.ACCOUNT_NOT_ENABLED);
    assert.deepEqual(failed.failure.providerCodes, [{ group: 'authorizationError', code: 'CUSTOMER_NOT_ENABLED' }]);
    assert.equal(failed.state, STATE.UNAVAILABLE);
    assert.deepEqual(b.operationalSignals.map((s) => [s.sourceId, s.kind]), [['campaign_serving', 'account_not_enabled']]);
    const stoppedAfter = Object.keys(b.sources).indexOf('campaign_serving');
    for (const [i, id] of Object.keys(b.sources).entries()) {
      if (i > stoppedAfter) assert.match(b.sources[id].reason, /^collection_stopped:/, id);
    }
    // account_status ran before the failure and is still reported as read.
    assert.equal(b.sources.account_status.state, STATE.AVAILABLE);
  });

  it('removes only fields the provider names, records each removal with its code, and bounds the removals', async () => {
    const http = fakeGoogle({
      rowsByResource: healthyRows(),
      failures: {
        campaign: (q) => (/campaign\.serving_status/.test(q) && !/segments/.test(q)
          ? googleError(400, 'queryError', 'UNRECOGNIZED_FIELD', "Unrecognized field in the query: 'campaign.serving_status'.") : null),
      },
    });
    const b = await collect(http);
    const s = b.sources.campaign_serving;
    assert.deepEqual(s.fieldRemovals.map((r) => r.name), ['servingStatus']);
    assert.deepEqual(s.fieldRemovals[0].providerCodes, [{ group: 'queryError', code: 'UNRECOGNIZED_FIELD' }]);
    assert.equal(s.fields.servingStatus.state, STATE.UNSUPPORTED);
    assert.deepEqual(s.attempts.map((a) => a.outcome), ['failed', 'ok']);
    assert.equal(buildCapabilityMatrix(b).find((r) => r.sourceId === 'campaign_serving').fieldRemovals[0].name, 'servingStatus');

    // Too many removals: refuse to hollow the source out quietly.
    const many = fakeGoogle({
      rowsByResource: healthyRows(),
      failures: { campaign: (q) => (!/segments/.test(q)
        ? googleError(400, 'queryError', 'UNRECOGNIZED_FIELD', "x 'campaign.serving_status' 'campaign.primary_status' 'campaign.primary_status_reasons' 'campaign.start_date' 'campaign.end_date'") : null) },
    });
    const hollow = (await collect(many)).sources.campaign_serving;
    assert.equal(hollow.state, STATE.UNAVAILABLE);
    assert.equal(hollow.reason, 'too_many_field_removals');
    assert.equal(hollow.fieldRemovals.length, 0);
  });

  it('never retries or removes fields for permission, account or incompatible-query failures', async () => {
    for (const [err, expected] of [
      [googleError(403, 'authorizationError', 'USER_PERMISSION_DENIED', "denied 'campaign.name'"), STATE.FORBIDDEN],
      [googleError(400, 'queryError', 'PROHIBITED_FIELD_COMBINATION_IN_SELECT_CLAUSE', "bad combo 'campaign.name' 'campaign.status'"), STATE.UNAVAILABLE],
    ]) {
      const http = fakeGoogle({ rowsByResource: healthyRows(), failures: { ad_group: err } });
      const b = await collect(http);
      const adGroupCalls = http.calls.filter((c) => /FROM ad_group\b/.test(c.body && c.body.query || '') && !/ad_group_/.test(c.body.query.split('FROM')[1].split(' ')[1] || '')).length;
      assert.equal(adGroupCalls, 1);
      assert.equal(b.sources.ad_group_serving.state, expected);
      assert.equal(b.sources.ad_group_serving.fieldRemovals.length, 0);
    }
    const incompatible = (await collect(fakeGoogle({ rowsByResource: healthyRows(), failures: { ad_group: googleError(400, 'queryError', 'PROHIBITED_FIELD_COMBINATION_IN_SELECT_CLAUSE') } }))).sources.ad_group_serving;
    assert.equal(incompatible.reason, 'incompatible_query_combination');
    assert.notEqual(incompatible.state, STATE.UNSUPPORTED);
  });

  it('enforces a request budget and treats an exhausted budget as a defect, not a result', async () => {
    await assert.rejects(() => collect(fakeGoogle({ rowsByResource: healthyRows() }), { maxSearchRequests: 3 }), { code: 'REQUEST_BUDGET_EXCEEDED' });
  });
});

describe('GADS-009 E: baseline readiness (history sufficiency)', () => {
  it('computes what both baseline methods need, and 84 days is not enough beyond a 7-day window', () => {
    assert.deepEqual([requiredHistoryDays(7).priorPeriod, requiredHistoryDays(7).trailingMedian], [14, 63]);
    assert.equal(requiredHistoryDays(14).requiredDays, 14 + 8 * 14);
    assert.equal(requiredHistoryDays(28).requiredDays, 28 + 8 * 28);
    assert.equal(requiredHistoryDays(30).requiredDays, 30 + 8 * 35);
    assert.equal(requiredHistoryDays(8).requiredDays, 8 + 8 * 14);
    for (let L = 8; L <= 400; L += 1) assert.ok(requiredHistoryDays(L).requiredDays > 84, `L=${L}`);
    assert.ok(requiredHistoryDays(7).requiredDays <= 84);
  });

  it('collects as much daily history as the window requires, and records coverage', async () => {
    const b = await collect(fakeGoogle({ rowsByResource: healthyRows() }), { window: undefined, windowDays: 30 });
    const need = requiredHistoryDays(30);
    assert.equal(b.historyCoverage.requiredDays.requiredDays, need.requiredDays);
    assert.equal(b.window.historyDays, need.requiredDays);
    assert.deepEqual(b.historyCoverage.satisfied, { priorPeriod: true, trailingMedian: true });
    assert.equal(b.historyCoverage.limitedByCap, false);
    assert.equal(b.historyCoverage.observed.basis, 'earliest_row_is_not_proof_of_activation_date');
    // The series query really asks for that depth.
    assert.equal(b.sources.daily_metrics.provenance.window.start, b.window.historyStart);
  });

  it('discloses insufficient coverage when the cap prevents the depth, rather than pretending', async () => {
    const b = await collect(fakeGoogle({ rowsByResource: healthyRows() }), { window: undefined, windowDays: 120 });
    assert.equal(b.window.historyDays, MAX_HISTORY_DAYS);
    assert.equal(b.historyCoverage.limitedByCap, true);
    assert.deepEqual(b.historyCoverage.satisfied, { priorPeriod: true, trailingMedian: false });
    assert.ok(b.historyCoverage.requiredDays.trailingMedian > MAX_HISTORY_DAYS);
  });

  it('reports observed history start without treating it as an activation date', async () => {
    const b = await collect(fakeGoogle({ rowsByResource: healthyRows() }));
    assert.equal(b.historyCoverage.observed.earliestRowDate, '2026-12-05');
    assert.equal(b.historyCoverage.observed.spansTrailingMedianRequirement, false);
  });
});

describe('GADS-009 operator live verification script', () => {
  const { build, buildHeredoc, OUT, HEREDOC_OUT } = require('../../../scripts/penny-gads-009/buildLiveVerification');
  it('is generated from the collector modules and stays in sync with them', () => {
    assert.equal(fs.readFileSync(OUT, 'utf8'), build(), 'run: node scripts/penny-gads-009/buildLiveVerification.js');
  });
  it('the copy-paste heredoc is in sync, quoted, self-contained and needs nothing from the repo', () => {
    const h = fs.readFileSync(HEREDOC_OUT, 'utf8');
    assert.equal(h, buildHeredoc());
    assert.match(h, /^node - --confirm-production --window-days=14 <<'PENNY_GADS_009_EOF'\n/);
    assert.ok(h.endsWith('\nPENNY_GADS_009_EOF\n'));
    assert.equal(h.split('\n').filter((l) => l === 'PENNY_GADS_009_EOF').length, 1);
    // No require of any scripts/ or tests/ file; only deployed package modules, db, dotenv and bare dependencies.
    assert.ok(!/require\([^)]*scripts\//.test(h));
    const r = require('child_process').spawnSync('bash', ['-c', `cd ${require('os').tmpdir()} && ${h.replace('--confirm-production --window-days=14', '')}`], { encoding: 'utf8', env: { ...process.env, PENNY_VERIFY_APP_DIR: '' } });
    assert.equal(r.status, 1, r.stdout + r.stderr); // not in an app dir: refuses cleanly, no crash dump
    assert.match(r.stderr, /run from the deployed app directory/);
  });

  it('is read-only by construction: no mutate endpoint, no SQL write verb, refuses without confirmation', () => {
    const text = fs.readFileSync(OUT, 'utf8');
    assert.ok(!/:mutate|googleAds:mutate|\.post\([^)]*mutate/i.test(text.replace(/mutate(Requests| endpoints?)/gi, '')));
    assert.match(text, /READ_ONLY_SQL_GUARD/);
    const r = require('child_process').spawnSync(process.execPath, [OUT], { encoding: 'utf8' });
    assert.equal(r.status, 2);
    assert.match(r.stdout, /Read-only/);
  });
});

describe('GADS-009 truncation never looks like complete evidence', () => {
  const series = (n) => Array.from({ length: n }, (_, i) => ({ campaign: { id: '1' }, segments: { date: new Date(Date.UTC(2026, 11, 6) - i * 86400000).toISOString().slice(0, 10) }, metrics: { impressions: '5', clicks: '1', costMicros: '1', conversions: 0 } }));
  const rows = (n) => ({ ...healthyRows(), campaign: (q) => (/search_impression_share/.test(q) && /metrics\.clicks/.test(q) ? series(n) : healthyRows().campaign(q)) });

  it('an explicit row cap bounds every source, including the daily series with its own larger default', async () => {
    const http = fakeGoogle({ rowsByResource: rows(300) });
    const b = await collect(http, { maxRows: 200 });
    const daily = b.sources.daily_metrics;
    assert.equal(daily.truncated, true);
    assert.equal(daily.rows.length, 200);
    assert.ok(http.calls.some((c) => /LIMIT 201\b/.test((c.body || {}).query || '')));
    assert.equal(daily.windowCoverage.complete, false);
    assert.equal(canAssertNoProblem(b, 'daily_metrics', ['impressions']).reason, 'source_truncated');
  });

  it('reports truncation, affected fields, baseline coverage and limitations in the bundle', async () => {
    const b = await collect(fakeGoogle({ rowsByResource: rows(300) }), { windowDays: 14, window: undefined, maxRows: 200 });
    assert.equal(b.truncation.any, true);
    const t = b.truncation.sources.find((s) => s.sourceId === 'daily_metrics');
    assert.equal(t.rowCap, 200);
    assert.ok(t.affectedFields.includes('impressions') && t.affectedFields.includes('clicks'));
    assert.ok(b.limitations.includes('source_truncated:daily_metrics'));
    assert.ok(b.limitations.includes('history_truncated_baselines_not_established'));
    assert.equal(b.historyCoverage.truncated, true);
    assert.deepEqual(b.historyCoverage.satisfied, { priorPeriod: false, trailingMedian: false });
    // sources that were not truncated are unaffected
    assert.equal(b.truncation.sources.some((s) => s.sourceId === 'campaign_serving'), false);
  });

  it('a complete series still satisfies the baselines and reports no truncation', async () => {
    const b = await collect(fakeGoogle({ rowsByResource: rows(5) }), { windowDays: 14, window: undefined, maxRows: 200 });
    assert.equal(b.truncation.any, false);
    assert.equal(b.historyCoverage.truncated, false);
    assert.deepEqual(b.historyCoverage.satisfied, { priorPeriod: true, trailingMedian: true });
  });
});
