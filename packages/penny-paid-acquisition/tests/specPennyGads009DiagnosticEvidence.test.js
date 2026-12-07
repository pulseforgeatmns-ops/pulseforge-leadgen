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
  FRESHNESS_BOUND_MS,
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
} = require('../diagnosticEvidenceCollector');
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

function healthyRows() {
  return {
    customer: (q) => (/customer\.id/.test(q) && !/segments\./.test(q)
      ? [{ customer: { id: '4171164743', descriptiveName: 'Anchor', status: 'ENABLED', timeZone: 'America/New_York', currencyCode: 'USD', testAccount: false, autoTaggingEnabled: true, finalUrlSuffix: 'campaign_id={campaignid}' } }]
      : [{ segments: { conversionAction: 'customers/1/conversionActions/9', conversionActionName: 'Quote' }, metrics: { allConversions: 2 } }]),
    campaign: (q) => (/segments\.date/.test(q) && /search_impression_share/.test(q)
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
    assert.deepEqual(Object.keys(bundle.sources).sort(), SOURCES.map((s) => s.id).sort());
    assert.equal(bundle.requestAudit.tokenRequests, 1);
    assert.equal(bundle.requestAudit.searchRequests, SOURCES.length);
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
    assert.deepEqual(bundle.sources.impression_share.provenance.window, { start: '2026-11-10', end: '2026-12-06' });
    assert.equal(bundle.sources.impression_share.rows[0].searchImpressionShare, 0.31);
    assert.equal(bundle.sources.daily_metrics.provenance.window.start, '2026-09-14'); // 84 days back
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
    assert.deepEqual(consumers.sort(), ['packages/penny-paid-acquisition/index.js']);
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
