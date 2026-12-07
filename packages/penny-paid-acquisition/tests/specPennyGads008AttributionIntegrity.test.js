'use strict';

/**
 * PENNY-GADS-008 — Acquisition Attribution Integrity.
 *
 * One describe per acceptance category (1–15). Everything here is offline:
 * Google Ads is a fake HTTP transport, PostgreSQL is a disposable local
 * instance (category 3), and the Anchor site scripts run in a vm sandbox.
 */

const { describe, it, before, after } = require('node:test');
const assert = require('node:assert/strict');
const fs = require('fs');
const path = require('path');
const vm = require('vm');

const REPO_ROOT = path.resolve(__dirname, '../../..');

const {
  CAMPAIGN_ID_PARAMS,
  GOOGLE_CAMPAIGN_ID: CAPTURE_CAMPAIGN_ID,
  ATTRIBUTION_SCOPE: CAPTURE_SCOPE,
  parseQueryAttribution,
  sanitizeAttributionFields,
  mergeSessionAttribution,
  buildAttributionRecord,
  hasPaidAttributionSignals,
  classifyLeadSource,
} = require('../../../lib/walkthroughAttribution');
const {
  ATTRIBUTION_SCOPE,
  ATTRIBUTION_CLASS,
  RECONCILIATION_STATUS,
  TIME_ZONE_SOURCE,
  DATE_SEMANTICS,
  CAMPAIGN_VERIFICATION,
  READ_MODEL,
  READ_MODEL_COMPATIBLE_WITH,
  dayOf,
  inWindow,
  resolveWindow,
  resolveReportingTimeZone,
  buildFirstPartyAcquisitionReadModel,
  loadTenantTimeZone,
} = require('../firstPartyAcquisitionReadModel');
const {
  CAMPAIGN_SCOPE,
  readGoogleAdsGate2PlatformEvidence,
} = require('../adapters/googleAdsGate2Evidence');
const {
  OBJECT_CONTRACT,
  OBJECT_IDS,
  OBJECT_TYPES,
  buildPennyAcquisitionWorkspace,
  loadPennyAcquisitionWorkspace,
} = require('../acquisitionWorkspace');
const F = require('./fixtures/milanFirstPartyFixture');

const NY = 'America/New_York';
const CAMPAIGN = '23345678901';
const OBSERVED_AT = '2026-11-20T15:00:00.000Z';

function build({ bundle = F.milanBundle(), platform = F.anchorPlatform(), window = F.WINDOW, tenantId = F.TENANT, tenantTimeZone = null, now = F.NOW } = {}) {
  return buildFirstPartyAcquisitionReadModel({ tenantId, bundle, platform, window, tenantTimeZone, now });
}

function nyPlatform(overrides = {}) {
  return F.anchorPlatform({ ...overrides, top: { accountTimeZone: NY, campaignScope: 'historical', ...(overrides.top || {}) } });
}

/** A Google Ads walkthrough capture as the server now records it. */
function capturedRecord(query, { observedAt = OBSERVED_AT, landedAt = null } = {}) {
  const raw = parseQueryAttribution(query) || {};
  raw.landing_page_url = `https://goanchorcleaning.com/${query}`;
  if (landedAt) raw.landed_at = landedAt;
  return buildAttributionRecord(raw, { observedAt });
}

function campaignSubject({ prospectId, walkthroughId, oppId, jobId, outcomeId, campaignId = CAMPAIGN, createdAt = '2026-11-12T15:00:00.000Z', bookedCents = 40000, paymentId = null }) {
  const attribution = capturedRecord(`?gclid=Cj0-campaign-click&campaign_id=${campaignId}&utm_source=google&utm_medium=cpc`, { observedAt: createdAt });
  return {
    walkthrough: { id: walkthroughId, client_id: F.TENANT, created_at: createdAt, payload: { prospect_id: prospectId, attribution } },
    prospect: { id: prospectId, client_id: F.TENANT, first_name: 'Campaign', last_name: 'Lead' },
    opportunity: {
      id: oppId, client_id: F.TENANT, prospect_id: prospectId, customer_id: null, stage: 'booked', source: 'google_ads',
      attribution_status: 'deterministic',
      attribution_metadata: {
        sourceKind: 'WALKTHROUGH_FORM_CAPTURE',
        normalized: { lead_source: 'google_ads', attribution_status: 'deterministic', attribution_scope: 'deterministic_campaign' },
        external: { gclid: 'Cj0-campaign-click', campaign_id: campaignId },
      },
      estimated_value_cents: bookedCents, created_at: '2026-11-14T15:00:00.000Z', updated_at: '2026-11-14T15:00:00.000Z',
    },
    job: {
      id: jobId, client_id: F.TENANT, opportunity_id: oppId, customer_id: null, status: 'completed',
      quoted_amount_cents: bookedCents, final_amount_cents: bookedCents, scheduled_start: '2026-11-16T00:00:00.000Z',
      actual_end: '2026-11-16T00:00:00.000Z', created_at: '2026-11-14T15:00:00.000Z',
    },
    outcome: {
      id: outcomeId, client_id: F.TENANT, customer_id: null, prospect_id: prospectId, opportunity_id: oppId, job_id: jobId,
      lead_source: 'google_ads', attribution_status: 'deterministic', outcome_status: 'completed',
      booked_revenue_cents: bookedCents, delivered_revenue_cents: bookedCents, collected_revenue_cents: paymentId ? bookedCents : 0,
      refunded_revenue_cents: 0, occurred_at: '2026-11-15T00:00:00.000Z',
    },
    payment: paymentId
      ? { id: paymentId, client_id: F.TENANT, job_id: jobId, status: 'succeeded', amount_cents: bookedCents, refunded_amount_cents: 0, received_at: '2026-11-18T16:00:00.000Z' }
      : null,
  };
}

function bundleWith(...subjects) {
  const bundle = F.milanBundle();
  for (const s of subjects) {
    bundle.walkthroughs.push(s.walkthrough);
    bundle.prospects.push(s.prospect);
    bundle.opportunities.push(s.opportunity);
    bundle.jobs.push(s.job);
    bundle.outcomes.push(s.outcome);
    if (s.payment) bundle.payments.push(s.payment);
  }
  return bundle;
}

const CAMPAIGN_PLATFORM_CAMPAIGNS = [
  { externalCampaignId: CAMPAIGN, name: 'Anchor Commercial — Search', status: 'ENABLED', spend: 100, impressions: 150, clicks: 12, platformConversions: 2, platformConversionValue: 0 },
  { externalCampaignId: '2233445566', name: 'Anchor Commercial Cleaning — Search', status: 'PAUSED', spend: 40, impressions: 50, clicks: 5, platformConversions: 1, platformConversionValue: 0 },
  { externalCampaignId: '19999999999', name: 'Old Brand Test', status: 'REMOVED', spend: 12.47, impressions: 11, clicks: 2, platformConversions: 1, platformConversionValue: 0 },
];

// ---------------------------------------------------------------------------
// Anchor site script harness (vm)

function siteAttributionScript(relativePath) {
  const html = fs.readFileSync(path.join(REPO_ROOT, relativePath), 'utf8');
  const start = html.indexOf('var ATTRIBUTION_STORAGE_KEY');
  const end = html.indexOf('function getSubmissionAttribution');
  assert.ok(start > 0 && end > start, `attribution block not found in ${relativePath}`);
  return html.slice(start, end);
}

function runSite(relativePath) {
  const store = new Map();
  const storage = {
    getItem: (k) => (store.has(k) ? store.get(k) : null),
    setItem: (k, v) => store.set(k, String(v)),
    removeItem: (k) => store.delete(k),
  };
  const sandbox = {
    window: { location: { search: '', href: 'https://goanchorcleaning.com/' } },
    document: { referrer: '' },
    sessionStorage: storage,
    localStorage: storage,
    URLSearchParams,
    Date,
    JSON,
    Object,
    String,
    Boolean,
    Array,
    isNaN,
  };
  vm.createContext(sandbox);
  vm.runInContext(siteAttributionScript(relativePath), sandbox);
  return {
    land(search) {
      sandbox.window.location.search = search;
      sandbox.window.location.href = `https://goanchorcleaning.com/${search}`;
      return vm.runInContext('persistLandingAttribution()', sandbox);
    },
    stored() {
      return vm.runInContext('readStoredAttribution()', sandbox);
    },
    parse(search) {
      sandbox.window.location.search = search;
      return vm.runInContext('parseLandingAttributionFromQuery()', sandbox);
    },
    paid(raw) {
      sandbox.__raw = raw;
      return vm.runInContext('hasPaidAttributionSignals(__raw)', sandbox);
    },
  };
}

const SITE_PAGES = [
  'sites/anchor-cleaning/index.html',
  'sites/anchor-cleaning/residential/index.html',
  'sites/anchor-cleaning/residential/one-time/index.html',
];

// ---------------------------------------------------------------------------

describe('PENNY-GADS-008 1 — campaign ID capture and persistence', () => {
  it('captures the {campaignid} ValueTrack (all accepted parameter names) as a string, never a number', () => {
    assert.deepEqual(CAMPAIGN_ID_PARAMS, ['campaign_id', 'campaignid', 'gad_campaignid']);
    for (const name of CAMPAIGN_ID_PARAMS) {
      const raw = parseQueryAttribution(`?gclid=g1&${name}=${CAMPAIGN}`);
      assert.equal(raw.campaign_id, CAMPAIGN);
      assert.equal(typeof raw.campaign_id, 'string');
      assert.equal(raw.campaign_id_param, name);
    }
    // Precedence: explicit campaign_id wins over gad_campaignid.
    const both = parseQueryAttribution(`?gclid=g1&gad_campaignid=11111111111&campaign_id=${CAMPAIGN}`);
    assert.equal(both.campaign_id, CAMPAIGN);
    assert.equal(both.campaign_id_param, 'campaign_id');
  });

  it('keeps a 20-digit id exactly (beyond Number.MAX_SAFE_INTEGER)', () => {
    const big = '98765432109876543210';
    const record = capturedRecord(`?gclid=g1&campaign_id=${big}`);
    assert.equal(record.raw.campaign_id, big);
    assert.equal(record.normalized.campaign_id, big);
    assert.notEqual(String(Number(big)), big, 'precondition: numeric coercion would corrupt this id');
  });

  it('captures GCLID, GBRAID, WBRAID, all five UTM fields, time, provenance and confidence', () => {
    const record = capturedRecord(
      `?gclid=Cj0-click&gbraid=gb1&wbraid=wb1&campaign_id=${CAMPAIGN}&utm_source=google&utm_medium=cpc&utm_campaign=Search&utm_content=ad1&utm_term=office+cleaning`,
      { landedAt: '2026-11-20T14:58:00.000Z' }
    );
    assert.equal(record.raw.gclid, 'Cj0-click');
    assert.equal(record.raw.gbraid, 'gb1');
    assert.equal(record.raw.wbraid, 'wb1');
    assert.deepEqual(
      ['utm_source', 'utm_medium', 'utm_campaign', 'utm_content', 'utm_term'].map((k) => record.raw[k]),
      ['google', 'cpc', 'Search', 'ad1', 'office cleaning']
    );
    assert.equal(record.normalized.lead_source, 'google_ads');
    assert.equal(record.normalized.attribution_status, 'deterministic');
    assert.equal(record.normalized.attribution_scope, CAPTURE_SCOPE.DETERMINISTIC_CAMPAIGN);
    assert.equal(record.normalized.attribution_confidence, 'high');
    assert.equal(record.normalized.click_id_type, 'gclid');
    assert.equal(record.normalized.campaign_evidence, 'stored_google_campaign_id');
    assert.equal(record.normalized.acquired_at, '2026-11-20T14:58:00.000Z');
    assert.equal(record.normalized.acquired_at_basis, 'client_landing_time');
    assert.equal(record.normalized.captured_at, OBSERVED_AT);
    assert.equal(record.normalized.touch_role, 'original_acquisition');
    assert.equal(record.provenance.sourceKind, 'FIRST_PARTY_ATTRIBUTION');
    assert.equal(record.provenance.clientSubmitted, true);
  });

  it('persists the campaign id through capture → walkthrough action → prospect → opportunity snapshot', async () => {
    const pool = require('../../../db');
    const originalQuery = pool.query;
    const { createWalkthroughCaptureMockPool, walkthroughActions } = require('../../../test/helpers/walkthroughCaptureMockPool');
    const { captureWalkthroughLead } = require('../../../lib/walkthroughCapture');
    const { validateWalkthroughPayload } = require('../../../lib/walkthroughValidate');
    const { buildAttributionMetadataSnapshot } = require('../../../lib/leadQualificationOpportunityAdmission');
    const db = createWalkthroughCaptureMockPool();
    pool.query = db.query.bind(db);
    try {
      const { values } = validateWalkthroughPayload({
        name: 'Dana Example', business_name: 'Example Law PLLC', email: 'dana@example-law.test', phone: '(603) 555-0100',
        space_type: 'law_office', city: 'Manchester', company_website: '',
      });
      const record = capturedRecord(`?gclid=Cj0-click&campaign_id=${CAMPAIGN}`);
      await captureWalkthroughLead(values, record);
      const action = walkthroughActions(db.state)[0];
      assert.equal(action.payload.attribution.raw.campaign_id, CAMPAIGN);
      assert.equal(action.payload.attribution.normalized.attribution_scope, 'deterministic_campaign');
      const prospect = db.state.prospects[0];
      assert.equal(prospect.acquisition_metadata.attribution.raw.campaign_id, CAMPAIGN);
      const snapshot = buildAttributionMetadataSnapshot('review-1', { ...action.payload, originating_agent_action_id: action.id });
      assert.equal(snapshot.external.campaign_id, CAMPAIGN);
      assert.equal(snapshot.external.campaign_id_param, 'campaign_id');
      assert.equal(snapshot.normalized.attribution_scope, 'deterministic_campaign');
      assert.equal(snapshot.normalized.attribution_confidence, 'high');
      assert.equal(snapshot.normalized.acquired_at, OBSERVED_AT);
    } finally {
      pool.query = originalQuery;
    }
  });

  for (const page of SITE_PAGES) {
    it(`site script captures the campaign id and landing time (${page})`, () => {
      const site = runSite(page);
      const stored = site.land(`?gclid=Cj0-click&campaignid=${CAMPAIGN}`);
      assert.equal(stored.campaign_id, CAMPAIGN);
      assert.equal(stored.campaign_id_param, 'campaignid');
      assert.ok(!Number.isNaN(Date.parse(stored.landed_at)));
      assert.equal(site.land('?gclid=Cj0-click&campaign_id={campaignid}').campaign_id, CAMPAIGN,
        'unsubstituted placeholder never replaces a captured id');
    });
  }
});

describe('PENNY-GADS-008 2 — lifecycle continuity', () => {
  it('carries the original acquisition from walkthrough → opportunity → job → outcome → payment', () => {
    const s = campaignSubject({
      prospectId: 'a0000000-0000-4000-8000-000000000001', walkthroughId: 'w-c1', oppId: 'o-c1', jobId: 'j-c1', outcomeId: 'oc-c1', paymentId: 'p-c1',
    });
    const m = build({ bundle: bundleWith(s), platform: nyPlatform({ campaigns: CAMPAIGN_PLATFORM_CAMPAIGNS }) });
    const row = m.ledger.rows.find((r) => r.prospectId === s.prospect.id);
    assert.equal(row.attributionClass, ATTRIBUTION_CLASS.DETERMINISTIC_CAMPAIGN);
    assert.equal(row.campaignId, CAMPAIGN);
    assert.equal(row.lifecycle, 'PAID');
    assert.deepEqual(row.collectedValue, { cents: 40000, status: 'KNOWN' });
    const record = m.records.find((r) => r.prospectId === s.prospect.id);
    assert.equal(record.attribution.originalAcquisition.basis, 'walkthrough_first_touch');
    assert.equal(record.attribution.originalAcquisition.evidenceId, 'w-c1');
    assert.equal(record.attribution.originalAcquisition.acquiredAt, '2026-11-12T15:00:00.000Z');
    const campaign = m.campaignPerformance.campaigns.find((c) => c.externalCampaignId === CAMPAIGN);
    assert.equal(campaign.firstParty.bookedCustomers, 1);
    assert.equal(campaign.firstParty.collectedRevenueCents, 40000);
  });

  it('a later walkthrough or a later opportunity never replaces the original acquisition', () => {
    const s = campaignSubject({ prospectId: 'a0000000-0000-4000-8000-000000000002', walkthroughId: 'w-c2', oppId: 'o-c2', jobId: 'j-c2', outcomeId: 'oc-c2' });
    const bundle = bundleWith(s);
    bundle.walkthroughs.push({
      id: 'w-c2-later', client_id: F.TENANT, created_at: '2026-11-25T15:00:00.000Z',
      payload: { prospect_id: s.prospect.id, attribution: capturedRecord('?utm_source=yelp', { observedAt: '2026-11-25T15:00:00.000Z' }) },
    });
    const m = build({ bundle, platform: nyPlatform({ campaigns: CAMPAIGN_PLATFORM_CAMPAIGNS }) });
    const record = m.records.find((r) => r.prospectId === s.prospect.id);
    assert.equal(record.attribution.originalAcquisition.evidenceId, 'w-c2');
    assert.equal(record.attribution.leadSource, 'google_ads');
    // A later walkthrough is a subsequent touch, not an attribution candidate.
    assert.deepEqual(record.attribution.conflicts, []);
    assert.equal(record.attribution.attributionClass, ATTRIBUTION_CLASS.DETERMINISTIC_CAMPAIGN);
    assert.equal(record.attribution.campaignId, CAMPAIGN);
  });

  it('the opportunity attribution snapshot is written once and never updated in place', () => {
    const offenders = [];
    const roots = ['lib', 'routes', 'services', 'packages', 'utils'].map((d) => path.join(REPO_ROOT, d));
    const walk = (dir) => {
      for (const entry of fs.readdirSync(dir, { withFileTypes: true })) {
        if (entry.name === 'node_modules' || entry.name === 'tests' || entry.name === 'test') continue;
        const full = path.join(dir, entry.name);
        if (entry.isDirectory()) walk(full);
        else if (entry.name.endsWith('.js')) {
          const text = fs.readFileSync(full, 'utf8');
          if (/UPDATE\s+opportunities[\s\S]{0,400}?SET[\s\S]{0,400}?attribution_metadata\s*=/i.test(text)) offenders.push(path.relative(REPO_ROOT, full));
        }
      }
    };
    roots.filter((r) => fs.existsSync(r)).forEach(walk);
    assert.deepEqual(offenders, []);
  });
});

describe('PENNY-GADS-008 3 — overwrite protection', () => {
  it('server merge: a first paid touch is kept whole; a later paid click never mixes fields into it', () => {
    const first = { gclid: 'first', campaign_id: CAMPAIGN, utm_source: 'google', utm_medium: 'cpc' };
    const later = { gclid: 'second', campaign_id: '29999999999', utm_campaign: 'Other', utm_term: 'x' };
    assert.deepEqual(mergeSessionAttribution(first, later), sanitizeAttributionFields(first));
    // Organic first, paid later: the paid touch is the acquisition.
    const merged = mergeSessionAttribution({ referrer: 'https://www.google.com/' }, later);
    assert.equal(merged.gclid, 'second');
  });

  for (const page of SITE_PAGES) {
    it(`site merge keeps the first paid touch whole and lets paid beat organic (${page})`, () => {
      const site = runSite(page);
      assert.equal(site.land('').gclid, undefined, 'organic first visit (no paid signal)');
      assert.equal(site.land(`?gclid=first&campaign_id=${CAMPAIGN}`).gclid, 'first', 'paid beats an earlier organic visit');
      const after = site.land('?gclid=second&campaign_id=29999999999&utm_term=late');
      assert.equal(after.gclid, 'first');
      assert.equal(after.campaign_id, CAMPAIGN);
      assert.equal(after.utm_term, undefined, 'later click fields never fill the original');
      assert.equal(site.stored().gclid, 'first');
    });
  }

  describe('prospect mirror against PostgreSQL (real SQL)', () => {
    let pg = null;
    let pool = null;
    let skipReason = null;
    const { mirrorAttributionToProspect, MAX_SUBSEQUENT_ATTRIBUTION_TOUCHES } = require('../../../lib/walkthroughCapture');

    before(async () => {
      let startDisposablePostgres;
      try {
        ({ startDisposablePostgres } = require('../../../test/helpers/disposablePostgres'));
        pg = await startDisposablePostgres('gads008-');
      } catch (err) {
        skipReason = `disposable PostgreSQL unavailable: ${err.message}`;
        return;
      }
      const { Pool } = require('pg');
      pool = new Pool({ connectionString: pg.connectionString, max: 14 });
      pool.on('error', () => {});
      await pool.query(`CREATE TABLE prospects (
        id uuid PRIMARY KEY, client_id integer NOT NULL, acquisition_metadata jsonb,
        acquisition_source text, updated_at timestamptz)`);
    });
    after(async () => {
      if (pool) {
        pool.removeAllListeners('error');
        await pool.end();
        pool = null;
      }
      if (pg) {
        await pg.stop();
        pg = null;
      }
    });

    it('first record is the original; later records append as bounded subsequent touches; other tenants untouched', async (t) => {
      if (skipReason) {
        if (process.env.CI) assert.fail(skipReason);
        t.skip(skipReason);
        return;
      }
      const id = 'b0000000-0000-4000-8000-000000000001';
      await pool.query(`INSERT INTO prospects (id, client_id, acquisition_metadata) VALUES ($1, 10, '{"keep": true}'), ($2, 2, NULL)`,
        [id, 'b0000000-0000-4000-8000-000000000002']);
      const original = capturedRecord(`?gclid=first&campaign_id=${CAMPAIGN}`);
      await mirrorAttributionToProspect(id, original, pool);
      for (let i = 0; i < MAX_SUBSEQUENT_ATTRIBUTION_TOUCHES + 3; i += 1) {
        await mirrorAttributionToProspect(id, capturedRecord(`?utm_source=yelp&utm_content=n${i}`), pool);
      }
      const { rows: [row] } = await pool.query('SELECT acquisition_metadata AS m, acquisition_source FROM prospects WHERE id = $1', [id]);
      assert.equal(row.m.keep, true);
      assert.equal(row.m.attribution.raw.gclid, 'first');
      assert.equal(row.m.attribution.raw.campaign_id, CAMPAIGN);
      assert.equal(row.m.attribution.normalized.touch_role, 'original_acquisition');
      assert.equal(row.acquisition_source, 'google_ads');
      assert.equal(row.m.attribution_touches.length, MAX_SUBSEQUENT_ATTRIBUTION_TOUCHES);
      assert.equal(row.m.attribution_touches[0].raw.utm_content, 'n3', 'oldest touches drop first');
      assert.equal(row.m.attribution_touches.at(-1).raw.utm_content, `n${MAX_SUBSEQUENT_ATTRIBUTION_TOUCHES + 2}`);
      assert.ok(row.m.attribution_touches.every((touch) => touch.normalized.touch_role === 'subsequent_touch'));
      // The mirror is tenant-bound: the other tenant's prospect is untouched.
      await mirrorAttributionToProspect('b0000000-0000-4000-8000-000000000002', original, pool);
      const { rows: [foreign] } = await pool.query('SELECT acquisition_metadata FROM prospects WHERE id = $1',
        ['b0000000-0000-4000-8000-000000000002']);
      assert.equal(foreign.acquisition_metadata, null);
    });

    it('concurrent repeat submissions keep exactly one original and persist every other touch', async (t) => {
      if (skipReason) {
        if (process.env.CI) assert.fail(skipReason);
        t.skip(skipReason);
        return;
      }
      const id = 'b0000000-0000-4000-8000-000000000003';
      await pool.query(`INSERT INTO prospects (id, client_id, acquisition_metadata) VALUES ($1, 10, NULL)`, [id]);
      const N = 12;
      const records = Array.from({ length: N }, (_, i) => capturedRecord(`?gclid=click-${i}&campaign_id=${CAMPAIGN}&utm_content=c${i}`));
      // Separate connections so the UPDATEs genuinely contend for the row.
      const contenders = await Promise.all(Array.from({ length: N }, () => pool.connect()));
      try {
        await Promise.all(contenders.map((client, i) => mirrorAttributionToProspect(id, records[i], client)));
      } finally {
        for (const client of contenders) {
          client.release(true);
        }
      }
      await pool.query('SELECT 1');
      const { rows: [row] } = await pool.query('SELECT acquisition_metadata AS m FROM prospects WHERE id = $1', [id]);
      assert.equal(row.m.attribution.normalized.touch_role, 'original_acquisition');
      assert.equal(row.m.attribution_touches.length, N - 1);
      const seen = [row.m.attribution.raw.utm_content, ...row.m.attribution_touches.map((x) => x.raw.utm_content)].sort();
      assert.deepEqual(seen, records.map((r) => r.raw.utm_content).sort(), 'no submission lost or duplicated');
      // The original is one coherent record (its click and content belong together).
      assert.equal(row.m.attribution.raw.gclid.replace('click-', 'c'), row.m.attribution.raw.utm_content);
      assert.ok(row.m.attribution_touches.every((x) => x.normalized.touch_role === 'subsequent_touch'));
    });
  });
});

describe('PENNY-GADS-008 4 — missing or malformed parameters', () => {
  const malformed = ['abc', '0123456789', '{campaignid}', '12.5', '1234', '-12345678', '1'.repeat(21), ' '];
  for (const value of malformed) {
    it(`campaign_id ${JSON.stringify(value)} never yields campaign-level attribution`, () => {
      const record = buildAttributionRecord({ gclid: 'g1', campaign_id: value }, { observedAt: OBSERVED_AT });
      assert.notEqual(record.normalized.attribution_scope, CAPTURE_SCOPE.DETERMINISTIC_CAMPAIGN);
      assert.equal(record.normalized.campaign_id, null);
      assert.equal(record.normalized.attribution_scope, CAPTURE_SCOPE.DETERMINISTIC_CHANNEL, 'the click still proves the channel');
    });
  }

  it('a numeric (non-string) campaign id is dropped, not coerced', () => {
    const raw = sanitizeAttributionFields({ gclid: 'g1', campaign_id: 23345678901 });
    assert.equal(raw.campaign_id, undefined);
  });

  it('missing parameters produce unknown attribution, never a guess', () => {
    const record = buildAttributionRecord({ landing_page_url: 'https://goanchorcleaning.com/' }, { observedAt: OBSERVED_AT });
    assert.equal(record.normalized.attribution_scope, CAPTURE_SCOPE.UNKNOWN);
    assert.equal(record.normalized.attribution_confidence, 'none');
    assert.equal(buildAttributionRecord({}, { observedAt: OBSERVED_AT }), null);
  });

  it('an implausible client landing time falls back to the server submission time', () => {
    for (const landed of ['not-a-date', '2027-01-01T00:00:00.000Z', '2026-01-01T00:00:00.000Z']) {
      const record = buildAttributionRecord({ gclid: 'g1', landed_at: landed }, { observedAt: OBSERVED_AT });
      assert.equal(record.normalized.acquired_at, OBSERVED_AT);
      assert.match(record.normalized.acquired_at_basis, /^server_submission_time/);
    }
  });

  it('capture and read model agree on what a Google campaign id is', () => {
    for (const id of [CAMPAIGN, '12345', '98765432109876543210']) assert.ok(CAPTURE_CAMPAIGN_ID.test(id));
    for (const id of ['1234', '0123456', '123456789012345678901']) assert.ok(!CAPTURE_CAMPAIGN_ID.test(id));
  });
});

describe('PENNY-GADS-008 5 — deterministic vs inferred', () => {
  it('a campaign NAME matching a platform campaign is inferred, never deterministic campaign', () => {
    const bundle = F.milanBundle();
    bundle.walkthroughs[0].payload.attribution = F.googleAttribution({ utm_campaign: 'Anchor Commercial Cleaning — Search' });
    bundle.opportunities[0].attribution_metadata.external = { gclid: 'Cj0KCQiA-fixture-click-id', utm_campaign: 'Anchor Commercial Cleaning — Search' };
    const m = build({ bundle });
    const row = m.ledger.rows[0];
    assert.equal(row.attributionScope, ATTRIBUTION_SCOPE.CAMPAIGN_INFERRED);
    assert.equal(row.attributionClass, ATTRIBUTION_CLASS.INFERRED);
    assert.equal(m.byAttributionClass.deterministic_campaign.subjects, 0);
    // Capture-side: a name alone is recorded as name-only evidence.
    const record = capturedRecord('?gclid=g1&utm_campaign=Anchor+Commercial+Cleaning');
    assert.equal(record.normalized.attribution_scope, CAPTURE_SCOPE.DETERMINISTIC_CHANNEL);
    assert.equal(record.normalized.campaign_evidence, 'campaign_name_only_not_deterministic');
  });

  it('a campaign id without a click id or paid UTM is inferred', () => {
    const record = buildAttributionRecord({ campaign_id: CAMPAIGN }, { observedAt: OBSERVED_AT });
    assert.equal(record.normalized.attribution_status, 'inferred');
    assert.equal(record.normalized.attribution_scope, CAPTURE_SCOPE.INFERRED);
    assert.equal(record.normalized.attribution_confidence, 'low');
  });

  it('the four classes are exactly deterministic_campaign / deterministic_channel / inferred / unknown', () => {
    assert.deepEqual(Object.values(ATTRIBUTION_CLASS).sort(), ['deterministic_campaign', 'deterministic_channel', 'inferred', 'unknown']);
    const m = build();
    assert.deepEqual(Object.keys(m.byAttributionClass).sort(), Object.values(ATTRIBUTION_CLASS).sort());
  });
});

describe('PENNY-GADS-008 6 — historical records without campaign IDs', () => {
  it('pre-GADS-008 records stay channel-level with no invented acquisition time or campaign', () => {
    const m = build({ platform: nyPlatform() });
    const record = m.records[0];
    assert.equal(record.attribution.attributionClass, ATTRIBUTION_CLASS.DETERMINISTIC_CHANNEL);
    assert.equal(record.attribution.campaignId, null);
    assert.equal(record.attribution.originalAcquisition.acquiredAt, null, 'no backfilled acquisition time');
    assert.equal(record.attribution.originalAcquisition.acquiredAtBasis, null);
  });

  it('the opportunity snapshot copies only fields that exist (no backfill of absent evidence)', () => {
    const { buildAttributionMetadataSnapshot } = require('../../../lib/leadQualificationOpportunityAdmission');
    const legacy = buildAttributionMetadataSnapshot('r1', {
      prospect_id: 'p1', originating_agent_action_id: 'a1',
      attribution: { raw: { gclid: 'g1' }, normalized: { lead_source: 'google_ads', attribution_status: 'deterministic', captured_at: OBSERVED_AT } },
    });
    assert.deepEqual(Object.keys(legacy.normalized).sort(), ['attribution_status', 'captured_at', 'lead_source']);
    assert.deepEqual(legacy.external, { gclid: 'g1' });
  });
});

describe('PENNY-GADS-008 7 — Milan regression', () => {
  for (const [label, platform, tenantTimeZone] of [
    ['UTC (no account zone)', F.anchorPlatform(), null],
    ['America/New_York account zone', nyPlatform(), null],
    ['America/New_York tenant zone only', F.anchorPlatform(), NY],
  ]) {
    it(`Milan stays deterministic Google Ads channel-level, booked 2026-11-11, $275 — ${label}`, () => {
      const m = build({ platform, tenantTimeZone });
      const row = m.ledger.rows[0];
      assert.equal(m.ledger.count, 1);
      assert.equal(row.prospectId, F.MILAN_PROSPECT_ID);
      assert.equal(row.acquisitionSource, 'google_ads');
      assert.equal(row.attributionScope, ATTRIBUTION_SCOPE.CHANNEL_DETERMINISTIC);
      assert.equal(row.attributionClass, ATTRIBUTION_CLASS.DETERMINISTIC_CHANNEL);
      assert.equal(row.campaignId, null);
      assert.equal(row.effectiveDate, '2026-11-11');
      assert.deepEqual(row.bookedValue, { cents: 27500, status: 'KNOWN' });
      assert.equal(m.metrics.bookedCustomers.value, 1);
      assert.equal(m.campaignPerformance.campaignLevelAttributionAvailable, false);
      const day = build({ platform, tenantTimeZone, window: { start: '2026-11-11', end: '2026-11-11' } });
      assert.equal(day.metrics.bookedCustomers.value, 1, 'operator-entered booked date keeps its calendar day');
    });
  }
});

describe('PENNY-GADS-008 8 — account-timezone reporting boundaries', () => {
  it('reporting zone precedence: Google Ads account → tenant → UTC (invalid names skipped)', () => {
    assert.deepEqual(resolveReportingTimeZone({ accountTimeZone: NY, tenantTimeZone: 'America/Chicago' }),
      { timeZone: NY, source: TIME_ZONE_SOURCE.GOOGLE_ADS_ACCOUNT });
    assert.deepEqual(resolveReportingTimeZone({ accountTimeZone: 'Not/AZone', tenantTimeZone: 'America/Chicago' }),
      { timeZone: 'America/Chicago', source: TIME_ZONE_SOURCE.TENANT });
    assert.deepEqual(resolveReportingTimeZone({}), { timeZone: 'UTC', source: TIME_ZONE_SOURCE.UTC_FALLBACK });
    assert.equal(build({ platform: nyPlatform() }).reportingTimeZone.source, TIME_ZONE_SOURCE.GOOGLE_ADS_ACCOUNT);
  });

  it('midnight: 23:59:59 local belongs to the earlier day, 00:00:00 local to the next', () => {
    assert.equal(dayOf('2026-12-01T04:59:59.000Z', NY), '2026-11-30');
    assert.equal(dayOf('2026-12-01T05:00:00.000Z', NY), '2026-12-01');
    assert.equal(dayOf('2026-12-01T04:59:59.000Z', 'UTC'), '2026-12-01');
  });

  it('stored timestamps are never rewritten; only the counted day changes', () => {
    const bundle = F.milanBundle();
    bundle.walkthroughs[0].created_at = '2026-12-01T03:30:00.000Z'; // Nov 30 22:30 New York
    const ny = build({ bundle, platform: nyPlatform(), window: { start: '2026-12-01', end: '2026-12-06' } });
    const utc = build({ bundle, platform: F.anchorPlatform(), window: { start: '2026-12-01', end: '2026-12-06' } });
    assert.equal(ny.metrics.capturedLeads.value, 0);
    assert.equal(utc.metrics.capturedLeads.value, 1);
    assert.equal(ny.records[0].stages.captured.at, '2026-12-01T03:30:00.000Z');
  });

  it('date ranges are inclusive of both ends in the reporting zone', () => {
    const w = resolveWindow({ start: '2026-11-07', end: '2026-12-06' }, F.NOW, { timeZone: NY, source: 'x' });
    assert.equal(w.inclusive, true);
    assert.equal(inWindow('2026-11-07T05:00:00.000Z', w), true); // 00:00 Nov 7 NY
    assert.equal(inWindow('2026-11-07T04:59:59.000Z', w), false); // 23:59:59 Nov 6 NY
    assert.equal(inWindow('2026-12-07T04:59:59.000Z', w), true); // 23:59:59 Dec 6 NY
    assert.equal(inWindow('2026-12-07T05:00:00.000Z', w), false); // 00:00 Dec 7 NY
  });

  it('the default window ends on the reporting zone\'s today', () => {
    const lateEvening = new Date('2026-12-07T03:00:00.000Z'); // Dec 6, 22:00 New York
    assert.equal(resolveWindow({ days: 7 }, lateEvening, { timeZone: NY, source: 'x' }).end, '2026-12-06');
    assert.equal(resolveWindow({ days: 7 }, lateEvening).end, '2026-12-07');
  });

  it('platform and first-party measures carry distinct date bases', () => {
    const m = build({ platform: nyPlatform() });
    assert.deepEqual(Object.keys(m.window.dateBases).sort(), ['collectedRevenue', 'lifecycle', 'platform', 'platformConversionsByConversionDate']);
    assert.match(m.window.dateBases.platform, /ad_interaction_date/);
    assert.equal(m.window.dateBases.platformConversionsByConversionDate, 'ad_conversion_date');
    assert.equal(m.window.dateBases.lifecycle, 'first_party_lifecycle_date');
    assert.equal(m.window.dateBases.collectedRevenue, 'payment_collection_date');
  });

  it('payment collection is counted on the payment\'s own local day', () => {
    const s = campaignSubject({ prospectId: 'a0000000-0000-4000-8000-000000000003', walkthroughId: 'w-c3', oppId: 'o-c3', jobId: 'j-c3', outcomeId: 'oc-c3', paymentId: 'p-c3' });
    s.payment.received_at = '2026-11-19T02:00:00.000Z'; // Nov 18 21:00 New York
    const m = build({ bundle: bundleWith(s), platform: nyPlatform({ campaigns: CAMPAIGN_PLATFORM_CAMPAIGNS }), window: { start: '2026-11-18', end: '2026-11-18' } });
    assert.equal(m.metrics.collectedRevenueCents.cents, 40000);
  });
});

describe('PENNY-GADS-008 9 — DST transitions (America/New_York)', () => {
  it('fall back (2026-11-01): both 01:30 local instants fall on Nov 1; 23:30 EST is still Nov 1', () => {
    assert.equal(dayOf('2026-11-01T03:59:59.000Z', NY), '2026-10-31');
    assert.equal(dayOf('2026-11-01T04:00:00.000Z', NY), '2026-11-01'); // 00:00 EDT
    assert.equal(dayOf('2026-11-01T05:30:00.000Z', NY), '2026-11-01'); // 01:30 EDT
    assert.equal(dayOf('2026-11-01T06:30:00.000Z', NY), '2026-11-01'); // 01:30 EST
    assert.equal(dayOf('2026-11-02T04:30:00.000Z', NY), '2026-11-01'); // 23:30 EST
    assert.equal(dayOf('2026-11-02T05:00:00.000Z', NY), '2026-11-02'); // 00:00 EST
  });

  it('spring forward (2026-03-08): the 23-hour day keeps its own boundaries', () => {
    assert.equal(dayOf('2026-03-08T04:59:59.000Z', NY), '2026-03-07');
    assert.equal(dayOf('2026-03-08T05:00:00.000Z', NY), '2026-03-08'); // 00:00 EST
    assert.equal(dayOf('2026-03-08T07:30:00.000Z', NY), '2026-03-08'); // 03:30 EDT
    assert.equal(dayOf('2026-03-09T03:59:59.000Z', NY), '2026-03-08'); // 23:59:59 EDT
    assert.equal(dayOf('2026-03-09T04:00:00.000Z', NY), '2026-03-09');
  });

  it('a window spanning the fall-back transition counts each lead once on its local day', () => {
    const bundle = F.milanBundle();
    bundle.walkthroughs[0].created_at = '2026-11-01T06:30:00.000Z';
    const w = { start: '2026-11-01', end: '2026-11-01' };
    assert.equal(build({ bundle, platform: nyPlatform(), window: w }).metrics.capturedLeads.value, 1);
    bundle.walkthroughs[0].created_at = '2026-11-02T04:30:00.000Z';
    assert.equal(build({ bundle, platform: nyPlatform(), window: w }).metrics.capturedLeads.value, 1);
    assert.equal(build({ bundle, platform: F.anchorPlatform(), window: w }).metrics.capturedLeads.value, 0, 'UTC would move it to Nov 2');
  });
});

describe('PENNY-GADS-008 10 — removed-campaign spend inclusion', () => {
  function fakeGoogleAds({ includeRemoved = true } = {}) {
    const calls = [];
    return {
      calls,
      post: async (url, body) => {
        calls.push({ url, query: body?.query || '' });
        if (url.includes('oauth2.googleapis.com/token')) return { data: { access_token: 'tok' } };
        assert.match(url, /googleAds:search$/);
        const q = body.query;
        if (/FROM customer/.test(q) && /customer\.time_zone/.test(q)) {
          return { data: { results: [{ customer: { id: '4171164743', timeZone: NY, currencyCode: 'USD' } }] } };
        }
        if (/FROM customer/.test(q) && /conversions_by_conversion_date/.test(q)) {
          return { data: { results: [{ metrics: { conversionsByConversionDate: 3.5, allConversionsByConversionDate: 6 } }] } };
        }
        if (/FROM customer/.test(q)) {
          return { data: { results: [{ metrics: { costMicros: '152470000', impressions: '211', clicks: '19', conversions: 4, allConversions: 7 } }] } };
        }
        if (/segments\.date/.test(q) && /FROM campaign/.test(q)) {
          const rows = [
            { campaign: { id: CAMPAIGN, name: 'Live', status: 'ENABLED', advertisingChannelType: 'SEARCH' }, segments: { date: '2026-11-10' }, metrics: { impressions: '150', clicks: '12', costMicros: '100000000', conversions: 2 } },
            { campaign: { id: '2233445566', name: 'Paused', status: 'PAUSED', advertisingChannelType: 'SEARCH' }, segments: { date: '2026-11-11' }, metrics: { impressions: '50', clicks: '5', costMicros: '40000000', conversions: 1 } },
          ];
          if (includeRemoved && /'REMOVED'/.test(q)) {
            rows.push({ campaign: { id: '19999999999', name: 'Removed', status: 'REMOVED', advertisingChannelType: 'SEARCH' }, segments: { date: '2026-11-08' }, metrics: { impressions: '11', clicks: '2', costMicros: '12470000', conversions: 1 } });
          }
          return { data: { results: rows } };
        }
        return { data: { results: [] } };
      },
      get: async () => { throw new Error('GET is not used'); },
    };
  }
  const account = { account_id: '417-116-4743', refresh_token: 'synthetic-refresh', client_id: F.TENANT };
  const window = { start: '2026-11-07', end: '2026-12-06', days: 30, label: 'CUSTOM_30_DAYS' };
  let saved;
  before(() => {
    saved = ['GOOGLE_ADS_CLIENT_ID', 'GOOGLE_ADS_CLIENT_SECRET', 'GOOGLE_ADS_DEVELOPER_TOKEN'].map((k) => [k, process.env[k]]);
    Object.assign(process.env, { GOOGLE_ADS_CLIENT_ID: 'cid', GOOGLE_ADS_CLIENT_SECRET: 'sec', GOOGLE_ADS_DEVELOPER_TOKEN: 'dev' });
  });
  after(() => { for (const [k, v] of saved) { if (v === undefined) delete process.env[k]; else process.env[k] = v; } });

  it('the default (operational) scope is unchanged for existing consumers: no REMOVED, no account reads', async () => {
    const http = fakeGoogleAds();
    const evidence = await readGoogleAdsGate2PlatformEvidence({ account, http, window });
    assert.equal(evidence.campaignScope, CAMPAIGN_SCOPE.OPERATIONAL);
    assert.equal(evidence.campaigns.length, 2);
    assert.equal(evidence.accountTotals, undefined);
    assert.ok(!http.calls.some((c) => /FROM customer/.test(c.query)));
    assert.ok(http.calls.filter((c) => /FROM campaign/.test(c.query)).every((c) => !/'REMOVED'/.test(c.query)));
  });

  it('the historical scope includes REMOVED campaign spend and reads account zone, totals and conversion-date conversions', async () => {
    const http = fakeGoogleAds();
    const evidence = await readGoogleAdsGate2PlatformEvidence({ account, http, window, campaignScope: 'historical' });
    assert.equal(evidence.campaignScope, CAMPAIGN_SCOPE.HISTORICAL);
    assert.equal(evidence.campaigns.length, 3);
    assert.equal(evidence.aggregates.spend, 152.47);
    assert.equal(evidence.accountTimeZone, NY);
    assert.deepEqual(evidence.accountTotals, { spend: 152.47, impressions: 211, clicks: 19, platformConversions: 4, allConversions: 7 });
    assert.equal(evidence.conversionsByConversionDate.conversions, 3.5);
    assert.equal(evidence.googleAdsMutateEndpointsUsed, false);
    assert.ok(http.calls.every((c) => /oauth2\.googleapis\.com\/token$|googleAds:search$/.test(c.url)));

    const m = build({ platform: evidence });
    assert.equal(m.platform.spendCents, 15247);
    const scopes = m.campaignPerformance.scopes;
    assert.equal(scopes.historical.spendCents, 15247);
    assert.equal(scopes.historical.includesRemovedCampaigns, true);
    assert.equal(scopes.removed.spendCents, 1247);
    assert.equal(scopes.currentOperational.spendCents, 10000);
    assert.deepEqual(scopes.currentOperational.externalCampaignIds, [CAMPAIGN]);
    assert.equal(scopes.optimizationEligible.spendCents, 14000);
    assert.ok(!scopes.optimizationEligible.externalCampaignIds.includes('19999999999'));
    const removed = m.campaignPerformance.campaigns.find((c) => c.externalCampaignId === '19999999999');
    assert.equal(removed.optimizationEligible, false);
    assert.equal(removed.currentlyOperational, false);
    assert.equal(m.reportingTimeZone.timeZone, NY);
    assert.equal(m.platform.platformConversionsByConversionDate, 3.5);
  });
});

describe('PENNY-GADS-008 11 — account / campaign reconciliation', () => {
  const totals = { spend: 152.47, impressions: 211, clicks: 19, platformConversions: 4 };
  it('RECONCILED when the account totals equal the historical campaign sum', () => {
    const m = build({ platform: nyPlatform({ campaigns: CAMPAIGN_PLATFORM_CAMPAIGNS, top: { accountTotals: totals } }) });
    const r = m.campaignPerformance.accountReconciliation;
    assert.equal(r.status, RECONCILIATION_STATUS.RECONCILED);
    assert.deepEqual(r.differences, []);
    assert.equal(r.campaignSum.spendCents, 15247);
    assert.equal(m.platform.accountReconciliation.status, RECONCILIATION_STATUS.RECONCILED);
  });

  it('MISMATCH lists each differing measure when a campaign is missing (e.g. REMOVED filtered out)', () => {
    const operationalOnly = CAMPAIGN_PLATFORM_CAMPAIGNS.filter((c) => c.status !== 'REMOVED');
    const m = build({ platform: F.anchorPlatform({ campaigns: operationalOnly, top: { accountTotals: totals } }) });
    const r = m.campaignPerformance.accountReconciliation;
    assert.equal(r.status, RECONCILIATION_STATUS.MISMATCH);
    assert.deepEqual(r.differences.map((d) => d.field).sort(), ['clicks', 'impressions', 'platformConversions', 'spendCents']);
    assert.equal(r.differences.find((d) => d.field === 'spendCents').difference, 1247);
    assert.match(r.note, /REMOVED/);
    assert.equal(m.campaignPerformance.scopes.historical.complete, false);
  });

  it('UNAVAILABLE (not RECONCILED) when the account totals were not read', () => {
    assert.equal(build().campaignPerformance.accountReconciliation.status, RECONCILIATION_STATUS.UNAVAILABLE);
    assert.equal(build({ platform: { availability: 'ERROR', error: 'x' } }).campaignPerformance.accountReconciliation.status,
      RECONCILIATION_STATUS.UNAVAILABLE);
  });
});

describe('PENNY-GADS-008 12 — revenue de-duplication', () => {
  it('repeat walkthroughs, duplicate outcome rows and duplicate payments count once', () => {
    const s = campaignSubject({ prospectId: 'a0000000-0000-4000-8000-000000000004', walkthroughId: 'w-c4', oppId: 'o-c4', jobId: 'j-c4', outcomeId: 'oc-c4', paymentId: 'p-c4' });
    const bundle = bundleWith(s);
    bundle.walkthroughs.push({ ...s.walkthrough, id: 'w-c4-repeat', created_at: '2026-11-13T15:00:00.000Z' });
    bundle.outcomes.push({ ...s.outcome });
    bundle.outcomes.push({ ...s.outcome, id: 'oc-c4-dup' });
    bundle.payments.push({ ...s.payment });
    const m = build({ bundle, platform: nyPlatform({ campaigns: CAMPAIGN_PLATFORM_CAMPAIGNS }) });
    const campaign = m.campaignPerformance.campaigns.find((c) => c.externalCampaignId === CAMPAIGN);
    assert.equal(campaign.firstParty.bookedCustomers, 1);
    assert.equal(campaign.firstParty.bookedRevenue.cents, 40000);
    assert.equal(campaign.firstParty.collectedRevenueCents, 40000);
    assert.equal(m.byAttributionClass.deterministic_campaign.collectedRevenueCents, 40000);
    assert.ok(m.integrity.duplicateRowsIgnored >= 2);
  });
});

describe('PENNY-GADS-008 13 — tenant isolation', () => {
  it('foreign-tenant rows are rejected and never reach classes, scopes or campaigns', () => {
    const s = campaignSubject({ prospectId: 'a0000000-0000-4000-8000-000000000005', walkthroughId: 'w-c5', oppId: 'o-c5', jobId: 'j-c5', outcomeId: 'oc-c5', paymentId: 'p-c5' });
    for (const row of [s.walkthrough, s.prospect, s.opportunity, s.job, s.outcome, s.payment]) row.client_id = 2;
    const m = build({ bundle: bundleWith(s), platform: nyPlatform({ campaigns: CAMPAIGN_PLATFORM_CAMPAIGNS }) });
    assert.ok(m.integrity.crossTenantRowsRejected >= 6);
    assert.equal(m.byAttributionClass.deterministic_campaign.subjects, 0);
    assert.ok(!m.records.some((r) => r.prospectId === s.prospect.id));
  });

  it('the tenant time-zone read is READ ONLY and keyed by the requested tenant only', async () => {
    const log = [];
    const pool = {
      async connect() {
        return {
          async query(sql, params = []) {
            log.push({ sql, params });
            if (/information_schema\.columns/.test(sql)) return { rows: [{ present: 1 }] };
            if (/FROM clients/.test(sql)) return { rows: params[0] === 10 ? [{ timezone: NY }] : [] };
            return { rows: [] };
          },
          release() {},
        };
      },
    };
    assert.deepEqual(await loadTenantTimeZone({ pool, tenantId: 10 }), { timeZone: NY, availability: 'AVAILABLE' });
    assert.equal(log[0].sql, 'BEGIN TRANSACTION READ ONLY');
    assert.equal(log.at(-1).sql, 'COMMIT');
    assert.deepEqual(log.find((e) => /FROM clients/.test(e.sql)).params, [10]);
    for (const { sql } of log) assert.doesNotMatch(sql, /\b(INSERT|UPDATE|DELETE|ALTER|CREATE|DROP|TRUNCATE)\b/i);
    await assert.rejects(loadTenantTimeZone({ pool, tenantId: 'x' }), /tenantId/);
  });

  it('the prospect mirror statement is bound to the Anchor tenant', () => {
    const { MIRROR_ATTRIBUTION_SQL } = require('../../../lib/walkthroughCapture');
    const src = fs.readFileSync(path.join(REPO_ROOT, 'lib/walkthroughCapture.js'), 'utf8');
    assert.match(src, /sql \+= ` WHERE id = \$1 AND client_id = \$3`/);
    assert.doesNotMatch(MIRROR_ATTRIBUTION_SQL, /WHERE/i, 'the WHERE clause is always appended with client_id');
  });
});

describe('PENNY-GADS-008 14 — read-only workspace execution', () => {
  it('the composed workspace load issues only SELECTs inside READ ONLY transactions and only Google Ads search calls', async () => {
    const log = [];
    const pool = {
      async connect() {
        return {
          async query(sql, params = []) {
            log.push(String(sql));
            if (/to_regclass\('public\.ad_accounts'\)/.test(sql)) return { rows: [{ has_table: true, has_client_id: true }] };
            if (/information_schema\.columns/.test(sql)) return { rows: [{ present: 1 }] };
            if (/FROM clients WHERE id = \$1/.test(sql)) return { rows: [{ timezone: NY }] };
            if (/to_regclass/.test(sql)) return { rows: [{ receipts: true, stageEvents: true }] };
            if (/FROM ad_accounts/.test(sql)) {
              return { rows: [{ id: 1, client_id: 10, company_id: null, company_name: null, platform: 'google_ads', account_id: '4171164743', access_token: null, refresh_token: 'synthetic', token_expiry: null, is_active: true }] };
            }
            if (/FROM agent_actions/.test(sql)) return { rows: F.milanBundle().walkthroughs };
            return { rows: [] };
          },
          release() {},
        };
      },
      query() { throw new Error('pool.query must not be used by the workspace load'); },
    };
    const urls = [];
    const http = {
      post: async (url, body) => {
        urls.push(url);
        if (/oauth2/.test(url)) return { data: { access_token: 'tok' } };
        if (/time_zone/.test(body.query)) return { data: { results: [{ customer: { timeZone: NY, currencyCode: 'USD' } }] } };
        return { data: { results: [] } };
      },
      get: async () => { throw new Error('GET is not used'); },
    };
    const saved = ['GOOGLE_ADS_CLIENT_ID', 'GOOGLE_ADS_CLIENT_SECRET', 'GOOGLE_ADS_DEVELOPER_TOKEN'].map((k) => [k, process.env[k]]);
    Object.assign(process.env, { GOOGLE_ADS_CLIENT_ID: 'cid', GOOGLE_ADS_CLIENT_SECRET: 'sec', GOOGLE_ADS_DEVELOPER_TOKEN: 'dev' });
    try {
      const ws = await loadPennyAcquisitionWorkspace({ pool, tenantId: 10, window: F.WINDOW, now: F.NOW, http });
      assert.equal(ws.readOnly, true);
      assert.equal(ws.googleAdsMutation, false);
      assert.equal(ws.reportingTimeZone.timeZone, NY);
      assert.equal(ws.platform.campaignScope, 'historical');
    } finally {
      for (const [k, v] of saved) { if (v === undefined) delete process.env[k]; else process.env[k] = v; }
    }
    for (const sql of log) {
      assert.doesNotMatch(sql, /\b(INSERT|UPDATE|DELETE|ALTER|CREATE|DROP|TRUNCATE|GRANT|pg_advisory)\b/i, sql);
      assert.match(sql, /^(BEGIN TRANSACTION READ ONLY|COMMIT|ROLLBACK|\s*SELECT|\s*WITH)/i, sql);
    }
    assert.equal(log.filter((s) => s === 'BEGIN TRANSACTION READ ONLY').length, 3);
    assert.ok(urls.length > 1);
    assert.ok(urls.every((u) => /oauth2\.googleapis\.com\/token$|googleAds:search$/.test(u)));
    assert.ok(!urls.some((u) => /mutate/i.test(u)));
  });

  it('the attribution capture code never references Google Ads mutate endpoints', () => {
    for (const rel of ['packages/penny-paid-acquisition/adapters/googleAdsGate2Evidence.js', 'packages/penny-paid-acquisition/firstPartyAcquisitionReadModel.js', 'lib/walkthroughAttribution.js']) {
      assert.doesNotMatch(fs.readFileSync(path.join(REPO_ROOT, rel), 'utf8'), /googleAds:mutate|:mutate\b/);
    }
  });
});

describe('PENNY-GADS-008 15 — object contract compatibility', () => {
  it('objects keep penny_acquisition_object_v1, their ids, types and every v1 field (additive only)', () => {
    const v2 = buildPennyAcquisitionWorkspace(build({ platform: nyPlatform({ campaigns: CAMPAIGN_PLATFORM_CAMPAIGNS }) }));
    assert.equal(OBJECT_CONTRACT, 'penny_acquisition_object_v1');
    assert.deepEqual(v2.objects.map((o) => o.id), Object.values(OBJECT_IDS));
    assert.deepEqual(v2.objects.map((o) => o.type), Object.values(OBJECT_TYPES));
    assert.ok(v2.objects.every((o) => o.contract === OBJECT_CONTRACT));

    // v1 field sets (as shipped in GADS-005) remain present.
    const campaigns = v2.objects.find((o) => o.id === OBJECT_IDS.CAMPAIGN_ATTRIBUTION).data;
    for (const key of ['campaigns', 'campaignLevelAttributionAvailable', 'channelLevelOnly', 'campaignIdNotInPlatformEvidence', 'inferred', 'rules']) {
      assert.ok(key in campaigns, `campaign object lost ${key}`);
    }
    for (const key of ['externalCampaignId', 'name', 'status', 'attributionScope', 'platform', 'firstParty', 'cacCents', 'bookedRoas', 'collectedRoas']) {
      assert.ok(key in campaigns.campaigns[0], `campaign row lost ${key}`);
    }
    const ledger = v2.objects.find((o) => o.id === OBJECT_IDS.OUTCOME_LEDGER).data;
    for (const key of ['subjectKey', 'label', 'prospectId', 'acquisitionSource', 'attributionScope', 'attributionStatus', 'campaignId',
      'campaignName', 'lifecycle', 'stages', 'bookedValue', 'completedValue', 'collectedValue', 'effectiveDate', 'effectiveStage', 'inWindow', 'provenance']) {
      assert.ok(key in ledger.rows[0], `ledger row lost ${key}`);
    }
    assert.ok('attributionClass' in ledger.rows[0]);
    assert.ok('scopes' in campaigns && 'accountReconciliation' in campaigns);
    assert.equal(v2.composition.layoutState.served, false);
  });

  it('the read model version change is explicit and declares v1 compatibility', () => {
    const m = build();
    assert.equal(READ_MODEL, 'penny_first_party_acquisition_v2');
    assert.deepEqual(READ_MODEL_COMPATIBLE_WITH, ['penny_first_party_acquisition_v1']);
    assert.equal(m.readModel, READ_MODEL);
    assert.equal(m.specRevision, 'PENNY-GADS-008');
    assert.equal(m.spec, 'SPEC-PENNY-GADS-005');
  });
});

// ===========================================================================
// Final integrity review (A–D)
// ===========================================================================

function ledgerRow(m, prospectId) {
  return m.ledger.rows.find((r) => r.prospectId === prospectId);
}

describe('PENNY-GADS-008 final A — temporal integrity from field provenance', () => {
  it('actual event instants are converted to the reporting zone even at exactly 00:00:00Z', () => {
    const bundle = F.milanBundle();
    bundle.walkthroughs[0].created_at = '2026-12-01T00:00:00.000Z'; // Nov 30, 19:00 New York
    const ny = build({ bundle, platform: nyPlatform(), window: { start: '2026-12-01', end: '2026-12-01' } });
    assert.equal(ny.metrics.capturedLeads.value, 0);
    const nov30 = build({ bundle, platform: nyPlatform(), window: { start: '2026-11-30', end: '2026-11-30' } });
    assert.equal(nov30.metrics.capturedLeads.value, 1);
    assert.equal(nov30.records[0].stages.captured.dateSemantics, DATE_SEMANTICS.EVENT_INSTANT);
  });

  it('a provider-sourced payment at 00:00:00Z is an event instant', () => {
    const s = campaignSubject({ prospectId: 'a0000000-0000-4000-8000-0000000000a1', walkthroughId: 'w-a1', oppId: 'o-a1', jobId: 'j-a1', outcomeId: 'oc-a1', paymentId: 'p-a1' });
    Object.assign(s.payment, { provider: 'stripe', external_payment_id: 'pi_synthetic', received_at: '2026-11-19T00:00:00.000Z' });
    const m = build({ bundle: bundleWith(s), platform: nyPlatform({ campaigns: CAMPAIGN_PLATFORM_CAMPAIGNS }), window: { start: '2026-11-18', end: '2026-11-18' } });
    assert.equal(m.metrics.collectedRevenueCents.cents, 40000, 'Nov 18 19:00 New York');
    assert.equal(ledgerRow(m, s.prospect.id).stages.paid.dateSemantics, DATE_SEMANTICS.EVENT_INSTANT);
  });

  it('operator-entered dates keep their calendar day (production receipt form YYYY-MM-DDT00:00:00Z)', () => {
    const s = campaignSubject({ prospectId: 'a0000000-0000-4000-8000-0000000000a2', walkthroughId: 'w-a2', oppId: 'o-a2', jobId: 'j-a2', outcomeId: 'oc-a2', paymentId: 'p-a2' });
    s.payment.received_at = '2026-11-18T00:00:00.000Z';
    const bundle = bundleWith(s);
    bundle.receipts.push({
      id: 'r-a2', client_id: F.TENANT, confirmed_at: '2026-12-02T15:00:00.000Z',
      receipt_json: {
        receiptId: 'rcpt-a2', effectiveAt: '2026-11-18T00:00:00.000Z', requestedOutcome: 'PAID',
        after: { lifecycle: 'PAID', prospectId: s.prospect.id, opportunityId: 'o-a2', jobId: 'j-a2' },
        steps: [{ action: 'record_payment', entityIds: { paymentId: 'p-a2', jobId: 'j-a2' }, provenance: { kind: 'OPERATOR_REPORTED' } }],
      },
      preview_json: { proposed: { steps: [{ action: 'record_payment', receivedAtPrecision: 'operator_supplied', provenance: { kind: 'OPERATOR_REPORTED' } }] } },
    });
    const m = build({ bundle, platform: nyPlatform({ campaigns: CAMPAIGN_PLATFORM_CAMPAIGNS }), window: { start: '2026-11-18', end: '2026-11-18' } });
    assert.equal(m.metrics.collectedRevenueCents.cents, 40000, 'counted on Nov 18, not Nov 17');
    const paid = ledgerRow(m, s.prospect.id).stages.paid;
    assert.equal(paid.dateSemantics, DATE_SEMANTICS.OPERATOR_CALENDAR_DATE);
    assert.equal(paid.at, '2026-11-18T00:00:00.000Z', 'stored value unchanged');
    // An operator-supplied value carrying a time of day is an explicit instant.
    assert.equal(operatorSemantics('2026-11-18T03:00:00.000Z'), DATE_SEMANTICS.EVENT_INSTANT);
  });

  it('legacy ambiguous values (manual, unlinked, 00:00:00Z) keep their stored date and are disclosed', () => {
    const s = campaignSubject({ prospectId: 'a0000000-0000-4000-8000-0000000000a3', walkthroughId: 'w-a3', oppId: 'o-a3', jobId: 'j-a3', outcomeId: 'oc-a3', paymentId: 'p-a3' });
    Object.assign(s.payment, { provider: 'manual', external_payment_id: null, received_at: '2026-11-19T00:00:00.000Z' });
    const m = build({ bundle: bundleWith(s), platform: nyPlatform({ campaigns: CAMPAIGN_PLATFORM_CAMPAIGNS }), window: { start: '2026-11-19', end: '2026-11-19' } });
    assert.equal(m.metrics.collectedRevenueCents.cents, 40000, 'stored date; no time of day invented');
    assert.equal(ledgerRow(m, s.prospect.id).stages.paid.dateSemantics, DATE_SEMANTICS.LEGACY_AMBIGUOUS);
    assert.ok(m.integrity.dateSemantics.legacyAmbiguousSubjects.includes(`prospect:${s.prospect.id}`));
    assert.match(m.integrity.dateSemantics.legacyAmbiguousPolicy, /no time of day is inferred/);
    // The same manual record with a time of day is unambiguous and converted.
    s.payment.received_at = '2026-11-19T02:00:00.000Z';
    const converted = build({ bundle: bundleWith(s), platform: nyPlatform({ campaigns: CAMPAIGN_PLATFORM_CAMPAIGNS }), window: { start: '2026-11-18', end: '2026-11-18' } });
    assert.equal(converted.metrics.collectedRevenueCents.cents, 40000);
  });

  it('Milan keeps its observed November 11 booking with the production receipt form', () => {
    const bundle = F.milanBundle();
    bundle.receipts[0].receipt_json.effectiveAt = '2026-11-11T00:00:00.000Z';
    for (const tz of [nyPlatform(), F.anchorPlatform()]) {
      const m = build({ bundle, platform: tz });
      const row = m.ledger.rows[0];
      assert.equal(row.effectiveDate, '2026-11-11');
      assert.equal(row.effectiveDateSemantics, DATE_SEMANTICS.OPERATOR_CALENDAR_DATE);
      assert.equal(row.attributionClass, ATTRIBUTION_CLASS.DETERMINISTIC_CHANNEL);
      assert.equal(build({ bundle, platform: tz, window: { start: '2026-11-11', end: '2026-11-11' } }).metrics.bookedCustomers.value, 1);
      assert.equal(build({ bundle, platform: tz, window: { start: '2026-11-10', end: '2026-11-10' } }).metrics.bookedCustomers.value, 0);
    }
  });

  it('DST: operator dates keep their day across both transitions while instants convert', () => {
    for (const day of ['2026-11-01', '2026-03-08']) {
      assert.equal(dayOf(`${day}T00:00:00.000Z`, NY, DATE_SEMANTICS.OPERATOR_CALENDAR_DATE), day);
      assert.equal(dayOf(`${day}T00:00:00.000Z`, NY, DATE_SEMANTICS.LEGACY_AMBIGUOUS), day);
    }
    assert.equal(dayOf('2026-11-01T00:00:00.000Z', NY, DATE_SEMANTICS.EVENT_INSTANT), '2026-10-31'); // 20:00 EDT
    assert.equal(dayOf('2026-03-08T00:00:00.000Z', NY, DATE_SEMANTICS.EVENT_INSTANT), '2026-03-07'); // 19:00 EST
    assert.equal(dayOf('2026-11-02T00:00:00.000Z', NY, DATE_SEMANTICS.EVENT_INSTANT), '2026-11-01'); // 19:00 EST after fall-back
  });

  describe('default window in the account zone, not the tenant zone', () => {
    let saved;
    before(() => {
      saved = ['GOOGLE_ADS_CLIENT_ID', 'GOOGLE_ADS_CLIENT_SECRET', 'GOOGLE_ADS_DEVELOPER_TOKEN'].map((k) => [k, process.env[k]]);
      Object.assign(process.env, { GOOGLE_ADS_CLIENT_ID: 'cid', GOOGLE_ADS_CLIENT_SECRET: 'sec', GOOGLE_ADS_DEVELOPER_TOKEN: 'dev' });
    });
    after(() => { for (const [k, v] of saved) { if (v === undefined) delete process.env[k]; else process.env[k] = v; } });

    function harness({ accountZone }) {
      const pool = {
        async connect() {
          return {
            async query(sql) {
              if (/to_regclass\('public\.ad_accounts'\)/.test(sql)) return { rows: [{ has_table: true, has_client_id: true }] };
              if (/information_schema\.columns/.test(sql)) return { rows: [{ present: 1 }] };
              if (/FROM clients WHERE id = \$1/.test(sql)) return { rows: [{ timezone: 'Europe/London' }] };
              if (/to_regclass/.test(sql)) return { rows: [{ receipts: true, stageEvents: true }] };
              if (/FROM ad_accounts/.test(sql)) {
                return { rows: [{ id: 1, client_id: 10, company_id: null, company_name: null, platform: 'google_ads', account_id: '4171164743', access_token: null, refresh_token: 'synthetic', token_expiry: null, is_active: true }] };
              }
              return { rows: [] };
            },
            release() {},
          };
        },
      };
      const queries = [];
      const http = {
        post: async (url, body) => {
          if (/oauth2/.test(url)) return { data: { access_token: 'tok' } };
          queries.push(body.query);
          if (/customer\.time_zone/.test(body.query)) {
            if (!accountZone) throw new Error('identity read failed');
            return { data: { results: [{ customer: { timeZone: accountZone, currencyCode: 'USD' } }] } };
          }
          return { data: { results: [] } };
        },
        get: async () => { throw new Error('GET is not used'); },
      };
      return { pool, http, queries };
    }
    const lateEvening = new Date('2026-12-07T03:00:00.000Z'); // Dec 6 22:00 New York; Dec 7 03:00 London

    it('the window ends on the account\'s today and the Google query uses the same dates', async () => {
      const { pool, http, queries } = harness({ accountZone: NY });
      const ws = await loadPennyAcquisitionWorkspace({ pool, tenantId: 10, window: { days: 7 }, now: lateEvening, http });
      assert.equal(ws.window.end, '2026-12-06');
      assert.equal(ws.window.start, '2026-11-30');
      assert.equal(ws.reportingTimeZone.timeZone, NY);
      assert.equal(ws.reportingTimeZone.source, TIME_ZONE_SOURCE.GOOGLE_ADS_ACCOUNT);
      const daily = queries.find((q) => /segments\.date/.test(q) && /FROM campaign/.test(q));
      assert.match(daily, /BETWEEN '2026-11-30' AND '2026-12-06'/);
      assert.ok(queries.findIndex((q) => /customer\.time_zone/.test(q)) < queries.indexOf(daily), 'zone is read before any metric');
    });

    it('if the account zone is unavailable, window and counting both use the tenant zone (never mixed)', async () => {
      const { pool, http } = harness({ accountZone: null });
      const ws = await loadPennyAcquisitionWorkspace({ pool, tenantId: 10, window: { days: 7 }, now: lateEvening, http });
      assert.equal(ws.window.end, '2026-12-07');
      assert.equal(ws.reportingTimeZone.timeZone, 'Europe/London');
      assert.equal(ws.reportingTimeZone.source, TIME_ZONE_SOURCE.TENANT);
    });
  });
});

function operatorSemantics(value) {
  return require('../firstPartyAcquisitionReadModel').operatorDateSemantics(value);
}

describe('PENNY-GADS-008 final B — paid attribution evidence', () => {
  const CASES = [
    { name: 'Google organic (search referrer)', raw: { referrer: 'https://www.google.com/', landing_page_url: 'https://goanchorcleaning.com/' }, paid: false, source: 'organic_search', status: 'inferred' },
    { name: 'Google organic (utm_medium=organic)', query: '?utm_source=google&utm_medium=organic', paid: false, source: 'organic_search', status: 'inferred' },
    { name: 'referral', raw: { referrer: 'https://chamber.example.org/members', landing_page_url: 'https://goanchorcleaning.com/' }, paid: false, source: 'referral', status: 'inferred' },
    { name: 'email', query: '?utm_source=newsletter&utm_medium=email&utm_campaign=december', paid: false, notStatus: 'deterministic' },
    { name: 'UTM source alone (google)', query: '?utm_source=google', paid: false, notStatus: 'deterministic' },
    { name: 'UTM source alone (chatgpt.com)', query: '?utm_source=chatgpt.com', paid: false, source: 'referral', status: 'inferred' },
    { name: 'explicit paid-search UTMs', query: '?utm_source=google&utm_medium=cpc&utm_campaign=Search', paid: true, source: 'google_ads', status: 'deterministic', scope: 'deterministic_channel' },
    { name: 'Google click identifier', query: '?gclid=Cj0-click', paid: true, source: 'google_ads', status: 'deterministic' },
    { name: 'GBRAID', query: '?gbraid=gb-1', paid: true, source: 'google_ads', status: 'deterministic' },
    { name: 'campaign id without Google acquisition evidence', query: `?campaign_id=${CAMPAIGN}`, paid: false, source: 'unknown', status: 'inferred', scope: 'inferred' },
  ];

  for (const c of CASES) {
    it(`server: ${c.name}`, () => {
      const raw = c.raw || parseQueryAttribution(c.query);
      assert.equal(hasPaidAttributionSignals(raw), c.paid);
      const record = buildAttributionRecord(raw, { observedAt: OBSERVED_AT });
      if (c.source) assert.equal(record.normalized.lead_source, c.source);
      if (c.status) assert.equal(record.normalized.attribution_status, c.status);
      if (c.notStatus) assert.notEqual(record.normalized.attribution_status, c.notStatus);
      if (c.scope) assert.equal(record.normalized.attribution_scope, c.scope);
      assert.notEqual(record.normalized.attribution_scope, 'deterministic_campaign');
    });
  }

  for (const page of SITE_PAGES) {
    it(`browser and server classify paid evidence and campaign aliases identically (${page})`, () => {
      const site = runSite(page);
      const queries = CASES.filter((c) => c.query).map((c) => c.query).concat([
        `?gclid=g&campaign_id=${CAMPAIGN}&gad_campaignid=29999999999`,
        `?gclid=g&campaignid=${CAMPAIGN}&gad_campaignid=${CAMPAIGN}`,
        '?utm_medium=CPC', '?utm_medium=paid_social&utm_source=facebook', '?utm_medium=social&utm_source=facebook',
        '?oppref=tok', '?campaign_id={campaignid}&gad_campaignid=12345678',
      ]);
      for (const q of queries) {
        const server = parseQueryAttribution(q);
        const browser = JSON.parse(JSON.stringify(site.parse(q)));
        assert.deepEqual(browser, server, `parse mismatch for ${q}`);
        assert.equal(site.paid(browser), hasPaidAttributionSignals(server), `paid mismatch for ${q}`);
      }
      for (const c of CASES.filter((x) => x.raw)) assert.equal(site.paid(c.raw), hasPaidAttributionSignals(c.raw));
    });
  }

  it('conflicting campaign id aliases are recorded as a conflict and never become campaign-level', () => {
    const raw = parseQueryAttribution(`?gclid=g&campaign_id=${CAMPAIGN}&gad_campaignid=29999999999`);
    assert.equal(raw.campaign_id, CAMPAIGN);
    assert.equal(raw.campaign_id_conflict, 'true');
    const record = buildAttributionRecord(raw, { observedAt: OBSERVED_AT });
    assert.equal(record.normalized.attribution_scope, CAPTURE_SCOPE.DETERMINISTIC_CHANNEL);
    assert.equal(record.normalized.campaign_evidence, 'conflicting_campaign_id_aliases');
    assert.equal(record.normalized.campaign_id, null);
    // Agreeing aliases are not a conflict.
    assert.equal(parseQueryAttribution(`?gclid=g&campaign_id=${CAMPAIGN}&gad_campaignid=${CAMPAIGN}`).campaign_id_conflict, undefined);
    // Read model: a stored conflicting claim stays channel-level, even if the id is in the account.
    const s = campaignSubject({ prospectId: 'a0000000-0000-4000-8000-0000000000b1', walkthroughId: 'w-b1', oppId: 'o-b1', jobId: 'j-b1', outcomeId: 'oc-b1' });
    s.walkthrough.payload.attribution = record;
    s.opportunity.attribution_metadata.external = { gclid: 'g', campaign_id: CAMPAIGN, campaign_id_conflict: 'true' };
    const m = build({ bundle: bundleWith(s), platform: nyPlatform({ campaigns: CAMPAIGN_PLATFORM_CAMPAIGNS }) });
    const row = ledgerRow(m, s.prospect.id);
    assert.equal(row.attributionClass, ATTRIBUTION_CLASS.DETERMINISTIC_CHANNEL);
    assert.ok(row.provenance.attributionReasons.includes('conflicting_campaign_id_aliases'));
  });

  it('subsequent paid visits with different campaign and click ids never alter the first paid touch (server + browser)', () => {
    const first = parseQueryAttribution(`?gclid=first&campaign_id=${CAMPAIGN}&utm_source=google&utm_medium=cpc`);
    const second = parseQueryAttribution('?gbraid=second&campaign_id=29999999999&utm_term=late');
    assert.deepEqual(mergeSessionAttribution(first, second), first);
    // A paid touch replaces an earlier organic visit whole — no organic fields carried in.
    const organic = { referrer: 'https://www.google.com/', utm_campaign: 'organic-name', landing_page_url: 'https://goanchorcleaning.com/' };
    assert.deepEqual(mergeSessionAttribution(organic, second), second);
    for (const page of SITE_PAGES) {
      const site = runSite(page);
      site.land('?utm_source=newsletter&utm_medium=email&utm_campaign=december');
      const paid = site.land(`?gclid=first&campaign_id=${CAMPAIGN}`);
      assert.equal(paid.utm_campaign, undefined, `${page}: email fields not mixed into the paid touch`);
      const kept = site.land('?gbraid=second&campaign_id=29999999999');
      assert.equal(kept.gclid, 'first');
      assert.equal(kept.gbraid, undefined);
      assert.equal(kept.campaign_id, CAMPAIGN);
    }
  });

  it('captured campaign claims are distinguished from campaign evidence corroborated by the linked account', () => {
    const record = capturedRecord(`?gclid=g&campaign_id=${CAMPAIGN}`);
    assert.equal(record.normalized.campaign_verification, 'captured_claim_unverified');
    const s = campaignSubject({ prospectId: 'a0000000-0000-4000-8000-0000000000b2', walkthroughId: 'w-b2', oppId: 'o-b2', jobId: 'j-b2', outcomeId: 'oc-b2' });
    const verified = ledgerRow(build({ bundle: bundleWith(s), platform: nyPlatform({ campaigns: CAMPAIGN_PLATFORM_CAMPAIGNS }) }), s.prospect.id);
    assert.equal(verified.campaignVerification, CAMPAIGN_VERIFICATION.VERIFIED);
    assert.equal(verified.attributionClass, ATTRIBUTION_CLASS.DETERMINISTIC_CAMPAIGN);
    const others = CAMPAIGN_PLATFORM_CAMPAIGNS.filter((c) => c.externalCampaignId !== CAMPAIGN);
    const notFound = ledgerRow(build({ bundle: bundleWith(s), platform: nyPlatform({ campaigns: others }) }), s.prospect.id);
    assert.equal(notFound.campaignVerification, CAMPAIGN_VERIFICATION.NOT_FOUND);
    assert.equal(notFound.attributionClass, ATTRIBUTION_CLASS.DETERMINISTIC_CHANNEL, 'unsupported claim is not promoted');
    assert.equal(notFound.campaignId, CAMPAIGN, 'the claim itself is kept, not erased');
    const unavailable = ledgerRow(build({ bundle: bundleWith(s), platform: { availability: 'ERROR', error: 'x' } }), s.prospect.id);
    assert.equal(unavailable.campaignVerification, CAMPAIGN_VERIFICATION.PLATFORM_UNAVAILABLE);
    assert.equal(unavailable.attributionClass, ATTRIBUTION_CLASS.DETERMINISTIC_CHANNEL);
  });
});

describe('PENNY-GADS-008 final C — full lifecycle continuity', () => {
  const P = 'a0000000-0000-4000-8000-0000000000c1';
  const CUSTOMER = 'cccccccc-0000-4000-8000-0000000000c1';
  const CAMPAIGN_B = '29999999999';

  function journey() {
    const first = campaignSubject({ prospectId: P, walkthroughId: 'w-c1-first', oppId: 'o-c1', jobId: 'j-c1', outcomeId: 'oc-c1', paymentId: 'p-c1' });
    const bundle = bundleWith(first);
    bundle.customers.push({ id: CUSTOMER, client_id: F.TENANT, display_name: 'Example Law PLLC' });
    first.opportunity.customer_id = CUSTOMER;
    first.job.customer_id = CUSTOMER;
    first.outcome.customer_id = CUSTOMER;
    // Subsequent touch: a later paid visit for a different campaign with a different click id.
    bundle.walkthroughs.push({
      id: 'w-c1-later', client_id: F.TENANT, created_at: '2026-11-26T15:00:00.000Z',
      payload: { prospect_id: P, attribution: capturedRecord(`?gclid=Cj0-later&campaign_id=${CAMPAIGN_B}`, { observedAt: '2026-11-26T15:00:00.000Z' }) },
    });
    // Repeat work for the same customer: an opportunity naming only the customer,
    // whose own snapshot carries the later campaign.
    bundle.opportunities.push({
      id: 'o-c1-repeat', client_id: F.TENANT, prospect_id: null, customer_id: CUSTOMER, stage: 'won', source: 'google_ads',
      attribution_status: 'deterministic',
      attribution_metadata: { sourceKind: 'WALKTHROUGH_FORM_CAPTURE', normalized: { lead_source: 'google_ads', attribution_status: 'deterministic' }, external: { gclid: 'Cj0-later', campaign_id: CAMPAIGN_B } },
      estimated_value_cents: 25000, created_at: '2026-11-27T15:00:00.000Z', updated_at: '2026-11-27T15:00:00.000Z',
    });
    bundle.jobs.push({ id: 'j-c1-repeat', client_id: F.TENANT, opportunity_id: 'o-c1-repeat', customer_id: CUSTOMER, status: 'completed', quoted_amount_cents: 25000, final_amount_cents: 25000, scheduled_start: '2026-11-28T15:00:00.000Z', actual_end: '2026-11-28T18:00:00.000Z', created_at: '2026-11-27T15:00:00.000Z' });
    bundle.outcomes.push({ id: 'oc-c1-repeat', client_id: F.TENANT, customer_id: CUSTOMER, prospect_id: null, opportunity_id: 'o-c1-repeat', job_id: 'j-c1-repeat', lead_source: 'google_ads', attribution_status: 'deterministic', outcome_status: 'paid', booked_revenue_cents: 25000, delivered_revenue_cents: 25000, collected_revenue_cents: 25000, refunded_revenue_cents: 0, occurred_at: '2026-11-28T18:00:00.000Z' });
    bundle.payments.push({ id: 'p-c1-repeat', client_id: F.TENANT, job_id: 'j-c1-repeat', provider: 'stripe', external_payment_id: 'pi_c1', status: 'succeeded', amount_cents: 25000, refunded_amount_cents: 0, received_at: '2026-11-29T16:00:00.000Z' });
    return bundle;
  }
  const PLATFORM_AB = () => nyPlatform({ campaigns: [...CAMPAIGN_PLATFORM_CAMPAIGNS, { externalCampaignId: CAMPAIGN_B, name: 'Later Campaign', status: 'ENABLED', spend: 10, impressions: 10, clicks: 1, platformConversions: 0, platformConversionValue: 0 }] });

  it('prospect → walkthrough → opportunity → customer → job → payment resolve to one subject with the original campaign', () => {
    const m = build({ bundle: journey(), platform: PLATFORM_AB() });
    const subjects = m.records.filter((r) => r.prospectId === P || r.customerId === CUSTOMER);
    assert.equal(subjects.length, 1, 'repeat work for the customer joins the original subject');
    const r = subjects[0];
    assert.equal(r.customerId, CUSTOMER);
    assert.deepEqual(r.refs.opportunityIds.sort(), ['o-c1', 'o-c1-repeat']);
    assert.deepEqual(r.refs.jobIds.sort(), ['j-c1', 'j-c1-repeat']);
    assert.equal(r.attribution.originalAcquisition.evidenceId, 'w-c1-first');
    assert.equal(r.attribution.campaignId, CAMPAIGN);
    assert.equal(r.attribution.attributionClass, ATTRIBUTION_CLASS.DETERMINISTIC_CAMPAIGN);
    assert.equal(ledgerRow(m, P).label, 'Example Law PLLC');
  });

  it('subsequent touchpoints do not move booked or collected revenue off the original campaign', () => {
    const m = build({ bundle: journey(), platform: PLATFORM_AB() });
    const a = m.campaignPerformance.campaigns.find((c) => c.externalCampaignId === CAMPAIGN);
    const b = m.campaignPerformance.campaigns.find((c) => c.externalCampaignId === CAMPAIGN_B);
    assert.equal(a.firstParty.bookedRevenue.cents, 65000);
    assert.equal(a.firstParty.collectedRevenueCents, 65000);
    assert.equal(b.firstParty.bookedRevenue.cents, 0);
    assert.equal(b.firstParty.collectedRevenueCents, 0);
    assert.equal(b.firstParty.bookedCustomers, 0);
    // Removing the later touches changes nothing for campaign A.
    const bare = journey();
    bare.walkthroughs = bare.walkthroughs.filter((w) => w.id !== 'w-c1-later');
    const baseline = build({ bundle: bare, platform: PLATFORM_AB() }).campaignPerformance.campaigns.find((c) => c.externalCampaignId === CAMPAIGN);
    assert.deepEqual(baseline.firstParty, a.firstParty);
  });

  it('an outcome that names only the customer resolves through the canonical customer link', () => {
    const bundle = journey();
    bundle.outcomes.push({ id: 'oc-c1-orphan', client_id: F.TENANT, customer_id: CUSTOMER, prospect_id: null, opportunity_id: null, job_id: null, lead_source: 'google_ads', attribution_status: 'deterministic', outcome_status: 'booked', booked_revenue_cents: 5000, delivered_revenue_cents: 0, collected_revenue_cents: 0, refunded_revenue_cents: 0, occurred_at: '2026-11-30T15:00:00.000Z' });
    const m = build({ bundle, platform: PLATFORM_AB() });
    assert.ok(ledgerRow(m, P).provenance.refs.outcomeIds.includes('oc-c1-orphan'));
    assert.equal(m.records.filter((r) => r.customerId === CUSTOMER || r.prospectId === P).length, 1);
  });

  it('a customer linked to two prospects is ambiguous and is not merged', () => {
    const bundle = journey();
    bundle.opportunities.push({ ...bundle.opportunities[1], id: 'o-other', prospect_id: 'a0000000-0000-4000-8000-0000000000c9', customer_id: CUSTOMER });
    const m = build({ bundle, platform: PLATFORM_AB() });
    assert.equal(m.integrity.customerProspectLinksAmbiguous, 1);
    assert.ok(m.records.some((r) => r.subjectKey === `customer:${CUSTOMER}`), 'customer-only work stays separate');
  });
});
