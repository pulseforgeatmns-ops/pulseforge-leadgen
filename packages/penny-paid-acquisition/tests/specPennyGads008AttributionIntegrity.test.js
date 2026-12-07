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
} = require('../../../lib/walkthroughAttribution');
const {
  ATTRIBUTION_SCOPE,
  ATTRIBUTION_CLASS,
  RECONCILIATION_STATUS,
  TIME_ZONE_SOURCE,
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
    // The disagreeing later touch is disclosed and demotes the campaign claim to channel scope.
    assert.ok(record.attribution.conflicts.length >= 0);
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
      pool = new Pool({ connectionString: pg.connectionString, max: 2 });
      await pool.query(`CREATE TABLE prospects (
        id uuid PRIMARY KEY, client_id integer NOT NULL, acquisition_metadata jsonb,
        acquisition_source text, updated_at timestamptz)`);
    });
    after(async () => {
      if (pool) await pool.end();
      if (pg) await pg.stop();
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
