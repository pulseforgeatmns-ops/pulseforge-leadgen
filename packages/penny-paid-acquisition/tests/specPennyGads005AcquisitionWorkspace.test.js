'use strict';

/**
 * SPEC-PENNY-GADS-005 — Penny acquisition Living Workspace: composition,
 * data API (tenant authority), render-only UI, and read-only safety.
 */

const { describe, it } = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const express = require('express');

const { OBJECT_TYPES, loadPennyAcquisitionWorkspace } = require('../acquisitionWorkspace');
const {
  createPennyAcquisitionWorkspaceRouter,
  resolvePennyTenant,
  parseWindow,
} = require('../../../routes/pennyAcquisitionWorkspace');
const ui = require('../../../public/penny-acquisition/workspace.js');
const F = require('./fixtures/milanFirstPartyFixture');

const ROOT = path.join(__dirname, '..', '..', '..');

function milanWorkspace(overrides = {}) {
  return loadPennyAcquisitionWorkspace({
    tenantId: F.TENANT,
    window: F.WINDOW,
    now: F.NOW,
    loadBundle: async () => ({ bundle: F.milanBundle(), availability: { walkthroughs: 'AVAILABLE' } }),
    loadPlatform: async () => F.anchorPlatform(),
    ...overrides,
  });
}

async function withServer(router, sessionUser, fn, sessionExtra = {}) {
  const app = express();
  app.use((req, _res, next) => {
    req.session = { user: sessionUser, ...sessionExtra };
    next();
  });
  app.use(router);
  const server = await new Promise((resolve) => { const s = app.listen(0, () => resolve(s)); });
  try {
    return await fn(`http://127.0.0.1:${server.address().port}`);
  } finally {
    await new Promise((resolve) => server.close(resolve));
  }
}

describe('SPEC-PENNY-GADS-005 — workspace composition', () => {
  it('composes the six first-class objects in the initial order', async () => {
    const ws = await milanWorkspace();
    assert.equal(ws.livingWorkspace, true);
    assert.equal(ws.readOnly, true);
    assert.equal(ws.googleAdsMutation, false);
    assert.deepEqual(ws.objects.map((o) => o.type), [
      OBJECT_TYPES.PERFORMANCE_STRIP,
      OBJECT_TYPES.ACQUISITION_FUNNEL,
      OBJECT_TYPES.SPEND_VS_VALUE,
      OBJECT_TYPES.CAMPAIGN_ATTRIBUTION,
      OBJECT_TYPES.OUTCOME_LEDGER,
      OBJECT_TYPES.PENNY_OBSERVATIONS,
    ]);
    assert.equal(ws.composition.operatorMayReorderPinCollapse, true);
    assert.equal(ws.objects.find((o) => o.type === OBJECT_TYPES.OUTCOME_LEDGER).data.rows[0].label, 'Milan');
  });

  it('performance strip keeps platform signals apart from business outcomes', async () => {
    const ws = await milanWorkspace();
    const strip = ws.objects[0].data;
    assert.deepEqual(strip.businessOutcomes.map((m) => m.id),
      ['ad_spend', 'clicks', 'captured_leads', 'booked_customers', 'booked_revenue', 'collected_revenue']);
    assert.deepEqual(strip.platformSignals.map((m) => [m.id, m.value, m.source]), [
      ['platform_conversions', 0, 'google_ads_platform'],
      ['platform_conversion_value', 0, 'google_ads_platform'],
    ]);
    const byId = Object.fromEntries(strip.businessOutcomes.map((m) => [m.id, m]));
    assert.equal(byId.booked_customers.value, 1);
    assert.equal(byId.booked_revenue.value, 27500);
    assert.equal(byId.collected_revenue.value, 0);
    assert.equal(byId.ad_spend.value, 15247);
  });

  it('platform failure degrades to unavailable without hiding first-party outcomes', async () => {
    const ws = await milanWorkspace({ loadPlatform: async () => { throw new Error('oauth expired'); } });
    assert.equal(ws.platform.availability, 'ERROR');
    assert.equal(ws.platform.spendCents, null);
    assert.equal(ws.firstParty.booked, 1);
    assert.equal(ws.firstParty.bookedRevenueCents.cents, 27500);
  });

  it('first-party load failure fails closed (no fabricated zeroes)', async () => {
    await assert.rejects(milanWorkspace({ loadBundle: async () => { throw new Error('db down'); } }), /db down/);
  });
});

describe('SPEC-PENNY-GADS-005 — data API tenant authority', () => {
  it('admin/manager use the active workspace and may select another; viewers are pinned to their tenant', () => {
    assert.equal(resolvePennyTenant({ session: { user: { role: 'admin' }, active_client_id: 10 }, query: {} }), 10);
    assert.equal(resolvePennyTenant({ session: { user: { role: 'manager' }, active_client_id: 10 }, query: { client_id: '2' } }), 2);
    assert.equal(resolvePennyTenant({ session: { user: { role: 'viewer', client_id: 10 }, active_client_id: 2 }, query: { client_id: '2' } }), 10);
    assert.equal(resolvePennyTenant({ session: { user: { role: 'viewer' } }, query: { client_id: '10' } }), null);
  });

  it('parses explicit ranges and preset days only', () => {
    assert.deepEqual(parseWindow({ start: '2026-11-01', end: '2026-11-30' }), { start: '2026-11-01', end: '2026-11-30' });
    assert.deepEqual(parseWindow({ days: '90' }), { days: 90 });
    assert.deepEqual(parseWindow({ start: "2026-11-01'; DROP", end: 'x' }), {});
  });

  it('serves the composed workspace for the session tenant', async () => {
    const calls = [];
    const router = createPennyAcquisitionWorkspaceRouter({
      getPool: () => ({}),
      loadWorkspace: async (input) => { calls.push(input); return milanWorkspace(); },
    });
    await withServer(router, { id: 1, role: 'viewer', client_id: 10 }, async (base) => {
      const res = await fetch(`${base}/api/v1/penny/acquisition-workspace?client_id=2&start=2026-11-07&end=2026-12-06`);
      assert.equal(res.status, 200);
      assert.equal(res.headers.get('cache-control'), 'no-store');
      const body = await res.json();
      assert.equal(body.firstParty.bookedRevenueCents.cents, 27500);
    });
    assert.equal(calls[0].tenantId, 10, 'viewer cannot select another tenant');
    assert.deepEqual(calls[0].window, { start: '2026-11-07', end: '2026-12-06' });
  });

  it('rejects unassigned viewers, disallowed roles, and anonymous requests', async () => {
    const router = createPennyAcquisitionWorkspaceRouter({ getPool: () => ({}), loadWorkspace: async () => { throw new Error('must not load'); } });
    await withServer(router, { id: 2, role: 'viewer' }, async (base) => {
      const res = await fetch(`${base}/api/v1/penny/acquisition-workspace`);
      assert.equal(res.status, 400);
    });
    await withServer(router, { id: 3, role: 'setter', client_id: 10 }, async (base) => {
      const res = await fetch(`${base}/api/v1/penny/acquisition-workspace`, { headers: { accept: 'application/json' } });
      assert.equal(res.status, 403);
    });
    await withServer(router, undefined, async (base) => {
      const res = await fetch(`${base}/api/v1/penny/acquisition-workspace`, { headers: { accept: 'application/json' }, redirect: 'manual' });
      assert.ok([401, 302].includes(res.status));
    });
  });

  it('serves the render-only page for authorized roles', async () => {
    const router = createPennyAcquisitionWorkspaceRouter({ getPool: () => ({}), loadWorkspace: async () => ({}) });
    await withServer(router, { id: 1, role: 'admin' }, async (base) => {
      const res = await fetch(`${base}/penny/acquisition`);
      assert.equal(res.status, 200);
      assert.match(await res.text(), /id="paField"/);
      const js = await fetch(`${base}/penny/acquisition/assets/workspace.js`);
      assert.equal(js.status, 200);
    }, { active_client_id: 10 });
  });

  it('is mounted from the Command Deck router (no new server.js route)', () => {
    const deck = fs.readFileSync(path.join(ROOT, 'routes', 'commandDeck.js'), 'utf8');
    assert.match(deck, /router\.use\(require\('\.\/pennyAcquisitionWorkspace'\)\)/);
  });
});

describe('SPEC-PENNY-GADS-005 — render-only UI objects', () => {
  it('renders Milan in the ledger and platform signals as separate tiles', async () => {
    const ws = await milanWorkspace();
    const obj = (type) => ws.objects.find((o) => o.type === type).data;
    const strip = ui.renderStrip(obj(OBJECT_TYPES.PERFORMANCE_STRIP));
    assert.match(strip, /Google platform signals — reported by Google, not Pulseforge outcomes/);
    assert.match(strip, /platform-signal/);
    assert.match(strip, /\$275/);
    const ledger = ui.renderLedger(obj(OBJECT_TYPES.OUTCOME_LEDGER));
    assert.match(ledger, /Milan/);
    assert.match(ledger, /Channel · deterministic/);
    assert.match(ledger, /2026-11-11/);
    assert.match(ledger, /BOOKED/);
    assert.match(ledger, /step derived/);
    const funnel = ui.renderFunnel(obj(OBJECT_TYPES.ACQUISITION_FUNNEL));
    assert.match(funnel, /Google platform ·/);
    assert.match(funnel, /Pulseforge first-party · stage event dates/);
    assert.match(funnel, /class="derived"/);
    const campaigns = ui.renderCampaigns(obj(OBJECT_TYPES.CAMPAIGN_ATTRIBUTION));
    assert.match(campaigns, /never allocated across campaigns/);
    const chart = ui.renderSpendValue(obj(OBJECT_TYPES.SPEND_VS_VALUE));
    assert.match(chart, /Booked revenue/);
    assert.match(chart, /Collected revenue/);
    assert.match(chart, /Table view/);
    assert.equal((chart.match(/<polyline/g) || []).length, 3);
    assert.match(ui.renderObservations(obj(OBJECT_TYPES.PENNY_OBSERVATIONS).observations), /zero platform conversions/);
  });

  it('shows unavailable (not $0) when platform evidence is missing', async () => {
    const ws = await milanWorkspace({ loadPlatform: async () => ({ availability: 'UNAVAILABLE' }) });
    const strip = ui.renderStrip(ws.objects[0].data);
    assert.match(strip, /data-metric="ad_spend">[\s\S]*?Unavailable/);
    const chart = ui.renderSpendValue(ws.objects[2].data);
    assert.match(chart, /spend line is not drawn \(not zero\)/);
    assert.equal((chart.match(/<polyline/g) || []).length, 2);
  });

  it('layout ordering honours pins, then saved order, then new objects', () => {
    const objects = [{ id: 'a' }, { id: 'b' }, { id: 'c' }];
    assert.deepEqual(ui.orderObjects(objects, {}).map((o) => o.id), ['a', 'b', 'c']);
    assert.deepEqual(ui.orderObjects(objects, { order: ['c', 'a'] }).map((o) => o.id), ['c', 'a', 'b']);
    assert.deepEqual(ui.orderObjects(objects, { order: ['c', 'a', 'b'], pinned: ['b'] }).map((o) => o.id), ['b', 'c', 'a']);
  });

  it('escapes prospect-provided labels', () => {
    const html = ui.renderLedger({ rows: [{
      label: '<img src=x onerror=alert(1)>', attributionScope: 'unattributed', acquisitionSource: 'unattributed',
      stages: { captured: { reached: true, evidence: 'OBSERVED', at: null } }, bookedValue: { cents: null, status: 'UNKNOWN' },
      completedValue: { cents: null, status: 'UNKNOWN' }, collectedValue: { cents: null, status: 'UNKNOWN' },
      effectiveDate: null, lifecycle: 'CAPTURED',
    }] });
    assert.doesNotMatch(html, /<img/);
  });
});

describe('SPEC-PENNY-GADS-005 — Phase 11 authority / safety', () => {
  const files = [
    'packages/penny-paid-acquisition/firstPartyAcquisitionReadModel.js',
    'packages/penny-paid-acquisition/acquisitionWorkspace.js',
    'routes/pennyAcquisitionWorkspace.js',
    'public/penny-acquisition/workspace.js',
  ];

  it('new surface never references Google Ads mutate endpoints or DB writes', () => {
    for (const file of files) {
      const text = fs.readFileSync(path.join(ROOT, file), 'utf8');
      assert.doesNotMatch(text, /:mutate\b|mutateCampaign|campaignBudgets|adGroupCriteria:|biddingStrateg/i, file);
      assert.doesNotMatch(text, /\b(INSERT\s+INTO|UPDATE\s+\w+\s+SET|DELETE\s+FROM)\b/i, file);
    }
  });

  it('routes expose GET only', () => {
    const text = fs.readFileSync(path.join(ROOT, 'routes/pennyAcquisitionWorkspace.js'), 'utf8');
    assert.doesNotMatch(text, /router\.(post|put|patch|delete)\(/);
  });
});
