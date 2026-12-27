'use strict';

// Supplemental expanded lane only. Run the original 007Y profile separately
// against the original restricted fixture and its original write assertions.
const { test } = require('node:test');
const assert = require('node:assert/strict');
const { fixture, target } = require(process.env.PF_Y_FIXTURE);
const { add, envelope, openPath } = target('./scripts/qualification007y/http.cjs');
const { history, finish } = require('./probe.cjs');
const { login, journey, change, receipts, core, stored, selection, verifyLayout } =
  require(process.env.PF_Z_JOURNEY);
const puppeteer = target('puppeteer');

async function hydrate(page, id) {
  const result = await page.evaluate(async (route, body) => {
    const response = await fetch(route, {
      method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify(body),
    });
    if (!response.ok) return { status: response.status };
    const { sessionBrief, operatorContext, context } = await response.json();
    return {
      status: response.status, tenant: context.tenantId, count: context.tenantWorkspace.knowledge.count,
      version: operatorContext?.version, brief: sessionBrief?.contextVersion,
      reviewed: sessionBrief?.reviewedBeforeArrival, selected: context.spatialWorkspace.selected.id,
    };
  }, openPath, envelope(id));
  assert.deepEqual(result, {
    status: 200, tenant: String(id), count: id === 10 ? 2 : 0, version: 1,
    brief: 1, reviewed: true, selected: envelope(id).livingWorkspaceSelection.selectedId,
  });
}

async function pair(f) {
  const state = await history(f);
  assert.deepEqual(state.contexts.map(c => c.client_id), [1, 10]);
  assert.equal(state.events.length, 2);
  for (const [i, row] of state.contexts.entries()) {
    const event = state.events[i];
    assert.deepEqual([row.tenant_id, row.version, row.trigger, row.transient],
      [String(row.client_id), 1, 'initial_build', false]);
    assert.deepEqual([event.tenant_id, event.client_id, event.version, event.prior, event.trigger, event.at, event.xid],
      [row.tenant_id, row.client_id, 1, null, row.trigger, row.at, row.xid]);
  }
  return state;
}

test('007Z | expanded restricted browser persists one pair per tenant before spatial use', { timeout: 120000 }, async t => {
  const f = await fixture(t);
  const width = Number(process.env.PF_X_WIDTH);
  const height = { 1440: 900, 900: 700 }[width];
  assert(height);
  await add(f.db, 10, 'shared');
  await add(f.db, 10, 'other');
  const prepared = await f.snapshot('prepared');
  await f.start();
  await f.verify('before');
  await f.snapshot('startup', prepared);
  const browser = await puppeteer.launch({ executablePath: process.env.CHROMIUM_PATH, headless: true,
    args: ['--no-sandbox', '--disable-dev-shm-usage', '--disable-background-networking', '--disable-component-update',
      '--host-resolver-rules=MAP * ~NOTFOUND, EXCLUDE 127.0.0.1'] });
  let closed = false;
  t.after(async () => { if (!closed) await browser.close(); });
  const errors = [], blocked = [];
  const isolated = await browser.createBrowserContext();
  const limited = await isolated.newPage();
  await login(limited, f.origin, true, errors, blocked);
  const page = await browser.newPage();
  await page.setViewport({ width, height });
  assert.deepEqual(await page.evaluate(() => [innerWidth, innerHeight]), [width, height]);
  await page.emulateMediaFeatures([{ name: 'prefers-reduced-motion', value: 'reduce' }]);
  await page.evaluateOnNewDocument(() => {
    window.receipts007x = [];
    document.addEventListener('pulseforge:workspace-navigation-rendered', e => window.receipts007x.push(e.detail));
  });
  await login(page, f.origin, false, errors, blocked);
  await change(page, '10');
  await change(page, '1');
  const loaded = await f.snapshot('loaded', prepared);
  assert.deepEqual(await history(f), { contexts: [], events: [] });
  // Warm only through authenticated Max. Do not seed any valid pair directly.
  await hydrate(page, 1);
  await change(page, '10');
  await hydrate(page, 10);
  await change(page, '1');
  const initial = await pair(f);
  f.save('initial', initial);
  const stable = await f.snapshot('initialized', loaded);
  const same = async label => {
    assert.deepEqual(await f.snapshot(label, stable), stable);
    assert.deepEqual(await pair(f), initial);
  };
  const one = await journey(f, page, limited, '1');
  const ten = await journey(f, page, limited, '10');
  const outcomes = await receipts(page);
  assert.deepEqual(outcomes.map(e => [e.tenantId, e.status]),
    [...Array(6).fill(['1','surface_rendered']), ...Array(6).fill(['10','surface_rendered'])]);
  f.save('renders', outcomes.map(({ tenantId, targetId, anchorId, mode, status, requestGeneration }) =>
    ({ tenantId, targetId, anchorId, mode, status, requestGeneration })));
  await same('before-reload');
  const cookies = async () => (await page.cookies()).map(c => c.name + '=' + c.value);
  const auth = await cookies();
  assert(auth.length);
  async function restore() {
    await page.reload();
    assert.equal(new URL(page.url()).pathname, '/command-deck');
    await core(page, '1');
    assert.deepEqual(await cookies(), auth);
    for (const [tenant, record] of [['1',one], ['10',ten]]) {
      if (tenant === '10') await change(page, tenant);
      await verifyLayout(page, tenant, record.saved);
      assert.deepEqual(await stored(page, tenant), record.saved);
      const current = await selection(page);
      assert.equal(current.selectedId, record.first.id);
      assert.equal(current.mode, record.saved.selection.mode);
      assert.equal(current.panels.find(p => p.id === 'investigation').pinned, false);
      assert.equal(await page.$eval('[data-panel-id=details]', e => e.dataset.recordId), record.first.id);
      await hydrate(page, Number(tenant));
    }
    await change(page, '1');
    assert.deepEqual(await receipts(page), []);
  }
  await restore();
  await same('reloaded');
  await f.verify('before-stop');
  await f.stop();
  await f.start();
  assert.notEqual(f.starts[0].pid, f.starts[1].pid);
  await f.verify('after-restart');
  await same('restarted');
  await restore();
  await same('restored');
  await isolated.close();
  const chromium = await browser.version();
  const child = browser.process();
  await browser.close();
  closed = true;
  assert(child.exitCode !== null || child.signalCode !== null);
  const sqlErrors = await finish(f, loaded);
  await same('after-stop');
  assert.deepEqual(errors, []);
  assert.deepEqual(blocked, Array(6).fill('net::ERR_FAILED'));
  const trace = f.readTrace();
  const effects = trace.filter(x => x.targets && ['INSERT','UPDATE','DELETE','MERGE','COPY'].includes(x.command));
  const business = effects.filter(x => x.affected && x.targets[0] !== 'session');
  const totals = {};
  for (const row of business) {
    assert.equal(row.targets.length, 1);
    const key = row.route + ' ' + row.targets[0];
    totals[key] = (totals[key] || 0) + row.affected;
  }
  f.save('expanded-result', { chromium, width, height, totals, sqlErrors, renders: outcomes.length });
  assert.deepEqual(totals, {
    'startup clients': 1, 'POST /login users': 2, 'GET /api/v1/command-deck command_deck_domain_priority': 8,
    'GET /api/v1/command-deck discovery_profiles': 8, 'POST /api/v1/max/workspace/open operator_contexts': 2,
    'POST /api/v1/max/workspace/open operator_context_rebuild_events': 2,
  });
  assert.deepEqual(trace.slice(f.offset('initialized')).filter(q =>
    q.writes?.some(k => k.startsWith('operator_context') || (q.route.includes('/max/workspace/') && k !== 'session')) || (q.targets && q.affected && !['SELECT','SHOW'].includes(q.command)
      && q.targets[0] !== 'session')), []);
  for (const q of sqlErrors) {
    assert.equal(q.tables.length, 1);
    const [table] = q.tables;
    const optional = ['content_outcomes', 'campaigns'];
    const allowed = {
      'GET /api/v1/command-deck': ['content_recommendations', 'sketch_sites', 'pending_comments'],
      'POST /api/clients/active': optional, 'POST /api/v1/max/workspace/open': optional,
    };
    assert(allowed[q.route]?.includes(table), q.route + ' ' + table + ' ' + q.sqlstate);
    assert.equal(q.sqlstate, table === 'pending_comments' ? '42703' : '42P01');
    if (table === 'pending_comments') assert.equal(q.object, 'column "status"');
  }
});
