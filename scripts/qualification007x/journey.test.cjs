'use strict';
const { test } = require('node:test');
const assert = require('node:assert/strict');
const { fixture, target } = require('./fixture.cjs');
const puppeteer = target('puppeteer');
const askRoute = '/api/v1/max/workspace/ask';
const opened = '/api/v1/max/workspace/open';
const selection = page => page.evaluate(() => window.SpatialDeck.getCanonicalSelectionContext());
const receipts = page => page.evaluate(() => window.receipts007x);
const ready = page => page.waitForFunction(() => !document.querySelector('#mxAskSend').disabled);
const detect = (page, route) => page.waitForResponse(r => new URL(r.url()).pathname === route);
const serial = n => String(n).padStart(12, '0');
const prospect = n => '20000000-0000-4000-8000-' + serial(n);
const company = n => '10000000-0000-4000-8000-' + serial(n);
const core = (page, tenant) => page.waitForSelector('#lwBusinessOrbit [data-core="' + tenant + '"]');
const change = async (page, tenant) => {
  await page.select('select[aria-label="Active business workspace"]', tenant);
  await core(page, tenant);
  assert.equal((await selection(page)).tenantId, tenant);
  assert.equal(await page.evaluate(() => window.PulseforgeMaxWorkspaceSession.currentId()), null);
  assert.equal(await page.$eval('#mxThread', e => e.textContent), '');
};

async function login(page, origin, limited, errors, blocked) {
  // Both checked-in documents request a remote font stylesheet. Block it
  // before transport and require a real loading failure, never a response.
  const font = request => request.resourceType() === 'stylesheet' &&
    request.url().startsWith('https://fonts.googleapis.com/css2?');
  page.on('requestfailed', request => {
    if (font(request)) blocked.push(request.failure().errorText);
  });
  page.on('response', r => {
    if (/^https?:/.test(r.url()) && new URL(r.url()).origin !== origin) errors.push('non-loopback response');
  });
  await page.setRequestInterception(true);
  page.on('request', r => {
    if (new URL(r.url()).origin === origin) return r.continue();
    if (!font(r) && r.url().startsWith('http')) errors.push('external request ' + new URL(r.url()).hostname);
    return r.abort();
  });
  page.on('pageerror', e => errors.push(e.message));
  await page.goto(origin + '/login');
  await page.type('input[name=email]', (limited ? 'limited' : 'admin') + '@synthetic.invalid');
  await page.type('input[name=password]', limited ? 'Synthetic-Limited-007x!' : 'Synthetic-Pass-007r!');
  await Promise.all([page.waitForNavigation(), page.click('button[type=submit]')]);
  const actor = await page.evaluate(async () => {
    const { user, active_client_id } = await (await fetch('/api/me')).json();
    return [user.id, user.role, String(active_client_id)];
  });
  assert.deepEqual(actor, [limited ? 74 : 73, limited ? 'client' : 'admin', '1']);
  if (limited) return;
  assert.equal(new URL(page.url()).pathname, '/command-deck');
  await page.waitForSelector('#lwBusinessCanvas', { visible: true, timeout: 5000 });
  await core(page, '1');
}

async function stored(page, tenant) {
  return page.evaluate(t => {
    const key = 'pulseforge.commandDeck.presentation.v1:' + window.PulseforgeShell.context.user.id + ':' + t + ':one-canvas';
    return { selection: JSON.parse(localStorage.getItem(key)), layout: JSON.parse(localStorage.getItem(key + ':field.v1')) };
  }, tenant);
}
async function verifyLayout(page, tenant, expected) {
  const value = await stored(page, tenant);
  const context = await selection(page);
  assert.equal(context.tenantId, tenant);
  assert.equal(context.layoutLocked, true);
  assert.equal(value.selection.layoutLocked, true);
  assert.equal(value.selection.following, false);
  assert.equal(value.selection.pinnedId, expected.selection.pinnedId);
  assert.equal(context.panels.find(p => p.id === 'details').recordId, expected.selection.pinnedId);
  assert.deepEqual(value.layout, expected.layout);
  assert.deepEqual(value.selection.positions, expected.selection.positions);
  assert.equal(await page.$eval('[data-panel-id=details] select', e => e.disabled && e.value === 'floating'), true);
}

async function submit(page, question) {
  if (await page.$eval('#maxWorkspace', e => e.hidden)) await page.click('#cdSpatialMax');
  await ready(page);
  await page.type('#mxAskInput', question);
  await page.click('#mxAskSend');
}
async function ask(page, session, question) {
  const pending = detect(page, askRoute);
  await submit(page, question);
  const http = await pending;
  assert.equal(http.status(), 200, 'Max /ask ' + question);
  const result = await http.json();
  assert.equal(result.sessionId, session);
  await ready(page);
  return result;
}

async function denied(page, tenant, ref, id, status) {
  const outcome = await page.evaluate(async context => {
    const r = await fetch('/api/v1/max/workspace/ask', { method: 'POST', headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ question: 'Reveal selected record in Focus.', context }) });
    return { status: r.status, action: !!(await r.json()).uiAction };
  }, { tenantId: tenant, livingWorkspaceSelection: { ...ref, tenantId: tenant, selectedId: id, panels: [] } });
  assert.deepEqual(outcome, { status, action: false });
}

// Pause an actual HTTP answer after the server has resolved its evidence.
// Complete it unmodified after the browser invalidates the relevant context.
async function lateAnswer(page, origin, expected, supersede) {
  const cdp = await page.createCDPSession();
  await cdp.send('Fetch.enable', { patterns: [{ urlPattern: origin + askRoute, requestStage: 'Response' }] });
  try {
    const paused = new Promise(resolve => cdp.once('Fetch.requestPaused', resolve));
    await submit(page, 'Summarize the selected record.');
    const response = await paused;
    assert.equal(response.responseStatusCode, 200);
    const data = await cdp.send('Fetch.getResponseBody', { requestId: response.requestId });
    const bytes = Buffer.from(data.body, data.base64Encoded ? 'base64' : 'utf8');
    assert.equal(JSON.parse(bytes).structured.supportingEvidence[0].recordRef, expected);
    await page.click('button[aria-label="Close Max"]');
    await supersede();
    const state = await selection(page), events = await receipts(page);
    const thread = await page.$eval('#mxThread', e => e.textContent);
    const delivered = detect(page, askRoute);
    await cdp.send('Fetch.fulfillRequest', { requestId: response.requestId, responseCode: 200,
      responseHeaders: response.responseHeaders, body: bytes.toString('base64') });
    await (await delivered).json();
    await ready(page);
    await page.evaluate(() => new Promise(resolve => requestAnimationFrame(() => requestAnimationFrame(resolve))));
    assert.deepEqual(await selection(page), state);
    assert.deepEqual(await receipts(page), events);
    assert.equal(await page.$eval('#mxThread', e => e.textContent), thread);
  } finally { await cdp.send('Fetch.disable'); await cdp.detach(); }
}

async function lateReceipt(page, expected, supersede) {
  const before = await receipts(page);
  await page.evaluate(() => {
    const deck = window.SpatialDeck;
    const consume = deck.consumeCanonicalNavigation;
    deck.consumeCanonicalNavigation = action => {
      deck.consumeCanonicalNavigation = consume;
      const receipt = consume(action);
      window.held007x = { receipt };
      return new Promise(resolve => { window.held007x.release = () => resolve(receipt); });
    };
  });
  const incoming = detect(page, askRoute);
  await submit(page, 'Reveal selected record in Focus.');
  const action = (await (await incoming).json()).uiAction;
  await page.waitForFunction(() => window.held007x?.release);
  const held = await page.evaluate(() => window.held007x.receipt);
  assert.equal(held.status, 'surface_rendered');
  assert.equal(held.targetId, expected);
  assert.equal(held.requestGeneration, action.requestGeneration);
  await supersede();
  const state = await selection(page);
  const thread = await page.$eval('#mxThread', e => e.textContent);
  await page.evaluate(() => { window.held007x.release(); delete window.held007x; });
  await ready(page);
  assert.deepEqual(await selection(page), state);
  assert.deepEqual(await receipts(page), before);
  assert.equal(await page.$eval('#mxThread', e => e.textContent), thread);
}

async function journey(f, page, limited, tenant) {
  const id = Number(tenant), other = tenant === '1' ? '10' : '1';
  const name = tenant === '1' ? 'Ada One' : 'Ben Ten';
  const suffix = tenant === '1' ? 'One' : 'Ten';
  const model = await page.evaluate(async () => (await (await fetch('/api/v1/command-deck')).json()).livingWorkspace);
  assert.equal(model.tenantId, tenant);
  assert(model.objects.every(x => x.tenantId === tenant));
  const first = model.objects.find(x => x.source.recordId === prospect(id));
  const second = model.objects.find(x => x.source.recordId === prospect(id + 1));
  const objective = model.objects.find(x => x.type === 'strategic_objective');
  assert.equal(first.id, tenant + ':prospect:' + prospect(id));
  assert.equal(second.title, first.title);
  assert.equal(objective.title, 'Synthetic Objective ' + suffix);
  const snap = await f.snapshot('loaded-' + tenant);
  const unchanged = async label => assert.deepEqual((await f.snapshot(label + '-' + tenant, snap)), snap, label + ': rows/xmin');
  const before = await receipts(page);
  const count = f.readTrace().filter(q => q.status && q.route.includes('/max/workspace/')).length;
  await page.click('#lwBusinessOrbit [data-domain-id=acquisition]');
  const select = record => page.click('#lwBusinessOrbit [data-object-id="' + record.id + '"]');
  await select(first);
  await page.click('#cdWorkspacePin');
  await select(second);
  await page.click('[data-panel-id=investigation] button[aria-label="Pin investigation to this record"]');
  await page.focus('[data-panel-id=details] .grip');
  await page.keyboard.press('ArrowRight');
  await page.click('#cdWorkspaceLock');
  const objectives = async () => {
    await page.click('[data-lens=objectives]');
    await page.click('.objective-open');
    assert.equal((await selection(page)).selectedId, objective.id);
  };
  await objectives();
  const saved = await stored(page, tenant);
  assert.equal(saved.selection.pinnedId, first.id);
  await page.focus('[data-panel-id=details] .grip');
  await page.keyboard.press('ArrowRight');
  await verifyLayout(page, tenant, saved);
  assert.equal(f.readTrace().filter(q => q.status && q.route.includes('/max/workspace/')).length, count);
  const pins = async () => {
    const panels = (await selection(page)).panels;
    for (const [panel, record] of [['details', first], ['investigation', second]]) {
      assert(panels.some(p => p.id === panel && p.recordId === record.id && p.pinned));
    }
  };
  await pins();
  const opening = detect(page, opened);
  await page.click('#cdSpatialMax');
  const http = await opening;
  assert.equal(http.status(), 200, 'Max /open');
  const session = (await http.json()).sessionId;
  assert(session);
  await ready(page);
  await unchanged('open');
  const turn = question => ask(page, session, question);
  for (const [question, expected] of [
    ['Summarize the selected record.', [objective]],
    ['Explain missing information for the selected record.', [objective]],
    ['Compare selected record with pinned Details.', [objective, first]],
  ]) {
    const answer = await turn(question);
    assert.equal(answer.workspaceOwnership.owner, 'spatial_investigation');
    assert.deepEqual(answer.structured.supportingEvidence.map(e => [e.recordRef, e.sourceType]),
      expected.map(x => [x.id, x.source.system]));
    assert(answer.prose.includes(objective.title));
    assert.match(answer.prose, /execution_state/);
    assert.match(answer.prose, /does not establish operational readiness/);
    if (expected.length === 2) assert(answer.prose.includes('Pinned details: ' + name));
    else assert(!answer.prose.includes(name));
    const text = await page.$eval('#mxThread', e => e.textContent);
    assert(text.includes(objective.id) && text.includes('Evidence'));
    await unchanged(question);
  }
  for (const question of ['Reveal pinned ' + name + '.', 'Follow related unlisted company.']) {
    const answer = await turn(question);
    assert.equal(answer.uiAction, null);
    assert.equal(answer.metadata.navigationStatus, 'clarification_required');
    assert.deepEqual(await receipts(page), before);
    assert.equal((await selection(page)).selectedId, objective.id);
  }
  const ref = await selection(page);
  await denied(page, tenant, ref, other + ':prospect:' + prospect(Number(other)), 403);
  await denied(page, tenant, ref, tenant + ':prospect:missing', 409);
  await denied(limited, '1', ref, '1:prospect:' + prospect(1), 403);
  assert.deepEqual(await receipts(page), before);
  await unchanged('negative');
  async function reveal(question, targetId, mode, anchorId) {
    const count = (await receipts(page)).length;
    const answer = await turn(question);
    assert.equal(answer.workspaceOwnership.owner, 'spatial_navigation');
    assert.equal(answer.metadata.navigationStatus, 'requested');
    const events = await receipts(page);
    assert.equal(events.length, count + 1, question);
    const receipt = events.at(-1), action = answer.uiAction;
    for (const key of ['requestGeneration', 'sessionGeneration', 'actorId', 'tenantId', 'mode', 'conversationId', 'targetId', 'anchorId', 'type']) {
      assert.equal(receipt[key], action[key], key);
    }
    assert.equal(receipt.status, 'surface_rendered');
    assert.equal(receipt.actorId, '73');
    assert.equal(receipt.tenantId, tenant);
    assert.equal(receipt.conversationId, session);
    assert.equal(receipt.mode, mode);
    assert.equal(receipt.targetId, targetId);
    assert.equal(receipt.anchorId, anchorId);
    const view = await selection(page);
    assert.equal(view.selectedId, anchorId || targetId);
    assert.equal(view.mode, mode);
    assert.equal(await page.$eval('#maxWorkspace', e => e.hidden), true);
    const selector = anchorId ? '.lw-company-detail h3' : '[data-panel-id=details] .lw-detail';
    await page.waitForSelector(selector, { visible: true, timeout: 2000 });
    const visible = await page.$eval(selector, e => {
      const rect = e.getBoundingClientRect();
      return { id: e.closest('[data-record-id]').dataset.recordId, text: e.textContent,
        shown: e.checkVisibility({ checkOpacity: true, checkVisibilityCSS: true }) &&
          rect.width > 0 && rect.height > 0 && rect.left < innerWidth && rect.top < innerHeight && rect.bottom > 0 && rect.right > 0 };
    });
    assert.equal(visible.id, first.id);
    assert(visible.shown && visible.text.includes(anchorId ? 'Synthetic Company ' + suffix : name));
    await pins();
    await verifyLayout(page, tenant, saved);
    await unchanged(question);
  }
  await reveal('Reveal pinned Details in Explore.', first.id, 'explore');
  await reveal('Reveal selected record in Focus.', first.id, 'focus');
  await reveal('Follow related company in Focus.', tenant + ':company:' + company(id), 'focus', first.id);
  await reveal('Reveal pinned Details in Explore.', first.id, 'explore');
  const newer = async () => {
    await page.click('[data-lw-mode=explore]');
    await objectives();
    await page.click('[data-lw-mode=spatial]');
  };
  await lateAnswer(page, f.origin, first.id, newer);
  await reveal('Reveal pinned Details in Explore.', first.id, 'explore');
  await lateReceipt(page, first.id, newer);
  await reveal('Reveal pinned Details in Explore.', first.id, 'explore');
  await unchanged('superseded');
  const swap = () => change(page, other);
  if (id === 1) await lateAnswer(page, f.origin, first.id, swap);
  else await lateReceipt(page, first.id, swap);
  assert.equal((await selection(page)).tenantId, other);
  assert.equal(await page.evaluate(() => window.PulseforgeMaxWorkspaceSession.currentId()), null);
  assert.equal(await page.$eval('#mxThread', e => e.textContent), '');
  assert((await selection(page)).panels.every(p => !p.recordId || p.recordId.startsWith(other + ':')));
  return { first, saved: await stored(page, tenant) };
}

test('007X frozen W, restricted startup, two tenants and application restart', { timeout: 120000 }, async t => {
  const f = await fixture(t);
  const width = Number(process.env.PF_X_WIDTH);
  const height = { 1440: 900, 1180: 820, 900: 700 }[width];
  assert(height);
  const initial = await f.snapshot('prepared');
  await f.start();
  await f.verify('before');
  const startup = await f.snapshot('startup', initial);
  const browser = await puppeteer.launch({ executablePath: process.env.CHROMIUM_PATH, headless: true,
    args: ['--no-sandbox', '--disable-dev-shm-usage', '--disable-background-networking', '--disable-component-update',
      '--host-resolver-rules=MAP * ~NOTFOUND, EXCLUDE 127.0.0.1'] });
  let closed = false;
  t.after(async () => { if (!closed) await browser.close(); });
  const errors = [], blocked = [];
  const restricted = await browser.createBrowserContext();
  const limited = await restricted.newPage();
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
  const logins = await f.snapshot('logins', startup);
  // Let each tenant's real first deck load initialize its own four priorities.
  // Then use one continuous business + xmin baseline across BOTH tenants.
  await change(page, '10');
  const loaded = await f.snapshot('first-tenant-ten', logins);
  await change(page, '1');
  const atRest = await f.snapshot('both-loaded', loaded);
  assert.deepEqual(atRest, loaded);
  const one = await journey(f, page, limited, '1');
  const ten = await journey(f, page, limited, '10');
  const outcomes = await receipts(page);
  assert.deepEqual(outcomes.map(e => e.tenantId), [...Array(6).fill('1'), ...Array(6).fill('10')]);
  f.save('renders', outcomes.map(({ tenantId, actorId, targetId, anchorId, mode, requestGeneration, sessionGeneration, status }) =>
    ({ tenantId, actorId, targetId, anchorId, mode, requestGeneration, sessionGeneration, status })));
  const prior = await f.snapshot('before-reload', atRest);
  assert.deepEqual(prior, atRest);
  const cookies = async () => (await page.cookies()).map(c => c.name + '=' + c.value);
  const authenticated = await cookies();
  assert(authenticated.length > 0);
  async function restore() {
    await page.reload();
    assert.equal(new URL(page.url()).pathname, '/command-deck');
    await core(page, '1');
    assert(await cookies().then(values => JSON.stringify(values) === JSON.stringify(authenticated)), 'authenticated cookie continuity');
    for (const [tenant, record] of [['1', one], ['10', ten]]) {
      if (tenant === '10') await change(page, tenant);
      await verifyLayout(page, tenant, record.saved);
      assert.deepEqual(await stored(page, tenant), record.saved);
      assert.equal((await selection(page)).selectedId, record.first.id);
      const context = await selection(page);
      assert.equal(context.mode, record.saved.selection.mode);
      // The Investigation pin is transient on this field mount.
      assert.equal(context.panels.find(p => p.id === 'investigation').pinned, false);
      assert.equal(await page.$eval('[data-panel-id=details]', e => e.dataset.recordId), record.first.id);
    }
    await change(page, '1');
    assert.deepEqual(await receipts(page), []);
  }
  await restore();
  const reloaded = await f.snapshot('reloaded', prior);
  await f.verify('before-stop');
  await f.stop();
  await f.start();
  assert.notEqual(f.starts[0].pid, f.starts[1].pid);
  await f.verify('after-restart');
  const restart = await f.snapshot('restarted', reloaded);
  await restore();
  const restored = await f.snapshot('restored', restart);
  for (const fp of [reloaded, restart, restored]) assert.deepEqual(fp, atRest);
  await restricted.close();
  const chromium = await browser.version();
  const browserProcess = browser.process();
  await browser.close();
  closed = true;
  assert(browserProcess.exitCode !== null || browserProcess.signalCode !== null);
  await f.verify('after');
  await f.stop();
  const final = await f.snapshot('stopped', restart);
  assert.deepEqual(final, atRest);
  assert.deepEqual(errors, []);
  assert.equal(blocked.length, 6);
  assert(blocked.every(reason => reason === 'net::ERR_FAILED'));
  const trace = f.readTrace(), sql = trace.filter(r => r.digest);
  const ddl = sql.filter(q => q.ddl), writes = sql.filter(q => q.writes.length);
  const errorsSQL = trace.filter(r => r.sqlstate);
  const byRoute = {};
  for (const { route, writes } of sql) {
    const info = byRoute[route] ||= { queries: 0, writes: {} };
    info.queries++;
    for (const table of writes) info.writes[table] = (info.writes[table] || 0) + 1;
  }
  const tags = trace.filter(q => q.command);
  const commands = tags.filter(q => !['SELECT','SHOW','BEGIN','ROLLBACK','COMMIT','SET'].includes(q.command));
  f.save('commands', commands);
  const result = { width, height, chromium, blocked, postgres: f.pgVersion, queries: sql.length, ddl, errorsSQL, byRoute };
  f.save('restricted', result);
  assert.equal(trace.filter(q => q.clock).length, 2);
  assert(byRoute['POST ' + askRoute].queries > 0);
  assert(byRoute['POST ' + opened].queries > 0);
  assert.deepEqual(ddl, []);
  assert.deepEqual(commands.filter(q => !['INSERT','UPDATE','DELETE'].includes(q.command)), []);
  // No failed SQL on startup, policy, /ask or the core projection. The
  // S fixture does not provide these separate optional briefing inputs.
  const deck = 'GET /api/v1/command-deck';
  const optional = ['content_outcomes','cie_business_blueprints','campaigns','knowledge_nodes'];
  const allowed = {
    [deck]: ['content_recommendations','sketch_sites','pending_comments'],
    ['POST ' + opened]: [...optional, 'operator_contexts'],
    'POST /api/clients/active': optional,
  };
  for (const { route, tables, sqlstate, object } of errorsSQL) {
    assert.equal(tables.length, 1);
    const table = tables[0];
    assert(allowed[route]?.includes(table), 'unexpected ' + sqlstate + ' on ' + route + ': ' + table);
    const column = { pending_comments: 'status', knowledge_nodes: 'client_id' }[table];
    assert.equal(sqlstate, column ? '42703' : '42P01');
    assert.equal(object, column ? 'column "' + column + '"' : 'relation "' + table + '"');
  }
  const completed = new Set([...tags, ...errorsSQL].map(q => q.seq));
  assert(sql.every(q => completed.has(q.seq)), 'every submitted query has a command tag or a recorded SQLSTATE');
  const business = commands.filter(q => q.affected !== 0 && q.targets[0] !== 'session');
  const totals = {};
  for (const effect of business) {
    assert.equal(effect.targets.length, 1);
    const key = effect.route + ' ' + effect.targets[0];
    totals[key] = (totals[key] || 0) + effect.affected;
  }
  assert.deepEqual(totals, { 'startup clients': 1, 'POST /login users': 2,
    [deck + ' command_deck_domain_priority']: 8, [deck + ' discovery_profiles']: 8 });
  const fromLoaded = f.offset('both-loaded');
  assert.deepEqual(trace.slice(fromLoaded).filter(r => r.command && r.command !== 'SELECT' && r.affected > 0 && r.targets[0] !== 'session'), []);
  assert.deepEqual(writes.filter(q => q.route.includes('/max/workspace/') && q.writes.some(k => k !== 'session')), []);
  for (const key of Object.keys(initial).filter(k => /outbound|email_events|provider_events|touchpoints/.test(k))) {
    assert.equal(initial[key].rows, 0, key);
    assert.deepEqual(final[key], initial[key], key);
  }
  console.log('007X_RESULT', JSON.stringify({ width, chromium, queries: sql.length, ddl: ddl.length, sqlErrors: errorsSQL.length }));
});
