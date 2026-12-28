'use strict';
const { test } = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs'), os = require('node:os'), path = require('node:path');
const puppeteer = require('puppeteer');
const { create, fingerprint } = require('./helpers/workspaceSpatial007r.cjs');

test('007W authenticated conversational navigation uses real Max and matching canvas receipts', { timeout: 120000 }, async t => {
  const scratch = fs.mkdtempSync(path.join(os.tmpdir(), 'navigation007w-'));
  const trace = path.join(scratch, 'sql.jsonl'); fs.writeFileSync(trace, '', { mode: 0o600 });
  const fixture = await create(t, { preload: path.join(__dirname, 'helpers/maxNavigation007w.cjs'), sqlTracePath: trace });
  t.after(() => fs.rmSync(scratch, { recursive: true, force: true }));
  await fixture.db.query(`INSERT INTO companies(id,client_id,name) VALUES ('10000000-0000-4000-8000-000000000002',1,'Synthetic Company Two');
    INSERT INTO prospects(id,client_id,company_id,first_name,last_name,email,status,setter_status)
    VALUES ('20000000-0000-4000-8000-000000000002',1,'10000000-0000-4000-8000-000000000002',
      'Ada','One','second@synthetic.invalid','warm','follow_up')`);
  await fixture.db.query(`INSERT INTO users(name,email,password_hash,role,active,client_id,email_verified,password_change_required)
    VALUES ('Synthetic client','client007w@synthetic.invalid',$1,'client',true,1,true,false)`,
  [require('bcryptjs').hashSync('Synthetic-client-007w!', 4)]);
  const browser = await puppeteer.launch({ executablePath: process.env.CHROMIUM_PATH, headless: true,
    args: ['--no-sandbox', '--disable-dev-shm-usage', '--disable-background-networking'] });
  let clientContext;
  t.after(async () => { try { if (clientContext) await clientContext.close(); } finally { await browser.close(); } });
  async function login(page, email, password) {
    await page.setRequestInterception(true);
    page.on('request', req => req.url().startsWith(fixture.origin) ? req.continue() : req.abort());
    await page.goto(fixture.origin + '/login');
    await page.type('input[name=email]', email); await page.type('input[name=password]', password);
    await Promise.all([page.waitForNavigation(), page.click('button[type=submit]')]);
  }
  clientContext = await browser.createBrowserContext();
  const clientPage = await clientContext.newPage();
  await login(clientPage, 'client007w@synthetic.invalid', 'Synthetic-client-007w!');
  const page = await browser.newPage(); await page.setViewport({ width: 1440, height: 900 });
  await page.emulateMediaFeatures([{ name: 'prefers-reduced-motion', value: 'reduce' }]);
  const errors = [], requests = [];
  page.on('pageerror', e => errors.push(e.message));
  page.on('request', r => { if (/\/max\/workspace\/(open|ask)$/.test(r.url())) requests.push({ url: r.url(), body: JSON.parse(r.postData() || '{}') }); });
  await login(page, 'admin@synthetic.invalid', 'Synthetic-Pass-007r!');
  await page.waitForSelector('#lwBusinessCanvas', { visible: true });
  const model = await page.evaluate(async () => (await(await fetch('/api/v1/command-deck')).json()).livingWorkspace);
  const first = model.objects.find(x => x.source.recordId === '20000000-0000-4000-8000-000000000001');
  const second = model.objects.find(x => x.source.recordId === '20000000-0000-4000-8000-000000000002');
  const objective = model.objects.find(x => x.type === 'strategic_objective');
  await page.click('#lwBusinessOrbit [data-domain-id=acquisition]');
  await page.click(`#lwBusinessOrbit [data-object-id="${first.id}"]`); await page.click('#cdWorkspacePin');
  await page.click(`#lwBusinessOrbit [data-object-id="${second.id}"]`);
  await page.click('[data-panel-id=investigation] button[aria-label="Pin investigation to this record"]');
  await page.focus('[data-panel-id=details] .grip'); await page.keyboard.press('ArrowRight');
  await page.click('#cdWorkspaceLock');
  await page.click('[data-lens=objectives]'); await page.click('.objective-open');
  assert.equal(requests.length, 0);
  const pinsAndGeometry = () => page.evaluate(() => ({
    pins: window.SpatialDeck.getCanonicalSelectionContext().panels.map(p => ({ id: p.id, pinned: p.pinned, recordId: p.recordId })),
    layout: Object.entries(localStorage).filter(([key]) => key.includes(':field.v1')),
    locked: window.SpatialDeck.getCanonicalSelectionContext().layoutLocked,
  }));
  const preserved = await pinsAndGeometry();
  const openResponse = page.waitForResponse(r => r.url().endsWith('/max/workspace/open'));
  await page.click('#cdSpatialMax'); const opened = await(await openResponse).json(); const sessionId = opened.sessionId;
  await page.evaluate(() => {
    window.navigation007wEvents = [];
    document.addEventListener('pulseforge:workspace-navigation-rendered', e => window.navigation007wEvents.push(e.detail));
  });
  async function reopen() {
    if (await page.$eval('#maxWorkspace', e => e.hidden)) await page.click('#cdSpatialMax');
    await page.waitForFunction(() => !document.querySelector('#mxAskSend').disabled);
  }
  async function ask(question, expectedStatus = 200) {
    await reopen(); const before = await fingerprint(fixture.db);
    const response = page.waitForResponse(r => r.url().endsWith('/max/workspace/ask'));
    await page.type('#mxAskInput', question); await page.click('#mxAskSend');
    const http = await response, r = await http.json();
    await page.waitForFunction(() => !document.querySelector('#mxAskSend').disabled);
    assert.equal(http.status(), expectedStatus, JSON.stringify(r));
    if (expectedStatus === 200) assert.equal(r.sessionId, sessionId);
    assert.deepEqual(await fingerprint(fixture.db), before);
    return r;
  }
  const events = () => page.evaluate(() => window.navigation007wEvents);
  const selection = () => page.evaluate(() => window.SpatialDeck.getCanonicalSelectionContext());
  fs.writeFileSync(trace, '');

  await t.test('007W hidden Focus target cannot acknowledge success or displace either pin', async () => {
    const requested = await ask('Reveal selected record in Focus.');
    assert.equal(requested.metadata.navigationStatus, 'requested');
    assert.equal((await selection()).selectedId, objective.id); assert.equal((await selection()).mode, 'focus');
    assert.deepEqual(await events(), []);
    assert.deepEqual(await pinsAndGeometry(), preserved);
    assert.equal(await page.$eval('#maxWorkspace', e => e.hidden), true);
  });
  await t.test('007W explicit pins and selected Focus produce actual matching rendered receipts', async () => {
    const ambiguous = await ask('Reveal pinned Ada One.'); assert.equal(ambiguous.uiAction, null);
    assert.equal((await selection()).selectedId, objective.id); assert.equal((await events()).length, 0);
    const investigation = await ask('Reveal pinned Investigation in Explore.');
    let receipt = (await events()).at(-1);
    assert.equal(receipt.targetId, second.id); assert.equal(receipt.mode, 'explore');
    assert.equal(receipt.requestGeneration, investigation.uiAction.requestGeneration);
    assert.equal(receipt.conversationId, sessionId); assert.equal((await selection()).selectedId, second.id);
    assert.equal(await page.$eval('[data-panel-id=investigation]', e => e.dataset.recordId), second.id);
    await ask('Reveal pinned Details in Explore.');
    const focused = await ask('Reveal selected record in Focus.'); receipt = (await events()).at(-1);
    assert.equal(receipt.targetId, first.id); assert.equal(receipt.mode, 'focus');
    assert.equal(receipt.requestGeneration, focused.uiAction.requestGeneration);
    assert.match(await page.$eval('[data-panel-id=details] .lw-detail', e => e.textContent), /Ada One/);
    assert.deepEqual(await pinsAndGeometry(), preserved);
  });
  await t.test('007W mode-only commands preserve selection, pins, geometry and layout lock', async () => {
    for (const mode of ['Spatial', 'Explore', 'Focus']) {
      const requested = await ask('Switch to ' + mode + ' mode.'); const receipt = (await events()).at(-1);
      assert.equal(receipt.presentationOnly, true); assert.equal(receipt.mode, mode.toLowerCase());
      assert.equal(receipt.requestGeneration, requested.uiAction.requestGeneration);
      assert.equal((await selection()).selectedId, first.id); assert.deepEqual(await pinsAndGeometry(), preserved);
    }
    const beforeHidden = (await events()).length;
    await page.evaluate(() => { document.getElementById('cdCanonicalLayer').style.opacity = '0'; });
    try {
      await ask('Switch to Explore mode.');
      assert.equal((await events()).length, beforeHidden, 'a hidden canvas cannot acknowledge even a mode-only render');
    } finally {
      await page.evaluate(() => { document.getElementById('cdCanonicalLayer').style.opacity = ''; });
    }
  });
  await t.test('007W available linked-company navigation keeps its anchor; source removal refuses', async () => {
    const requested = await ask('Follow related company in Focus.'); const receipt = (await events()).at(-1);
    assert.equal(receipt.targetId, '1:company:10000000-0000-4000-8000-000000000001');
    assert.equal(receipt.anchorId, first.id); assert.equal(receipt.requestGeneration, requested.uiAction.requestGeneration);
    assert.equal((await selection()).selectedId, first.id);
    assert.match(await page.$eval('.lw-company-detail h3', e => e.textContent), /Synthetic Company One/);
    assert.deepEqual(await pinsAndGeometry(), preserved);
    await fixture.db.query('UPDATE prospects SET company_id=NULL WHERE id=$1', [first.source.recordId]);
    try {
      const n = (await events()).length; const missing = await ask('Follow related company.', 409);
      assert.equal(missing.uiAction, undefined); assert.equal((await events()).length, n);
    } finally {
      await fixture.db.query('UPDATE prospects SET company_id=$1 WHERE id=$2', ['10000000-0000-4000-8000-000000000001', first.source.recordId]);
    }
  });
  await t.test('007W real HTTP auth refuses foreign, missing and client-restricted references', async () => {
    const reference = requests.findLast(r => r.url.endsWith('/ask')).body.context.livingWorkspaceSelection;
    const post = (targetPage, id) => targetPage.evaluate(async ({ reference, id }) => {
      const r = await fetch('/api/v1/max/workspace/ask', { method: 'POST', headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ question: 'Reveal selected record in Focus.', context: { tenantId: '1',
          livingWorkspaceSelection: { ...reference, selectedId: id, panels: [] } } }) }); return r.status;
    }, { reference, id });
    assert.equal(await post(page, '10:prospect:foreign'), 403);
    assert.equal(await post(page, '1:prospect:missing'), 409);
    assert.equal(await post(clientPage, first.id), 403);
    for (const q of ["Don't reveal selected record in Focus.", 'Switch to hyper mode.']) {
      const n = (await events()).length; assert.equal((await ask(q)).uiAction, null); assert.equal((await events()).length, n);
    }
  });

  async function holdResponse() {
    const cdp = await page.createCDPSession(); let resolve, held;
    const paused = new Promise(r => { resolve = r; });
    await cdp.send('Fetch.enable', { patterns: [{ urlPattern: fixture.origin + '/api/v1/max/workspace/ask', requestStage: 'Response' }] });
    cdp.on('Fetch.requestPaused', e => { (async () => {
      const data = await cdp.send('Fetch.getResponseBody', { requestId: e.requestId });
      held = { e, body: data.base64Encoded ? data.body : Buffer.from(data.body).toString('base64') }; resolve();
    })().catch(e => errors.push(e.message)); });
    await reopen(); await page.type('#mxAskInput', 'Reveal selected record in Focus.'); await page.click('#mxAskSend');
    await Promise.race([paused, new Promise((_, reject) => setTimeout(() => reject(new Error('navigation response not held')), 5000))]);
    return async () => {
      const delivered = page.waitForResponse(r => r.url().endsWith('/max/workspace/ask'));
      await cdp.send('Fetch.fulfillRequest', { requestId: held.e.requestId, responseCode: held.e.responseStatusCode,
        responseHeaders: held.e.responseHeaders, body: held.body }); await delivered;
      await cdp.send('Fetch.disable'); await cdp.detach();
    };
  }
  async function holdReceipt() {
    await page.evaluate(() => {
      const consume = window.SpatialDeck.consumeCanonicalNavigation;
      window.navigation007wOriginalConsume = consume;
      window.SpatialDeck.consumeCanonicalNavigation = action => {
        const receipt = consume(action); window.navigation007wHeldAction = action;
        return new Promise(resolve => { window.navigation007wReleaseReceipt = () => resolve(receipt); });
      };
    });
    await reopen(); const response = page.waitForResponse(r => r.url().endsWith('/max/workspace/ask'));
    await page.type('#mxAskInput', 'Reveal selected record in Focus.'); await page.click('#mxAskSend'); await response;
    await page.waitForFunction(() => typeof window.navigation007wReleaseReceipt === 'function');
  }
  async function releaseReceipt() {
    await page.evaluate(() => {
      window.SpatialDeck.consumeCanonicalNavigation = window.navigation007wOriginalConsume;
      window.navigation007wReleaseReceipt(); delete window.navigation007wReleaseReceipt;
    });
    await page.waitForFunction(() => !document.querySelector('#mxAskSend').disabled);
  }
  await t.test('007W delayed response cannot supersede newer operator navigation', async () => {
    await ask('Reveal pinned Details in Explore.'); const n = (await events()).length;
    const release = await holdResponse(); await page.click('button[aria-label="Close Max"]');
    await page.click('[data-lens=objectives]'); await page.click('.objective-open'); await page.click('[data-lw-mode=spatial]');
    await release(); await page.waitForFunction(() => !document.querySelector('#mxAskSend').disabled);
    assert.equal((await selection()).selectedId, objective.id); assert.equal((await selection()).mode, 'spatial');
    assert.equal((await events()).length, n);
  });
  await t.test('007W delayed receipt is rejected after a newer authenticated navigation and mismatched receipts refuse', async () => {
    await ask('Reveal pinned Details in Explore.'); const n = (await events()).length;
    await holdReceipt();
    const checks = await page.evaluate(async () => {
      const old = window.navigation007wHeldAction;
      const context = { tenantId: '1', page: 'command-deck', livingWorkspaceSelection: window.SpatialDeck.getCanonicalSelectionContext(),
        livingWorkspaceNavigation: { requestGeneration: old.requestGeneration + 100, sessionGeneration: old.sessionGeneration } };
      const r = await fetch('/api/v1/max/workspace/ask', { method: 'POST', headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ sessionId: old.conversationId, question: 'Reveal pinned Investigation in Explore.', context }) });
      const result = await r.json(); if (!r.ok) throw new Error('new authenticated navigation failed');
      const action = result.uiAction;
      if (!window.SpatialDeck.bindCanonicalNavigationIdentity(action)) throw new Error('new scope not bound');
      const receipt = window.navigation007wOriginalConsume(action);
      return { receipt, rejected: window.SpatialDeck.matchCanonicalNavigationReceipt(action, { ...receipt, targetId: 'wrong' }),
        matched: window.SpatialDeck.matchCanonicalNavigationReceipt(action, receipt),
        replay: window.SpatialDeck.matchCanonicalNavigationReceipt(action, receipt),
        staleBinding: window.SpatialDeck.bindCanonicalNavigationIdentity(old) };
    });
    assert.equal(checks.receipt.targetId, second.id); assert.equal(checks.rejected, false); assert.equal(checks.matched, true); assert.equal(checks.replay, false); assert.equal(checks.staleBinding, false);
    const priorText = await page.$eval('#mxThread', e => e.textContent);
    await releaseReceipt(); assert.equal((await selection()).selectedId, second.id); assert.equal((await events()).length, n);
    assert.equal(await page.$eval('#mxThread', e => e.textContent), priorText, 'superseded receipt cannot add a completion message');
  });
  await t.test('007W delayed navigation response cannot cross a real tenant switch', async () => {
    const release = await holdResponse(); const n = (await events()).length;
    await page.click('button[aria-label="Close Max"]'); await page.select('select[aria-label="Active business workspace"]', '10');
    await page.waitForSelector('#lwBusinessOrbit [data-core="10"]'); await release();
    assert.equal(await page.evaluate(() => window.PulseforgeMaxWorkspaceSession.currentId()), null);
    assert.equal((await selection()).tenantId, '10'); assert.equal((await events()).length, n);
    assert.equal(await page.$eval('#mxThread', e => e.textContent), '');
    await page.select('select[aria-label="Active business workspace"]', '1'); await page.waitForSelector('#lwBusinessOrbit [data-core="1"]');
  });
  await t.test('007W delayed navigation receipt cannot restore an old tenant or conversation', async () => {
    await page.click('[data-lw-mode=explore]');
    await page.click('[data-lens=operations]'); await page.click('#lwBusinessOrbit [data-domain-id=acquisition]');
    await page.click(`#lwBusinessOrbit [data-object-id="${first.id}"]`);
    await holdReceipt(); const n = (await events()).length;
    await page.select('select[aria-label="Active business workspace"]', '10'); await page.waitForSelector('#lwBusinessOrbit [data-core="10"]');
    await releaseReceipt();
    assert.equal((await selection()).tenantId, '10'); assert.equal((await events()).length, n);
    assert.equal(await page.evaluate(() => window.PulseforgeMaxWorkspaceSession.currentId()), null);
    assert.equal(await page.$eval('#mxThread', e => e.textContent), '');
  });
  const allQueries = fs.readFileSync(trace, 'utf8').trim().split('\n').filter(Boolean).map(line => JSON.parse(line));
  const statements = allQueries.filter(q => q.path === '/api/v1/max/workspace/ask').map(q => q.sql);
  const paths = Object.fromEntries([...new Set(allQueries.map(q => q.path))].map(p => [p, allQueries.filter(q => q.path === p).length]));
  console.log('007W_SQL_REQUEST_COUNTS ' + JSON.stringify(paths));
  console.log('007W_LEGACY_NON_NAVIGATION_DDL ' + JSON.stringify(allQueries.filter(q => q.path !== '/api/v1/max/workspace/ask'
    && /\b(CREATE|ALTER|DROP|TRUNCATE|GRANT|REVOKE)\b/i.test(q.sql.replace(/'(?:[^']|'')*'/g, "''")))
    .reduce((counts, q) => ({ ...counts, [q.path || 'unscoped']: (counts[q.path || 'unscoped'] || 0) + 1 }), {})));
  assert.ok(statements.length > 0, 'real HTTP navigation must execute canonical source reads');
  for (const sql of statements) {
    const clean = sql.replace(/'(?:[^']|'')*'/g, "''").replace(/--[^\n]*/g, '');
    assert.doesNotMatch(clean, /\b(CREATE|ALTER|DROP|TRUNCATE|GRANT|REVOKE)\b/i, 'navigation must not initialize schema');
    if (/\b(INSERT|UPDATE|DELETE)\b/i.test(clean.replace(/\bFOR\s+(?:NO\s+KEY\s+)?UPDATE\b/gi, ''))) {
      assert.match(clean, /^\s*(?:INSERT\s+INTO|UPDATE|DELETE\s+FROM)\s+"?session"?\b/i, 'only existing authenticated session persistence may write');
    }
  }
  assert.deepEqual(errors, []);
});
