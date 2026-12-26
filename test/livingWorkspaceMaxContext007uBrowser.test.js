'use strict';
const { test } = require('node:test');
const assert = require('node:assert/strict');
const path = require('node:path');
const puppeteer = require('puppeteer');
const { create } = require('./helpers/workspaceSpatial007r.cjs');

test('007U real authenticated spatial selection reaches the single Max conversation', { timeout: 120000 }, async t => {
  const fixture = await create(t, { preload: path.join(__dirname, 'helpers/maxSpatial007u.cjs') });
  const browser = await puppeteer.launch({ executablePath: process.env.CHROMIUM_PATH,
    headless: true, args: ['--no-sandbox', '--disable-dev-shm-usage', '--disable-background-networking'] });
  t.after(() => browser.close());
  const page = await browser.newPage(); await page.setViewport({ width: 1440, height: 900 });
  await page.emulateMediaFeatures([{ name: 'prefers-reduced-motion', value: 'reduce' }]);
  const errors = []; page.on('pageerror', error => errors.push(error.message));
  await page.setRequestInterception(true);
  const requests = [];
  page.on('request', request => {
    if (!request.url().startsWith(fixture.origin)) return request.abort();
    if (/\/api\/v1\/max\/workspace\/(open|ask)$/.test(request.url())) requests.push({ url: request.url(), body: JSON.parse(request.postData() || '{}') });
    request.continue();
  });
  await page.goto(fixture.origin + '/login');
  await page.type('input[name=email]', 'admin@synthetic.invalid');
  await page.type('input[name=password]', 'Synthetic-Pass-007r!');
  await Promise.all([page.waitForNavigation(), page.click('button[type=submit]')]);
  await page.waitForSelector('#lwBusinessCanvas', { visible: true });
  const projection = await page.evaluate(async () => (await (await fetch('/api/v1/command-deck')).json()).livingWorkspace);
  const prospect = projection.objects.find(item => item.type === 'prospect');
  const objective = projection.objects.find(item => item.type === 'strategic_objective');
  await page.click('#lwBusinessOrbit [data-domain-id=acquisition]');
  await page.click(`#lwBusinessOrbit [data-object-id="${prospect.id}"]`);
  await page.click('#cdWorkspacePin');
  await page.click('[data-lens=objectives]'); await page.click('.objective-open');
  assert.equal(requests.length, 0, 'selection and pinning make no Max call');
  const presentation = await page.evaluate(() => ({
    selection: window.SpatialDeck.getCanonicalSelectionContext(),
    layout: Object.entries(localStorage).filter(([key]) => key.includes(':field.v1')),
  }));
  const openedResponse = page.waitForResponse(response => response.url().endsWith('/max/workspace/open'));
  await page.click('#cdSpatialMax');
  const opened = await (await openedResponse).json();
  assert.equal(opened.context.spatialWorkspace.selected.id, objective.id);
  assert.equal(opened.context.spatialWorkspace.panels[0].record.id, prospect.id);
  await page.waitForFunction(() => document.querySelector('#mxThread').textContent.includes('Details remains pinned'));
  assert.match(await page.$eval('#mxContextLabel', element => element.textContent), /Synthetic Objective One/);
  assert.deepEqual(await page.evaluate(() => ({ selection: window.SpatialDeck.getCanonicalSelectionContext(),
    layout: Object.entries(localStorage).filter(([key]) => key.includes(':field.v1')) })), presentation,
  'opening Max preserves selection, pins, mode and saved geometry');
  const sessionId = opened.sessionId;
  assert.equal(await page.evaluate(() => window.PulseforgeMaxWorkspaceSession.currentId()), sessionId);
  assert.equal(requests.filter(request => request.url.endsWith('/open')).length, 1, 'one initial Max open');
  await page.click('button[aria-label="Close Max"]');
  assert.equal(await page.evaluate(() => window.PulseforgeMaxWorkspaceSession.currentId()), sessionId, 'closing preserves the conversation ID');
  await page.click('[data-lens=operations]');
  await page.click('#lwBusinessOrbit [data-domain-id=acquisition]');
  await page.click(`#lwBusinessOrbit [data-object-id="${prospect.id}"]`);
  await page.click('#cdSpatialMax');
  assert.equal(requests.filter(request => request.url.endsWith('/open')).length, 1, 'reopening resumes the existing owner');
  const answerResponse = page.waitForResponse(response => response.url().endsWith('/max/workspace/ask'));
  await page.type('#mxAskInput', 'Describe this selected record.'); await page.click('#mxAskSend');
  const answer = await (await answerResponse).json();
  assert.equal(answer.sessionId, sessionId);
  assert.equal(answer.context.spatialWorkspace.selected.id, prospect.id);
  assert.equal(answer.context.spatialWorkspace.panels[0].pinned, true);
  await page.waitForFunction(() => !document.querySelector('#mxAskSend').disabled);
  const raw = requests.findLast(request => request.url.endsWith('/ask')).body;
  assert.equal(raw.context.livingWorkspaceSelection.selectedId, prospect.id);
  await page.click('button[aria-label="Close Max"]');
  await page.click('.lw-company-link');
  await page.click('#cdSpatialMax');
  const companyResponse = page.waitForResponse(response => response.url().endsWith('/max/workspace/ask'));
  await page.type('#mxAskInput', 'Describe this selected record.'); await page.click('#mxAskSend');
  const companyAnswer = await (await companyResponse).json();
  assert.equal(companyAnswer.sessionId, sessionId);
  assert.equal(companyAnswer.context.spatialWorkspace.selected.id, prospect.id);
  assert.equal(companyAnswer.context.spatialWorkspace.panels[0].relatedCompany.name, 'Synthetic Company One');
  await page.waitForFunction(() => !document.querySelector('#mxAskSend').disabled);

  // These are real requests through the actual auth middleware and Max router.
  const post = value => page.evaluate(async body => {
    const response = await fetch('/api/v1/max/workspace/open', { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(body) });
    return { status: response.status, data: await response.json() };
  }, value);
  const reference = raw.context.livingWorkspaceSelection;
  const forged = await post({ page: 'command-deck', tenantId: '1', livingWorkspaceSelection: reference,
    selectedEntity: { name: 'Browser forgery', id: 'wrong' }, spatialWorkspace: { selected: { title: 'Forged evidence' } } });
  assert.equal(forged.status, 200);
  assert.equal(forged.data.context.selectedEntity.name, 'Ada One');
  const foreign = await post({ tenantId: '1', livingWorkspaceSelection: { ...reference, selectedId: '10:prospect:foreign' } });
  assert.equal(foreign.status, 403);
  const invalid = await post({ tenantId: '1', livingWorkspaceSelection: { ...reference, execute: true } });
  assert.equal(invalid.status, 400);
  await fixture.db.query("UPDATE prospects SET first_name='Durable' WHERE id=$1", [prospect.source.recordId]);
  const changed = await post({ page: 'command-deck', tenantId: '1', livingWorkspaceSelection: reference });
  assert.equal(changed.data.context.selectedEntity.name, 'Durable One');
  const missing = await post({ tenantId: '1', livingWorkspaceSelection: { ...reference, selectedId: '1:prospect:missing' } });
  assert.equal(missing.status, 409);

  // Hold an actual old-tenant opening response after server processing.
  await page.click('button[aria-label="Close Max"]');
  await page.select('select[aria-label="Active business workspace"]', '10');
  await page.waitForSelector('#lwBusinessOrbit [data-core="10"]');
  const cdp = await page.createCDPSession();
  let held, resolveHeld; const holding = new Promise(resolve => { resolveHeld = resolve; });
  await cdp.send('Fetch.enable', { patterns: [{ urlPattern: fixture.origin + '/api/v1/max/workspace/open', requestStage: 'Response' }] });
  const transportErrors = [];
  cdp.on('Fetch.requestPaused', event => {
    (async () => {
      const body = await cdp.send('Fetch.getResponseBody', { requestId: event.requestId });
      const text = body.base64Encoded ? Buffer.from(body.body, 'base64').toString() : body.body;
      held = { event, text }; resolveHeld();
    })().catch(error => transportErrors.push(error.message));
  });
  await page.click('#cdSpatialMax');
  await Promise.race([holding, new Promise((_, reject) => setTimeout(() => reject(new Error('old Max opening was not held')), 5000))]);
  // UI selection is behind the modal; close it before using the real selector.
  await page.click('button[aria-label="Close Max"]');
  await page.select('select[aria-label="Active business workspace"]', '1');
  await page.waitForSelector('#lwBusinessOrbit [data-core="1"]');
  const delivered = page.waitForResponse(response => response.url().endsWith('/max/workspace/open'));
  await cdp.send('Fetch.fulfillRequest', { requestId: held.event.requestId, responseCode: held.event.responseStatusCode,
    responseHeaders: held.event.responseHeaders, body: Buffer.from(held.text).toString('base64') });
  await delivered;
  assert.equal(await page.$eval('#maxWorkspace', element => element.hidden), true);
  assert.equal(await page.evaluate(() => window.PulseforgeMaxWorkspaceSession.currentId()), null);
  assert.deepEqual(transportErrors, []);
  await cdp.send('Fetch.disable'); await cdp.detach();

  await page.click('#lwBusinessOrbit [data-domain-id=acquisition]');
  await page.click(`#lwBusinessOrbit [data-object-id="${prospect.id}"]`);
  const freshResponse = page.waitForResponse(response => response.url().endsWith('/max/workspace/open'));
  await page.click('#cdSpatialMax'); await freshResponse;
  await page.waitForFunction(() => !document.querySelector('#mxAskSend').disabled);
  const askCdp = await page.createCDPSession(); let heldAsk, resolveAsk;
  const holdingAsk = new Promise(resolve => { resolveAsk = resolve; });
  await askCdp.send('Fetch.enable', { patterns: [{ urlPattern: fixture.origin + '/api/v1/max/workspace/ask', requestStage: 'Response' }] });
  askCdp.on('Fetch.requestPaused', event => {
    (async () => { const body = await askCdp.send('Fetch.getResponseBody', { requestId: event.requestId });
      heldAsk = { event, body: body.base64Encoded ? body.body : Buffer.from(body.body).toString('base64') }; resolveAsk();
    })().catch(error => transportErrors.push(error.message));
  });
  await page.type('#mxAskInput', 'Describe this selected record.'); await page.click('#mxAskSend');
  await Promise.race([holdingAsk, new Promise((_, reject) => setTimeout(() => reject(new Error('old Max answer was not held')), 5000))]);
  await page.click('button[aria-label="Close Max"]');
  const beforeResume = requests.filter(request => request.url.endsWith('/ask')).length;
  await page.click('#cdSpatialMax');
  assert.equal(await page.$eval('#mxAskSend', element => element.disabled), true, 'reopening cannot admit a concurrent turn');
  assert.equal(requests.filter(request => request.url.endsWith('/ask')).length, beforeResume);
  await page.click('button[aria-label="Close Max"]');
  await page.select('select[aria-label="Active business workspace"]', '10');
  await page.waitForSelector('#lwBusinessOrbit [data-core="10"]');
  const deliveredAsk = page.waitForResponse(response => response.url().endsWith('/max/workspace/ask'));
  await askCdp.send('Fetch.fulfillRequest', { requestId: heldAsk.event.requestId, responseCode: heldAsk.event.responseStatusCode,
    responseHeaders: heldAsk.event.responseHeaders, body: heldAsk.body });
  await deliveredAsk;
  assert.equal(await page.evaluate(() => window.PulseforgeMaxWorkspaceSession.currentId()), null);
  assert.equal(await page.$eval('#mxThread', element => element.textContent), '');
  assert.equal(await page.$eval('#maxWorkspace', element => element.hidden), true);
  assert.deepEqual(transportErrors, []);
  await askCdp.send('Fetch.disable'); await askCdp.detach();
  assert.deepEqual(errors, []);
});
