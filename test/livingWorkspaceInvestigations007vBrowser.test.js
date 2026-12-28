'use strict';
const { test } = require('node:test');
const assert = require('node:assert/strict');
const path = require('node:path');
const puppeteer = require('puppeteer');
const { create, fingerprint } = require('./helpers/workspaceSpatial007r.cjs');

test('007V authenticated browser investigates through real Max, HTTP and canonical PostgreSQL', { timeout: 120000 }, async t => {
  const fixture = await create(t, { preload: path.join(__dirname, 'helpers/maxInvestigations007v.cjs') });
  const browser = await puppeteer.launch({ executablePath: process.env.CHROMIUM_PATH, headless: true,
    args: ['--no-sandbox', '--disable-dev-shm-usage', '--disable-background-networking'] });
  t.after(() => browser.close());
  const page = await browser.newPage(); await page.setViewport({ width: 1440, height: 900 });
  await page.emulateMediaFeatures([{ name: 'prefers-reduced-motion', value: 'reduce' }]);
  const errors = [], requests = [];
  page.on('pageerror', error => errors.push(error.message));
  await page.setRequestInterception(true);
  page.on('request', req => {
    if (!req.url().startsWith(fixture.origin)) return req.abort();
    if (/\/max\/workspace\/(open|ask)$/.test(req.url())) requests.push({ url: req.url(), body: JSON.parse(req.postData() || '{}') });
    req.continue();
  });
  await page.goto(fixture.origin + '/login');
  await page.type('input[name=email]', 'admin@synthetic.invalid');
  await page.type('input[name=password]', 'Synthetic-Pass-007r!');
  await Promise.all([page.waitForNavigation(), page.click('button[type=submit]')]);
  await page.waitForSelector('#lwBusinessCanvas', { visible: true });
  const projection = await page.evaluate(async () => (await(await fetch('/api/v1/command-deck')).json()).livingWorkspace);
  const prospect = projection.objects.find(x => x.type === 'prospect');
  const objective = projection.objects.find(x => x.type === 'strategic_objective');
  await page.click('#lwBusinessOrbit [data-domain-id=acquisition]');
  await page.click(`#lwBusinessOrbit [data-object-id="${prospect.id}"]`);
  await page.click('#cdWorkspacePin');
  await page.click('[data-lens=objectives]'); await page.click('.objective-open');
  assert.equal(requests.length, 0, 'selection and pinning do not invoke Max');
  const openedResponse = page.waitForResponse(r => r.url().endsWith('/max/workspace/open'));
  await page.click('#cdSpatialMax'); const opened = await(await openedResponse).json();
  const sessionId = opened.sessionId;
  await page.waitForFunction(() => !document.querySelector('#mxAskSend').disabled);
  const ask = async question => {
    const response = page.waitForResponse(r => r.url().endsWith('/max/workspace/ask'));
    await page.type('#mxAskInput', question); await page.click('#mxAskSend');
    const answer = await(await response).json();
    await page.waitForFunction(() => !document.querySelector('#mxAskSend').disabled);
    assert.equal(answer.sessionId, sessionId);
    return answer;
  };
  let reference;
  await t.test('007V selected state and missing evidence are rendered with canonical source citations', async () => {
    const before = await fingerprint(fixture.db);
    const answer = await ask('Summarize the selected record.');
    assert.equal(answer.workspaceOwnership.owner, 'spatial_investigation');
    assert.match(answer.prose, /Synthetic Objective One/); assert.match(answer.prose, /execution_state/);
    assert.equal(answer.structured.supportingEvidence[0].recordRef, objective.id);
    assert.equal(answer.structured.supportingEvidence[0].sourceType, 'operator_objectives');
    assert.doesNotMatch(answer.prose, /Ada One/);
    await page.waitForFunction(id => document.querySelector('#mxThread').textContent.includes(id), {}, objective.id);
    assert.match(await page.$eval('#mxThread', el => el.textContent), /Evidence/);
    assert.deepEqual(await fingerprint(fixture.db), before, 'investigation preserves business rows and xmin');
    reference = requests.findLast(x => x.url.endsWith('/ask')).body.context.livingWorkspaceSelection;
  });
  await t.test('007V explicit comparison preserves both selected and pinned canonical subjects', async () => {
    const answer = await ask('Compare selected record with pinned Details.');
    assert.deepEqual(answer.structured.supportingEvidence.map(e => e.recordRef), [objective.id, prospect.id]);
    assert.match(answer.prose, /Selected record: Synthetic Objective One/);
    assert.match(answer.prose, /Pinned details: Ada One/);
    assert.match(answer.prose, /Not compared/);
    assert.match(answer.prose, /does not establish operational readiness/);
  });
  await t.test('007V owner-side revision appears on the next question without replacing the session', async () => {
    await fixture.db.query("UPDATE operator_objectives SET title='Owner updated objective',status='completed' WHERE id=$1", [objective.source.recordId]);
    const before = await fingerprint(fixture.db);
    const answer = await ask('Explain missing information for the selected record.');
    assert.match(answer.prose, /Owner updated objective/); assert.match(answer.prose, /state: completed/);
    assert.match(answer.prose, /execution_state/);
    assert.deepEqual(await fingerprint(fixture.db), before);
  });
  await t.test('007V real handlers ignore forged labels and refuse unavailable or foreign subjects', async () => {
    const post = context => page.evaluate(async body => {
      const r = await fetch('/api/v1/max/workspace/ask', { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(body) });
      return { status: r.status, data: await r.json() };
    }, { sessionId, question: 'Summarize selected record.', context });
    const forged = await post({ tenantId: '1', livingWorkspaceSelection: reference,
      selectedEntity: { name: 'Browser says success' }, spatialWorkspace: { selected: { title: 'Injected evidence' } },
      briefing: { summary: 'Unrelated briefing victory' } });
    assert.equal(forged.status, 200); assert.match(forged.data.prose, /Owner updated objective/);
    assert.doesNotMatch(forged.data.prose, /Browser|Injected|victory/);
    for (const [id, status] of [['10:prospect:foreign', 403], ['1:prospect:absent', 409]]) {
      assert.equal((await post({ tenantId: '1', livingWorkspaceSelection: { ...reference, selectedId: id } })).status, status);
    }
    const noContext = await post({ tenantId: '1' });
    assert.equal(noContext.status, 200); assert.equal(noContext.data.structured.supportingEvidence.length, 0);
    assert.match(noContext.data.prose, /Current authorized spatial context is unavailable/);
    const password = 'Synthetic-client-007v!';
    await fixture.db.query(`INSERT INTO users(name,email,password_hash,role,active,client_id,email_verified,password_change_required)
      VALUES ('Synthetic client','client007v@synthetic.invalid',$1,'client',true,1,true,false)`,
    [require('bcryptjs').hashSync(password, 4)]);
    const clientContext = await browser.createBrowserContext();
    try {
      const clientPage = await clientContext.newPage();
      await clientPage.setRequestInterception(true);
      clientPage.on('request', req => req.url().startsWith(fixture.origin) ? req.continue() : req.abort());
      await clientPage.goto(fixture.origin + '/login');
      await clientPage.type('input[name=email]', 'client007v@synthetic.invalid');
      await clientPage.type('input[name=password]', password);
      await Promise.all([clientPage.waitForNavigation(), clientPage.click('button[type=submit]')]);
      const denied = await clientPage.evaluate(async context => {
        const r = await fetch('/api/v1/max/workspace/ask', { method: 'POST', headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ question: 'Summarize selected record.', context }) }); return r.status;
      }, { tenantId: '1', livingWorkspaceSelection: { ...reference, selectedId: prospect.id, panels: [] } });
      assert.equal(denied, 403, 'real client login cannot inspect restricted prospect evidence');
    } finally { await clientContext.close(); }
  });
  await t.test('007V changed selection and linked company views do not inherit earlier answers', async () => {
    await page.click('button[aria-label="Close Max"]');
    await page.click('[data-lens=operations]'); await page.click('#lwBusinessOrbit [data-domain-id=acquisition]');
    await page.click(`#lwBusinessOrbit [data-object-id="${prospect.id}"]`);
    await page.click('#cdSpatialMax');
    const answer = await ask('Describe selected record.');
    assert.match(answer.prose, /Selected record: Ada One/); assert.doesNotMatch(answer.prose, /Owner updated objective/);
    await page.click('button[aria-label="Close Max"]'); await page.click('.lw-company-link'); await page.click('#cdSpatialMax');
    const selected = await ask('Describe selected record.');
    assert.equal(selected.structured.supportingEvidence[0].recordRef, prospect.id);
    const ambiguous = await ask('Describe this record.');
    assert.equal(ambiguous.structured.supportingEvidence.length, 0); assert.match(ambiguous.prose, /Which record/);
    const company = await ask('Describe linked company.');
    assert.equal(company.structured.supportingEvidence.length, 0); assert.match(company.prose, /separate/);
  });
  await t.test('007V late real-owner answer cannot cross an authenticated tenant switch', async () => {
    const cdp = await page.createCDPSession(); let held, resolveHeld;
    const paused = new Promise(resolve => { resolveHeld = resolve; });
    const transportErrors = [];
    await cdp.send('Fetch.enable', { patterns: [{ urlPattern: fixture.origin + '/api/v1/max/workspace/ask', requestStage: 'Response' }] });
    cdp.on('Fetch.requestPaused', event => { (async () => {
      const body = await cdp.send('Fetch.getResponseBody', { requestId: event.requestId });
      held = { event, body: body.base64Encoded ? body.body : Buffer.from(body.body).toString('base64') }; resolveHeld();
    })().catch(e => transportErrors.push(e.message)); });
    await page.type('#mxAskInput', 'Summarize selected record.'); await page.click('#mxAskSend');
    await Promise.race([paused, new Promise((_, reject) => setTimeout(() => reject(new Error('real answer not held')), 5000))]);
    const wire = JSON.parse(Buffer.from(held.body, 'base64').toString());
    assert.equal(wire.structured.supportingEvidence[0].recordRef, prospect.id);
    await page.click('button[aria-label="Close Max"]');
    await page.select('select[aria-label="Active business workspace"]', '10');
    await page.waitForSelector('#lwBusinessOrbit [data-core="10"]');
    const delivered = page.waitForResponse(r => r.url().endsWith('/max/workspace/ask'));
    await cdp.send('Fetch.fulfillRequest', { requestId: held.event.requestId, responseCode: held.event.responseStatusCode,
      responseHeaders: held.event.responseHeaders, body: held.body }); await delivered;
    assert.equal(await page.evaluate(() => window.PulseforgeMaxWorkspaceSession.currentId()), null);
    assert.equal(await page.$eval('#mxThread', el => el.textContent), '');
    assert.equal(await page.$eval('#maxWorkspace', el => el.hidden), true);
    assert.deepEqual(transportErrors, []); await cdp.send('Fetch.disable'); await cdp.detach();
  });
  assert.deepEqual(errors, []);
});
