'use strict';
const { test } = require('node:test');
const assert = require('node:assert/strict');
const puppeteer = require('puppeteer');
const fs = require('node:fs');
const path = require('node:path');
const { create, fingerprint } = require('./helpers/workspaceSpatial007r.cjs');

test('007R authenticated field, canonical working panels and tenant continuity', { timeout: 120000 }, async t => {
  const fixture = await create(t);
  const browser = await puppeteer.launch({ executablePath: process.env.CHROMIUM_PATH || '/usr/bin/chromium',
    headless: true, args: ['--no-sandbox', '--disable-dev-shm-usage', '--disable-background-networking'] });
  t.after(() => browser.close());
  for (const [width, height] of [[1440, 900], [1180, 820], [900, 700]]) {
    await t.test(`${width}x${height}: real shell and source-backed field`, async st => {
      const context = await browser.createBrowserContext(); const page = await context.newPage();
      await page.setViewport({ width, height });
      st.after(() => context.close());
      const errors = []; page.on('pageerror', error => errors.push(error.message));
      await page.setRequestInterception(true);
      page.on('request', request => request.url().startsWith(fixture.origin) ? request.continue() : request.abort());
      await page.goto(fixture.origin + '/login');
      await page.type('input[name=email]', 'admin@synthetic.invalid');
      await page.type('input[name=password]', 'Synthetic-Pass-007r!');
      await Promise.all([page.waitForNavigation(), page.click('button[type=submit]')]);
      await page.waitForSelector('#lwBusinessCanvas', { visible: true, timeout: 5000 });
      assert.equal(new URL(page.url()).pathname, '/command-deck');
      const model = await page.evaluate(async () => (await (await fetch('/api/v1/command-deck')).json()).livingWorkspace);
      assert.equal(model.tenantId, '1');
      assert.equal(await page.$$eval('#lwBusinessOrbit .domain-node', nodes => nodes.length), 4);
      assert.ok((await (await page.$('#lwBusinessCanvas')).boundingBox()).height > 90);
      if (process.env.WORKSPACE_SCREENSHOTS) {
        fs.mkdirSync(process.env.WORKSPACE_SCREENSHOTS, { recursive: true });
        await page.screenshot({ path: path.join(process.env.WORKSPACE_SCREENSHOTS, `field-${width}.png`) });
      }
      assert.doesNotMatch(await page.$eval('#cdCanonicalLayer', element => element.textContent), /Harbor Works|Northgate Bakery|fixture session|simulated Max/i);
      const prospect = model.objects.find(item => item.type === 'prospect');
      const objective = model.objects.find(item => item.type === 'strategic_objective');
      const snapshots = await fingerprint(fixture.db);
      let requests = 0; page.on('request', () => { requests += 1; });

      await page.click('#lwBusinessOrbit [data-domain-id=acquisition]');
      await page.click(`#lwBusinessOrbit [data-object-id="${prospect.id}"]`);
      assert.equal(await page.$eval('[data-panel-id=details]', element => element.dataset.recordId), prospect.id);
      assert.equal(await page.$eval('[data-panel-id=investigation]', element => element.dataset.recordId), prospect.id);
      assert.match(await page.$eval('[data-panel-id=details] .lw-detail', element => element.textContent), /Source: prospect_workspace/);
      if (process.env.WORKSPACE_SCREENSHOTS) await page.screenshot({ path: path.join(process.env.WORKSPACE_SCREENSHOTS, `record-${width}.png`) });
      await page.click('#cdWorkspacePin');
      await page.click('.lw-field-root [data-lens=objectives]');
      await page.click('.objective-open');
      assert.equal(await page.$eval('[data-panel-id=details]', element => element.dataset.recordId), prospect.id);
      assert.equal(await page.$eval('[data-panel-id=investigation]', element => element.dataset.recordId), objective.id);
      assert.match(await page.$eval('.objective-kicker', element => element.textContent), /Progress unavailable/);
      const pinnedReceipt = await page.evaluate(targetId => {
        const identity = { tenantId: '1', actorId: String(window.PulseforgeShell.context.user.id), requestGeneration: 50, sessionGeneration: 60 };
        if (!window.SpatialDeck.bindCanonicalNavigationIdentity(identity)) throw new Error('navigation identity not bound');
        return window.SpatialDeck.consumeCanonicalNavigation({ ...identity, targetId, type: 'reveal_canonical_object', mode: 'focus' });
      }, objective.id);
      assert.equal(pinnedReceipt, null, 'hidden selection cannot claim a rendered receipt while Details is pinned elsewhere');
      assert.equal(await page.$eval('[data-panel-id=details]', element => element.dataset.recordId), prospect.id);
      await page.click('[data-lw-mode=explore]');
      await page.click('[data-panel-id=investigation] button[aria-label="Pin investigation to this record"]');
      await page.click('.lw-field-root [data-lens=operations]');
      await page.click('#lwBusinessOrbit [data-domain-id=acquisition]');
      await page.click(`#lwBusinessOrbit [data-object-id="${prospect.id}"]`);
      assert.equal(await page.$eval('[data-panel-id=investigation]', element => element.dataset.recordId), objective.id);

      const boxes = () => page.$$eval('.lw-field-root .panel', elements => elements.map(element => ({ id: element.dataset.panelId, style: element.style.cssText })));
      const beforeLock = await boxes();
      await page.click('#cdWorkspaceLock');
      await page.focus('[data-panel-id=details] .grip'); await page.keyboard.press('ArrowRight');
      assert.deepEqual(await boxes(), beforeLock);
      assert.equal(await page.$eval('[data-panel-id=details] select', element => element.disabled), true);
      await page.click('#cdWorkspaceLock');
      await page.focus('[data-panel-id=details] .grip'); await page.keyboard.press('ArrowRight');
      assert.notDeepEqual(await boxes(), beforeLock);
      assert.equal(await page.$eval('[data-panel-id=details] select', element => element.value), 'floating');
      const beforeResize = await page.$eval('[data-panel-id=details]', element => element.clientWidth);
      await page.focus('[data-panel-id=details] .resize'); await page.keyboard.press('ArrowRight');
      assert.ok(await page.$eval('[data-panel-id=details]', element => element.clientWidth) >= beforeResize);

      await page.click('.lw-company-link');
      await page.waitForSelector('.lw-company-detail h3', { visible: true, timeout: 2000 });
      assert.match(await page.$eval('.lw-company-detail h3', element => element.textContent), /Synthetic Company One/);
      await page.click('.lw-company-back');
      assert.equal(await page.evaluate(() => document.activeElement.classList.contains('lw-company-link')), true);
      const count = requests;
      await page.click('[data-lw-mode=spatial]');
      assert.equal(await page.$eval('#lwBusinessField', element => element.hidden), false);
      await page.click('[data-lw-mode=focus]');
      assert.equal(await page.$eval('#lwBusinessField', element => element.hidden), true);
      const visibleReceipt = await page.evaluate(targetId => {
        const identity = { tenantId: '1', actorId: String(window.PulseforgeShell.context.user.id), requestGeneration: 50, sessionGeneration: 60 };
        return window.SpatialDeck.consumeCanonicalNavigation({ ...identity, targetId, type: 'reveal_canonical_object', mode: 'focus' });
      }, prospect.id);
      assert.equal(visibleReceipt?.status, 'surface_rendered');
      assert.equal(visibleReceipt?.targetId, prospect.id);
      await page.click('[data-lw-mode=explore]');
      assert.equal(requests, count);
      assert.deepEqual(await fingerprint(fixture.db), snapshots, 'field and panel interactions preserve data and physical row versions');
      const saved = await page.evaluate(() => Object.entries(localStorage).filter(([key]) => key.includes(':field.v1')));
      assert.equal(saved.length, 1);
      assert.doesNotMatch(saved[0][1], /Synthetic|Ada|Company|prospect_workspace|stored_record|email|approval/);

      // Geometry and selection are restored through the real shell, never by
      // replaying a canonical record cached in the presentation preferences.
      const savedLayout = JSON.parse(saved[0][1]);
      await page.reload();
      await page.waitForSelector('#lwBusinessCanvas', { visible: true, timeout: 5000 });
      assert.equal(await page.$eval('[data-panel-id=details] select', element => element.value), 'floating');
      const restored = await page.evaluate(key => JSON.parse(localStorage.getItem(key)), saved[0][0]);
      assert.deepEqual(restored, savedLayout);

      // Hold the actual authenticated A response after server processing.
      // Deliver it unchanged only after the real selector has rendered B.
      const cdp = await page.createCDPSession();
      let held, resolveHeld, holdTenant = '1';
      const holding = new Promise(resolve => { resolveHeld = resolve; });
      const transportErrors = [];
      await cdp.send('Fetch.enable', { patterns: [{ urlPattern: fixture.origin + '/api/v1/command-deck', requestStage: 'Response' }] });
      cdp.on('Fetch.requestPaused', event => {
        (async () => {
          if (!held && event.responseStatusCode === 200) {
            const body = await cdp.send('Fetch.getResponseBody', { requestId: event.requestId });
            const text = body.base64Encoded ? Buffer.from(body.body, 'base64').toString() : body.body;
            if (JSON.parse(text).livingWorkspace?.tenantId === holdTenant) {
              held = { event, text }; resolveHeld(); return;
            }
          }
          await cdp.send('Fetch.continueRequest', { requestId: event.requestId });
        })().catch(error => transportErrors.push(error.message));
      });
      await page.click('button[aria-label="Refresh workspace"]');
      await Promise.race([holding, new Promise((_, reject) => setTimeout(() => reject(new Error('real A response was not held')), 5000))]);
      await page.select('select[aria-label="Active business workspace"]', '10');
      await page.waitForSelector('#lwBusinessOrbit [data-core="10"]', { timeout: 5000 });
      assert.equal(await page.$$eval('[data-object-id^="1:"]', elements => elements.length), 0);
      assert.equal(await page.$$eval('[data-record-id^="1:"]', elements => elements.length), 0);
      assert.doesNotMatch(await page.$eval('#cdCanonicalLayer', element => element.textContent), /Ada One|Synthetic Objective One/);
      const delivered = page.waitForResponse(async response => {
        if (response.url() !== fixture.origin + '/api/v1/command-deck' || response.status() !== 200) return false;
        return (await response.json()).livingWorkspace?.tenantId === '1';
      }, { timeout: 5000 });
      await cdp.send('Fetch.fulfillRequest', { requestId: held.event.requestId,
        responseCode: held.event.responseStatusCode, responseHeaders: held.event.responseHeaders,
        body: Buffer.from(held.text).toString('base64') });
      await delivered;
      assert.equal(await page.$eval('#lwBusinessOrbit .context-core', element => element.dataset.core), '10');
      assert.equal(await page.$$eval('[data-record-id^="1:"]', elements => elements.length), 0);

      // A failed old-tenant request must also leave the current field intact.
      holdTenant = '10'; held = null;
      const holdingB = new Promise(resolve => { resolveHeld = resolve; });
      await page.click('button[aria-label="Refresh workspace"]');
      await Promise.race([holdingB, new Promise((_, reject) => setTimeout(() => reject(new Error('real B response was not held')), 5000))]);
      await page.select('select[aria-label="Active business workspace"]', '1');
      await page.waitForSelector('#lwBusinessOrbit [data-core="1"]', { timeout: 5000 });
      const failed = new Promise(resolve => {
        const listener = request => {
          if (request.url() !== fixture.origin + '/api/v1/command-deck') return;
          page.off('requestfailed', listener); resolve();
        };
        page.on('requestfailed', listener);
      });
      await cdp.send('Fetch.failRequest', { requestId: held.event.requestId, errorReason: 'Failed' });
      await Promise.race([failed, new Promise((_, reject) => setTimeout(() => reject(new Error('stale failure was not delivered')), 5000))]);
      assert.equal(await page.$eval('#lwBusinessOrbit .context-core', element => element.dataset.core), '1');
      assert.equal(await page.$$eval('[data-record-id^="10:"]', elements => elements.length), 0);
      assert.doesNotMatch(await page.$eval('#cdCanonicalLayer', element => element.textContent), /Ben Ten|Synthetic Objective Ten/);
      assert.deepEqual(transportErrors, []);
      await cdp.send('Fetch.disable'); await cdp.detach();
      assert.deepEqual(errors, []);
    });
  }
});
