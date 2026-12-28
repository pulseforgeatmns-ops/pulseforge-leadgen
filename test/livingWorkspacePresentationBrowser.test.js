'use strict';

const { test } = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const http = require('node:http');
const path = require('node:path');
const puppeteer = require('puppeteer');

const publicRoot = path.join(__dirname, '..', 'public');
const projection = {
  tenantId: '1', sources: { prospects: { status: 'available' },
    objectives: { status: 'available' }, missions: { status: 'available' },
    outcomes: { status: 'unavailable' } },
  objects: [
    { id: '1:strategic_objective:o1', tenantId: '1', type: 'strategic_objective',
      title: 'Grow the business', state: 'completed', lifecycle: { status: 'completed' },
      source: { system: 'operator_objectives', provenance: 'stored_record' },
      verification: 'unsupported', uncertainty: ['outcome_not_verified'], missing: ['execution_state'],
      related: [{ id: '1:executable_mission:m1', type: 'executable_mission' }] },
    { id: '1:executable_mission:m1', tenantId: '1', type: 'executable_mission',
      title: 'Find prospects', state: 'running', lifecycle: { status: 'running', stage: 'discover' },
      source: { system: 'acquisition_mission', provenance: 'stored_record' },
      verification: 'unsupported', uncertainty: [], missing: ['verified_outcome'], related: [] },
    { id: '1:prospect:p1', tenantId: '1', type: 'prospect', title: 'Mara', state: 'follow_up',
      lifecycle: { status: 'follow_up' }, source: { system: 'prospect_workspace', provenance: 'stored_record' },
      verification: 'verified', uncertainty: [], missing: [],
      related: [{ id: '2:prospect:foreign', type: 'prospect' }] },
  ],
};

function createFixtureServer() {
  const original = fs.readFileSync(path.join(publicRoot, 'command-deck.html'), 'utf8');
  const html = original.replace(/<script\b[^>]*>[\s\S]*?<\/script>/g, '')
    .replace(/<link[^>]+fonts\.googleapis\.com[^>]*>/g, '')
    .replace('</body>', '<script src="/command-deck/spatial-deck.js"></script></body>');
  return http.createServer((req, res) => {
    if (req.url === '/test-command-deck') {
      res.setHeader('Content-Type', 'text/html'); res.end(html); return;
    }
    const file = path.resolve(publicRoot, `.${req.url.split('?')[0]}`);
    if (!file.startsWith(`${publicRoot}${path.sep}`) || !fs.existsSync(file)) {
      res.statusCode = 404; res.end(); return;
    }
    res.setHeader('Content-Type', file.endsWith('.css') ? 'text/css' : 'text/javascript');
    res.end(fs.readFileSync(file));
  });
}

test('one canvas presentation at desktop and accepted tablet sizes', async t => {
  const server = createFixtureServer();
  await new Promise(resolve => server.listen(0, '127.0.0.1', resolve));
  t.after(() => server.close());
  const browser = await puppeteer.launch({ executablePath: process.env.CHROMIUM_PATH || '/usr/bin/chromium',
    headless: true, args: ['--no-sandbox', '--disable-dev-shm-usage', '--disable-background-networking'] });
  t.after(() => browser.close());
  const origin = `http://127.0.0.1:${server.address().port}`;

  for (const [width, height] of [[1180, 820], [1024, 768], [900, 700]]) {
    await t.test(`${width} × ${height} retains selection and geometry`, async () => {
      const page = await browser.newPage();
      await page.setViewport({ width, height });
      await page.setRequestInterception(true);
      let externalRequests = 0;
      page.on('request', request => {
        if (request.url().startsWith(origin)) request.continue();
        else { externalRequests += 1; request.abort(); }
      });
      await page.goto(`${origin}/test-command-deck`);
      await page.evaluate(() => localStorage.clear());
      await page.evaluate(model => {
        window.__maxOpens = 0;
        window.__canonicalInput = model;
        window.__canonicalOriginal = JSON.stringify(model);
        window.SpatialDeck.init({ onAskMax: () => { window.__maxOpens += 1; } });
        window.SpatialDeck.renderCanonical(model, { operatorId: 'operator-1', activeTenant: '1' });
      }, projection);
      assert.equal(await page.$eval('#cdCanonicalLayer', node => node.dataset.mode), 'explore');
      assert.equal(await page.$eval('body', node => getComputedStyle(node).backgroundColor), 'rgb(9, 19, 33)');
      assert.equal(await page.$eval('.cd-ask-bar', node => getComputedStyle(node).position), 'relative');
      assert.equal(await page.$$eval('.lw-object', nodes => nodes.length), 3);
      assert.match(await page.$eval('#cdCanonicalLayer', node => node.textContent), /outcomes: unavailable/);
      await page.click('[data-object-id="1:prospect:p1"]');
      await page.focus('[data-lw-mode="focus"]'); await page.keyboard.press('Enter');
      assert.equal(await page.$$eval('.lw-related-link', nodes => nodes.length), 0);
      assert.match(await page.$eval('#cdCanonicalLayer', node => node.textContent), /Related record unavailable/);
      await page.click('[data-lw-mode="explore"]');
      await page.click('[data-object-id="1:strategic_objective:o1"]');
      assert.equal(await page.$eval('#cdCanonicalLayer', node => node.querySelector('.lw-object[aria-pressed=true]')?.dataset.objectId), '1:strategic_objective:o1');
      assert.equal(await page.evaluate(() => document.activeElement?.dataset.objectId), '1:strategic_objective:o1');
      await page.click('[data-lw-mode="focus"]');
      assert.match(await page.$eval('#cdCanonicalLayer', node => node.textContent), /Uncertain: outcome not verified/);
      assert.match(await page.$eval('#cdCanonicalLayer', node => node.textContent), /Source: operator_objectives/);
      await page.click('.lw-related-link');
      assert.match(await page.$eval('.lw-detail h3', node => node.textContent), /Find prospects/);
      assert.equal(await page.evaluate(() => document.activeElement?.tagName), 'H3');
      await page.click('[data-lw-mode="spatial"]');
      assert.equal(await page.$eval('.lw-object[aria-pressed=true]', node => node.dataset.objectId), '1:executable_mission:m1');
      await page.click('#cdWorkspacePin');
      await page.click('[data-object-id="1:strategic_objective:o1"]');
      assert.match(await page.$eval('.lw-detail h3', node => node.textContent), /Find prospects/);
      const cardSelector = '[data-object-id="1:strategic_objective:o1"]';
      const before = await page.$eval(cardSelector, node => node.style.left);
      await page.click('#cdWorkspaceLock');
      let box = await (await page.$(cardSelector)).boundingBox();
      await page.mouse.move(box.x + 20, box.y + 20);
      await page.mouse.down(); await page.mouse.move(box.x + 70, box.y + 55, { steps: 5 }); await page.mouse.up();
      assert.equal(await page.$eval(cardSelector, node => node.style.left), before);
      await page.click('#cdWorkspaceLock');
      box = await (await page.$(cardSelector)).boundingBox();
      await page.mouse.move(box.x + 20, box.y + 20);
      await page.mouse.down(); await page.mouse.move(box.x + 70, box.y + 55, { steps: 5 }); await page.mouse.up();
      const moved = await page.$eval(cardSelector, node => node.style.left);
      assert.notEqual(moved, before);
      await page.click('#cdWorkspaceLock');
      assert.equal(await page.evaluate(() => JSON.stringify(window.__canonicalInput) === window.__canonicalOriginal), true);
      const orb = await page.$eval('#cdSpatialMax', node => {
        const orb = node.getBoundingClientRect(), canvas = document.getElementById('cdSpatialCanvas').getBoundingClientRect();
        return { right: canvas.right - orb.right, top: orb.top - canvas.top, width: orb.width };
      });
      assert.ok(orb.right >= 0 && orb.right < 45 && orb.top >= 0 && orb.top < 45 && orb.width < 70);
      assert.equal(await page.$eval('.lw-max-orb-heart', node => getComputedStyle(node).animationName), 'lw-orb-breathe');
      await page.focus('#cdSpatialMax'); await page.keyboard.press('Enter');
      assert.equal(await page.evaluate(() => window.__maxOpens), 1);
      const saved = await page.evaluate(() => Object.entries(localStorage).filter(([key]) => key.includes('presentation.v1')));
      assert.equal(saved.length, 1);
      assert.ok(!/completed|running|operator_objectives|acquisition_mission/.test(saved[0][1]));
      await page.reload();
      await page.evaluate(model => {
        window.SpatialDeck.init();
        window.SpatialDeck.renderCanonical(model, { operatorId: 'operator-1', activeTenant: '1' });
      }, projection);
      assert.equal(await page.$eval('#cdCanonicalLayer', node => node.dataset.mode), 'spatial');
      assert.equal(await page.$eval('.lw-object[aria-pressed=true]', node => node.dataset.objectId), '1:strategic_objective:o1');
      assert.equal(await page.$eval('#cdWorkspacePin', node => node.getAttribute('aria-pressed')), 'true');
      assert.equal(await page.$eval('#cdWorkspaceLock', node => node.getAttribute('aria-pressed')), 'true');
      assert.equal(await page.$eval('[data-object-id="1:strategic_objective:o1"]', node => node.style.left), moved);
      await page.click('#cdViewToggle');
      assert.equal(await page.$eval('#cdSpatialList', node => node.hidden), false);
      await page.click('#cdViewToggle');
      assert.equal(await page.$eval('#cdSpatialCanvas', node => node.hidden), false);
      await page.evaluate(() => window.SpatialDeck.resetCanonical());
      const other = { tenantId: '2', sources: {}, objects: [{ id: '2:prospect:p2', tenantId: '2',
        type: 'prospect', title: 'Tenant two', state: 'new', source: { system: 'prospect_workspace' } }] };
      await page.evaluate(model => window.SpatialDeck.renderCanonical(model,
        { operatorId: 'operator-1', activeTenant: '2' }), other);
      assert.equal(await page.$$eval('[data-object-id^="1:"]', nodes => nodes.length), 0);
      assert.equal(await page.$eval('#cdCanonicalLayer', node => node.dataset.mode), 'explore');
      await page.evaluate(() => window.SpatialDeck.renderCanonical({ tenantId: '2', objects: [],
        sources: { missions: { status: 'unavailable' } } }, { operatorId: 'operator-1', activeTenant: '2' }));
      assert.equal(await page.$$eval('.lw-object', nodes => nodes.length), 0);
      assert.match(await page.$eval('#cdCanonicalLayer', node => node.textContent), /No canonical objects available/);
      await page.evaluate(model => window.SpatialDeck.renderCanonical(model,
        { operatorId: 'operator-2', activeTenant: '1' }), projection);
      assert.equal(await page.$eval('#cdCanonicalLayer', node => node.dataset.mode), 'explore');
      const rejected = await page.evaluate(model => window.SpatialDeck.renderCanonical(model,
        { operatorId: 'operator-2', activeTenant: '2' }), projection);
      assert.equal(rejected, false);
      assert.equal(await page.$eval('#cdCanonicalLayer', node => node.hidden), true);
      await page.evaluate(model => window.SpatialDeck.renderCanonical(model,
        { operatorId: 'operator-2', activeTenant: '1' }), projection);
      await page.emulateMediaFeatures([{ name: 'prefers-reduced-motion', value: 'reduce' }]);
      const animation = await page.$eval('.lw-max-orb-heart', node => getComputedStyle(node).animationName);
      assert.equal(animation, 'none');
      assert.equal(externalRequests, 0);
      await page.close();
    });
  }
});

test('Command Deck binds the projection inside its existing model and tenant lifecycle', () => {
  const html = fs.readFileSync(path.join(publicRoot, 'command-deck.html'), 'utf8');
  const consumer = fs.readFileSync(path.join(publicRoot, 'command-deck', 'command-deck.js'), 'utf8');
  assert.equal((html.match(/id="cdSpatialCanvas"/g) || []).length, 1);
  assert.match(html, /id="cdSpatialCanvas"[\s\S]*id="cdCanonicalLayer"/);
  assert.match(consumer, /renderCanonical\(model\.livingWorkspace/);
  assert.match(consumer, /operatorId: window\.PulseforgeShell\?\.context\?\.user\?\.id/);
  assert.match(consumer, /SpatialDeck\?\.resetCanonical\(\)/);
  assert.match(consumer, /deckLoadGeneration/);
});

test('dormant Max navigation receipt follows an actual authorized canvas reveal', async t => {
  const server = createFixtureServer();
  await new Promise(resolve => server.listen(0, '127.0.0.1', resolve));
  t.after(() => server.close());
  const browser = await puppeteer.launch({ executablePath: process.env.CHROMIUM_PATH || '/usr/bin/chromium',
    headless: true, args: ['--no-sandbox', '--disable-dev-shm-usage', '--disable-background-networking'] });
  t.after(() => browser.close());
  const page = await browser.newPage();
  await page.goto(`http://127.0.0.1:${server.address().port}/test-command-deck`);
  const result = await page.evaluate(model => {
    window.SpatialDeck.init();
    window.SpatialDeck.renderCanonical(model, { operatorId: 'operator-1', activeTenant: '1' });
    const action = { type: 'reveal_canonical_object', tenantId: '1', actorId: 'operator-1',
      targetId: '1:executable_mission:m1', mode: 'focus', requestGeneration: 4, sessionGeneration: 8 };
    const before = window.SpatialDeck.consumeCanonicalNavigation(action);
    const bound = window.SpatialDeck.bindCanonicalNavigationIdentity({ tenantId: '1', actorId: 'operator-1',
      requestGeneration: 4, sessionGeneration: 8 });
    const stale = window.SpatialDeck.consumeCanonicalNavigation({ ...action, sessionGeneration: 7 });
    const foreign = window.SpatialDeck.consumeCanonicalNavigation({ ...action, targetId: '2:prospect:p2' });
    const receipt = window.SpatialDeck.consumeCanonicalNavigation(action);
    const repeated = window.SpatialDeck.consumeCanonicalNavigation(action);
    const detail = document.querySelector('.lw-detail h3')?.textContent;
    const mode = document.querySelector('#cdCanonicalLayer')?.dataset.mode;
    window.SpatialDeck.renderCanonical(model, { operatorId: 'operator-1', activeTenant: '1' });
    const afterNewResponse = window.SpatialDeck.consumeCanonicalNavigation(action);
    window.SpatialDeck.resetCanonical();
    const afterReset = window.SpatialDeck.consumeCanonicalNavigation(action);
    window.SpatialDeck.renderCanonical({ tenantId: '2', objects: [], sources: {} },
      { operatorId: 'operator-1', activeTenant: '2' });
    const afterTenantChange = window.SpatialDeck.consumeCanonicalNavigation(action);
    return { before, bound, stale, foreign, receipt, repeated, detail, mode,
      afterNewResponse, afterReset, afterTenantChange };
  }, projection);
  assert.equal(result.before, null);
  assert.equal(result.bound, true);
  assert.equal(result.stale, null);
  assert.equal(result.foreign, null);
  assert.equal(result.receipt.status, 'surface_rendered');
  assert.equal(result.receipt.targetId, '1:executable_mission:m1');
  assert.equal(result.repeated.status, 'surface_rendered');
  assert.equal(result.detail, 'Find prospects');
  assert.equal(result.mode, 'focus');
  assert.equal(result.afterNewResponse, null);
  assert.equal(result.afterReset, null);
  assert.equal(result.afterTenantChange, null);
});
