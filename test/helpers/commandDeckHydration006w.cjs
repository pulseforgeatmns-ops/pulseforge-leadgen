'use strict';
// Additional journey for the 006V restricted PostgreSQL kit. Only observe
// identity. Never fulfill a request or set a shell, model or tenant.
const assert = require('node:assert/strict');
const fs = require('node:fs');
const crypto = require('node:crypto');

module.exports = async function hydration({ page, restart, password, records, log, dir }) {
  const control = crypto.createHash('sha256')
    .update(fs.readFileSync('../C/public/command-deck/command-deck.js')).digest('hex') ===
    '20649b08e37205fe97df1a5d807fa328dbd9233a7fed17e6069cebc835d63b07';
  let origin = await restart();
  const deck = '/api/v1/command-deck';
  const cdp = await page.createCDPSession();
  await cdp.send('Debugger.enable');
  await cdp.send('Debugger.setBreakpointByUrl', {
    urlRegex: 'deck-response-guard[.]js', lineNumber: 7,
    condition: "(console.log('guard '+JSON.stringify({generation,currentGeneration,requestTenant,activeTenant,modelTenant,projectionTenant})),false)",
  });
  let calls = 0, lists = 0;
  page.on('request', req => {
    const path = new URL(req.url()).pathname;
    if (path === deck) log({ request: ++calls });
    if (path === '/api/clients') lists++;
  });
  page.on('console', m => {
    if (m.text().startsWith('guard ')) log({ guard: JSON.parse(m.text().slice(6)) });
  });
  await page.evaluateOnNewDocument(() => {
    window.measure = { ready: 0, renders: 0 };
    document.addEventListener('pulseforge:shell-ready', () => window.measure.ready++);
    new MutationObserver(changes => {
      for (const change of changes) {
        if (change.target.id === 'cdCanonicalLayer' &&
            [...change.addedNodes].some(n => n.querySelector?.('.lw-object'))) window.measure.renders++;
      }
    }).observe(document, { childList: true, subtree: true });
  });
  const ready = () => page.waitForFunction(() => window.measure.ready > 0);
  const flush = () => page.evaluate(() => new Promise(resolve =>
    requestAnimationFrame(() => requestAnimationFrame(() => resolve()))));
  const state = () => page.evaluate(() => ({
    ...window.measure, hidden: document.querySelector('#cdCanonicalLayer').hidden,
    disabled: document.querySelector('#lcRefresh').disabled,
    error: !document.querySelector('#cdError').hidden,
    ids: [...document.querySelectorAll('.lw-object')].map(e => e.dataset.objectId),
  }));
  const signal = name => page.evaluate(n => document.dispatchEvent(new CustomEvent(n)), name);
  const duplicate = () => signal('pulseforge:shell-ready');
  const shot = name => page.screenshot({ path: dir + name + '.png' });
  const displayed = async (name, prior, client = false) => {
    await page.waitForSelector('.lw-object', { visible: true, timeout: 8000 });
    await flush();
    const s = await state();
    log({ name, calls: calls - prior, ...s });
    assert.equal(calls - prior, 1);
    assert.equal(s.renders, 1);
    assert.equal(s.disabled || s.hidden || s.error, false);
    assert.ok(s.ids.every(id => id.startsWith('10:')));
    for (const r of records.filter(r => r.client_id === 10 && (!client || r.kind !== 'prospect'))) {
      const id = '10:' + r.kind + ':' + r.id;
      assert.ok(s.ids.includes(id), id);
      assert.deepEqual(await page.$eval('[data-object-id="' + id + '"]',
        e => [e.querySelector('strong').innerText, e.querySelector('small').innerText]), [r.title, r.state]);
    }
    assert.match(await page.$eval('.lw-source-status', e => e.innerText), /outcomes: unavailable/i);
    await page.$eval('#cdCanonicalLayer', e => e.scrollIntoView());
    await shot(name);
  };
  const login = async email => {
    await page.goto(origin + '/login');
    await page.type('#login-email', email);
    await page.type('#login-password', password);
    await Promise.all([page.waitForNavigation({ waitUntil: 'domcontentloaded' }), page.keyboard.press('Enter')]);
  };
  // Response-stage barriers. A late script case loads the exact external
  // script once after shell readiness, without changing the HTML.
  const barriers = new Map();
  cdp.on('Fetch.requestPaused', event => {
    const key = new URL(event.request.url).pathname;
    const resolve = barriers.get(key);
    if (!resolve) return cdp.send('Fetch.continueResponse', { requestId: event.requestId });
    barriers.delete(key);
    resolve(event);
  });
  const hold = path => new Promise((resolve, reject) => {
    const timer = setTimeout(() => reject(Error('missing response ' + path)), 12000);
    barriers.set(path, event => { clearTimeout(timer); resolve(event); });
  });
  const release = ({ requestId }) => cdp.send('Fetch.continueResponse', { requestId });
  const fail = ({ requestId }) => cdp.send('Fetch.failRequest', { requestId, errorReason: 'Failed' });
  const intercept = () => cdp.send('Fetch.enable', {
    patterns: ['/api/me', deck, '/command-deck/command-deck.js'].map(path =>
      ({ urlPattern: origin + path, requestStage: 'Response' })),
  });
  await intercept();
  const me = hold('/api/me');
  const initial = hold(deck);
  await login('runtime@example.test');
  const identity = await me;
  assert.equal(identity.responseStatusCode, 200);
  if (control) await initial;
  else assert.equal(calls, 0);
  await release(identity);
  await ready();
  const response = await initial;
  assert.equal(response.responseStatusCode, 200);
  const checked = new Promise(resolve => {
    function observe(m) {
      if (m.text().startsWith('guard ')) {
        page.off('console', observe);
        resolve(JSON.parse(m.text().slice(6)));
      }
    }
    page.on('console', observe);
  });
  await release(response);
  const observed = await checked;
  await flush();
  assert.equal(observed.generation, observed.currentGeneration);
  for (const key of ['activeTenant', 'modelTenant', 'projectionTenant']) assert.equal(observed[key], '10');
  if (control) {
    const s = await state();
    log({ control, calls, ...s });
    await shot('control');
    assert.equal(observed.requestTenant, null);
    assert.equal(calls, 1);
    assert.ok(s.disabled && s.hidden && s.renders === 0);
  }
  assert.equal(observed.requestTenant, '10', 'initial request must start with authenticated tenant');
  await duplicate();
  await duplicate();
  await displayed('slow', 0);
  // Load the real script after shell-ready, even when the event was missed.
  let prior = calls;
  const script = '/command-deck/command-deck.js';
  const late = hold(script);
  const navigation = page.reload({ waitUntil: 'domcontentloaded' });
  await fail(await late);
  await navigation;
  await ready();
  assert.equal(calls, prior);
  await page.addScriptTag({ url: origin + script });
  await displayed('already-ready', prior);

  // Fail only the authentication read. A cache from this session exists.
  prior = calls;
  const missing = hold('/api/me');
  await page.reload({ waitUntil: 'domcontentloaded' });
  await fail(await missing);
  await ready();
  const retry = '#cdError [data-cd-action=retry]';
  await page.waitForSelector(retry, { visible: true, timeout: 5000 });
  assert.equal(calls, prior);
  assert.deepEqual((await state()).ids, []);
  assert.equal(await page.$('#cdError [data-cd-action=view-last]'), null);
  await shot('identity-unavailable');
  await Promise.all([page.waitForNavigation({ waitUntil: 'domcontentloaded' }), page.click(retry)]);
  await displayed('identity-retry', prior);

  prior = calls;
  const failed = hold(deck);
  await page.click('#lcRefresh');
  await fail(await failed);
  await page.waitForSelector(retry, { visible: true });
  assert.equal(calls, prior + 1);
  await page.click(retry);
  await page.waitForFunction(() => window.measure.renders === 2);
  assert.equal(calls, prior + 2);
  assert.equal((await state()).error, false);

  // Observe both stale paths after the selector has committed B.
  const cache = () => page.evaluate(() => sessionStorage.getItem('pulseforge.commandDeck.lastSuccessful'));
  for (const failure of [false, true]) {
    prior = calls;
    const held = hold(deck);
    await page.click('#lcRefresh');
    const a = await held;
    await duplicate();
    assert.equal(calls, prior + 1);
    await page.select('#pfTenantSelect', '1');
    const b = '.lw-object[data-object-id^="1:prospect:"]';
    await page.waitForSelector(b, { visible: true });
    await page.click(b);
    const before = await state();
    const saved = await cache();
    assert.equal(JSON.parse(saved).model.livingWorkspace.tenantId, '1');
    const done = new Promise(resolve => {
      const event = failure ? 'requestfailed' : 'requestfinished';
      function complete(req) {
        if (new URL(req.url()).pathname !== deck) return;
        page.off(event, complete);
        resolve(req.failure()?.errorText || 'delivered');
      }
      page.on(event, complete);
    });
    if (failure) await fail(a);
    else await release(a);
    const outcome = await done;
    assert.equal(outcome, failure ? 'net::ERR_FAILED' : 'delivered');
    await flush();
    assert.deepEqual(await state(), before);
    assert.equal(before.error, false);
    assert.equal(await cache(), saved);
    assert.equal(await page.$eval('.lw-detail h3', e => e.innerText), 'Person 1');
    assert.equal(calls, prior + 2);
    log({ outcome, cacheUnchanged: true, tenant: '1' });
    await page.select('#pfTenantSelect', '10');
    await page.waitForSelector('.lw-object[data-object-id^="10:"]', { visible: true });
  }
  await cdp.send('Fetch.disable');
  for (const [width, height] of [[1180,820],[1024,768],[900,700]]) {
    await page.setViewport({ width, height });
    await page.goto(origin + '/logout');
    prior = calls;
    await login('runtime@example.test');
    await displayed('login-' + width, prior);
    prior = calls;
    await page.reload({ waitUntil: 'domcontentloaded' });
    await displayed('reload-' + width, prior);
    origin = await restart();
    prior = calls;
    await page.goto(origin + '/command-deck', { waitUntil: 'domcontentloaded' });
    await displayed('restart-' + width, prior);
  }
  await page.goto(origin + '/logout');
  prior = calls;
  const listCount = lists;
  await login('solo@example.test');
  await displayed('single', prior, true);
  assert.equal(lists, listCount);
  assert.equal(await page.$('#pfTenantSelect'), null);
  assert.equal(await page.$('.lw-object[data-object-id*=":prospect:"]'), null);
  log({ regression: 'complete' });
};
