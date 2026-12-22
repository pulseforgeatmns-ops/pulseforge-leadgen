'use strict';

const assert = require('node:assert/strict');
const deck = '/api/v1/command-deck';
const companyDetail = '.lw-company-detail';
const companyLink = '.lw-company-link';
const back = '.lw-company-back';

module.exports = async ({ page, restart, password, dir, log, read, owner, capture }) => {
  const records = await read(`SELECT p.id::text AS prospect, p.client_id AS tenant,
      c.id::text AS company, c.name
    FROM prospects p JOIN companies c ON c.id=p.company_id AND c.client_id=p.client_id
    WHERE p.first_name='Person' ORDER BY p.client_id`);
  assert.equal(records.length, 2);
  let origin = await restart();
  const requests = [];
  page.on('request', request => {
    const path = new URL(request.url()).pathname;
    if (path.startsWith('/api/')) requests.push([request.method(), path]);
  });
  const response = () => page.waitForResponse(r => new URL(r.url()).pathname === deck && r.status() === 200);
  const login = async email => {
    await page.goto(origin + '/login');
    await page.type('#login-email', email);
    await page.type('#login-password', password);
    const [model] = await Promise.all([response(), page.keyboard.press('Enter')]);
    return (await model.json()).livingWorkspace;
  };
  const select = async tenant => {
    const [model] = await Promise.all([response(), page.select('#pfTenantSelect', String(tenant))]);
    return (await model.json()).livingWorkspace;
  };
  const visible = selector => page.waitForSelector(selector, { visible: true, timeout: 8000 });
  const fetchDeck = suffix => page.evaluate(async path => {
    const result = await fetch(path);
    return { status: result.status, ...(result.ok ? { projection: (await result.json()).livingWorkspace } : {}) };
  }, deck + (suffix || ''));
  const cached = () => page.evaluate(() => JSON.parse(sessionStorage.getItem('pulseforge.commandDeck.lastSuccessful')));
  const choose = async (id, mode = 'explore') => {
    await page.click('[data-lw-mode="' + mode + '"]');
    const card = await visible('[data-object-id="' + id + '"]');
    await card.click();
  };
  const absent = async () => assert.equal(await page.$(companyDetail), null);
  assert.equal(await page.goto(origin + deck).then(r => r.status()), 401);
  let projection = await login('runtime@example.test');
  assert.equal(projection.tenantId, '10');

  for (const [width, height] of [[1180, 820], [1024, 768], [900, 700]]) {
    await page.setViewport({ width, height });
    for (const record of [...records].reverse()) {
      const { tenant, company, prospect, name } = record;
      if (String(tenant) !== projection.tenantId) projection = await select(tenant);
      const prospectId = tenant + ':prospect:' + prospect;
      const companyId = tenant + ':company:' + company;
      const object = projection.objects.find(item => item.id === prospectId);
      assert.deepEqual(object.related, [{ id: companyId, type: 'company' }]);
      const targets = projection.relatedCompanies?.filter(item => item.id === companyId) || [];
      await choose(prospectId);
      const related = await page.$eval('.lw-related', node => node.textContent);
      log({ width, height, tenant, prospectId, companyId, storedName: name, targets, related });
      await page.screenshot({ path: dir + 'related-' + width + '-' + tenant + '.png' });
      assert.equal(targets.length, 1, 'company traversal must resolve the existing prospect reference');
      assert.deepEqual(targets[0], { id: companyId, type: 'company', tenantId: String(tenant), name,
        source: { system: 'prospect_workspace', recordId: company, provenance: 'stored_record' } });
      assert.equal(projection.objects.some(item => item.id === companyId), false);
      assert.equal((await cached()).model.livingWorkspace.relatedCompanies, undefined);

      await page.click('#cdWorkspacePin');
      assert.equal(await page.$eval('#cdWorkspacePin', el => el.getAttribute('aria-pressed')), 'true');
      const before = await capture('before-traversal');
      for (const [mode, input] of [['explore', 'pointer'], ['focus', 'Enter'], ['spatial', 'Space']]) {
        await page.click('[data-lw-mode="' + mode + '"]');
        if (mode === 'spatial') await page.click('#cdWorkspaceLock');
        const preference = () => page.evaluate(() => Object.entries(localStorage)
          .filter(([key]) => key.startsWith('pulseforge.commandDeck.presentation.v1:')));
        const savedLayout = await preference();
        const link = await visible(companyLink);
        const start = requests.length;
        if (input === 'pointer') await link.click();
        else { await link.focus(); await page.keyboard.press(input); }
        await visible(companyDetail);
        assert.deepEqual(await page.$eval(companyDetail + ' h3', heading =>
          [heading.textContent, document.activeElement === heading]), [name, true]);
        assert.match(await page.$eval(companyDetail, el => el.textContent), /Person (1|10).*CRM/);
        await page.screenshot({ path: dir + mode + '-' + width + '-' + tenant + '.png' });
        if (input === 'pointer') await page.click(back);
        else { await page.focus(back); await page.keyboard.press(input); }
        await visible(companyLink);
        assert.equal(await page.$(companyDetail), null);
        assert.equal(await page.$eval(companyLink, node => document.activeElement === node), true);
        assert.equal(await page.$eval('#cdCanonicalLayer', node => node.dataset.mode), mode);
        assert.equal(await page.$eval('#cdWorkspacePin', el => el.getAttribute('aria-pressed')), 'true');
        assert.deepEqual(await preference(), savedLayout);
        if (mode !== 'focus') assert.equal(await page.$eval('[data-object-id="' + prospectId + '"]',
          el => el.getAttribute('aria-pressed')), 'true');
        assert.deepEqual(requests.slice(start), []);
        log({ visited: mode, input, width, tenant, requests: 0 });
        if (mode === 'spatial') await page.click('#cdWorkspaceLock');
      }
      assert.deepEqual(await capture('after-traversal'), before);
      await page.click('#cdWorkspacePin');
    }
  }

  projection = await select(10);
  const byTitle = title => projection.objects.find(item => item.title === title);
  const ten = records.find(record => record.tenant === 10);
  assert.equal(byTitle('Shared 007H').related[0].id, '10:company:' + ten.company);
  const sameName = projection.relatedCompanies.filter(item => item.name === 'Fiction ten');
  assert.equal(sameName.length, 2);
  assert.notEqual(sameName[0].id, sameName[1].id);
  assert.ok(!projection.relatedCompanies.some(target => target.name === 'Unrelated 007H' || !target.name.trim()));
  await choose(byTitle('Duplicate name 007H').id);
  assert.equal(await page.$eval(companyLink, el => el.dataset.companyId), byTitle('Duplicate name 007H').related[0].id);
  await choose(byTitle('Blank company 007H').id);
  assert.equal(await page.$(companyLink), null);
  assert.match(await page.$eval('.lw-related', el => el.textContent), /Related record unavailable/);
  await choose(byTitle('Unlinked 007H').id);
  assert.equal(await page.$(companyLink), null);
  assert.match(await page.$eval('.lw-detail', el => el.textContent), /Missing: company/);

  const cdp = await page.createCDPSession();
  let pause;
  cdp.on('Fetch.requestPaused', event => {
    if (pause) {
      const resolve = pause;
      pause = null;
      resolve(event);
    } else return cdp.send('Fetch.continueResponse', { requestId: event.requestId });
  });
  await cdp.send('Fetch.enable', { patterns: [{ urlPattern: origin + deck + '*', requestStage: 'Response' }] });
  for (const failure of [false, true]) {
    await choose('10:prospect:' + ten.prospect);
    await page.click(companyLink);
    await visible(companyDetail);
    const held = new Promise(resolve => { pause = resolve; });
    await page.click('#lcRefresh');
    const event = await held;
    assert.equal(event.responseStatusCode, 200);
    projection = await select(1);
    const hostile = byTitle('Hostile name 007H');
    await choose(hostile.id);
    await absent();
    await page.click(companyLink);
    const detail = await visible(companyDetail);
    assert.equal(await detail.$eval('h3', el => el.textContent), '<img src=x onerror=alert(7)>');
    assert.equal(await detail.$('img'), null);
    const before = await cached();
    const completed = new Promise(resolve => {
      const kind = failure ? 'requestfailed' : 'requestfinished';
      const complete = request => {
        if (new URL(request.url()).pathname !== deck) return;
        page.off(kind, complete);
        resolve(request.failure()?.errorText || 'delivered');
      };
      page.on(kind, complete);
    });
    await cdp.send(failure ? 'Fetch.failRequest' : 'Fetch.continueResponse', {
      requestId: event.requestId, ...(failure ? { errorReason: 'Failed' } : {}),
    });
    const outcome = await completed;
    assert.equal(outcome, failure ? 'net::ERR_FAILED' : 'delivered');
    await page.evaluate(() => new Promise(resolve => requestAnimationFrame(() => requestAnimationFrame(resolve))));
    assert.deepEqual(await cached(), before);
    assert.equal(await detail.$eval('h3', el => el.textContent), '<img src=x onerror=alert(7)>');
    assert.equal(await page.$eval('#cdError', el => el.hidden), true);
    log({ stale: outcome, tenant: projection.tenantId, cacheUnchanged: true });
    projection = await select(10);
  }
  // A refreshed model replaces detached controls, and persisted preferences
  // recover only the prospect, never the transient company detail.
  await choose('10:prospect:' + ten.prospect);
  const obsolete = await visible(companyLink);
  await obsolete.click();
  await visible(companyDetail);
  await Promise.all([response(), page.click('#lcRefresh')]);
  await visible(companyLink);
  await obsolete.evaluate(el => el.click());
  await absent();
  await page.click(companyLink);
  const failedRefresh = new Promise(resolve => { pause = resolve; });
  await page.click('#lcRefresh');
  await cdp.send('Fetch.failRequest', { requestId: (await failedRefresh).requestId, errorReason: 'Failed' });
  await (await visible('#cdError [data-cd-action="view-last"]')).click();
  await absent();
  assert.equal(await page.$(companyLink), null);
  assert.equal((await cached()).model.livingWorkspace.relatedCompanies, undefined);
  await cdp.send('Fetch.disable');
  await cdp.detach();
  await Promise.all([response(), page.click('#lcRefresh')]);
  await visible(companyLink);
  await page.click(companyLink);
  await Promise.all([response(), page.reload({ waitUntil: 'domcontentloaded' })]);
  await visible(companyLink);
  await absent();
  await page.click(companyLink);
  origin = await restart();
  await Promise.all([response(), page.goto(origin + '/command-deck', { waitUntil: 'domcontentloaded' })]);
  await visible('[data-object-id="10:prospect:' + ten.prospect + '"]');
  await absent();
  await choose('10:prospect:' + ten.prospect);
  await visible(companyLink);

  // These are explicit fixture faults, restored by the test owner. Compare
  // each authenticated API refusal while the invalid row is committed.
  const one = records.find(record => record.tenant === 1);
  await capture('before-fixture-faults');
  for (const [kind, target] of [['foreign', one.company], ['missing', '00780000-0000-4000-8000-000000000099']]) {
    await owner.query('UPDATE prospects SET company_id=$1 WHERE id=$2', [target, ten.prospect]);
    try {
      const result = await fetchDeck();
      assert.equal(result.status, 403);
      log({ invalidRelationship: kind, status: result.status });
    } finally {
      await owner.query('UPDATE prospects SET company_id=$1 WHERE id=$2', [ten.company, ten.prospect]);
    }
  }
  await capture('after-fixture-faults');

  assert.equal((await fetchDeck('?client_id=999999')).status, 403);
  await page.click(companyLink);
  await visible(companyDetail);
  await page.goto(origin + '/logout');
  assert.equal(await page.goto(origin + deck).then(r => r.status()), 401);
  const restricted = await login('solo@example.test');
  assert.ok(!restricted.relatedCompanies?.length);
  assert.ok(restricted.objects.every(item => item.type !== 'prospect'));
  assert.equal(await page.$(companyDetail), null);
  assert.equal((await fetchDeck('?client_id=1')).status, 403);
  log({ traversal: 'complete' });
};
