'use strict';

const assert = require('node:assert/strict');
const deck = '/api/v1/command-deck';
const companyDetail = '.lw-company-detail';
const companyLink = '.lw-company-link';
const back = '.lw-company-back';

module.exports = async ({ page, restart, password, dir, log, read, capture }) => {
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
      const card = '[data-object-id="' + prospectId + '"]';
      const object = projection.objects.find(item => item.id === prospectId);
      assert.deepEqual(object.related, [{ id: companyId, type: 'company' }]);
      const targets = projection.relatedCompanies?.filter(item => item.id === companyId) || [];
      await page.click('[data-lw-mode="explore"]');
      await visible(card);
      await page.click(card);
      const related = await page.$eval('.lw-related', node => node.textContent);
      log({ width, height, tenant, prospectId, companyId, storedName: name, targets, related });
      await page.screenshot({ path: dir + 'related-' + width + '-' + tenant + '.png' });
      assert.equal(targets.length, 1, 'company traversal must resolve the existing prospect reference');
      assert.deepEqual(targets[0], { id: companyId, type: 'company', tenantId: String(tenant), name,
        source: { system: 'prospect_workspace', recordId: company, provenance: 'stored_record' } });
      assert.equal(projection.objects.some(item => item.id === companyId), false);
      assert.equal((await cached()).model.livingWorkspace.relatedCompanies, undefined);

      for (const [mode, input] of [['explore', 'pointer'], ['focus', 'Enter'], ['spatial', 'Space']]) {
        await page.click('[data-lw-mode="' + mode + '"]');
        const link = await visible(companyLink);
        const start = requests.length;
        const before = await capture('before-traversal');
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
        const after = await capture('after-traversal');
        assert.deepEqual(after, before);
        assert.deepEqual(requests.slice(start), []);
      }
    }
  }
  assert.equal((await fetchDeck('?client_id=999999')).status, 403);
  await page.goto(origin + '/logout');
  assert.equal(await page.goto(origin + deck).then(r => r.status()), 401);
  const restricted = await login('solo@example.test');
  assert.ok(!restricted.relatedCompanies?.length);
  assert.ok(restricted.objects.every(item => item.type !== 'prospect'));
  assert.equal(await page.$(companyDetail), null);
  assert.equal((await fetchDeck('?client_id=1')).status, 403);
  log({ traversal: 'complete' });
};
