'use strict';

const assert = require('node:assert/strict');
const fs = require('node:fs');

module.exports = async ({page, read, witness, binding}) => {
  const rows = await read(`
    SELECT p.client_id AS tenant, p.id::text AS prospect, c.id::text AS company, c.name
    FROM prospects p JOIN companies c ON c.client_id=p.client_id AND c.id=p.company_id
    WHERE p.first_name='Person' AND p.last_name=p.client_id::text AND p.client_id IN (1,10)
    ORDER BY p.client_id`);
  assert.deepEqual(rows.map(({tenant, name}) => [tenant, name]), [[1,'Fiction one'],[10,'Fiction ten']]);
  witness.log({kind:'named-binding', binding, rows});
  let requests = 0;
  const responses = new Map();
  page.on('request', () => requests++);
  page.on('response', response => {
    const url = new URL(response.url());
    if (url.hostname !== '127.0.0.1' || url.pathname !== '/api/v1/command-deck'
      || response.request().method() !== 'GET' || response.status() !== 200) return;
    response.json().then(({livingWorkspace}) => {
      if (livingWorkspace) responses.set(livingWorkspace.tenantId, livingWorkspace);
    }, () => { /* a failed browser read cannot populate the model evidence */ });
  });
  const uiState = () => page.evaluate(() => ({
    selected: document.querySelector('.lw-object[aria-pressed=true]')?.dataset.objectId,
    mode: document.querySelector('#cdCanonicalLayer').dataset.mode,
    pin: document.querySelector('#cdWorkspacePin').getAttribute('aria-pressed'),
    presentation: Object.entries(localStorage).filter(([key]) =>
      key.startsWith('pulseforge.commandDeck.presentation.v1:')),
  }));
  return async (tenant, step) => {
    await page.waitForNetworkIdle();
    const {prospect, company, name} = rows.find(row => row.tenant === tenant);
    const prospectId = `${tenant}:prospect:${prospect}`;
    const companyId = `${tenant}:company:${company}`;
    const model = responses.get(String(tenant));
    assert.equal(model?.tenantId, String(tenant));
    const selected = model.objects.find(object => object.id === prospectId);
    assert.deepEqual(selected.related, [{id: companyId, type: 'company'}]);
    const targets = model.relatedCompanies.filter(target => target.id === companyId);
    assert.deepEqual(targets, [{id:companyId,type:'company',tenantId:String(tenant),name,
      source:{system:'prospect_workspace',recordId:company,provenance:'stored_record'}}]);

    const link = await page.waitForSelector('.lw-company-link', {visible:true});
    assert.deepEqual(await link.evaluate(node => [node.dataset.companyId,node.textContent]),
      [companyId,`View company: ${name}`]);
    const uiBefore = await uiState();
    assert.equal(uiBefore.selected, prospectId);
    const before = await witness.capture(`named-before:${step}`);
    const count = requests;
    const traceSize = fs.statSync(witness.env.PF_007F_SQL).size;
    await link.click();
    const heading = await page.waitForSelector('.lw-company-detail h3', {visible:true});
    assert.deepEqual(await heading.evaluate(node => [node.textContent,node === document.activeElement]), [name,true]);
    assert.equal(await page.$eval('.lw-company-detail .lw-source', node => node.textContent),
      `Linked from prospect Person ${tenant} · CRM company record`);
    await page.click('.lw-company-back');
    assert.deepEqual(await page.$eval('.lw-company-link', node => [node.dataset.companyId,node === document.activeElement]),
      [companyId,true]);
    assert.equal(await page.$('.lw-company-detail'), null);
    assert.deepEqual(await uiState(), uiBefore);
    const after = await witness.capture(`named-after:${step}`);
    assert.deepEqual(after, before);
    assert.equal(requests, count);
    assert.equal(fs.statSync(witness.env.PF_007F_SQL).size, traceSize);
    witness.log({kind:'named-visit', step, tenant, prospectId, companyId, name, requests:0, traceUnchanged:true});
  };
};
