'use strict';
const test = require('node:test');
const assert = require('node:assert/strict');
const puppeteer = require('puppeteer');
const { createServer } = require('./server.cjs');

async function setup(t, viewport = { width: 900, height: 700, hasTouch: true, isMobile: false }) {
  const server = createServer(); await new Promise(resolve => server.listen(0, '127.0.0.1', resolve)); t.after(() => new Promise(resolve => server.close(resolve)));
  const browser = await puppeteer.launch({ executablePath: process.env.CHROMIUM_PATH || undefined, headless: true, args: ['--no-sandbox', '--disable-dev-shm-usage'] }); t.after(() => browser.close());
  const page = await browser.newPage(); await page.setViewport(viewport); const errors = []; page.on('pageerror', error => errors.push(error.message));
  await page.goto(`http://127.0.0.1:${server.address().port}`); await page.waitForFunction(() => window.livingWorkspace); return { page, errors };
}
async function selectNorthgate(page) {
  await page.tap('[data-workspace-view="spatial"]'); await page.tap('[data-lens="entities"]'); await page.tap('#entity-search'); await page.type('#entity-search', 'bakery'); await page.waitForSelector('#entity-suggestions [role="option"]'); await page.tap('#entity-suggestions [role="option"]');
  await page.waitForFunction(() => window.livingWorkspace.getState().selected === 'harbor-acquisition-1');
}

test('compressed tablet Focus shows the complete decision briefing and primary action', async t => {
  const { page, errors } = await setup(t); await selectNorthgate(page);
  const geometry = await page.evaluate(() => {
    const work = document.querySelector('#work-area').getBoundingClientRect(), field = document.querySelector('#field').getBoundingClientRect(), briefing = document.querySelector('.focus-briefing').getBoundingClientRect(), body = document.querySelector('.panel[data-tool-id="domain"] .panel-body').getBoundingClientRect();
    const action = document.querySelector('.focus-next').getBoundingClientRect();
    return { fieldRatio: field.height / work.height, actionBottom: action.bottom, bodyBottom: body.bottom };
  });
  assert.ok(geometry.fieldRatio <= .23, `Focus field ratio ${geometry.fieldRatio}`);
  assert.ok(geometry.actionBottom <= geometry.bodyBottom + 2, 'primary decision and action fit the initial panel viewport');
  const text = await page.$eval('.focus-briefing', node => node.textContent);
  for (const phrase of ['Northgate Bakery', 'Max recommends', 'Opportunity potential', 'Evidence confidence', 'Contact intelligence', 'Operational readiness', 'Not ready for outreach', 'Authorization status', 'No outreach is authorized', 'Completed', 'Still required', 'Ask Max to investigate']) assert.match(text, new RegExp(phrase, 'i'));
  assert.doesNotMatch(text, /Queue|Start simulated|Evaluate result/);
  assert.deepEqual(errors, []);
});

test('Explore explains the preserved score and explicit decision gates', async t => {
  const { page, errors } = await setup(t, { width: 1360, height: 900 }); await selectNorthgate(page); await page.click('[data-workspace-view="explore"]');
  const details = await page.$eval('.panel[data-tool-id="domain"]', node => node.textContent);
  assert.match(details, /Contact intelligence.*not outreach eligibility/is);
  assert.match(details, /Direct email and phone remain missing.*Operator qualification.*No outreach/is);
  await page.click('.score-details-open'); await page.waitForSelector('#score-dialog[open]');
  assert.match(await page.$eval('#score-dialog', node => node.textContent), /Weighted overall assessment: 83.1.*Contact intelligence.*15\/100.*12% weight/is);
  assert.deepEqual(errors, []);
});

test('verified research raises contact intelligence without changing outreach eligibility or context', async t => {
  const { page, errors } = await setup(t); await selectNorthgate(page); await page.tap('.focus-briefing .primary-business-action button');
  await page.waitForFunction(() => window.livingWorkspace.getState().objectiveWorkflows['harbor-objective-1'].proposal?.status === 'proposed');
  await page.evaluate(() => [...document.querySelectorAll('.proposal-actions button')].find(button => /Approve proposal/.test(button.textContent)).click());
  await page.waitForFunction(() => window.livingWorkspace.getState().objectiveWorkflows['harbor-objective-1'].proposal?.verification.status === 'verified');
  await page.evaluate(() => document.querySelector('#nav-back').click()); await page.waitForFunction(() => window.livingWorkspace.getState().selected === 'harbor-acquisition-1');
  const text = await page.$eval('.focus-briefing', node => node.textContent);
  assert.match(text, /96.9Opportunity potential.*100Evidence confidence.*85Contact intelligence/is);
  assert.match(text, /Not ready for outreach.*Direct email and phone remain missing.*Operator qualification is still required/is);
  assert.match(text, /Approved for this research only.*No outreach is authorized.*Review what Max found/is);
  if (await page.evaluate(() => window.livingWorkspace.getState().maxOpen)) await page.tap('#close-max');
  await page.tap('.focus-briefing .primary-business-action button'); await page.waitForFunction(() => window.livingWorkspace.getState().workspaceView === 'explore');
  assert.equal(await page.evaluate(() => window.livingWorkspace.getState().selected), 'harbor-acquisition-1');
  assert.match(await page.$eval('.panel[data-tool-id="investigation"]', node => node.textContent), /Conclusion.*Remaining uncertainty/i);
  assert.deepEqual(errors, []);
});
