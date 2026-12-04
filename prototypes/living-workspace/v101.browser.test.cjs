'use strict';
const test = require('node:test');
const assert = require('node:assert/strict');
const puppeteer = require('puppeteer');
const { createServer } = require('./server.cjs');

async function setup(t, viewport = { width: 1360, height: 900 }) {
  const server = createServer(); await new Promise(resolve => server.listen(0, '127.0.0.1', resolve)); t.after(() => new Promise(resolve => server.close(resolve)));
  const browser = await puppeteer.launch({ executablePath: process.env.CHROMIUM_PATH || undefined, headless: true, args: ['--no-sandbox', '--disable-dev-shm-usage'] }); t.after(() => browser.close());
  const page = await browser.newPage(); await page.setViewport(viewport); const errors = []; page.on('pageerror', error => errors.push(error.message));
  await page.goto(`http://127.0.0.1:${server.address().port}`); await page.waitForFunction(() => window.livingWorkspace); return { page, errors };
}
async function selectNorthgate(page, touch = false) {
  const activate = async selector => touch ? page.tap(selector) : page.click(selector);
  await activate('[data-lens="entities"]'); await activate('#entity-search'); await page.type('#entity-search', 'bakery');
  await page.waitForSelector('#entity-suggestions [role="option"]'); await activate('#entity-suggestions [role="option"]');
  await page.waitForFunction(() => window.livingWorkspace.getState().selected === 'harbor-acquisition-1');
}

test('nontechnical operator can understand Northgate and prepare only the governed next action', async t => {
  const { page, errors } = await setup(t); await selectNorthgate(page);
  const panel = '.panel[data-panel-id^="domain:"]';
  const text = await page.$eval(panel, node => node.textContent);
  for (const phrase of ['Max recommends', 'Research needed', 'Opportunity potential', 'Evidence confidence', 'Contact intelligence', 'Not ready for outreach', 'Authorization status', 'Ask Max to investigate']) assert.match(text, new RegExp(phrase, 'i'));
  assert.match(text, /decision path still needs evidence.*direct email and phone remain missing/is);
  await page.click('[data-workspace-view="explore"]');
  assert.equal(await page.$eval(`${panel} .score-breakdown`, node => node.open), false);
  await page.click(`${panel} .score-breakdown summary`);
  assert.match(await page.$eval(`${panel} .score-breakdown`, node => node.textContent), /Weighted overall assessment: 83.1.*28% weight/is);
  await page.click('[data-workspace-view="focus"]'); await page.click(`${panel} .primary-business-action button`);
  await page.waitForFunction(() => window.livingWorkspace.getState().objectiveWorkflows['harbor-objective-1'].proposal?.status === 'proposed');
  const state = await page.evaluate(() => window.livingWorkspace.getState());
  assert.equal(state.selected, 'harbor-objective-1');
  assert.equal(state.objectiveWorkflows['harbor-objective-1'].proposal.execution.status, 'not_started');
  assert.equal(state.objectiveWorkflows['harbor-objective-1'].proposal.authorizationStatus, 'pending');
  assert.deepEqual(errors, []);
});

test('tablet search dismissal and governed action preserve locked geometry and panel scrolling', async t => {
  const { page, errors } = await setup(t, { width: 900, height: 700, hasTouch: true, isMobile: false });
  await selectNorthgate(page, true);
  assert.equal(await page.$eval('#entity-suggestions', node => node.hidden), true);
  assert.equal(await page.$eval('#entity-search', node => document.activeElement === node), false);
  assert.equal(await page.$eval('[data-object-id="harbor-acquisition-1"]', node => document.activeElement === node), true);
  await page.tap('[data-workspace-view="explore"]');
  await page.tap('#layout-lock');
  const before = await page.evaluate(() => window.livingWorkspace.getState().panels.map(({ dock, x, y, width, height }) => ({ dock, x, y, width, height })));
  const details = '.panel[data-panel-id^="domain:"] .panel-body', investigation = '.panel[data-panel-id^="investigation:"] .panel-body';
  const scrolls = await page.evaluate(({ details, investigation }) => {
    const d = document.querySelector(details), i = document.querySelector(investigation); d.scrollTop = 180; i.scrollTop = 120; return [d.scrollTop, i.scrollTop];
  }, { details, investigation });
  await page.tap('[data-workspace-view="focus"]');
  await page.tap('.panel[data-panel-id^="domain:"] .primary-business-action button');
  await page.waitForFunction(() => window.livingWorkspace.getState().objectiveWorkflows['harbor-objective-1'].proposal?.status === 'proposed');
  const after = await page.evaluate(() => window.livingWorkspace.getState());
  assert.equal(after.layoutLocked, true);
  assert.deepEqual(after.panels.map(({ dock, x, y, width, height }) => ({ dock, x, y, width, height })), before);
  assert.equal(after.objectiveWorkflows['harbor-objective-1'].proposal.execution.status, 'not_started');
  assert.ok(scrolls[0] > 0 && scrolls[1] > 0);
  assert.equal(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth), true);
  assert.deepEqual(errors, []);
});
