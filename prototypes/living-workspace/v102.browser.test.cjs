'use strict';
const test = require('node:test');
const assert = require('node:assert/strict');
const puppeteer = require('puppeteer');
const { createServer } = require('./server.cjs');

async function setup(t, viewport = { width: 1360, height: 900 }) {
  const server = createServer(); await new Promise(resolve => server.listen(0, '127.0.0.1', resolve)); t.after(() => new Promise(resolve => server.close(resolve)));
  const browser = await puppeteer.launch({ executablePath: process.env.CHROMIUM_PATH || undefined, headless: true, args: ['--no-sandbox', '--disable-dev-shm-usage'] }); t.after(() => browser.close());
  const page = await browser.newPage(); await page.setViewport(viewport); const errors = []; page.on('pageerror', error => errors.push(error.message));
  const url = `http://127.0.0.1:${server.address().port}`; await page.goto(url); await page.waitForFunction(() => window.livingWorkspace); return { page, url, errors };
}
async function selectNorthgate(page, touch = false) {
  const activate = selector => touch ? page.tap(selector) : page.click(selector);
  await activate('[data-workspace-view="spatial"]'); await activate('[data-lens="entities"]'); await activate('#entity-search'); await page.type('#entity-search', 'bakery'); await page.waitForSelector('#entity-suggestions [role="option"]'); await activate('#entity-suggestions [role="option"]');
  await page.waitForFunction(() => window.livingWorkspace.getState().selected === 'harbor-acquisition-1');
}

test('Focus View gives Northgate one dominant operator briefing at desktop and tablet widths', async t => {
  for (const viewport of [{ width: 1360, height: 900 }, { width: 900, height: 700, hasTouch: true, isMobile: false }]) {
    const { page, errors } = await setup(t, viewport); await selectNorthgate(page, Boolean(viewport.hasTouch));
    assert.equal(await page.evaluate(() => document.body.dataset.workspaceView), 'focus');
    assert.equal(await page.$eval('.panel[data-tool-id="investigation"]', node => node.hidden), true);
    const text = await page.$eval('.panel[data-tool-id="domain"]', node => node.textContent);
    for (const phrase of ['Northgate Bakery', 'Max’s assessment', 'Research needed', 'Completed', 'Still required', 'Next action', 'Opportunity potential', 'Operational readiness', 'Ask Max to investigate']) assert.match(text, new RegExp(phrase, 'i'));
    const visible = await page.$eval('.panel[data-tool-id="domain"] .primary-business-action', node => { const panel = node.closest('.panel-body').getBoundingClientRect(), action = node.getBoundingClientRect(); return action.top >= panel.top && action.top < panel.bottom; });
    assert.equal(visible, true); assert.deepEqual(errors, []); await page.close();
  }
});

test('Explore and Max evidence commands preserve the selected business and reveal detail', async t => {
  const { page, errors } = await setup(t); await selectNorthgate(page);
  await page.click('[data-workspace-view="explore"]');
  assert.equal(await page.$eval('.panel[data-tool-id="investigation"]', node => node.hidden), false);
  await page.click('.panel[data-tool-id="domain"] .score-details-open'); await page.waitForSelector('#score-dialog[open]');
  assert.match(await page.$eval('#score-dialog', node => node.textContent), /Weighted overall assessment: 83.1.*Workspace fixture/is);
  await page.click('#score-dialog button[aria-label="Close score details"]');
  await page.click('#max-orb'); await page.type('#question', 'Show me the evidence'); await page.click('#ask button');
  await page.waitForFunction(() => [...document.querySelectorAll('.message.max p')].some(node => /business remains selected/i.test(node.textContent)));
  const state = await page.evaluate(() => window.livingWorkspace.getState());
  assert.equal(state.selected, 'harbor-acquisition-1'); assert.equal(state.workspaceView, 'explore'); assert.deepEqual(errors, []);
});

test('reviewing completed findings keeps Northgate selected and explains the remaining decision', async t => {
  const { page, url, errors } = await setup(t, { width: 900, height: 700, hasTouch: true, isMobile: false }); await selectNorthgate(page, true); await page.tap('#layout-lock');
  const geometry = await page.evaluate(() => window.livingWorkspace.getState().panels.map(({ dock, x, y, width, height }) => ({ dock, x, y, width, height })));
  await page.tap('.panel[data-tool-id="domain"] .primary-business-action button');
  await page.waitForFunction(() => window.livingWorkspace.getState().objectiveWorkflows['harbor-objective-1'].proposal?.status === 'proposed');
  await page.evaluate(() => [...document.querySelectorAll('.proposal-actions button')].find(button => /Approve proposal/.test(button.textContent)).click());
  await page.waitForFunction(() => window.livingWorkspace.getState().objectiveWorkflows['harbor-objective-1'].proposal?.verification.status === 'verified');
  await page.evaluate(() => document.querySelector('#nav-back').click()); await page.waitForFunction(() => window.livingWorkspace.getState().selected === 'harbor-acquisition-1');
  assert.match(await page.$eval('.panel[data-tool-id="domain"]', node => node.textContent), /Ready for your review.*Direct email and phone remain missing.*qualification.*decision/is);
  if (await page.evaluate(() => window.livingWorkspace.getState().maxOpen)) await page.tap('#close-max');
  await page.tap('.panel[data-tool-id="domain"] .primary-business-action button');
  await page.waitForFunction(() => window.livingWorkspace.getState().workspaceView === 'explore');
  const after = await page.evaluate(() => window.livingWorkspace.getState());
  assert.equal(after.selected, 'harbor-acquisition-1'); assert.equal(after.layoutLocked, true);
  assert.deepEqual(after.panels.map(({ dock, x, y, width, height }) => ({ dock, x, y, width, height })), geometry);
  assert.match(await page.$eval('.panel[data-tool-id="investigation"]', node => node.textContent), /Conclusion.*Mara Venn.*Remaining uncertainty.*qualification decision/is);
  await page.reload(); await page.waitForFunction(() => window.livingWorkspace?.getState().selected === 'harbor-acquisition-1');
  const restored = await page.evaluate(() => window.livingWorkspace.getState());
  assert.equal(restored.workspaceView, 'explore'); assert.equal(restored.layoutLocked, true); assert.equal(new URL(page.url()).pathname, '/'); assert.deepEqual(errors, []);
});

test('insufficient evidence stays unresolved in business language without retry', async t => {
  const { page, errors } = await setup(t); await selectNorthgate(page); await page.click('.panel[data-tool-id="domain"] .primary-business-action button');
  await page.waitForFunction(() => window.livingWorkspace.getState().objectiveWorkflows['harbor-objective-1'].proposal?.status === 'proposed');
  await page.evaluate(() => [...document.querySelectorAll('.diagnostic-actions button')].find(button => /Insufficient-evidence/.test(button.textContent)).click());
  await page.evaluate(() => [...document.querySelectorAll('.proposal-actions button')].find(button => /Approve proposal/.test(button.textContent)).click());
  await page.waitForFunction(() => window.livingWorkspace.getState().objectiveWorkflows['harbor-objective-1'].proposal?.verification.status === 'verification_failed');
  await page.evaluate(() => document.querySelector('#nav-back').click()); await page.waitForFunction(() => window.livingWorkspace.getState().selected === 'harbor-acquisition-1');
  const narrative = await page.$eval('.panel[data-tool-id="domain"]', node => node.textContent);
  assert.match(narrative, /More information needed.*No retry is authorized/is);
  assert.match(narrative, /insufficient.*remains unresolved/is);
  assert.equal(await page.evaluate(() => window.livingWorkspace.getState().objectiveWorkflows['harbor-objective-1'].proposal.execution.attempts.length), 1);
  assert.deepEqual(errors, []);
});
