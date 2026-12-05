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
  await page.tap('[data-workspace-view="spatial"]'); await page.tap('[data-lens="entities"]'); await page.tap('#entity-search'); await page.type('#entity-search', 'bakery'); await page.waitForSelector('#entity-suggestions [role="option"]'); await page.tap('#entity-suggestions [role="option"]'); await page.waitForFunction(() => window.livingWorkspace.getState().selected === 'harbor-acquisition-1');
}

test('three standard views preserve Northgate while giving each surface priority', async t => {
  const { page, errors } = await setup(t); await selectNorthgate(page);
  assert.equal(await page.evaluate(() => document.body.dataset.workspaceView), 'focus');
  assert.equal(await page.$eval('#field', node => node.hidden), true); assert.equal(await page.$eval('.focus-briefing', node => !node.hidden && getComputedStyle(node).display !== 'none'), true);
  await page.tap('[data-workspace-view="explore"]'); assert.equal(await page.$eval('#field', node => node.hidden), true); assert.equal(await page.$eval('.dossier-header', node => getComputedStyle(node).display !== 'none'), true);
  await page.tap('[data-workspace-view="spatial"]'); assert.equal(await page.$eval('#field', node => node.hidden), false); assert.equal(await page.$eval('.panel[data-tool-id="domain"]', node => node.hidden), true);
  assert.equal(await page.evaluate(() => window.livingWorkspace.getState().selected), 'harbor-acquisition-1'); assert.match(await page.$eval('#field-selection', node => node.textContent), /Northgate Bakery.*Score details/is); assert.deepEqual(errors, []);
});

test('Explore dossier swaps sections in place and score overlay preserves context', async t => {
  const { page, errors } = await setup(t, { width: 1180, height: 820 }); await selectNorthgate(page); await page.click('[data-workspace-view="explore"]');
  const panelId = await page.$eval('.panel[data-tool-id="domain"]', node => node.dataset.panelId);
  for (const [section, phrase] of [['overview', 'Max’s assessment'], ['contacts', 'Contact not established'], ['activity', 'Business activity'], ['research', 'Outstanding uncertainties']]) {
    await page.click(`[data-business-section="${section}"]`); await page.waitForFunction(id => !document.querySelector(`[data-business-pane="${id}"]`).hidden, {}, section);
    assert.match(await page.$eval(`[data-business-pane="${section}"]`, node => node.textContent), new RegExp(phrase, 'i'));
    assert.equal(await page.$eval('.panel[data-tool-id="domain"]', node => node.dataset.panelId), panelId);
  }
  const before = await page.evaluate(() => ({ selected: livingWorkspace.getState().selected, panels: livingWorkspace.getState().panels }));
  await page.click('.score-details-open'); await page.waitForSelector('#score-dialog[open]');
  assert.match(await page.$eval('#score-dialog', node => node.textContent), /Opportunity potential.*Evidence confidence.*Contact intelligence.*Operational readiness.*Authorization status|No outreach is authorized.*Decision gates.*Weighted overall assessment/is);
  await page.click('#score-dialog button[aria-label="Close score details"]');
  const after = await page.evaluate(() => ({ selected: livingWorkspace.getState().selected, panels: livingWorkspace.getState().panels })); assert.deepEqual(after, before); assert.deepEqual(errors, []);
});

test('standard view switching preserves custom geometry and Max reveals matching sections', async t => {
  const { page, errors } = await setup(t, { width: 1024, height: 768, hasTouch: true, isMobile: false }); await selectNorthgate(page); await page.tap('[data-workspace-view="explore"]');
  const geometry = await page.evaluate(() => livingWorkspace.getState().panels.map(({ dock, x, y, width, height }) => ({ dock, x, y, width, height })));
  await page.tap('[data-workspace-view="focus"]'); await page.tap('[data-workspace-view="spatial"]'); await page.tap('[data-workspace-view="explore"]');
  assert.deepEqual(await page.evaluate(() => livingWorkspace.getState().panels.map(({ dock, x, y, width, height }) => ({ dock, x, y, width, height }))), geometry);
  await page.tap('#max-orb');
  for (const [question, mode, section] of [['Show me the contacts', 'explore', 'contacts'], ['What happened with this business?', 'explore', 'activity'], ['Show me the evidence', 'explore', 'research'], ['Show me what matters', 'focus', 'overview']]) {
    await page.click('#question'); await page.type('#question', question); await page.click('#ask button'); await page.waitForFunction((m, s) => livingWorkspace.getState().workspaceView === m && livingWorkspace.getState().businessSection === s, {}, mode, section);
  }
  assert.equal(await page.evaluate(() => livingWorkspace.getState().selected), 'harbor-acquisition-1'); assert.deepEqual(errors, []);
});
