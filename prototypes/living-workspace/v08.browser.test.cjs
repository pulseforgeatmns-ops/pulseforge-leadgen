'use strict';
const test = require('node:test');
const assert = require('node:assert/strict');
const puppeteer = require('puppeteer');
const { createServer } = require('./server.cjs');

async function setup(t, viewport = { width: 1280, height: 820 }) {
  const server = createServer(); await new Promise(resolve => server.listen(0, '127.0.0.1', resolve));
  t.after(() => new Promise(resolve => server.close(resolve)));
  const browser = await puppeteer.launch({ executablePath: process.env.CHROMIUM_PATH || undefined, headless: true, args: ['--no-sandbox', '--disable-dev-shm-usage'] });
  t.after(() => browser.close());
  const page = await browser.newPage(); await page.setViewport(viewport);
  const errors = []; page.on('pageerror', error => errors.push(error.message));
  const url = `http://127.0.0.1:${server.address().port}`; await page.goto(url); await page.waitForFunction(() => window.livingWorkspace);
  return { page, errors };
}
const state = page => page.evaluate(() => window.livingWorkspace.getState());
const scrollState = (page, tool) => page.$eval(`.panel[data-panel-id^="${tool}:"] .panel-body`, body => ({ top: body.scrollTop, max: Math.max(0, body.scrollHeight - body.clientHeight) }));
const scrollPanel = (page, tool, value = 'bottom') => page.$eval(`.panel[data-panel-id^="${tool}:"] .panel-body`, (body, target) => {
  body.scrollTop = target === 'bottom' ? body.scrollHeight : target; return { top: body.scrollTop, max: Math.max(0, body.scrollHeight - body.clientHeight) };
}, value);

test('objective details, investigation, Max proposal decision and reload continuity', async t => {
  const { page, errors } = await setup(t);
  await page.click('[data-workspace-view="spatial"]'); await page.click('[data-lens="objectives"]');
  await page.click('[data-objective-id="harbor-objective-1"] .objective-open');
  await page.waitForFunction(() => window.livingWorkspace.getState().selected === 'harbor-objective-1');
  assert.equal((await state(page)).panels.every(p => p.recordId === 'harbor-objective-1'), true);
  const text = await page.$$eval('.panel-body', nodes => nodes.map(n => n.textContent).join(' '));
  for (const expected of ['Success criteria', 'Remaining blockers', 'Supporting evidence', 'Fixture assumption', 'Outstanding questions']) assert.match(text, new RegExp(expected, 'i'));

  await page.click('#layout-lock');
  const before = (await state(page)).panels.map(({ id, dock, x, y, width, height }) => ({ id, dock, x, y, width, height }));
  const detailsBeforeMax = await scrollPanel(page, 'domain', 120);
  const investigationBeforeMax = await scrollPanel(page, 'investigation', 90);
  await page.click('#max-orb'); await page.type('#question', 'Prepare the next action'); await page.click('#ask button');
  await page.waitForFunction(() => window.livingWorkspace.getState().objectiveWorkflows['harbor-objective-1'].proposal?.status === 'proposed');
  await new Promise(resolve => setTimeout(resolve, 50));
  assert.equal((await scrollState(page, 'domain')).top, detailsBeforeMax.top);
  assert.equal((await scrollState(page, 'investigation')).top, investigationBeforeMax.top);
  let current = await state(page);
  assert.equal(current.layoutLocked, true); assert.deepEqual(current.panels.map(({ id, dock, x, y, width, height }) => ({ id, dock, x, y, width, height })), before);
  assert.equal(current.objectiveWorkflows['harbor-objective-1'].proposal.execution.status, 'not_started');
  await page.$eval('.proposal-actions button', button => button.scrollIntoView({ block: 'center' }));
  const detailsBeforeDecision = await scrollState(page, 'domain');
  const investigationBeforeDecision = await scrollState(page, 'investigation');
  await page.evaluate(() => [...document.querySelectorAll('.proposal-actions button')].find(b => /Approve/.test(b.textContent)).click());
  await page.waitForFunction(() => window.livingWorkspace.getState().objectiveWorkflows['harbor-objective-1'].proposal?.verification.status === 'verified');
  assert.match(await page.$eval('.objective-proposal', n => n.textContent), /approved.*completed.*verified/is);
  const detailsAfterDecision = await scrollState(page, 'domain');
  assert.equal(detailsAfterDecision.top, Math.min(detailsBeforeDecision.top, detailsAfterDecision.max));
  assert.equal((await scrollState(page, 'investigation')).top, investigationBeforeDecision.top);
  assert.equal(await page.evaluate(() => { const proposal = document.querySelector('.objective-proposal'), body = proposal?.closest('.panel-body'); if (!proposal || !body) return false; const p = proposal.getBoundingClientRect(), b = body.getBoundingClientRect(); return p.bottom >= b.top && p.top <= b.bottom; }), true);

  await page.reload(); await page.waitForFunction(() => window.livingWorkspace?.getState().panels.length === 2);
  current = await state(page); assert.equal(current.layoutLocked, true); assert.equal(current.lastObjectiveId, 'harbor-objective-1');
  await page.click('[data-workspace-view="spatial"]'); await page.click('[data-lens="objectives"]');
  assert.match(await page.$eval('[data-objective-id="harbor-objective-1"]', n => n.textContent), /Resume · approved/i);
  await page.click('[data-objective-id="harbor-objective-1"] .objective-open');
  assert.match(await page.$eval('.objective-proposal', n => n.textContent), /approved/i);
  assert.deepEqual(errors, []);
});

test('tablet rejection updates in place and clamps reading position independently', async t => {
  const { page, errors } = await setup(t, { width: 900, height: 700, hasTouch: true, isMobile: false });
  await page.tap('[data-workspace-view="spatial"]'); await page.tap('[data-lens="objectives"]'); await page.tap('[data-objective-id="harbor-objective-1"] .objective-open');
  await page.click('#max-orb'); await page.type('#question', 'Prepare the next action'); await page.click('#ask button');
  await page.waitForFunction(() => window.livingWorkspace.getState().objectiveWorkflows['harbor-objective-1'].proposal?.status === 'proposed');
  const investigationTab = await page.$$('.panel-tabs button'); await investigationTab[1].click();
  const investigationBefore = await scrollPanel(page, 'investigation', 80);
  const detailsTab = await page.$$('.panel-tabs button'); await detailsTab[0].click();
  await page.$eval('.proposal-actions button', button => button.scrollIntoView({ block: 'center' }));
  const detailsBefore = await scrollState(page, 'domain');
  await page.evaluate(() => [...document.querySelectorAll('.proposal-actions button')].find(b => /^Reject/.test(b.textContent)).click());
  await page.waitForFunction(() => window.livingWorkspace.getState().objectiveWorkflows['harbor-objective-1'].proposal?.status === 'rejected');
  await new Promise(resolve => setTimeout(resolve, 50));
  const detailsAfter = await scrollState(page, 'domain');
  assert.equal(detailsAfter.top, Math.min(detailsBefore.top, detailsAfter.max));
  assert.equal((await scrollState(page, 'investigation')).top, investigationBefore.top);
  assert.match(await page.$eval('.objective-proposal', n => n.textContent), /rejected.*not_started/is);
  assert.deepEqual(errors, []);
});

test('tablet touch selects an objective and related navigation returns without moving locked panels', async t => {
  const { page, errors } = await setup(t, { width: 900, height: 700, hasTouch: true, isMobile: false });
  await page.tap('[data-workspace-view="spatial"]'); await page.tap('[data-lens="objectives"]'); await page.tap('[data-objective-id="harbor-objective-1"] .objective-open');
  await page.waitForFunction(() => window.livingWorkspace.getState().selected === 'harbor-objective-1');
  await page.evaluate(() => { const w = window.livingWorkspace; w.dispatch({ ...w.scope(), source: 'human', type: 'pin_panel', panelId: 'investigation:harbor-objective-1', pinned: true }); });
  await page.tap('#layout-lock');
  const before = (await state(page)).panels.map(p => [p.id, p.dock, p.x, p.y, p.width, p.height]);
  await page.evaluate(() => [...document.querySelectorAll('.panel-body .record-row')].find(b => /Northgate Bakery/.test(b.textContent)).click());
  await page.waitForFunction(() => window.livingWorkspace.getState().selected === 'harbor-acquisition-1');
  const after = (await state(page)).panels;
  assert.equal(after.find(p => p.toolId === 'investigation').recordId, 'harbor-objective-1');
  assert.deepEqual(after.map(p => [p.dock, p.x, p.y, p.width, p.height]), before.map(p => p.slice(1)));
  await page.evaluate(() => document.querySelector('#nav-back').click()); await page.waitForFunction(() => window.livingWorkspace.getState().selected === 'harbor-objective-1');
  assert.equal((await state(page)).layoutLocked, true); assert.deepEqual(errors, []);
});
