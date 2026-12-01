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

test('objective details, investigation, Max proposal decision and reload continuity', async t => {
  const { page, errors } = await setup(t);
  await page.click('[data-lens="objectives"]');
  await page.click('[data-objective-id="harbor-objective-1"] .objective-open');
  await page.waitForFunction(() => window.livingWorkspace.getState().selected === 'harbor-objective-1');
  assert.equal((await state(page)).panels.every(p => p.recordId === 'harbor-objective-1'), true);
  const text = await page.$$eval('.panel-body', nodes => nodes.map(n => n.textContent).join(' '));
  for (const expected of ['Success criteria', 'What is blocking progress', 'Supporting evidence', 'Fixture assumption', 'Outstanding questions']) assert.match(text, new RegExp(expected, 'i'));

  await page.click('#layout-lock');
  const before = (await state(page)).panels.map(({ id, dock, x, y, width, height }) => ({ id, dock, x, y, width, height }));
  await page.click('#max-orb'); await page.type('#question', 'Prepare the next action'); await page.click('#ask button');
  await page.waitForFunction(() => window.livingWorkspace.getState().objectiveWorkflows['harbor-objective-1'].proposal?.status === 'pending');
  let current = await state(page);
  assert.equal(current.layoutLocked, true); assert.deepEqual(current.panels.map(({ id, dock, x, y, width, height }) => ({ id, dock, x, y, width, height })), before);
  assert.equal(current.objectiveWorkflows['harbor-objective-1'].proposal.executionStatus, 'not_started');
  await page.evaluate(() => [...document.querySelectorAll('.proposal-actions button')].find(b => /Approve/.test(b.textContent)).click());
  await page.waitForFunction(() => window.livingWorkspace.getState().objectiveWorkflows['harbor-objective-1'].proposal?.status === 'approved');
  assert.match(await page.$eval('.objective-proposal', n => n.textContent), /approved.*execution not started/is);

  await page.reload(); await page.waitForFunction(() => window.livingWorkspace?.getState().panels.length === 2);
  current = await state(page); assert.equal(current.layoutLocked, true); assert.equal(current.lastObjectiveId, 'harbor-objective-1');
  await page.click('[data-lens="objectives"]');
  assert.match(await page.$eval('[data-objective-id="harbor-objective-1"]', n => n.textContent), /Resume · approved/i);
  await page.click('[data-objective-id="harbor-objective-1"] .objective-open');
  assert.match(await page.$eval('.objective-proposal', n => n.textContent), /approved/i);
  assert.deepEqual(errors, []);
});

test('tablet touch selects an objective and related navigation returns without moving locked panels', async t => {
  const { page, errors } = await setup(t, { width: 900, height: 700, hasTouch: true, isMobile: false });
  await page.tap('[data-lens="objectives"]'); await page.tap('[data-objective-id="harbor-objective-1"] .objective-open');
  await page.waitForFunction(() => window.livingWorkspace.getState().selected === 'harbor-objective-1');
  await page.evaluate(() => { const w = window.livingWorkspace; w.dispatch({ ...w.scope(), source: 'human', type: 'pin_panel', panelId: 'investigation:harbor-objective-1', pinned: true }); });
  await page.tap('#layout-lock');
  const before = (await state(page)).panels.map(p => [p.id, p.dock, p.x, p.y, p.width, p.height]);
  await page.evaluate(() => [...document.querySelectorAll('.panel-body .record-row')].find(b => /Northgate Bakery/.test(b.textContent)).click());
  await page.waitForFunction(() => window.livingWorkspace.getState().selected === 'harbor-acquisition-1');
  const after = (await state(page)).panels;
  assert.equal(after.find(p => p.toolId === 'investigation').recordId, 'harbor-objective-1');
  assert.deepEqual(after.map(p => [p.dock, p.x, p.y, p.width, p.height]), before.map(p => p.slice(1)));
  await page.tap('#nav-back'); await page.waitForFunction(() => window.livingWorkspace.getState().selected === 'harbor-objective-1');
  assert.equal((await state(page)).layoutLocked, true); assert.deepEqual(errors, []);
});
