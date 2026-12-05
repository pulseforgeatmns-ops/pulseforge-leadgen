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
  await page.goto(`http://127.0.0.1:${server.address().port}`); await page.waitForFunction(() => window.livingWorkspace);
  return { page, errors };
}
const workflow = page => page.evaluate(() => window.livingWorkspace.getState().objectiveWorkflows['harbor-objective-1']);
async function openObjective(page) {
  await page.click('[data-workspace-view="spatial"]'); await page.click('[data-lens="objectives"]'); await page.click('[data-objective-id="harbor-objective-1"] .objective-open');
  await page.waitForFunction(() => window.livingWorkspace.getState().selected === 'harbor-objective-1');
}
async function ask(page, text) {
  if (await page.$eval('#conversation', node => node.hidden)) await page.click('#max-orb');
  await page.click('#question'); await page.type('#question', text); await page.click('#ask button');
}
const clickAction = (page, label) => page.$eval('.objective-proposal', (card, text) => [...card.querySelectorAll('button')].find(button => button.textContent.includes(text)).click(), label);

test('desktop completes the governed fixture lifecycle and verifies evidence without completing the objective', async t => {
  const { page, errors } = await setup(t); await openObjective(page); await page.click('#layout-lock');
  const composition = await page.evaluate(() => window.livingWorkspace.getState().panels.map(({ id, dock, x, y, width, height }) => ({ id, dock, x, y, width, height })));
  const scrollBefore = await page.$$eval('.panel-body', bodies => bodies.map((body, index) => { body.scrollTop = 70 + index * 20; return body.scrollTop; }));
  await ask(page, 'Prepare the next action'); await page.waitForFunction(() => window.livingWorkspace.getState().objectiveWorkflows['harbor-objective-1'].proposal?.status === 'proposed');
  await page.click('#max-orb'); assert.equal(await page.evaluate(() => window.livingWorkspace.getState().maxOpen), false);
  await clickAction(page, 'Approve proposal'); await page.waitForFunction(() => window.livingWorkspace.getState().objectiveWorkflows['harbor-objective-1'].proposal?.verification.status === 'verified');
  const current = await workflow(page);
  assert.equal(current.proposal.execution.attempts.length, 1); assert.equal(current.proposal.verification.evidenceVerified, true);
  assert.equal(current.proposal.verification.qualificationRequirementSatisfied, true); assert.equal(current.proposal.verification.objectiveOutcomeAchieved, false);
  assert.match(await page.$eval('.panel[data-panel-id^="investigation:"]', node => node.textContent), /Mara Venn.*Uncertainty.*verified/is);
  assert.match(await page.$eval('.panel[data-panel-id^="domain:"]', node => node.textContent), /Operator qualification review is still required/i);
  assert.match(await page.$eval('.panel[data-panel-id^="domain:"]', node => node.textContent), /Transition history.*awaits evaluation.*Started attempt.*workflow coordinator/is);
  assert.equal(await page.$$eval('.objective-proposal .proposal-actions button', nodes => nodes.length), 0);
  assert.equal(await page.evaluate(() => window.livingWorkspace.getState().maxOpen), false);
  assert.deepEqual(await page.$$eval('.panel-body', bodies => bodies.map(body => body.scrollTop)), scrollBefore);
  assert.deepEqual(await page.evaluate(() => window.livingWorkspace.getState().panels.map(({ id, dock, x, y, width, height }) => ({ id, dock, x, y, width, height }))), composition);
  await page.reload(); await page.waitForFunction(() => window.livingWorkspace?.getState().panels.length === 2); await openObjective(page);
  const restored = await workflow(page); assert.equal(restored.proposal.execution.attempts.length, 1); assert.equal(restored.proposal.verification.status, 'verified');
  assert.deepEqual(errors, []);
});

test('tablet touch resumes a running action as interrupted without duplicating execution', async t => {
  const { page, errors } = await setup(t, { width: 900, height: 700, hasTouch: true, isMobile: false }); await openObjective(page);
  await ask(page, 'Prepare the next action'); await page.waitForFunction(() => window.livingWorkspace.getState().objectiveWorkflows['harbor-objective-1'].proposal?.status === 'proposed');
  await page.tap('.diagnostic-controls summary'); await page.tap('[aria-label="Diagnostic: Pause after research starts"]');
  await page.waitForFunction(() => window.livingWorkspace.getState().objectiveWorkflows['harbor-objective-1'].proposal?.diagnostic.pauseAt === 'running');
  await page.tap('.proposal-actions button'); await page.waitForFunction(() => window.livingWorkspace.getState().objectiveWorkflows['harbor-objective-1'].proposal?.execution.status === 'running');
  await page.reload(); await page.waitForFunction(() => window.livingWorkspace?.getState().objectiveWorkflows['harbor-objective-1'].proposal?.execution.status === 'interrupted');
  const restored = await workflow(page); assert.equal(restored.proposal.execution.attempts.length, 1); assert.equal(restored.proposal.execution.attempts[0].status, 'interrupted');
  assert.equal(restored.proposal.verification.status, 'unverified'); assert.equal(restored.proposal.verification.objectiveOutcomeAchieved, false);
  await openObjective(page); assert.match(await page.$eval('.objective-proposal', node => node.textContent), /interrupted.*unverified/is);
  assert.equal(await page.$$eval('.objective-proposal .proposal-actions button', nodes => nodes.length), 0);
  assert.deepEqual(errors, []);
});

test('diagnostic insufficient and failed paths stop without false success', async t => {
  const { page, errors } = await setup(t);
  const run = async (label, terminal) => {
    await openObjective(page); await ask(page, 'Prepare the next action');
    await page.waitForFunction(() => window.livingWorkspace.getState().objectiveWorkflows['harbor-objective-1'].proposal?.status === 'proposed');
    await page.click('.diagnostic-controls summary'); await page.click(`[aria-label="Diagnostic: ${label}"]`);
    await page.waitForFunction(expected => window.livingWorkspace.getState().objectiveWorkflows['harbor-objective-1'].proposal?.diagnostic.scenario === expected, {}, label.startsWith('Insufficient') ? 'insufficient' : 'failure');
    await clickAction(page, 'Approve proposal'); await page.waitForFunction(expected => {
      const proposal = window.livingWorkspace.getState().objectiveWorkflows['harbor-objective-1'].proposal;
      return proposal.execution.status === expected.execution && proposal.verification.status === expected.verification;
    }, {}, terminal);
    return workflow(page);
  };
  let current = await run('Insufficient-evidence path', { execution: 'completed', verification: 'verification_failed' });
  assert.equal(current.proposal.execution.attempts.length, 1); assert.equal(current.proposal.verification.qualificationRequirementSatisfied, false);
  assert.match(await page.$eval('.lifecycle-status', node => node.textContent), /additional evidence needed/i);
  await page.evaluate(() => localStorage.clear()); await page.reload(); await page.waitForFunction(() => window.livingWorkspace);
  current = await run('Execution-failure path', { execution: 'failed', verification: 'unverified' });
  assert.equal(current.proposal.execution.attempts.length, 1); assert.equal(current.proposal.verification.objectiveOutcomeAchieved, false);
  assert.match(await page.$eval('.lifecycle-status', node => node.textContent), /Execution failed.*review required/i);
  assert.deepEqual(errors, []);
});
