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
async function selectNorthgate(page) {
  await page.click('[data-workspace-view="spatial"]'); await page.click('[data-lens="entities"]'); await page.type('#entity-search', 'bakery'); await page.waitForSelector('#entity-suggestions [role="option"]'); await page.click('#entity-suggestions [role="option"]');
  await page.waitForFunction(() => window.livingWorkspace.getState().selected === 'harbor-acquisition-1');
}
async function ask(page, text) {
  if (await page.$eval('#conversation', node => node.hidden)) await page.click('#max-orb');
  await page.click('#question'); await page.type('#question', text); await page.click('#ask button');
  await page.waitForFunction(expected => [...document.querySelectorAll('.message.max p')].some(node => node.textContent.includes(expected)), {}, text.includes('decision-maker') ? 'Mara Venn' : text.includes('score change') ? 'weighted assessment increased' : 'opportunity potential');
}

test('desktop Northgate profile stays in one workspace and score changes only after verified evidence', async t => {
  const { page, url, errors } = await setup(t); await selectNorthgate(page);
  assert.equal(new URL(page.url()).pathname, '/');
  assert.equal(await page.$$eval('.panel', nodes => nodes.every(node => node.dataset.panelId.endsWith('harbor-acquisition-1'))), true);
  const details = await page.$eval('.panel[data-panel-id^="domain:"]', node => node.textContent);
  for (const phrase of ['Northgate Bakery', 'Max recommends', 'Fictional Bay', 'Independent bakery', 'Opportunity potential', '92.4', 'Contact intelligence', '15', 'Mara Venn', 'EmailMissing']) assert.match(details, new RegExp(phrase, 'i'));
  await page.click('[data-workspace-view="explore"]');
  await page.click('.score-details-open'); await page.waitForSelector('#score-dialog[open]');
  assert.match(await page.$eval('#score-dialog', node => node.textContent), /Weighted overall assessment: 83.1.*Inside the local service area.*Workspace fixture/is);
  await page.click('#score-dialog button[aria-label="Close score details"]');
  await ask(page, 'Why is this prospect promising?');
  assert.match(await page.$eval('.message.max:last-of-type', node => node.textContent), /92.4\/100 opportunity potential.*Contact intelligence is 15\/100.*not ready for outreach/is);
  await ask(page, 'What do we know about the decision-maker?');
  assert.match(await page.$eval('.message.max:last-of-type', node => node.textContent), /Mara Venn.*No direct email or phone is verified/i);

  await page.evaluate(() => [...document.querySelectorAll('.panel[data-panel-id^="domain:"] .record-row')].find(button => /Qualify the next local opportunity/.test(button.textContent)).click());
  await page.waitForFunction(() => window.livingWorkspace.getState().selected === 'harbor-objective-1');
  await page.click('#question'); await page.type('#question', 'Prepare the next action'); await page.click('#ask button');
  await page.waitForFunction(() => window.livingWorkspace.getState().objectiveWorkflows['harbor-objective-1'].proposal?.status === 'proposed');
  await page.evaluate(() => [...document.querySelectorAll('.proposal-actions button')].find(button => /Approve proposal/.test(button.textContent)).click());
  await page.waitForFunction(() => window.livingWorkspace.getState().objectiveWorkflows['harbor-objective-1'].proposal?.verification.status === 'verified');
  await page.evaluate(() => [...document.querySelectorAll('.panel[data-panel-id^="domain:"] .record-row')].find(button => /Northgate Bakery/.test(button.textContent)).click());
  await page.waitForFunction(() => window.livingWorkspace.getState().selected === 'harbor-acquisition-1');
  assert.match(await page.$eval('.panel[data-panel-id^="domain:"]', node => node.textContent), /96.9.*Opportunity potential.*85.*Contact intelligence.*Not ready for outreach.*Approved for this research only.*Mara Venn.*EmailMissing.*PhoneMissing/is);
  await page.click('[data-workspace-view="explore"]'); await page.click('.score-details-open'); await page.waitForSelector('#score-dialog[open]');
  assert.match(await page.$eval('#score-dialog', node => node.textContent), /\+12.4 since baseline evidence.*95.5/is);
  await page.click('#score-dialog button[aria-label="Close score details"]');
  await page.click('#question'); await page.type('#question', 'Why did this score change?'); await page.click('#ask button');
  await page.waitForFunction(() => [...document.querySelectorAll('.message.max p')].some(node => /increased 12.4 points/.test(node.textContent)));
  assert.match(await page.$eval('.message.max:last-of-type', node => node.textContent), /83.1 to 95.5.*Decision owner identified/i);
  assert.equal(new URL(page.url()).pathname, '/'); assert.deepEqual(errors, []);
});

test('tablet touch profile preserves locked composition, scrolling and coordinated panels', async t => {
  const { page, errors } = await setup(t, { width: 900, height: 700, hasTouch: true, isMobile: false });
  await page.tap('[data-workspace-view="spatial"]'); await page.tap('[data-lens="entities"]'); await page.tap('#entity-search'); await page.type('#entity-search', 'bakery'); await page.waitForSelector('#entity-suggestions [role="option"]'); await page.tap('#entity-suggestions [role="option"]');
  await page.waitForFunction(() => window.livingWorkspace.getState().selected === 'harbor-acquisition-1'); await page.tap('#layout-lock');
  const before = await page.evaluate(() => window.livingWorkspace.getState().panels.map(({ id, dock, x, y, width, height, follow }) => ({ id, dock, x, y, width, height, follow })));
  assert.equal(await page.evaluate(() => window.livingWorkspace.getState().workspaceView), 'focus');
  await page.tap('[data-workspace-view="explore"]');
  assert.equal(await page.evaluate(() => window.livingWorkspace.getState().workspaceView), 'explore');
  await page.click('.panel-tabs button[aria-label="Show domain:harbor-acquisition-1"]');
  const detailScroll = await page.$eval('.panel[data-panel-id^="domain:"] .panel-body', body => { body.scrollTop = 140; return body.scrollTop; });
  await page.click('.panel-tabs button[aria-label="Show investigation:harbor-acquisition-1"]');
  assert.equal(await page.$eval('.panel[data-panel-id^="investigation:"]', node => node.hidden), false);
  const investigationScroll = await page.$eval('.panel[data-panel-id^="investigation:"] .panel-body', body => { body.scrollTop = 110; return body.scrollTop; });
  assert.match(await page.$eval('.panel[data-panel-id^="investigation:"]', node => node.textContent), /Investigation working cell.*Findings.*Evidence.*Gaps.*History.*Nothing starts automatically/is);
  await page.click('#max-orb'); await page.type('#question', "What's holding us back?"); await page.click('#ask button');
  await page.waitForFunction(() => [...document.querySelectorAll('.message.max p')].some(node => /Direct email and phone remain missing|marketing decision-maker is not established/.test(node.textContent)));
  assert.deepEqual(await page.evaluate(() => window.livingWorkspace.getState().panels.map(({ id, dock, x, y, width, height, follow }) => ({ id, dock, x, y, width, height, follow }))), before);
  assert.equal(await page.$eval('.panel[data-panel-id^="domain:"] .panel-body', body => body.scrollTop), detailScroll);
  assert.equal(await page.$eval('.panel[data-panel-id^="investigation:"] .panel-body', body => body.scrollTop), investigationScroll);
  assert.equal((await page.evaluate(() => window.livingWorkspace.getState())).layoutLocked, true);
  assert.equal(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth), true); assert.deepEqual(errors, []);
});
