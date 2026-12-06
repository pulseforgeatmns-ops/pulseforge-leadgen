'use strict';
const test = require('node:test');
const assert = require('node:assert/strict');
const puppeteer = require('puppeteer');
const { createServer } = require('./server.cjs');

async function setup(t, viewport) {
  const server = createServer(); await new Promise(resolve => server.listen(0, '127.0.0.1', resolve)); t.after(() => new Promise(resolve => server.close(resolve)));
  const browser = await puppeteer.launch({ executablePath: process.env.CHROMIUM_PATH || undefined, headless: true, args: ['--no-sandbox', '--disable-dev-shm-usage'] }); t.after(() => browser.close());
  const page = await browser.newPage(); await page.setViewport(viewport); const errors = []; page.on('pageerror', error => errors.push(error.message));
  await page.goto(`http://127.0.0.1:${server.address().port}`); await page.waitForFunction(() => window.livingWorkspace); return { page, errors };
}
async function northgate(page) {
  await page.click('[data-workspace-view="spatial"]'); await page.click('[data-lens="entities"]'); await page.type('#entity-search', 'bakery'); await page.waitForSelector('#entity-suggestions [role="option"]'); await page.click('#entity-suggestions [role="option"]');
  await page.waitForFunction(() => livingWorkspace.getState().selected === 'harbor-acquisition-1');
}
async function ask(page, text) {
  if (await page.$eval('#conversation', node => node.hidden)) await page.click('#max-orb');
  await page.click('#question'); await page.type('#question', text); await page.click('#ask button');
  await page.waitForFunction(value => [...document.querySelectorAll('.message.max p')].some(node => node.textContent.toLowerCase().includes(value)), {}, text.includes('Write') ? 'draft' : text.includes('Undo') ? 'restored' : 'updated');
}

for (const viewport of [{ width: 1180, height: 820 }, { width: 1024, height: 768 }, { width: 900, height: 700, hasTouch: true, isMobile: false }]) test(`V1.1 working cells · ${viewport.width}×${viewport.height}`, async t => {
  const { page, errors } = await setup(t, viewport); await northgate(page);
  await page.click('[data-workspace-view="explore"]');
  await page.click('.panel[data-tool-id="investigation"] [data-cell-section="evidence"]');
  assert.equal(await page.$eval('.panel[data-tool-id="investigation"] [data-cell-pane="evidence"]', node => node.hidden), false);
  assert.equal(await page.$$('.panel[data-tool-id="investigation"] .scorecard').then(nodes => nodes.length), 0);
  await ask(page, 'Write an email to Northgate Bakery'); await page.waitForSelector('.panel[data-tool-id="email"]:not([hidden])');
  assert.equal(await page.$eval('#field', node => node.hidden), true); assert.equal(await page.$eval('#conversation', node => node.hidden), false);
  assert.match(await page.$eval('.panel[data-tool-id="email"]', node => node.textContent), /Direct email not verified.*Needs information.*Sending is not available/is);
  const beforeResize = await page.$eval('.panel[data-tool-id="email"]', node => { const r=node.getBoundingClientRect(); return {x:r.x,width:r.width}; });
  const edge = await page.$eval('.panel[data-tool-id="email"] [data-resize-direction="w"]', node => { const r=node.getBoundingClientRect(); return {x:r.x+r.width/2,y:r.y+r.height/2}; });
  await page.mouse.move(edge.x,edge.y); await page.mouse.down(); await page.mouse.move(Math.max(1,edge.x-60),edge.y,{steps:4}); await page.mouse.up();
  const afterResize = await page.$eval('.panel[data-tool-id="email"]', node => { const r=node.getBoundingClientRect(); return {x:r.x,width:r.width}; }); assert.ok(afterResize.x < beforeResize.x && afterResize.width > beforeResize.width);
  await page.focus('.panel[data-tool-id="email"] .email-body textarea'); await page.keyboard.down('Control'); await page.keyboard.press('A'); await page.keyboard.up('Control'); await page.type('.panel[data-tool-id="email"] .email-body textarea', 'Operator opening.\n\nKeep this important sentence.'); await page.$eval('.panel[data-tool-id="email"] .email-body textarea', node => node.blur());
  await page.waitForFunction(() => livingWorkspace.getState().workingCells['email:harbor-acquisition-1'].body.includes('Operator opening'));
  await ask(page, 'Make the email longer please');
  assert.match(await page.$eval('.panel[data-tool-id="email"] .email-body textarea', node => node.value), /Operator opening[\s\S]*ordering experience/is); assert.equal(await page.$eval('#conversation', node => node.hidden), false);
  await ask(page, 'Undo that change');
  assert.equal(await page.$eval('.panel[data-tool-id="email"] .email-body textarea', node => node.value), 'Operator opening.\n\nKeep this important sentence.');
  const before = await page.evaluate(() => livingWorkspace.getState().workingCells['email:harbor-acquisition-1']);
  await page.click('#layout-lock'); const lockedGeometry=await page.$eval('.panel[data-tool-id="email"]',node=>{const r=node.getBoundingClientRect();return [r.x,r.y,r.width,r.height]});
  await page.$eval('.panel[data-tool-id="email"] [data-resize-direction="se"]',node=>node.dispatchEvent(new PointerEvent('pointerdown',{bubbles:true,pointerId:88,clientX:10,clientY:10,button:0}))); assert.deepEqual(await page.$eval('.panel[data-tool-id="email"]',node=>{const r=node.getBoundingClientRect();return [r.x,r.y,r.width,r.height]}),lockedGeometry);
  for (const mode of ['focus', 'spatial', 'explore']) await page.click(`[data-workspace-view="${mode}"]`);
  assert.equal(await page.evaluate(() => livingWorkspace.getState().workingCells['email:harbor-acquisition-1'].body), before.body);
  await page.reload(); await page.waitForFunction(() => livingWorkspace?.getState().workingCells['email:harbor-acquisition-1']);
  assert.equal(await page.evaluate(() => livingWorkspace.getState().workingCells['email:harbor-acquisition-1'].body), before.body);
  await page.select('#tenant', 'cedar'); assert.equal(await page.evaluate(() => Object.keys(livingWorkspace.getState().workingCells).length), 0);
  await page.select('#tenant', 'harbor'); assert.equal(await page.evaluate(() => livingWorkspace.getState().workingCells['email:harbor-acquisition-1'].body), before.body);
  assert.deepEqual(errors, []);
});
