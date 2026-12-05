'use strict';
const test = require('node:test');
const assert = require('node:assert/strict');
const puppeteer = require('puppeteer');
const { createServer } = require('./server.cjs');

async function setup(t, viewport) {
  const server = createServer(); await new Promise(resolve => server.listen(0, '127.0.0.1', resolve));
  const browser = await puppeteer.launch({ executablePath: process.env.CHROMIUM_PATH || undefined, headless: true, args: ['--no-sandbox', '--disable-dev-shm-usage'] });
  t.after(async () => { await browser.close(); server.closeAllConnections?.(); await new Promise(resolve => server.close(resolve)); });
  const page = await browser.newPage(); page.setDefaultTimeout(5000); await page.setViewport(viewport);
  const errors = []; page.on('pageerror', error => errors.push(error.message));
  await page.goto(`http://127.0.0.1:${server.address().port}`); await page.waitForFunction(() => window.livingWorkspace);
  return { page, errors };
}
async function northgate(page) {
  await page.click('[data-workspace-view="spatial"]'); await page.click('[data-lens="entities"]');
  await page.type('#entity-search', 'bakery'); await page.waitForSelector('#entity-suggestions [role="option"]');
  await page.click('#entity-suggestions [role="option"]'); await page.waitForFunction(() => livingWorkspace.getState().selected === 'harbor-acquisition-1');
}
const geometry = (page, selector) => page.$eval(selector, node => { const r = node.getBoundingClientRect(); return { x: r.x, y: r.y, width: r.width, height: r.height }; });
async function drag(page, selector, dx, dy) {
  const point = await page.$eval(selector, node => { const r = node.getBoundingClientRect(); return { x: r.x + r.width / 2, y: r.y + r.height / 2 }; });
  await page.mouse.move(point.x, point.y); await page.mouse.down(); await page.mouse.move(point.x + dx, point.y + dy, { steps: 6 }); await page.mouse.up();
}

for (const viewport of [{ width: 1440, height: 900 }, { width: 1180, height: 820 }, { width: 1024, height: 768 }, { width: 900, height: 700, hasTouch: true, isMobile: false }]) {
  test(`V1.1.2 operator-owned Focus geometry · ${viewport.width}×${viewport.height}`, async t => {
    const { page, errors } = await setup(t, viewport); await northgate(page);
    const panel = '.panel[data-tool-id="domain"]';
    const initial = await geometry(page, panel);
    await drag(page, `${panel} .resize`, -Math.round(initial.width * .37), -35);
    const focus = await geometry(page, panel);
    assert.ok(focus.width > 300 && focus.width < initial.width * .75, `keeps arbitrary width ${focus.width}`);
    assert.equal(await page.evaluate(() => livingWorkspace.getState().viewLayouts.focus.customized), true);
    await drag(page, `${panel} .grip`, 45, 32); const moved = await geometry(page, panel);
    assert.ok(moved.x > focus.x + 30 && moved.y > focus.y + 20);

    await page.click('[data-workspace-view="explore"]');
    const exploreBefore = await geometry(page, panel);
    await drag(page, `${panel} .resize`, -91, -17); const explore = await geometry(page, panel);
    assert.ok(Math.abs(explore.width - exploreBefore.width) > 35);
    await page.click('[data-workspace-view="focus"]'); const restoredFocus = await geometry(page, panel);
    assert.ok(Math.abs(restoredFocus.x - moved.x) < 3 && Math.abs(restoredFocus.width - moved.width) < 3);
    await page.click('[data-workspace-view="explore"]'); const restoredExplore = await geometry(page, panel);
    assert.ok(Math.abs(restoredExplore.x - explore.x) < 3 && Math.abs(restoredExplore.width - explore.width) < 3);

    await page.reload(); await page.waitForFunction(() => livingWorkspace?.getState().selected === 'harbor-acquisition-1');
    const reloaded = await geometry(page, panel); assert.ok(Math.abs(reloaded.x - explore.x) < 3 && Math.abs(reloaded.width - explore.width) < 3);
    await page.click('#layout-lock'); const locked = await geometry(page, panel);
    await drag(page, `${panel} .resize`, -80, -60); assert.deepEqual(await geometry(page, panel), locked);
    page.once('dialog', dialog => dialog.accept()); await page.click('#layout-lock'); assert.deepEqual(await geometry(page, panel), locked);

    await page.click('#layout-menu summary'); await page.click('#reset-composition'); await page.waitForFunction(() => livingWorkspace.getState().viewLayouts.explore?.customized === false);
    assert.notDeepEqual(await geometry(page, panel), locked);
    assert.deepEqual(errors, []);
  });
}
