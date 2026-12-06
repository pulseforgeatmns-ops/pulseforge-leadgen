'use strict';
const test = require('node:test');
const assert = require('node:assert/strict');
const puppeteer = require('puppeteer');
const { createServer } = require('./server.cjs');

async function setup(t, viewport) {
  const server = createServer(); await new Promise(resolve => server.listen(0, '127.0.0.1', resolve));
  const browser = await puppeteer.launch({ executablePath: process.env.CHROMIUM_PATH || undefined, headless: true, args: ['--no-sandbox', '--disable-dev-shm-usage'] });
  t.after(async () => { await browser.close(); server.closeAllConnections?.(); await new Promise(resolve => server.close(resolve)); });
  const page = await browser.newPage(); page.setDefaultTimeout(12000); await page.setViewport(viewport);
  const errors = []; page.on('pageerror', error => errors.push(error.message));
  await page.goto(`http://127.0.0.1:${server.address().port}`); await page.waitForFunction(() => window.livingWorkspace); return { page, errors };
}
async function northgate(page) {
  await page.click('[data-workspace-view="spatial"]'); await page.click('[data-lens="entities"]'); await page.type('#entity-search', 'bakery');
  await page.waitForSelector('#entity-suggestions [role="option"]'); await page.click('#entity-suggestions [role="option"]');
  await page.waitForFunction(() => livingWorkspace.getState().selected === 'harbor-acquisition-1');
}
async function ask(page, text, expected) {
  if (await page.$eval('#conversation', node => node.hidden)) await page.click('#max-orb');
  const count = await page.$$('.message.max p').then(nodes => nodes.length);
  await page.$eval('#question', (node, value) => { node.value = value; node.dispatchEvent(new Event('input', { bubbles: true })); }, text); await page.click('#ask button');
  await page.waitForFunction(value => document.querySelectorAll('.message.max p').length > value, {}, count);
  const reply = await page.$$eval('.message.max p', nodes => nodes.at(-1)?.textContent || '');
  const pattern = new RegExp(expected.toLowerCase().replace(/[.*+?^${}()|[\]\\]/g, '\\$&'));
  if (!pattern.test(reply.toLowerCase())) {
    const user = await page.$$eval('.message.human p', nodes => nodes.at(-1)?.textContent || '');
    const context = await page.evaluate(() => ({ selected: livingWorkspace.getState().selected, view: livingWorkspace.getState().workspaceView }));
    assert.fail(JSON.stringify({ expected, reply, user, context }));
  }
}
const geometry = page => page.$eval('.panel[data-tool-id="email"]', node => { const r = node.getBoundingClientRect(); return { x: r.x, y: r.y, width: r.width, height: r.height }; });
async function dragResize(page, dx, dy) {
  const point = await page.$eval('.panel[data-tool-id="email"] .resize', node => { const r = node.getBoundingClientRect(); return { x: r.x + r.width / 2, y: r.y + r.height / 2 }; });
  await page.mouse.move(point.x, point.y); await page.mouse.down(); await page.mouse.move(point.x + dx, point.y + dy, { steps: 5 }); await page.mouse.up();
}

for (const viewport of [{ width: 1180, height: 820 }, { width: 1024, height: 768 }, { width: 900, height: 700, hasTouch: true, isMobile: false }]) {
  test(`V1.1.3 Max agency and view presence · ${viewport.width}×${viewport.height}`, async t => {
    const { page, errors } = await setup(t, viewport); await northgate(page);
    await ask(page, 'Write an email to Northgate Bakery', 'fictional email draft');
    assert.equal(await page.$eval('#conversation', node => node.hidden), false);
    await page.click('#close-max');
    await page.waitForSelector('.panel[data-tool-id="email"]:not([hidden])');
    assert.deepEqual(await page.evaluate(() => livingWorkspace.getState().panels.find(p => p.toolId === 'email').presence), { mode: 'views', views: ['explore'] });
    await dragResize(page, 75, 30); const exploreGeometry = await geometry(page);
    await page.click('[data-workspace-view="focus"]'); assert.equal(await page.$eval('.panel[data-tool-id="email"]', node => node.hidden), true);
    await page.click('[data-workspace-view="explore"]'); assert.deepEqual(await geometry(page), exploreGeometry);

    await page.click('.panel[data-tool-id="email"] .panel-menu-button');
    assert.deepEqual(await page.$$eval('#panel-menu > details > summary', nodes => nodes.map(node => node.textContent.split('·')[0].trim())), ['Placement', 'Size', 'View presence']);
    assert.equal(await page.$eval('#panel-menu [data-action="dock-left"]', node => node.closest('details').open), false);
    await page.click('#panel-menu [data-action="presence"]'); await page.click('#panel-menu [data-action="presence-focus"]');
    await page.click('[data-workspace-view="focus"]'); assert.equal(await page.$eval('.panel[data-tool-id="email"]', node => node.hidden), false);
    await dragResize(page, -55, -25); const focusGeometry = await geometry(page);
    await page.click('[data-workspace-view="explore"]'); assert.deepEqual(await geometry(page), exploreGeometry);
    await page.click('[data-workspace-view="focus"]'); assert.deepEqual(await geometry(page), focusGeometry);

    const beforeEdit = await page.evaluate(() => ({ cell: structuredClone(livingWorkspace.getState().workingCells['email:harbor-acquisition-1']), panel: structuredClone(livingWorkspace.getState().panels.find(p => p.toolId === 'email')) }));
    await ask(page, 'please lengthen the northgate email draft', 'updated the current operator-edited draft');
    assert.equal(await page.$eval('#conversation', node => node.hidden), false);
    const afterEdit = await page.evaluate(() => ({ cell: livingWorkspace.getState().workingCells['email:harbor-acquisition-1'], panel: livingWorkspace.getState().panels.find(p => p.toolId === 'email') }));
    assert.equal(afterEdit.cell.revision, beforeEdit.cell.revision + 1); assert.deepEqual(afterEdit.panel, beforeEdit.panel);
    const content = afterEdit.cell.body, revision = afterEdit.cell.revision, width = afterEdit.panel.width;
    await ask(page, 'make the email bigger', 'resized the email draft working cell');
    assert.equal(await page.$eval('#conversation', node => node.hidden), false);
    assert.ok(await page.evaluate(value => livingWorkspace.getState().panels.find(p => p.toolId === 'email').width > value, width));
    assert.deepEqual(await page.evaluate(() => { const cell = livingWorkspace.getState().workingCells['email:harbor-acquisition-1']; return [cell.body, cell.revision]; }), [content, revision]);

    await page.click('#close-max');
    await page.click('#layout-lock'); const locked = await page.evaluate(() => structuredClone(livingWorkspace.getState().panels.find(p => p.toolId === 'email')));
    await ask(page, 'make the email bigger', 'layout is locked'); assert.deepEqual(await page.evaluate(() => livingWorkspace.getState().panels.find(p => p.toolId === 'email')), locked);
    await ask(page, 'add a little more detail to the email', 'already longer');
    assert.equal(await page.evaluate(value => livingWorkspace.getState().workingCells['email:harbor-acquisition-1'].revision, revision), revision);
    assert.deepEqual(errors, []);
  });
}

test('V1.1.3.2 continuous tablet conversation keeps the email target across intent families', async t => {
  const { page, errors } = await setup(t, { width: 900, height: 700, hasTouch: true, isMobile: false }); await northgate(page);
  await ask(page, 'Write an email to Northgate Bakery', 'fictional email draft');
  const read = () => page.evaluate(() => {
    const state = livingWorkspace.getState(), cell = state.workingCells['email:harbor-acquisition-1'];
    const email = state.panels.find(p => p.id === 'email:harbor-acquisition-1');
    const research = state.panels.find(p => p.id === 'investigation:harbor-acquisition-1');
    return { cell, email, research, active: state.activeWorkingCellId };
  });
  const initial = await read();
  await ask(page, 'please lengthen the northgate email', 'updated the current operator-edited draft');
  let state = await read();
  assert.equal(state.cell.revision, initial.cell.revision + 1); assert.match(state.cell.body, /practical next step/i);
  assert.match(state.cell.body, /Best,\nHarbor Works$/); assert.equal(state.active, state.email.id);
  await ask(page, 'make it warmer', 'updated the current operator-edited draft');
  state = await read(); const afterWarm = structuredClone(state.cell);
  assert.equal(state.cell.revision, initial.cell.revision + 2); assert.match(state.cell.body, /^Hi Northgate Bakery team,/);
  assert.match(state.cell.body, /Best,\nHarbor Works$/);
  const beforeWide = structuredClone(state.email);
  await ask(page, 'make it wider', 'resized the email draft working cell');
  state = await read(); assert.ok(state.email.width > beforeWide.width); assert.equal(state.email.height, beforeWide.height);
  assert.deepEqual(state.cell, afterWarm); assert.equal(state.active, state.email.id);
  await ask(page, 'put it beside research', 'placed the email beside the research');
  state = await read(); assert.equal(state.email.dock, 'right'); assert.equal(state.research.dock, 'left');
  assert.deepEqual(state.cell, afterWarm); assert.equal(state.active, state.email.id);
  await ask(page, 'make it warmer', 'already warmer');
  state = await read(); assert.equal(state.cell.revision, afterWarm.revision); assert.equal(state.active, state.email.id);
  assert.equal(await page.$eval('#conversation', node => node.hidden), false); assert.deepEqual(errors, []);
});

test('V1.1.3.2 tablet recovers a persisted malformed draft in the rendered editor', async t => {
  const { page, errors } = await setup(t, { width: 900, height: 700, hasTouch: true, isMobile: false }); await northgate(page);
  const malformed = `Hello Northgate Bakery team,\n\nOriginal operator paragraph.\n\nBest,\nHarbor Works\n\nPreviously generated detail.\n\nOperator-authored follow-up.`;
  await page.evaluate(value => {
    localStorage.removeItem('pulseforge.fixture.operations.v2.harbor');
    localStorage.setItem('pulseforge.fixture.working-cells.v1.harbor', JSON.stringify({ 'email:harbor-acquisition-1': { id: 'email:harbor-acquisition-1', type: 'email', tenantId: 'harbor', context: { recordId: 'harbor-acquisition-1', objectiveId: 'harbor-objective-1' }, status: 'draft', lifecycle: 'active', recipient: '', recipientStatus: 'missing', subject: 'A quick idea for Northgate Bakery', body: value, revision: 7, dirty: true, createdAt: '2026-12-05T12:00:00Z', updatedAt: '2026-12-05T12:01:00Z', revisions: [] } }));
  }, malformed);
  await page.reload(); await page.waitForFunction(() => window.livingWorkspace && livingWorkspace.getState().workingCells['email:harbor-acquisition-1']);
  await page.waitForSelector('.panel[data-tool-id="email"] .email-body textarea');
  const editedRevision = await page.evaluate(() => livingWorkspace.getState().workingCells['email:harbor-acquisition-1'].revision);
  assert.match(await page.evaluate(() => livingWorkspace.getState().workingCells['email:harbor-acquisition-1'].body), /Operator-authored follow-up\.\n\nBest,\nHarbor Works$/);

  await ask(page, 'lengthen the northgate email', 'updated the current operator-edited draft');
  let rendered = await page.evaluate(() => livingWorkspace.getState().workingCells['email:harbor-acquisition-1'].body);
  let revision = await page.evaluate(() => livingWorkspace.getState().workingCells['email:harbor-acquisition-1'].revision);
  assert.equal(revision, editedRevision + 1);
  for (const text of ['Original operator paragraph.', 'Previously generated detail.', 'Operator-authored follow-up.', 'A practical next step']) assert.match(rendered, new RegExp(text.replace(/[.*+?^${}()|[\]\\]/g, '\\$&'), 'i'));
  assert.equal(rendered.match(/Best,\nHarbor Works/g)?.length, 1); assert.match(rendered, /Best,\nHarbor Works$/);
  assert.doesNotMatch(rendered.split('Best,\nHarbor Works')[1], /\S/);

  await ask(page, 'make it warmer', 'updated the current operator-edited draft');
  rendered = await page.evaluate(() => livingWorkspace.getState().workingCells['email:harbor-acquisition-1'].body);
  assert.equal(await page.evaluate(() => livingWorkspace.getState().workingCells['email:harbor-acquisition-1'].revision), revision + 1);
  assert.match(rendered, /^Hi Northgate Bakery team,/); assert.equal(rendered.match(/Best,\nHarbor Works/g)?.length, 1); assert.match(rendered, /Best,\nHarbor Works$/);
  await page.reload(); await page.waitForFunction(() => window.livingWorkspace && livingWorkspace.getState().workingCells['email:harbor-acquisition-1']);
  await page.waitForSelector('.panel[data-tool-id="email"] .email-body textarea');
  assert.equal(await page.evaluate(() => livingWorkspace.getState().workingCells['email:harbor-acquisition-1'].body), rendered);
  assert.deepEqual(errors, []);
});
