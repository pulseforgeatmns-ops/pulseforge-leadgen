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
  assert.match(reply.toLowerCase(), new RegExp(expected.toLowerCase().replace(/[.*+?^${}()|[\]\\]/g, '\\$&'))); return reply;
}
async function seedLegacy(page) {
  await page.evaluate(() => {
    localStorage.clear();
    localStorage.setItem('pulseforge.fixture.working-cells.v1.harbor', JSON.stringify({ 'email:harbor-acquisition-1': {
      id: 'email:harbor-acquisition-1', type: 'email', tenantId: 'harbor', context: { recordId: 'harbor-acquisition-1', objectiveId: 'harbor-objective-1' },
      status: 'draft', lifecycle: 'active', recipient: '', recipientStatus: 'missing', subject: 'A quick idea for Northgate Bakery',
      body: 'Hello Northgate Bakery team,\n\nExisting operator draft about ordering friction.\n\nExisting operator draft about ordering friction.\n\nBest,\nHarbor Works\n\nLegacy detail recovered from tablet.',
      revision: 5, dirty: true, createdAt: '2026-12-05T12:00:00Z', updatedAt: '2026-12-05T12:01:00Z', revisions: [] } }));
  });
  await page.reload(); await page.waitForFunction(() => window.livingWorkspace && livingWorkspace.getState().emailArtifacts['email-artifact:harbor-acquisition-1']);
}

for (const viewport of [{ width: 1440, height: 900 }, { width: 1180, height: 820 }, { width: 1024, height: 768 }, { width: 900, height: 700, hasTouch: true, isMobile: false }]) {
  test(`V1.2 governed email workflow · ${viewport.width}×${viewport.height}`, async t => {
    const { page, errors } = await setup(t, viewport); await northgate(page);
    await ask(page, 'Draft an email to the decision maker.', 'Mara Venn');
    assert.equal(await page.$eval('.email-greeting input', node => node.value), 'Hello Mara Venn,');
    await seedLegacy(page); await northgate(page);
    await ask(page, 'Draft an email to the decision maker.', 'Mara Venn');
    await page.waitForSelector('.panel[data-tool-id="email"] .email-message-canvas');
    let snapshot = await page.evaluate(() => {
      const s = livingWorkspace.getState(), a = s.emailArtifacts['email-artifact:harbor-acquisition-1'];
      return { a, contact: s.contacts['contact:northgate:mara-venn'], approvals: s.emailApprovals,
        stored: JSON.parse(localStorage.getItem('pulseforge.fixture.operations.v2.harbor')) };
    });
    assert.equal(snapshot.a.intendedRecipient.contactId, 'contact:northgate:mara-venn'); assert.equal(snapshot.contact.channels.email[0].verification, 'missing');
    assert.equal(await page.$eval('.email-readiness strong', node => node.textContent), 'Needs information');
    assert.match(await page.$eval('.email-body textarea', node => node.value), /Legacy detail recovered from tablet/);
    assert.deepEqual(snapshot.a.revisions.at(-1).content.bodyBlocks.map(block => block.text),
      ['Existing operator draft about ordering friction.', 'Legacy detail recovered from tablet.']);
    const migratedRevision = snapshot.a.revisions.at(-1).number;

    await page.reload(); await page.waitForFunction(() => window.livingWorkspace && livingWorkspace.getState().selected === 'harbor-acquisition-1');
    assert.equal(await page.$eval('.email-readiness strong', node => node.textContent), 'Needs information');
    await ask(page, 'Get this ready for me to review.', 'ready for your approval');
    assert.equal(await page.$eval('.email-readiness strong', node => node.textContent), 'Ready for approval');
    snapshot = await page.evaluate(() => { const s = livingWorkspace.getState(), a = s.emailArtifacts['email-artifact:harbor-acquisition-1']; return { a, contact: s.contacts['contact:northgate:mara-venn'], approvals: s.emailApprovals }; });
    assert.equal(snapshot.contact.channels.email[0].verification, 'fixture_verified'); assert.match(snapshot.contact.channels.email[0].value, /\.example$/);
    assert.equal(snapshot.a.revisions.at(-1).number, migratedRevision + 1); assert.deepEqual(snapshot.approvals, {});

    await ask(page, 'This looks good.', 'nothing has been approved yet'); assert.deepEqual(await page.evaluate(() => livingWorkspace.getState().emailApprovals), {});
    await ask(page, 'I approve this email.', 'approved revision');
    assert.equal(await page.$eval('.email-readiness strong', node => node.textContent), 'Approved');
    const approved = await page.evaluate(() => { const s = livingWorkspace.getState(), a = s.emailArtifacts['email-artifact:harbor-acquisition-1']; return { revision: a.revisions.at(-1).number, approvals: structuredClone(s.emailApprovals) }; });
    assert.equal(Object.keys(approved.approvals).length, 1);
    await page.reload(); await page.waitForFunction(() => window.livingWorkspace && livingWorkspace.getState().selected === 'harbor-acquisition-1');
    assert.equal(await page.$eval('.email-readiness strong', node => node.textContent), 'Approved');

    await ask(page, 'Make the email wider.', 'resized the email draft working cell');
    await ask(page, 'Put it beside the research.', 'placed the email beside the research');
    await ask(page, 'Show this email in Focus too.', 'now appears in');
    assert.equal(await page.evaluate(() => livingWorkspace.getState().emailArtifacts['email-artifact:harbor-acquisition-1'].revisions.at(-1).number), approved.revision);
    assert.equal(await page.$eval('.email-readiness strong', node => node.textContent), 'Approved');

    await ask(page, 'Make it warmer.', 'updated the current operator-edited draft');
    assert.equal(await page.$eval('.email-readiness strong', node => node.textContent), 'Ready for approval');
    snapshot = await page.evaluate(() => { const s = livingWorkspace.getState(), a = s.emailArtifacts['email-artifact:harbor-acquisition-1']; return { revision: a.revisions.at(-1).number,
      approvals: s.emailApprovals, operations: JSON.parse(localStorage.getItem('pulseforge.fixture.operations.v2.harbor')), messages: s.messages.length, maxOpen: s.maxOpen }; });
    assert.equal(snapshot.revision, approved.revision + 1); assert.equal(Object.keys(snapshot.approvals).length, 1); assert.equal(snapshot.operations.schemaVersion, 2);
    const messageCount = snapshot.messages;
    await page.reload(); await page.waitForFunction(() => window.livingWorkspace && livingWorkspace.getState().selected === 'harbor-acquisition-1');
    const final = await page.evaluate(() => { const s = livingWorkspace.getState(), a = s.emailArtifacts['email-artifact:harbor-acquisition-1']; return { revision: a.revisions.at(-1).number,
      approvalCount: Object.keys(s.emailApprovals).length, messages: s.messages.length, maxOpen: s.maxOpen, active: s.activeWorkingCellId,
      presence: s.panels.find(panel => panel.toolId === 'email')?.presence, body: a.revisions.at(-1).content.bodyBlocks.map(block => block.text).join('\n') }; });
    assert.equal(final.revision, snapshot.revision); assert.equal(final.approvalCount, 1); assert.ok(final.messages >= messageCount); assert.equal(final.maxOpen, true);
    assert.equal(final.active, 'email:harbor-acquisition-1'); assert.ok(final.presence.views.includes('focus')); assert.match(final.body, /Existing operator draft/);
    await ask(page, 'Make it warmer.', 'already warmer');
    await ask(page, 'Make the email longer.', 'updated the current operator-edited draft');
    await ask(page, 'Make the email longer.', 'already longer');
    const transformed = await page.evaluate(() => { const s = livingWorkspace.getState(), a = s.emailArtifacts['email-artifact:harbor-acquisition-1'];
      return { revision: a.revisions.at(-1).number, body: a.revisions.at(-1).content.bodyBlocks.map(block => block.text), approvalCount: Object.keys(s.emailApprovals).length }; });
    assert.equal(transformed.revision, final.revision + 1); assert.equal(transformed.approvalCount, 1);
    assert.equal(transformed.body.filter(block => /Existing operator draft about ordering friction/.test(block)).length, 1);
    assert.equal(transformed.body.filter(block => /A practical next step/.test(block)).length, 1);
    assert.deepEqual(errors, []);
  });
}
