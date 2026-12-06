'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const puppeteer = require('puppeteer');

const root = path.join(__dirname, '../..');
const MILAN_ID = 'c4d34d78-c8a8-4b52-87dc-d08c802d6c15';

function previewFixture(requestedOutcome = 'QUALIFIED') {
  return {
    mutable: false,
    intent: {
      tenantId: 10,
      actorUserId: 1,
      subjectReference: { kind: 'prospect_id', id: MILAN_ID },
      requestedOutcome,
    },
    resolution: { status: 'RESOLVED', matched: { entityId: MILAN_ID, label: 'Milan Test', prospectId: MILAN_ID } },
    preview: {
      previewId: 'preview-fixture-1',
      confirmationToken: 'confirm-token-fixture',
      requiresConfirmation: true,
      matched: { label: 'Milan Test', prospectId: MILAN_ID, source: 'website_walkthrough' },
      current: { lifecycle: 'LEAD' },
      proposed: {
        lifecycle: requestedOutcome,
        pathLabel: `LEAD → ${requestedOutcome}`,
        path: ['LEAD', requestedOutcome],
        steps: [
          { action: 'create_opportunity', provenance: { kind: 'DERIVED_FROM_CONFIRMED_OUTCOME' } },
          { action: 'advance_opportunity', from: 'lead', to: 'contacted', provenance: { kind: 'DERIVED_FROM_CONFIRMED_OUTCOME' } },
          { action: 'advance_opportunity', from: 'contacted', to: 'qualified', provenance: { kind: 'OPERATOR_REPORTED' } },
        ],
      },
      monetary: {
        quotedValue: { display: 'UNKNOWN', status: 'UNKNOWN' },
        bookedValue: { display: 'UNKNOWN', status: 'UNKNOWN' },
        completedValue: { display: 'UNKNOWN', status: 'UNKNOWN' },
        collectedRevenue: { display: 'UNKNOWN', status: 'UNKNOWN' },
      },
      attribution: { preserved: true, leadSource: 'google_ads' },
      summaryLines: ['Matched: Milan Test', 'Collected revenue: UNKNOWN'],
    },
    plan: { steps: [{ action: 'advance_opportunity' }] },
    authority: { role: 'admin' },
  };
}

function model() {
  return {
    meta: { tenantId: '10', generatedAt: '2026-12-06T12:00:00Z' },
    livingBrief: {
      clientId: 10,
      generatedAt: '2026-12-06T12:00:00Z',
      pipeline: { total: 3, new24h: 1, warm: 1, booked: 0 },
      approvals: { pending: 0 },
      googleAds: { available: false },
    },
  };
}

async function setup(t, { role = 'admin', width = 820, previewMode = 'resolved', confirmMode = 'ok' } = {}) {
  const browser = await puppeteer.launch({
    executablePath: process.env.CHROMIUM_PATH || undefined,
    headless: true,
    args: ['--no-sandbox', '--disable-dev-shm-usage'],
  });
  t.after(() => browser.close());
  const page = await browser.newPage();
  await page.setViewport({ width, height: 900 });
  const writes = [];
  let confirmCalls = 0;
  await page.setRequestInterception(true);
  page.on('request', async (request) => {
    const url = new URL(request.url());
    if (url.origin !== 'http://localhost') return request.abort();
    if (url.pathname.startsWith('/api/')) {
      let data = {};
      let status = 200;
      if (url.pathname === '/api/me') {
        data = { user: { name: 'Jacob', role, id: 1 }, active_client_id: 10, client: { display_name: 'Test workspace' } };
      } else if (url.pathname === '/api/clients') {
        data = { active_client_id: 10, clients: [{ id: 10, name: 'Test workspace' }] };
      } else if (url.pathname === '/api/v1/command-deck') {
        data = model();
      } else if (url.pathname === '/api/prospects') {
        data = [
          {
            id: MILAN_ID,
            first_name: 'Milan',
            last_name: 'Fixture',
            email: 'milan@example.test',
            phone: '603-555-0199',
            company_name: 'Milan Properties',
            status: 'warm',
            vertical: 'property',
            client_id: 10,
          },
          {
            id: '00000000-0000-4000-8000-000000000099',
            first_name: 'Other',
            last_name: 'Tenant',
            client_id: 11,
          },
        ];
      } else if (url.pathname === '/api/v1/outcomes/preview' && request.method() === 'POST') {
        if (previewMode === 'catalog_fail') {
          status = 503;
          data = { error: 'CATALOG_LOAD_FAILED', message: 'catalog down' };
        } else if (previewMode === 'not_found') {
          data = { mutable: false, resolution: { status: 'NOT_FOUND' }, preview: null };
        } else if (previewMode === 'ambiguous') {
          data = { mutable: false, resolution: { status: 'AMBIGUOUS', candidates: [{ label: 'A' }, { label: 'B' }] }, preview: null };
        } else {
          const body = JSON.parse(request.postData() || '{}');
          data = previewFixture(body.requestedOutcome || 'QUALIFIED');
        }
      } else if (url.pathname === '/api/v1/outcomes/confirm' && request.method() === 'POST') {
        confirmCalls += 1;
        if (confirmMode === 'fail') {
          status = 500;
          data = { error: 'confirm_failed' };
        } else if (confirmMode === 'replay' && confirmCalls > 1) {
          data = { status: 'confirmed', idempotentReplay: true, mutated: false, receipt: { receiptId: 'same-receipt' } };
        } else {
          data = {
            status: 'confirmed',
            idempotentReplay: false,
            mutated: true,
            receipt: { receiptId: 'receipt-1', requestedOutcome: 'QUALIFIED', lifecycle: { after: 'QUALIFIED' } },
          };
        }
      } else if (url.pathname === '/api/v1/max/workspace/open') {
        data = { sessionId: 'fixture', opening: { fullText: 'Hi' }, suggestions: [] };
      }
      if (request.method() !== 'GET') {
        writes.push({ path: url.pathname, body: JSON.parse(request.postData() || '{}') });
      }
      return request.respond({ status, contentType: 'application/json', body: JSON.stringify(data) });
    }
    const file = path.join(root, 'public', url.pathname === '/command-deck' ? 'command-deck.html' : url.pathname);
    if (!fs.existsSync(file) || !fs.statSync(file).isFile()) return request.respond({ status: 404, body: '' });
    const extension = path.extname(file);
    const type = extension === '.css' ? 'text/css' : extension === '.js' ? 'application/javascript' : 'text/html';
    return request.respond({ status: 200, contentType: type, body: fs.readFileSync(file) });
  });
  await page.goto('http://localhost/command-deck');
  await page.waitForSelector('.lc-brief-line');
  return { page, writes, getConfirmCalls: () => confirmCalls };
}

test('operator can open Record outcome, preview Milan UUID intent, and confirm once', async (t) => {
  const { page, writes, getConfirmCalls } = await setup(t);
  const lines = await page.$$eval('.lc-brief-line strong', (nodes) => nodes.map((n) => n.textContent));
  assert.ok(lines.includes('Record outcome'));
  await page.evaluate(() => document.dispatchEvent(new CustomEvent('pulseforge:record-outcome')));
  await page.waitForFunction(() => !document.getElementById('operatorOutcome').hidden);
  await page.click(`button[data-prospect-id="${MILAN_ID}"]`);
  await page.select('#ooOutcome', 'QUALIFIED');
  await page.waitForFunction(() => document.querySelector('.oo-money')?.hidden);
  await page.click('[data-oo-preview]');
  await page.waitForSelector('.oo-preview');
  const previewWrites = writes.filter((w) => w.path === '/api/v1/outcomes/preview');
  assert.equal(previewWrites.length, 1);
  assert.deepEqual(previewWrites[0].body.subjectReference, { kind: 'prospect_id', id: MILAN_ID });
  assert.equal(previewWrites[0].body.monetaryValues, undefined);
  assert.equal(writes.some((w) => w.path === '/api/v1/outcomes/confirm'), false);
  assert.match(await page.$eval('.oo-preview', (el) => el.textContent), /Google Ads/i);
  assert.match(await page.$eval('.oo-preview', (el) => el.textContent), /Derived intermediate states/i);
  assert.match(await page.$eval('.oo-preview', (el) => el.textContent), /Not independently observed/i);
  await page.click('[data-oo-confirm]');
  await page.waitForSelector('.oo-result');
  assert.equal(getConfirmCalls(), 1);
  assert.equal(writes.filter((w) => w.path === '/api/v1/outcomes/confirm').length, 1);
});

test('cancel preview and close panel perform no confirmation', async (t) => {
  const { page, writes } = await setup(t);
  await page.evaluate(() => window.PulseforgeOperatorOutcome.open());
  await page.waitForFunction(() => !document.getElementById('operatorOutcome').hidden);
  await page.click(`button[data-prospect-id="${MILAN_ID}"]`);
  await page.click('[data-oo-preview]');
  await page.waitForSelector('.oo-preview');
  await page.click('[data-oo-cancel-preview]');
  assert.equal(await page.$('.oo-preview'), null);
  await page.click('button[data-oo-close]');
  await page.waitForFunction(() => document.getElementById('operatorOutcome').hidden);
  assert.equal(writes.filter((w) => w.path === '/api/v1/outcomes/confirm').length, 0);
});

test('Enter key does not confirm; only explicit Confirm invokes the API once', async (t) => {
  const { page, writes, getConfirmCalls } = await setup(t);
  await page.evaluate(() => window.PulseforgeOperatorOutcome.open());
  await page.click(`button[data-prospect-id="${MILAN_ID}"]`);
  await page.click('[data-oo-preview]');
  await page.waitForSelector('[data-oo-confirm]');
  await page.focus('#ooNotes');
  await page.keyboard.press('Enter');
  assert.equal(getConfirmCalls(), 0);
  await page.click('[data-oo-confirm]');
  await page.waitForSelector('.oo-result');
  assert.equal(getConfirmCalls(), 1);
  assert.equal(writes.filter((w) => w.path === '/api/v1/outcomes/confirm').length, 1);
});

test('idempotent confirmation response copy is shown to the operator', async (t) => {
  const { page } = await setup(t, { confirmMode: 'replay' });
  await page.evaluate(() => window.PulseforgeOperatorOutcome.open());
  await page.click(`button[data-prospect-id="${MILAN_ID}"]`);
  await page.click('[data-oo-preview]');
  await page.waitForSelector('[data-oo-confirm]');
  await page.click('[data-oo-confirm]');
  await page.waitForSelector('.oo-result');
  await page.evaluate(() => window.PulseforgeOperatorOutcome.open());
  await page.waitForSelector(`button[data-prospect-id="${MILAN_ID}"]`);
  await page.click(`button[data-prospect-id="${MILAN_ID}"]`);
  await page.click('[data-oo-preview]');
  await page.waitForSelector('[data-oo-confirm]');
  await page.click('[data-oo-confirm]');
  await page.waitForFunction(() => /idempotent replay/i.test(document.body.textContent));
});

test('tablet viewport completes selection preview confirm flow', async (t) => {
  const { page, writes } = await setup(t, { width: 390 });
  await page.evaluate(() => window.PulseforgeOperatorOutcome.open());
  await page.waitForFunction(() => !document.getElementById('operatorOutcome').hidden);
  await page.click(`button[data-prospect-id="${MILAN_ID}"]`);
  await page.click('[data-oo-preview]');
  await page.waitForSelector('[data-oo-confirm]');
  await page.click('[data-oo-confirm]');
  await page.waitForSelector('.oo-result');
  assert.equal(writes.filter((w) => w.path === '/api/v1/outcomes/confirm').length, 1);
});

test('NOT_FOUND preview renders operator message', async (t) => {
  const { page } = await setup(t, { previewMode: 'not_found' });
  await page.evaluate(() => window.PulseforgeOperatorOutcome.open());
  await page.click(`button[data-prospect-id="${MILAN_ID}"]`);
  await page.click('[data-oo-preview]');
  await page.waitForFunction(() => /not found/i.test(document.getElementById('ooNotice').textContent));
});

test('AMBIGUOUS preview renders operator message', async (t) => {
  const { page } = await setup(t, { previewMode: 'ambiguous' });
  await page.evaluate(() => window.PulseforgeOperatorOutcome.open());
  await page.click(`button[data-prospect-id="${MILAN_ID}"]`);
  await page.click('[data-oo-preview]');
  await page.waitForFunction(() => /Ambiguous match/i.test(document.getElementById('ooNotice').textContent));
});

test('CATALOG_LOAD_FAILED is not shown as prospect not found', async (t) => {
  const { page } = await setup(t, { previewMode: 'catalog_fail' });
  await page.evaluate(() => window.PulseforgeOperatorOutcome.open());
  await page.click(`button[data-prospect-id="${MILAN_ID}"]`);
  await page.click('[data-oo-preview]');
  await page.waitForFunction(() => /catalog could not be loaded/i.test(document.getElementById('ooNotice').textContent));
  const notice = await page.$eval('#ooNotice', (el) => el.textContent);
  assert.doesNotMatch(notice, /Prospect not found in the outcome catalog/i);
});

test('viewer role does not see Record outcome brief entry', async (t) => {
  const { page } = await setup(t, { role: 'viewer' });
  const lines = await page.$$eval('.lc-brief-line strong', (nodes) => nodes.map((n) => n.textContent));
  assert.equal(lines.includes('Record outcome'), false);
});