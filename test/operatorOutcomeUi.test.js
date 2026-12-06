'use strict';

const { describe, it } = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const {
  buildPreviewIntent,
  filterProspects,
  parseDollarToCents,
  OPERATOR_OUTCOMES,
} = require('../public/shared/operator-outcome-intent.js');

const root = path.join(__dirname, '..');
const html = fs.readFileSync(path.join(root, 'public', 'command-deck.html'), 'utf8');
const uiJs = fs.readFileSync(path.join(root, 'public', 'shared', 'operator-outcome.js'), 'utf8');
const livingJs = fs.readFileSync(path.join(root, 'public', 'command-deck', 'living-command.js'), 'utf8');
const deckJs = fs.readFileSync(path.join(root, 'public', 'command-deck', 'command-deck.js'), 'utf8');

const MILAN_ID = 'c4d34d78-c8a8-4b52-87dc-d08c802d6c15';

describe('SPEC-OUTCOME-UI-001 Command Deck bridge contracts', () => {
  it('exposes Record outcome entry in Command Deck shell for operators', () => {
    assert.match(html, /operator-outcome\.js/);
    assert.match(html, /operator-outcome-intent\.js/);
    assert.match(livingJs, /Record outcome/);
    assert.match(livingJs, /pulseforge:record-outcome/);
    assert.match(livingJs, /\['admin', 'manager'\]/);
  });

  it('builds exact prospect_id subjectReference from selected UUID', () => {
    const intent = buildPreviewIntent({
      prospectId: MILAN_ID,
      requestedOutcome: 'BOOKED',
      monetaryDollars: { bookedValueCents: '450' },
    });
    assert.deepEqual(intent.subjectReference, { kind: 'prospect_id', id: MILAN_ID });
    assert.equal(intent.requestedOutcome, 'BOOKED');
    assert.equal(intent.monetaryValues.bookedValueCents, 45000);
  });

  it('tenant-scopes prospect filtering and blocks cross-tenant rows', () => {
    const rows = filterProspects([
      { id: 'a', first_name: 'Ada', client_id: 10 },
      { id: 'b', first_name: 'Bob', client_id: 11 },
    ], '', 10);
    assert.deepEqual(rows.map((r) => r.id), ['a']);
  });

  it('preview UI calls only /api/v1/outcomes/preview and never confirm from preview handler', () => {
    assert.match(uiJs, /\/api\/v1\/outcomes\/preview/);
    assert.match(uiJs, /\/api\/v1\/outcomes\/confirm/);
    const previewBlock = uiJs.slice(uiJs.indexOf('async function runPreview'), uiJs.indexOf('async function runConfirm'));
    assert.doesNotMatch(previewBlock, /outcomes\/confirm/);
    assert.match(previewBlock, /outcomes\/preview/);
  });

  it('confirm is explicit button handler only', () => {
    assert.match(uiJs, /data-oo-confirm/);
    assert.match(uiJs, /runConfirm/);
    assert.match(uiJs, /Enter.*preventDefault/s);
    assert.match(uiJs, /form\.addEventListener\('submit', \(event\) => event\.preventDefault\(\)\)/);
  });

  it('renders preview resolution, lifecycle, attribution, and unknown money', () => {
    assert.match(uiJs, /renderPreviewPanel/);
    assert.match(uiJs, /Acquisition/);
    assert.match(uiJs, /oo-unknown/);
    assert.match(uiJs, /Operator reported/);
    assert.match(uiJs, /DERIVED_FROM_CONFIRMED_OUTCOME/);
    assert.match(uiJs, /Derived intermediate states/);
  });

  it('maps unknown monetary input to omission, not zero', () => {
    assert.equal(parseDollarToCents(''), undefined);
    assert.equal(parseDollarToCents(null), undefined);
    const intent = buildPreviewIntent({
      prospectId: MILAN_ID,
      requestedOutcome: 'PAID',
      monetaryDollars: { collectedRevenueCents: '' },
    });
    assert.equal(intent.monetaryValues, undefined);
    assert.equal(parseDollarToCents('0'), 0);
  });

  it('surfaces NOT_FOUND, AMBIGUOUS, and catalog failures distinctly', () => {
    assert.match(uiJs, /NOT_FOUND/);
    assert.match(uiJs, /AMBIGUOUS/);
    assert.match(uiJs, /CATALOG_LOAD_FAILED/);
    assert.match(uiJs, /not a missing prospect/i);
  });

  it('handles 401 and 403 explicitly', () => {
    assert.match(uiJs, /status === 401/);
    assert.match(uiJs, /status === 403/);
  });

  it('idempotent confirmation copy is rendered', () => {
    assert.match(uiJs, /idempotentReplay/);
  });

  it('tablet-friendly layout styles are present', () => {
    const css = fs.readFileSync(path.join(root, 'public', 'shared', 'operator-outcome.css'), 'utf8');
    assert.match(css, /@media \(max-width: 760px\)/);
    assert.match(css, /min-height: 44px/);
  });

  it('Milan-shaped website_walkthrough fixture uses canonical UUID in intent builder', () => {
    const intent = buildPreviewIntent({
      prospectId: MILAN_ID,
      requestedOutcome: 'QUALIFIED',
      notes: 'fixture acceptance',
    });
    assert.equal(intent.subjectReference.id, MILAN_ID);
    assert.equal(intent.requestedOutcome, 'QUALIFIED');
    assert.ok(OPERATOR_OUTCOMES.includes('QUALIFIED'));
  });

  it('does not alter core command-deck Max integration', () => {
    assert.doesNotMatch(deckJs, /operator-outcome/);
    assert.match(deckJs, /loadDeck/);
  });

  it('close and cancel clear preview without confirm', () => {
    assert.match(uiJs, /function close\(\)/);
    assert.match(uiJs, /Cancel preview/);
    assert.doesNotMatch(uiJs, /close\(\)[\s\S]{0,120}outcomes\/confirm/s);
  });
});