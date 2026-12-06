'use strict';

const { describe, it } = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const {
  OUTCOME_CAPTURE_PROFILE,
  getOutcomeCaptureProfile,
  buildPreviewIntent,
  parseDollarToCents,
} = require('../public/shared/operator-outcome-intent.js');
const {
  extractDerivedIntermediateStates,
  monetaryPreviewRows,
  buildPreviewPresentation,
  formatAcquisitionContext,
} = require('../public/shared/operator-outcome-preview.js');

const root = path.join(__dirname, '..');
const uiJs = fs.readFileSync(path.join(root, 'public', 'shared', 'operator-outcome.js'), 'utf8');
const html = fs.readFileSync(path.join(root, 'public', 'command-deck.html'), 'utf8');
const MILAN_ID = 'c4d34d78-c8a8-4b52-87dc-d08c802d6c15';

describe('SPEC-OUTCOME-UI-002 structured capture + preview', () => {
  it('maps canonical outcomes to capture profiles aligned with backend taxonomy', () => {
    const keys = Object.keys(OUTCOME_CAPTURE_PROFILE);
    assert.deepEqual(keys.sort(), ['BOOKED', 'CANCELLED', 'COMPLETED', 'LOST', 'NURTURE', 'PAID', 'QUALIFIED', 'QUOTED'].sort());
    assert.equal(getOutcomeCaptureProfile('QUALIFIED').monetaryCentsKey, null);
    assert.equal(getOutcomeCaptureProfile('QUOTED').monetaryCentsKey, 'quotedValueCents');
    assert.equal(getOutcomeCaptureProfile('BOOKED').monetaryCentsKey, 'bookedValueCents');
    assert.equal(getOutcomeCaptureProfile('PAID').monetaryCentsKey, 'collectedRevenueCents');
    assert.equal(getOutcomeCaptureProfile('LOST').showOperatorStatement, true);
  });

  it('progressive disclosure hides monetary fields for QUALIFIED (Milan case)', () => {
    assert.match(uiJs, /updateOutcomeFieldVisibility/);
    assert.match(uiJs, /getOutcomeCaptureProfile/);
    assert.match(uiJs, /oo-money/);
    assert.match(uiJs, /profile\.monetaryCentsKey/);
    const qualified = getOutcomeCaptureProfile('QUALIFIED');
    assert.equal(qualified.monetaryCentsKey, null);
    const intent = buildPreviewIntent({
      prospectId: MILAN_ID,
      requestedOutcome: 'QUALIFIED',
      notes: 'walkthrough follow-up',
      monetaryDollars: { quotedValueCents: '500' },
    });
    assert.equal(intent.monetaryValues, undefined);
    assert.equal(intent.requestedOutcome, 'QUALIFIED');
  });

  it('unknown monetary input omits cents keys (not zero)', () => {
    assert.equal(parseDollarToCents(''), undefined);
    const intent = buildPreviewIntent({
      prospectId: MILAN_ID,
      requestedOutcome: 'BOOKED',
      monetaryDollars: { bookedValueCents: '' },
    });
    assert.equal(intent.monetaryValues, undefined);
  });

  it('entered monetary value maps to canonical cents field per outcome', () => {
    const quoted = buildPreviewIntent({
      prospectId: MILAN_ID,
      requestedOutcome: 'QUOTED',
      monetaryDollars: { quotedValueCents: '12.50' },
    });
    assert.equal(quoted.monetaryValues.quotedValueCents, 1250);
    const paid = buildPreviewIntent({
      prospectId: MILAN_ID,
      requestedOutcome: 'PAID',
      monetaryDollars: { collectedRevenueCents: '99' },
    });
    assert.equal(paid.monetaryValues.collectedRevenueCents, 9900);
  });

  it('structured loss reason uses operatorStatement, not notes parsing', () => {
    const intent = buildPreviewIntent({
      prospectId: MILAN_ID,
      requestedOutcome: 'LOST',
      notes: '$5000 booked next week',
      operatorStatement: 'Chose another vendor',
    });
    assert.equal(intent.operatorStatement, 'Chose another vendor');
    assert.equal(intent.notes, '$5000 booked next week');
    assert.equal(intent.monetaryValues, undefined);
  });

  it('preserved acquisition presentation for google_ads', () => {
    const acquisition = formatAcquisitionContext({
      attribution: { preserved: true, leadSource: 'google_ads' },
      matched: { source: 'website_walkthrough' },
    });
    assert.equal(acquisition.primary, 'Google Ads');
    assert.equal(acquisition.subtitle, 'Preserved from original lead');
    assert.equal(acquisition.preserved, true);
  });

  it('lists explicit derived intermediate states (zero and many)', () => {
    assert.deepEqual(extractDerivedIntermediateStates([]), []);
    const many = extractDerivedIntermediateStates([
      { action: 'advance_opportunity', from: 'lead', to: 'contacted', provenance: { kind: 'DERIVED_FROM_CONFIRMED_OUTCOME' } },
      { action: 'advance_opportunity', from: 'contacted', to: 'qualified', provenance: { kind: 'OPERATOR_REPORTED' } },
      { action: 'create_opportunity', provenance: { kind: 'DERIVED_FROM_CONFIRMED_OUTCOME' } },
    ]);
    assert.equal(many.length, 2);
    assert.match(many[0].label, /Lead → Contacted/i);
    assert.match(many[0].provenanceNote, /Not independently observed/i);
  });

  it('buildPreviewPresentation surfaces Milan QUALIFIED acceptance shape', () => {
    const session = {
      intent: { requestedOutcome: 'QUALIFIED', notes: 'optional context' },
      preview: {
        matched: { label: 'Milan', source: 'website_walkthrough' },
        current: { lifecycle: 'LEAD' },
        proposed: {
          lifecycle: 'QUALIFIED',
          pathLabel: 'LEAD → QUALIFIED',
          path: ['LEAD', 'QUALIFIED'],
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
      },
    };
    const view = buildPreviewPresentation(session);
    assert.equal(view.prospectLabel, 'Milan');
    assert.equal(view.acquisition.primary, 'Google Ads');
    assert.equal(view.lifecycle.requestedConfirmed, 'QUALIFIED');
    assert.equal(view.derivedIntermediateStates.length, 2);
    assert.equal(view.monetaryRows.length, 0);
  });

  it('commercial preview rows only for relevant outcomes', () => {
    assert.equal(monetaryPreviewRows('QUALIFIED', {}).length, 0);
    assert.equal(monetaryPreviewRows('QUOTED', {}).length, 1);
    assert.equal(monetaryPreviewRows('PAID', {}).length, 4);
  });

  it('preview handler cannot call confirm; confirm stays explicit', () => {
    assert.match(uiJs, /async function runPreview/);
    const previewBlock = uiJs.slice(uiJs.indexOf('async function runPreview'), uiJs.indexOf('async function runConfirm'));
    assert.doesNotMatch(previewBlock, /outcomes\/confirm/);
    assert.match(uiJs, /data-oo-confirm/);
    assert.match(uiJs, /Derived intermediate states/);
    assert.match(uiJs, /Leave blank if unknown/);
    assert.match(uiJs, /not parsed for quotes/i);
  });

  it('loads preview presentation script in Command Deck', () => {
    assert.match(html, /operator-outcome-preview\.js/);
    assert.match(uiJs, /OperatorOutcomePreview/);
    assert.match(uiJs, /buildPreviewPresentation/);
  });

  it('tablet styles remain for structured form controls', () => {
    const css = fs.readFileSync(path.join(root, 'public', 'shared', 'operator-outcome.css'), 'utf8');
    assert.match(css, /@media \(max-width: 760px\)/);
    assert.match(css, /oo-preview-section/);
  });
});