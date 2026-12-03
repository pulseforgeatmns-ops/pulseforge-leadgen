'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const {
  resolveDurablePageBlockReason,
  textSearchSucceeded,
} = require('../packages/capabilities/discovery/providers/PlacesProvider');
const { providerReceiptDiagnostic } = require('../services/outboundControlDiagnostics');

const cycleId = 'moc_10_1234567890abcdef';

test('resolveDurablePageBlockReason splits search vs enrichment vs denial', () => {
  const searchOk = [{ googleStatus: 'OK', httpStatus: 200 }];
  assert.ok(textSearchSucceeded(searchOk));
  assert.equal(resolveDurablePageBlockReason({ googleStatus: 'INVALID_REQUEST' }, { searchSucceeded: true, candidatesBuilt: 0 }),
    'continuation_token_invalid');
  assert.equal(resolveDurablePageBlockReason({ googleStatus: 'REQUEST_DENIED' }, { searchSucceeded: true, candidatesBuilt: 9 }),
    'page_provider_denied');
  assert.equal(resolveDurablePageBlockReason({ code: 'google_places_details_failed' }, { searchSucceeded: true, candidatesBuilt: 9 }),
    null);
  assert.equal(resolveDurablePageBlockReason({ code: 'google_places_details_failed' }, { searchSucceeded: true, candidatesBuilt: 0 }),
    'page_enrichment_failed');
  assert.equal(resolveDurablePageBlockReason({ code: 'google_places_fetch_failed' }, { searchSucceeded: false, candidatesBuilt: 0 }),
    'page_provider_failure');
});

test('provider receipt preserves page continuity and bounded detail error codes', () => {
  const discovery = {
    kind: 'investigated',
    result: {
      status: 'partial',
      payload: {
        providerExecution: [{
          providerId: 'google_maps',
          status: 'completed',
          execution: {
            executed: true,
            errors: [{ code: 'google_places_details_failed', partialEnrichment: true }],
            pageContinuity: {
              failureStage: 'place_details_partial',
              errorCode: 'google_places_details_failed',
              durableBlockedReason: null,
              searchSucceeded: true,
              candidatesStaged: 9,
              candidatesDiscardedDueToError: 0,
              partialEnrichment: true,
            },
            queries: [{ googleStatus: 'OK', httpStatus: 200, resultCount: 20 }],
          },
        }],
      },
    },
  };
  const receipt = providerReceiptDiagnostic('10', cycleId, discovery);
  assert.equal(receipt.pageContinuity.failureStage, 'place_details_partial');
  assert.equal(receipt.pageContinuity.errorCode, 'google_places_details_failed');
  assert.equal(receipt.pageContinuity.candidatesStaged, 9);
  assert.equal(receipt.pageContinuity.searchSucceeded, true);
  assert.equal(receipt.providers[0].errors[0].code, 'google_places_details_failed');
  assert.equal(receipt.providers[0].errors[0].partialEnrichment, true);
});