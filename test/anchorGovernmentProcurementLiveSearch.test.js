'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');

test('live procurement search parses serp results without network', async () => {
  const { discoverLiveProcurement } = require('../services/anchorGovernmentProcurementLiveSearch');
  const searchFn = async () => ({
    organicResults: [{
      title: 'Manchester School District Custodial Services RFP',
      link: 'https://www.mansd.org/bids/custodial-2026',
      snippet: 'Janitorial services solicitation in Manchester New Hampshire',
    }, {
      title: 'Expired janitorial contract',
      link: 'https://example.test/expired',
      snippet: 'awarded custodial services',
    }],
    error: null,
  });
  const { candidates, coverage } = await discoverLiveProcurement({ tenantId: '10' }, { searchFn, maxQueries: 1 });
  // A snippet is never evidence: no candidate without a verified official page.
  assert.equal(candidates.length, 0);
  assert.equal(coverage.queries.length, 1);
  assert.equal(coverage.verification.rejectedByReason.authority_allowlist_not_approved, 1);
  assert.equal(coverage.verification.rejectedByReason.snippet_awarded, 1);
});

test('procurement adapter live mode delegates to live search when enabled', async (t) => {
  const prev = process.env.ANCHOR_PROCUREMENT_LIVE_SEARCH;
  process.env.ANCHOR_PROCUREMENT_LIVE_SEARCH = 'true';
  t.after(() => {
    if (prev === undefined) delete process.env.ANCHOR_PROCUREMENT_LIVE_SEARCH;
    else process.env.ANCHOR_PROCUREMENT_LIVE_SEARCH = prev;
  });
  const { createGovernmentProcurementAdapter } = require('../services/anchorGovernmentProcurementDiscovery');
  const adapter = createGovernmentProcurementAdapter({
    discover: async () => [{ name: 'Live Stub', primaryTriggerCategory: 'active_purchasing_or_renewal', triggerEvidence: { opportunityStatus: 'open', evidenceUrl: 'https://x.test', evidenceSummary: 'x' } }],
  });
  const out = await adapter.discover({ tenantId: '10' });
  assert.equal(out.candidates.length, 1);
});