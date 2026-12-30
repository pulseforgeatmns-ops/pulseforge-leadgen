'use strict';
const test = require('node:test');
const assert = require('node:assert/strict');
const { crawlWebsite, CRAWL_PURPOSE } = require('../utils/websiteEnrichmentCrawl');
const reviewed = require('../config/anchorReviewedSourcePaths.json');
const purpose = CRAWL_PURPOSE.FACILITY_BUYER_EVIDENCE;

async function simulate(options = {}, domain = 'fcmotorsllc.com') {
  const calls = [];
  const result = await crawlWebsite(domain, async url => {
    calls.push(url);
    return { url, status: 200, text: '<html><a href="/team-facilities">Team</a></html>' };
  }, { purpose, anchorDeferredTenant: 10, maxRequests: 3, maxSuccessfulPages: 3, ...options });
  return { calls, result };
}

test('reviewed source paths stay on the first-party host within the normal crawl budget', async () => {
  for (const [domain, entries] of Object.entries(reviewed)) {
    assert.ok(entries.length > 0 && entries.length <= 2);
    const { calls, result } = await simulate({}, domain);
    assert.ok(result.fetchCounts.size <= 3);
    assert.equal(calls[0], 'https://' + domain + '/');
    for (const [index, entry] of entries.entries()) {
      assert.ok(entry.providers.length && entry.providers.every(x => ['parallel','exa'].includes(x)));
      assert.equal(calls[index + 1], 'https://' + domain + entry.path);
    }
  }
});
test('other tenants, purposes, and unreviewed hosts retain their original discovery order', async () => {
  for (const options of [{anchorDeferredTenant: 21}, {anchorDeferredTenant: undefined},
                          {purpose: CRAWL_PURPOSE.CONTACT_ENRICHMENT}]) {
    assert.equal((await simulate(options)).calls[1], 'https://fcmotorsllc.com/team-facilities');
  }
  assert.equal((await simulate({}, 'example.org')).calls[1], 'https://example.org/team-facilities');
});
test('no expansion of limits, no robots bypass, no unreviewed subdomains', async () => {
  assert.equal((await simulate({maxRequests: 1})).calls.length, 1);
  assert.equal((await simulate({maxSuccessfulPages: 1})).calls.length, 1);
  assert.ok(!(await simulate({robotsAllows: url => !url.endsWith('/ourstaff')})).calls.some(u=>u.endsWith('/ourstaff')));
  assert.equal((await simulate({}, 'sub.fcmotorsllc.com')).calls[1], 'https://sub.fcmotorsllc.com/team-facilities');
});
