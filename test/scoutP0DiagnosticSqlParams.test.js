'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const { buildEnrichmentEligibilitySql } = require('../utils/scoutEnrichmentEligibility');

test('scout P0 diagnostic: hold joins bind verticals at $2::text[]', () => {
  const src = fs.readFileSync(
    path.join(__dirname, '../scripts/scout-p0-research-resolution-diagnostic.cjs'),
    'utf8',
  );
  assert.match(src, /ticketJoinParams[\s\S]*\[clientId, VERTICALS, String\(clientId\)/);
  const eligibility = buildEnrichmentEligibilitySql({ alias: 'u.', verticals: '$2::text[]' });
  assert.match(eligibility, /vertical = ANY\(\$2::text\[\]\)/);
  assert.doesNotMatch(
    src,
    /JOIN scout_candidate_work w ON w\.tenant_id = \$2[\s\S]*ELIGIBILITY_SQL/,
    'tenant_id must not occupy $2 when ELIGIBILITY_SQL uses $2 for verticals',
  );
});