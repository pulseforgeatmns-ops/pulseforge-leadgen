#!/usr/bin/env node
'use strict';
/**
 * Read-only blast-radius report: blocked page_provider_failure pages vs OK text_search.
 * Usage: node scripts/readOnlyFalsePageProviderFailureBlastRadius.js
 */
require('dotenv').config({ quiet: true });
const pool = require('../db');

const SQL = `
SELECT p.root_query_key, p.query_key, p.page_index, p.blocked_reason, p.created_at,
       jsonb_array_length(COALESCE(p.raw_results, '[]'::jsonb)) AS raw_place_count,
       o.query_text,
       ts.http_status AS search_http,
       ts.google_status AS search_google,
       ts.businesses_returned,
       ts.businesses_accepted,
       ts.candidates_created AS search_candidates_created,
       (SELECT count(*) FROM places_api_requests d
        WHERE d.tenant_id = 10 AND d.endpoint = 'place_details'
          AND d.created_at BETWEEN p.created_at AND p.created_at + interval '3 minutes'
          AND d.http_status = 200 AND d.google_status = 'OK') AS ok_details_nearby,
       (SELECT count(*) FROM scout_tenant_place_observations obs
        WHERE obs.tenant_id = '10' AND obs.search_fingerprint = p.search_fingerprint
          AND obs.state = 'observed'
          AND obs.place_id IN (
            SELECT elem->>'place_id'
            FROM jsonb_array_elements(COALESCE(p.raw_results, '[]'::jsonb)) elem
            WHERE elem ? 'place_id'
          )) AS observed_places_on_raw
FROM scout_query_pages p
LEFT JOIN scout_tenant_query_owners o
  ON o.tenant_id = p.tenant_id AND o.root_query_key = p.root_query_key
LEFT JOIN LATERAL (
  SELECT * FROM places_api_requests r
  WHERE r.tenant_id = 10 AND r.endpoint = 'text_search'
    AND r.original_query = o.query_text
    AND r.created_at BETWEEN p.created_at - interval '3 seconds' AND p.created_at + interval '30 seconds'
    AND r.http_status = 200 AND r.google_status = 'OK'
  ORDER BY r.created_at LIMIT 1
) ts ON true
WHERE p.tenant_id = '10'
  AND p.state = 'blocked'
  AND p.blocked_reason = 'page_provider_failure'
ORDER BY p.created_at DESC;
`;

async function main() {
  const rows = (await pool.query(SQL)).rows;
  const likelyFalse = rows.filter(r => r.search_http === 200 && r.search_google === 'OK' && (r.businesses_returned || 0) > 0);
  const strandedRaw = likelyFalse.reduce((s, r) => s + Number(r.raw_place_count || 0), 0);
  const recoverableObserved = likelyFalse.reduce((s, r) => s + Number(r.observed_places_on_raw || 0), 0);
  console.log(JSON.stringify({
    totalBlockedProviderFailure: rows.length,
    likelyFalseProviderFailure: likelyFalse.length,
    strandedRawPlaceIds: strandedRaw,
    recoverableObservedPlacesWithoutNewTextSearch: recoverableObserved,
    rows: likelyFalse,
  }, null, 2));
  await pool.end();
}

main().catch(err => { console.error(err.message || err); process.exit(1); });