'use strict';

// Operator entry point. Read one existing candidate authorization on stdin.
// No selection, authority generation, inventory promotion or outbound dispatch.
const { readFileSync } = require('node:fs');
const { validPlan } = require('../services/anchorMonidCandidate');

async function main() {
  const authority = JSON.parse(readFileSync(0, 'utf8'));
  if (!validPlan(authority) || process.argv.length !== 2) throw new Error('invalid plan');
  const { Pool } = require('pg');
  if (!process.env.DATABASE_URL) throw new Error('database required');
  const db = new Pool({ connectionString:process.env.DATABASE_URL, connectionTimeoutMillis:5000,
    ssl: process.env.DATABASE_SSL === 'false' ? false : { rejectUnauthorized:false } });
  try {
    const { runGovernedCandidate } = require('../scoutUnenrichedEnrichmentAgent');
    const receipt = await runGovernedCandidate({ db, authority });
    console.log(JSON.stringify({ status:receipt.status, requests:receipt.requests,
      spendUsd:receipt.spendUsd, findings:receipt.findings.length,
      reviewAddresses:receipt.findings.filter(x => x.contactRoute).length, restrictions:receipt.restrictions }));
  } finally { await db.end(); }
}
if (require.main === module) main().catch(err => {
  console.error(/^(monid_|authority_|governed_|anchor_research_provider_)[a-z_]+$/.test(err?.code)
    ? err.code : 'anchor_monid_failed');
  process.exitCode = 1;
});
