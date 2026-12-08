'use strict';

// Read-only, body-free lineage inventory for the 25 historical Anchor rows.
// Run inside the live Render service shell; never writes to the database.
const { Pool } = require('pg');

const tenantId = '10';
const expectedCount = 25;
const pool = new Pool({ connectionString: process.env.DATABASE_URL, max: 1,
  connectionTimeoutMillis: 5000, idleTimeoutMillis: 1000 });
const obj = value => value && typeof value === 'object' && !Array.isArray(value) ? value : {};
const str = value => typeof value === 'string' ? value.trim() : '';
const sourceUrl = (body, meta) => str(meta.sourceUrl || body.sourceUrl || body.evidenceUrl ||
  obj(body.sourceInvestigation).finalUrl || obj(body.provenance).sourceUrl);
const sourceRecord = (body, meta) => str(meta.sourceRecordId || body.sourceRecordId ||
  body.sourceId || obj(body.provenance).sourceRecordId);
const candidate = (body, meta) => str(body.candidateId || meta.candidateId ||
  obj(body.provenance).candidateId);

async function main() {
  if (!process.env.DATABASE_URL) throw Error('database_url_missing');
  const client = await pool.connect();
  try {
    await client.query('BEGIN READ ONLY');
    await client.query("SET LOCAL statement_timeout = '8s'");
    const { rows } = await client.query(
      'SELECT id, tenant_id, body, metadata FROM knowledge_evidence WHERE tenant_id = $1 ORDER BY id',
      [tenantId]);
    const records = rows.map(row => {
      const body = obj(row.body); const meta = obj(row.metadata);
      const hasCandidate = Boolean(candidate(body, meta));
      const sourceSystem = str(meta.sourceSystem || body.sourceType);
      // CRM identity observations are not original support for an Anchor claim.
      const hasSourceLocator = Boolean(sourceUrl(body, meta) ||
        (sourceSystem && !/^crm[_-]/i.test(sourceSystem) && sourceRecord(body, meta)));
      const hasFrozenSnapshot = Boolean(str(meta.sourceSnapshotId || body.sourceSnapshotId));
      const classification = hasCandidate && hasSourceLocator ? 'recoverable' :
        hasCandidate ? 'fresh-research-required' : 'unresolved';
      return { id: String(row.id), classification, hasCandidate, hasSourceLocator,
        hasFrozenSnapshot, hasVerifier: Boolean(str(meta.verifiedBy)),
        hasVerificationTime: Boolean(str(meta.verifiedAt)) };
    });
    await client.query('ROLLBACK');
    const totals = Object.fromEntries(['recoverable', 'fresh-research-required', 'unresolved']
      .map(key => [key, records.filter(row => row.classification === key).length]));
    const status = rows.length === expectedCount ? 'complete' : 'incomplete';
    process.stdout.write(JSON.stringify({ status, readOnly: true, tenantId,
      expectedCount, observedCount: rows.length, totals, records }, null, 2) + '\n');
    if (status !== 'complete') process.exitCode = 2;
  } finally { client.release(); }
}
main().catch(error => {
  process.stderr.write(JSON.stringify({ status: 'failed', issue: error.code || error.message }) + '\n');
  process.exitCode = 2;
}).finally(() => pool.end());
