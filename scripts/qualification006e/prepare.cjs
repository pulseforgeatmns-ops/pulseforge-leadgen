'use strict';
const fs = require('fs'),
  assert = require('node:assert/strict'),
  base = __dirname + '/R/';
const q = require(base + 'services/anchorEmailQuarantine.js');
const original = require(base + 'test/helpers/anchorRecoveryManifestFixture.js').recoveryFixture()
  .oldDecision;
const proposal = fs.readFileSync(base + 'docs/sql/anchor-email-recovery-schema-proposal.sql', 'utf8');
const ddl =
  proposal.match(/CREATE TABLE IF NOT EXISTS anchor_email_quarantines \([\s\S]*?\n\);/)[0] +
  '\n' +
  proposal.match(/CREATE TRIGGER anchor_quarantine_permanent[^;]+;/)[0];
const rows = [
  original,
  {
    ...original,
    itemId: 'fiction-two',
    companyId: '20000000-0000-4000-8000-000000000003',
    prospectId: '10000000-0000-4000-8000-000000000003',
    canonicalId: 'fiction-canonical-two',
    candidateId: 'fiction-candidate-two',
    expectedStatus: 'attempted',
    recipientEmail: 'two@fiction-two.test',
    companyDomain: 'fiction-two.test',
    companyNameKey: 'fictiontwo',
    approvalRef: 'local-synthetic-only-two',
  },
].map((d) => {
  const hash = q.decisionHash(d);
  return {
    id: 'quarantine_' + hash,
    ...Object.fromEntries(
      Object.entries(q.normalizeDecision(d)).map(([k, v]) => [
        k.replace(/[A-Z]/g, (m) => '_' + m.toLowerCase()),
        v,
      ]),
    ),
    decision_hash: hash,
  };
});
const mission = fs.readFileSync(base + 'migrations/2026-08-19-acquisition-mission-orchestration.sql', 'utf8');
module.exports = {
  q,
  rows,
  ddl,
  async seed(db, mode) {
    if (['C', 'fault'].includes(mode)) await db.query('BEGIN;' + mission + '\nCOMMIT;');
    if (['C', 'fault'].includes(mode)) {
      const col = fs
        .readFileSync(base + 'utils/tieredEnrichmentSchema.js', 'utf8')
        .match(/ADD COLUMN IF NOT EXISTS enrichment_provenance JSONB DEFAULT '\{\}'::jsonb/)[0];
      await db.query('ALTER TABLE prospects ' + col);
    }
    for (const r of rows) {
      await db.query(
        'insert into anchor_email_quarantines(' +
          Object.keys(r) +
          ') values(' +
          Object.keys(r).map((k, i) => '$' + (i + 1)) +
          ')',
        Object.values(r),
      );
      assert.equal((await q.requireQuarantine(db, r.decision_hash)).id, r.id);
    }
  },
};
