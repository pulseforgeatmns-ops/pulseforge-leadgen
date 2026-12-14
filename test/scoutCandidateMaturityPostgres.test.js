'use strict';
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const { Pool } = require('pg');
const imp = require('../services/scoutCandidateMaturityImport');
const { startDisposablePostgres } = require('./helpers/disposablePostgres');
const { execFileSync } = require('node:child_process');

const url = process.env.SCOUT_MATURITY_TEST_DATABASE_URL;
const paths = { snapshotPath: '/workspace/work/scout-p0-032a-private/snapshot.txt',
  sourcePlanPath: '/workspace/work/scout-p0-033c-private/reconciled-source-plan.json',
  receiptPath: '/workspace/work/scout-p0-033d-private/state.json' };
function localPgAvailable() {
  try { execFileSync('sh', ['-c', 'command -v initdb && command -v pg_ctl'], { stdio: 'ignore' }); return true; }
  catch { return false; }
}
test('disposable PostgreSQL rejects unsupported facts, foreign candidates and cross-premises references', {
  skip: !localPgAvailable(), timeout: 60000,
}, async () => {
  const instance = await startDisposablePostgres('scout-maturity-');
  const db = new Pool({ connectionString: instance.connectionString });
  try {
    await db.query("CREATE TABLE scout_research_candidates (id bigint PRIMARY KEY, tenant_id text NOT NULL CHECK (tenant_id='10'))");
    await db.query("INSERT INTO scout_research_candidates VALUES (90,'10'),(93,'10')");
    await db.query(fs.readFileSync(path.join(__dirname, '../migrations/2026-12-14-scout-candidate-maturity.sql'), 'utf8'));
    const source = imp.makeRecord({ tenant_id: '10', research_candidate_id: '90', premises_key: 'site:90',
      kind: 'evidence', dimension: 'facility_identity', finding: 'supported', source_ref: 'fixture:source',
      source_observed_at: '2026-12-14T00:00:00Z', assessment_version: null,
      evidence_record_ids: [], conflict_record_ids: [], payload: { statement: 'Verified facility' } });
    const insert = (r, candidateId = r.research_candidate_id, premises = r.premises_key) => db.query(`
      INSERT INTO scout_candidate_maturity_records
      (id,tenant_id,research_candidate_id,premises_key,kind,dimension,finding,source_ref,source_observed_at,
       assessment_version,evidence_record_ids,conflict_record_ids,payload,record_sha256)
      VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13::jsonb,$14)`,
    [r.id,r.tenant_id,candidateId,premises,r.kind,r.dimension,r.finding,r.source_ref,r.source_observed_at,
      r.assessment_version,r.evidence_record_ids,r.conflict_record_ids,JSON.stringify(r.payload),r.record_sha256]);
    await insert(source);
    const assessment = imp.makeRecord({ ...source, kind: 'assessment', dimension: 'target_profile_fit',
      source_ref: null, source_observed_at: null, assessment_version: 'fixture-v1', evidence_record_ids: [source.id] });
    await assert.rejects(insert(assessment, '93'), /reference_scope/);
    await assert.rejects(insert(assessment, '90', 'site:other'), /reference_scope/);
    const foreign = imp.makeRecord({ ...source, research_candidate_id: '999' });
    await assert.rejects(insert(foreign), /foreign key/);
    await assert.rejects(db.query('DELETE FROM scout_candidate_maturity_records'), /immutable/);
    await assert.rejects(db.query('TRUNCATE scout_candidate_maturity_records'), /immutable/);
  } finally { await db.end(); await instance.stop(); }
});
test('isolated PostgreSQL enforces linkage, references, immutability and idempotent retained import', {
  skip: !url || !Object.values(paths).every(p => fs.existsSync(p)), timeout: 60000,
}, async () => {
  const db = new Pool({ connectionString: url, max: 2 });
  try {
    const identity = (await db.query('SELECT current_database() AS name')).rows[0];
    assert.equal(identity.name, 'scout_p0_035_isolated');
    await db.query('CREATE TABLE scout_research_candidates (id bigint PRIMARY KEY, tenant_id text NOT NULL CHECK (tenant_id=\'10\'))');
    const bundle = imp.buildRetainedImport(paths);
    for (const item of bundle.results) await db.query('INSERT INTO scout_research_candidates VALUES($1,\'10\')', [item.candidate.id]);
    await db.query(fs.readFileSync(path.join(__dirname, '../migrations/2026-12-14-scout-candidate-maturity.sql'), 'utf8'));
    assert.deepEqual(await imp.importToIsolatedStore(db, paths), { inserted: 37, candidates: 25 });
    assert.deepEqual(await imp.importToIsolatedStore(db, paths), { inserted: 0, candidates: 25 });
    const count = await db.query('SELECT count(*)::int AS n FROM scout_candidate_maturity_records');
    assert.equal(count.rows[0].n, 37);
    const first = bundle.results.find(x => x.candidate.id === 90).evidence[0];
    await assert.rejects(db.query('UPDATE scout_candidate_maturity_records SET finding=$1 WHERE id=$2', ['unknown', first.id]), /immutable/);
    await assert.rejects(db.query('DELETE FROM scout_candidate_maturity_records WHERE id=$1', [first.id]), /immutable/);
    await assert.rejects(db.query('TRUNCATE scout_candidate_maturity_records'), /immutable/);
    const good = bundle.results.find(x => x.candidate.id === 93).assessment;
    const badRef = { ...good, evidence_record_ids: [first.id] };
    badRef.record_sha256 = imp.makeRecord(badRef).record_sha256;
    badRef.id = imp.makeRecord(badRef).id;
    await assert.rejects(db.query(`INSERT INTO scout_candidate_maturity_records
      (id,tenant_id,research_candidate_id,premises_key,kind,dimension,finding,assessment_version,
       evidence_record_ids,conflict_record_ids,payload,record_sha256)
      VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11::jsonb,$12)`,
    [badRef.id,badRef.tenant_id,badRef.research_candidate_id,badRef.premises_key,badRef.kind,badRef.dimension,
      badRef.finding,badRef.assessment_version,badRef.evidence_record_ids,[],JSON.stringify(badRef.payload),badRef.record_sha256]),
    /reference_scope/);
    await assert.rejects(db.query(`INSERT INTO scout_candidate_maturity_records
      (tenant_id,research_candidate_id,premises_key,kind,dimension,finding,source_ref,source_observed_at,payload,record_sha256)
      VALUES('11',90,'x','evidence','facility_identity','supported','fixture','2026-12-14','{}',$1)`, ['a'.repeat(64)]),
    /check constraint/);
  } finally { await db.end(); }
});
