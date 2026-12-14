'use strict';
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const { execFileSync } = require('node:child_process');
const { Pool } = require('pg');
const { startDisposablePostgres } = require('./helpers/disposablePostgres');
const { makeRecord } = require('../services/scoutCandidateMaturityImport');
const { premisesKey, VERSION: MATURITY_VERSION } = require('../services/scoutCandidateMaturity');
const { routeCandidate, routingAssessmentRecord, POLICY_VERSION } = require('../services/scoutCandidateRouting');

function hasPostgres() {
  try { execFileSync('sh', ['-c', 'command -v initdb && command -v pg_ctl'], { stdio: 'ignore' }); return true; }
  catch { return false; }
}
const isolatedUrl = process.env.SCOUT_ROUTING_TEST_DATABASE_URL || null;
test('disposable PostgreSQL stores routing assessments in the existing append-only maturity table', {
  skip: !hasPostgres() && !isolatedUrl, timeout: 60000,
}, async () => {
  if (isolatedUrl) {
    const parsed = new URL(isolatedUrl);
    assert.equal(parsed.pathname, '/scout_p0_036_isolated');
    assert.ok(['127.0.0.1','localhost','::1'].includes(parsed.hostname));
  }
  const instance = isolatedUrl ? null : await startDisposablePostgres('scout-routing-');
  const db = new Pool({ connectionString: isolatedUrl || instance.connectionString });
  try {
    if (isolatedUrl) assert.equal((await db.query('SELECT current_database() AS name')).rows[0].name,
      'scout_p0_036_isolated');
    await db.query("CREATE TABLE scout_research_candidates (id bigint PRIMARY KEY, tenant_id text NOT NULL CHECK (tenant_id='10'))");
    await db.query("INSERT INTO scout_research_candidates VALUES (500,'10')");
    await db.query(fs.readFileSync(path.join(__dirname, '../migrations/2026-12-14-scout-candidate-maturity.sql'), 'utf8'));
    const c = { id: 500, tenant_id: '10', company: 'Granite Distribution', location: '100 Commerce Dr, Nashua, NH',
      notes: '| facility_decision: {"procurement":{"facilityId":"site:500"}}' };
    const base = { tenant_id: '10', research_candidate_id: '500', premises_key: premisesKey(c),
      evidence_record_ids: [], conflict_record_ids: [] };
    const fact = (dimension, payload) => makeRecord({ ...base, kind: 'evidence', dimension,
      finding: 'supported', source_ref: 'https://granite.example/facility',
      source_observed_at: '2026-12-14T00:00:00Z', assessment_version: null, payload });
    const facts = [fact('facility_identity', { applicablePremises: ['site:500'] }),
      fact('facility_category', { category: 'warehouse' }), fact('geography', { city: 'Nashua', state: 'NH' })];
    const maturity = makeRecord({ ...base, kind: 'assessment', dimension: 'target_profile_fit',
      finding: 'supported', source_ref: null, source_observed_at: null, assessment_version: MATURITY_VERSION,
      evidence_record_ids: facts.map(r => r.id), payload: { fixture: true } });
    const route = routeCandidate(c, [...facts, maturity]);
    const routing = routingAssessmentRecord(c, route);
    const insert = r => db.query(`INSERT INTO scout_candidate_maturity_records
      (id,tenant_id,research_candidate_id,premises_key,kind,dimension,finding,source_ref,
       source_observed_at,assessment_version,evidence_record_ids,conflict_record_ids,payload,record_sha256)
      VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13::jsonb,$14)
      ON CONFLICT (tenant_id,research_candidate_id,record_sha256) DO NOTHING RETURNING id`,
    [r.id,r.tenant_id,r.research_candidate_id,r.premises_key,r.kind,r.dimension,r.finding,r.source_ref,
      r.source_observed_at,r.assessment_version,r.evidence_record_ids,r.conflict_record_ids,
      JSON.stringify(r.payload),r.record_sha256]);
    for (const r of [...facts, maturity, routing]) assert.equal((await insert(r)).rowCount, 1);
    assert.equal((await insert(routing)).rowCount, 0);
    const stored = (await db.query("SELECT * FROM scout_candidate_maturity_records WHERE dimension='prospect_routing'")).rows;
    assert.equal(stored.length, 1);
    assert.equal(stored[0].assessment_version, POLICY_VERSION);
    assert.equal(stored[0].payload.pathway, 'relationship_only');
    assert.deepEqual([...stored[0].evidence_record_ids].sort(), facts.map(r => r.id).sort());
    await assert.rejects(db.query('UPDATE scout_candidate_maturity_records SET finding=$1 WHERE id=$2',
      ['unknown', routing.id]), /immutable/);
  } finally { await db.end(); if (instance) await instance.stop(); }
});
