'use strict';

// Offline retained-evidence import only. The caller supplies files and an
// isolated database; this module never opens DATABASE_URL or makes requests.
const fs = require('node:fs');
const { sha256, recordHash, premisesKey, researchFacilityId,
  evaluateCandidate, VERSION } = require('./scoutCandidateMaturity');

const SNAPSHOT_SHA = '89a202cf56cb87af3fcdf3acb8759dcb7dc611f0fe4bd78b7258eed8e3df6d3d';
const PLAN_SHA = '3d204f5299e367729f343d18d31b498d3733fd9f3ff5d5ce8222a35b7b09ab2a';
const RECEIPT_SHA = 'c457a96530997ab29c09363493c016e47f7b88ec034351bda79b0639d02cfaec';
const MISSION = 'mission_anchor_facility_research_5f7703a7ab0a32beea61';
const COHORT = [...Array.from({ length: 18 }, (_, i) => 87 + i), ...Array.from({ length: 7 }, (_, i) => 110 + i)];
function deny(reason) { throw Object.assign(new Error(`maturity_import:${reason}`), { code: reason }); }
function idFromHash(hash) { return `${hash.slice(0, 8)}-${hash.slice(8, 12)}-${hash.slice(12, 16)}-${hash.slice(16, 20)}-${hash.slice(20, 32)}`; }
function makeRecord(input) {
  const record_sha256 = recordHash(input);
  return { ...input, id: idFromHash(record_sha256), record_sha256 };
}
function parseFile(path) { return JSON.parse(fs.readFileSync(path, 'utf8')); }
function hostname(url) {
  try { return new URL(url).hostname.toLowerCase().replace(/^www\./, ''); } catch { return null; }
}
function sourceMatches(source, relationships) {
  return relationships.some(r => r.verificationStatus === 'verified' && r.relationship === 'candidate_facility'
    && hostname(r.sourceUrl) && hostname(r.sourceUrl) === hostname(source));
}
function verifyArtifacts({ snapshotPath, sourcePlanPath, receiptPath }) {
  const snapshotWrapper = parseFile(snapshotPath);
  const plan = parseFile(sourcePlanPath);
  const receiptBytes = fs.readFileSync(receiptPath);
  const trial = JSON.parse(receiptBytes);
  if (snapshotWrapper.sha256 !== SNAPSHOT_SHA || sha256(JSON.stringify(snapshotWrapper.snapshot)) !== SNAPSHOT_SHA)
    deny('snapshot_checksum');
  if (sha256(JSON.stringify(plan)) !== PLAN_SHA || plan.snapshotSha256 !== SNAPSHOT_SHA) deny('source_plan_checksum');
  if (sha256(receiptBytes) !== RECEIPT_SHA || trial.receipt?.snapshotSha256 !== SNAPSHOT_SHA
    || trial.receipt?.sourcePlanSha256 !== PLAN_SHA || trial.receipt?.status !== 'completed') deny('receipt_checksum');
  const snapshot = snapshotWrapper.snapshot;
  if (snapshot.database !== 'pulseforge_production' || snapshot.transactionReadOnly !== 'on'
    || snapshot.tenantId !== '10' || plan.tenantId !== '10' || snapshot.researchMissionId !== MISSION
    || plan.researchMissionId !== MISSION || snapshot.candidates?.length !== 25
    || plan.candidates?.length !== 25 || trial.receipt.candidates?.length !== 25) deny('cohort_identity');
  for (const rows of [snapshot.candidates, plan.candidates, trial.receipt.candidates]) {
    const ids = rows.map(r => Number(r.id ?? r.candidateId)).sort((a,b) => a-b);
    if (JSON.stringify(ids) !== JSON.stringify(COHORT)) deny('cohort_identity');
  }
  if (snapshot.commercialDecisions?.length !== 0) deny('unexpected_definitive_decisions');
  return { snapshot, plan, trial };
}
function buildRetainedImport(paths) {
  const { snapshot, plan, trial } = verifyArtifacts(paths);
  const results = [];
  for (const candidate of snapshot.candidates) {
    if (candidate.tenant_id !== '10' || candidate.research_mission_id !== MISSION) deny('candidate_scope');
    const source = plan.candidates.find(x => x.candidateId === candidate.id);
    if (!source || source.company !== candidate.company || source.premises !== candidate.location) deny('candidate_source_identity');
    const key = premisesKey(candidate);
    const base = { tenant_id: '10', research_candidate_id: String(candidate.id), premises_key: key,
      evidence_record_ids: [], conflict_record_ids: [] };
    const evidence = [];
    const relationships = source.relationships || [];
    if (source.verifiedFacilitySource) {
      const verified = relationships.filter(r => r.relationship === 'candidate_facility' && r.verificationStatus === 'verified'
        && (r.applicablePremises || []).includes(researchFacilityId(candidate)));
      if (!verified.length) deny('premises_source_unverified');
      const r = verified[0];
      if (!r.supportingEvidenceRef || !r.observedAt || !r.supportingEvidence?.length) deny('source_provenance');
      evidence.push(makeRecord({ ...base, kind: 'evidence', dimension: 'facility_identity', finding: 'supported',
        source_ref: r.supportingEvidenceRef, source_observed_at: r.observedAt, assessment_version: null,
        payload: { statement: r.supportingEvidence[0].statement, relationship: r.relationship,
          applicablePremises: r.applicablePremises, organizationIdentity: r.organizationIdentity } }));
    }
    const supplied = trial.evidenceByCandidate?.[candidate.id] || [];
    if (!source.verifiedFacilitySource && supplied.length) deny('unverified_source_evidence');
    for (const item of supplied) {
      if (Number(item.subjectId) !== candidate.id || !sourceMatches(item.sourceUrl || item.ref, relationships)
        || item.source !== 'company_website' || item.finding !== 'affirmed' || !item.ref
        || !item.statement || !Number.isFinite(Date.parse(item.observedAt))
        || item.scope?.facilityId !== researchFacilityId(candidate)) deny('evidence_provenance');
      const dimension = { facility_classification: 'facility_category', geography: 'geography' }[item.kind];
      if (!dimension) deny('unsupported_evidence_dimension');
      if (dimension === 'facility_category' && !item.scope?.category) deny('category_scope');
      if (dimension === 'geography' && (!item.scope?.city || item.scope?.state !== 'NH')) deny('geography_scope');
      evidence.push(makeRecord({ ...base, kind: 'evidence', dimension, finding: 'supported',
        source_ref: item.ref, source_observed_at: item.observedAt, assessment_version: null,
        payload: { statement: item.statement, source: item.source, category: item.scope?.category || null,
          city: item.scope?.city || null, state: item.scope?.state || null, facilityId: item.scope.facilityId } }));
    }
    const result = evaluateCandidate(candidate, evidence);
    const assessment = makeRecord({ ...base, kind: 'assessment', dimension: 'target_profile_fit',
      finding: result.targetProfileFit, source_ref: null, source_observed_at: null, assessment_version: VERSION,
      evidence_record_ids: result.targetProfileFit === 'supported' ? result.evidenceRecordIds : [],
      payload: { maturity: result.maturity, potentialServiceApplicability: result.potentialServiceApplicability,
        unresolved: result.unresolved, snapshotSha256: SNAPSHOT_SHA, sourcePlanSha256: PLAN_SHA,
        receiptSha256: RECEIPT_SHA } });
    results.push({ candidate, evidence, assessment, result });
  }
  return { snapshotSha256: SNAPSHOT_SHA, sourcePlanSha256: PLAN_SHA, receiptSha256: RECEIPT_SHA, results };
}
async function insertRecord(db, record) {
  const q = `INSERT INTO scout_candidate_maturity_records
    (id,tenant_id,research_candidate_id,premises_key,kind,dimension,finding,source_ref,source_observed_at,
     assessment_version,evidence_record_ids,conflict_record_ids,payload,record_sha256)
    VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13::jsonb,$14)
    ON CONFLICT (tenant_id,research_candidate_id,record_sha256) DO NOTHING RETURNING id`;
  const p = [record.id, record.tenant_id, record.research_candidate_id, record.premises_key, record.kind,
    record.dimension, record.finding, record.source_ref, record.source_observed_at, record.assessment_version,
    record.evidence_record_ids, record.conflict_record_ids, JSON.stringify(record.payload), record.record_sha256];
  return (await db.query(q, p)).rowCount === 1;
}
async function importToIsolatedStore(db, paths) {
  const bundle = buildRetainedImport(paths); // complete preflight before the first write
  const client = await db.connect();
  try {
    await client.query('BEGIN');
    const identity = (await client.query('SELECT current_database() AS name')).rows[0];
    const host = new URL(db.options.connectionString).hostname;
    if (identity.name !== 'scout_p0_035_isolated' || !['127.0.0.1','localhost','::1'].includes(host))
      deny('isolated_database_required');
    let inserted = 0;
    for (const item of bundle.results) {
      for (const record of [...item.evidence, item.assessment]) inserted += Number(await insertRecord(client, record));
    }
    await client.query('COMMIT');
    return { inserted, candidates: bundle.results.length };
  } catch (error) { await client.query('ROLLBACK'); throw error; }
  finally { client.release(); }
}
module.exports = { SNAPSHOT_SHA, PLAN_SHA, RECEIPT_SHA, COHORT, verifyArtifacts, buildRetainedImport,
  importToIsolatedStore, makeRecord };
