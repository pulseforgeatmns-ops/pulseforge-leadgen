'use strict';

// Offline preparation only. Reads the retained snapshot and receipt; no network or execution authority.
const fs = require('node:fs');
const crypto = require('node:crypto');
const { readSnapshot, atomicWriteJson } = require('./scoutCommercialEvidenceTrial');
const { COHORT_IDS, TENANT, MISSION } = require('../services/scoutCommercialQualificationPreview');
const provenance = require('../services/scoutCommercialSourceProvenance');
const { FOCUSED_SOURCE_IDS } = require('../services/scoutCommercialEvidenceCollection');

const EXPECTED = Object.freeze({ snapshot: '89a202cf56cb87af3fcdf3acb8759dcb7dc611f0fe4bd78b7258eed8e3df6d3d',
  receiptFile: 'a50abae5d3fd110cfeb73672fb49d15bc3269196ebac964745dd2db54da97d58',
  sourcePlan: 'd6b4a160548270bd0430798a70dd93af0090b12747f1eabb947e090fa8ac8f87' });
const sha = buffer => crypto.createHash('sha256').update(buffer).digest('hex');

function prepare({ snapshotPath, receiptPath }) {
  const { snapshot, sha256 } = readSnapshot(snapshotPath);
  const receiptBytes = fs.readFileSync(receiptPath);
  const state = JSON.parse(receiptBytes);
  if (sha256 !== EXPECTED.snapshot || sha(JSON.stringify(snapshot)) !== EXPECTED.snapshot
    || sha(receiptBytes) !== EXPECTED.receiptFile
    || provenance.sourcePlanSha256(state.sourcePlan) !== EXPECTED.sourcePlan
    || state.receipt.sourcePlanSha256 !== EXPECTED.sourcePlan
    || !COHORT_IDS.every((id, index) => snapshot.candidates[index]?.id === id))
    throw Error('source_reconciliation_integrity_failure');
  const plan = provenance.reconcileVerifiedDomains(snapshot, state.sourcePlan, state.receipt);
  const eligible = plan.candidates.filter(row => row.verifiedFacilitySource).map(row => row.candidateId);
  if (JSON.stringify(eligible) !== JSON.stringify(FOCUSED_SOURCE_IDS)
    || plan.candidates.length !== COHORT_IDS.length
    || plan.candidates.some(row => row.relationships.some(record =>
      record.verificationStatus === 'verified' && !['facility_website', 'facility_location'].includes(record.sourceType))))
    throw Error('source_reconciliation_cohort_failure');
  const digest = provenance.sourcePlanSha256(plan);
  provenance.assertBoundSourcePlan({ snapshotSha256: EXPECTED.snapshot,
    sourcePlanSha256: digest, permittedSources: ['company_website'] }, snapshot, plan);
  const research = { tenantId: TENANT, researchMissionId: MISSION,
    snapshotSha256: EXPECTED.snapshot, sourcePlanSha256: digest,
    executionContract: { mode: 'isolated_collection_preview', candidateIds: [...COHORT_IDS],
      eligibleCandidateIds: [...FOCUSED_SOURCE_IDS], maxRequestsPerCandidate: 8,
      maxPagesPerCandidate: 4, maxTotalRequests: 32, maxResponseBytes: 512000,
      maxProviderUsd: 0, executionPasses: 1, authorityLifetimeHours: 24,
      authorityIssued: false, externalRequestsMade: 0 },
    candidates: plan.candidates.map(row => ({ candidateId: row.candidateId,
      eligible: row.verifiedFacilitySource,
      verifiedSources: row.verifiedFacilitySource ? provenance.plannedSources(
        snapshot.candidates.find(x => x.id === row.candidateId), row.relationships,
        row.remainingCommercialEvidence).map(source => ({ sourceUrl: source.sourceUrl,
          sourceType: source.sourceType, supportingEvidenceRef: source.supportingEvidenceRef })) : [],
      researchPriorities: row.verifiedFacilitySource ? [
        'purchasing_authority', 'procurement_relationship', 'facility_suitability',
        'service_scope', 'commercial_relevance', 'buying_signal'] : [],
      unresolvedEvidence: row.remainingCommercialEvidence,
      excludedReason: row.verifiedFacilitySource ? null : 'official_facility_source_unverified' })) };
  return { plan, research, digest };
}

if (require.main === module) {
  const [snapshotPath, receiptPath, planPath, researchPath] = process.argv.slice(2);
  if (![snapshotPath, receiptPath, planPath, researchPath].every(Boolean)) {
    process.stderr.write('usage: node scripts/scoutCommercialSourceReconciliation.js SNAPSHOT.txt RECEIPT.json PLAN.json RESEARCH.json\n');
    process.exitCode = 2;
  } else {
    const result = prepare({ snapshotPath, receiptPath });
    atomicWriteJson(planPath, result.plan);
    atomicWriteJson(researchPath, result.research);
    process.stdout.write(JSON.stringify({ sourcePlanSha256: result.digest,
      eligibleCandidateIds: result.research.executionContract.eligibleCandidateIds,
      authorityIssued: false, externalRequestsMade: 0 }) + '\n');
  }
}

module.exports = { prepare };
