'use strict';

const crypto = require('crypto');
const { hash } = require('../packages/acquisition-mission/DailyOutboundPolicy');

const DISPOSITIONS = Object.freeze(['pursue', 'investigate', 'defer', 'reject']);
const EVALUATOR_VERSION = 'acquisition-candidate-v1';

function canonical(value) {
  if (Array.isArray(value)) return value.map(canonical);
  if (value && typeof value === 'object') {
    return Object.fromEntries(Object.keys(value).sort().map((k) => [k, canonical(value[k])]));
  }
  return value;
}

function recordHash(record) {
  return crypto.createHash('sha256').update(JSON.stringify(canonical(record))).digest('hex');
}

function buildRecord(input = {}) {
  const disposition = String(input.disposition || '').toLowerCase();
  if (!DISPOSITIONS.includes(disposition)) {
    throw Object.assign(new Error('invalid_disposition'), { code: 'invalid_disposition' });
  }
  const record = {
    version: 1,
    tenantId: String(input.tenantId || ''),
    candidateId: input.candidateId != null ? String(input.candidateId) : null,
    prospectId: input.prospectId != null ? String(input.prospectId) : null,
    companyId: input.companyId != null ? String(input.companyId) : null,
    missionId: input.missionId != null ? String(input.missionId) : null,
    programId: input.programId != null ? String(input.programId) : null,
    disposition,
    targetingAlignment: input.targetingAlignment || null,
    facilityContext: input.facilityContext || null,
    contactEvidence: input.contactEvidence || null,
    purchasingSignals: Array.isArray(input.purchasingSignals) ? input.purchasingSignals : [],
    urgency: input.urgency || null,
    outsourcingLikelihood: input.outsourcingLikelihood || null,
    qualificationScore: input.qualificationScore ?? null,
    scoreFactors: input.scoreFactors || null,
    commercialApproach: input.commercialApproach || null,
    sellingPoints: Array.isArray(input.sellingPoints) ? input.sellingPoints : [],
    evidence: Array.isArray(input.evidence) ? input.evidence : [],
    uncertainties: Array.isArray(input.uncertainties) ? input.uncertainties : [],
    disqualifiers: Array.isArray(input.disqualifiers) ? input.disqualifiers : [],
    targetingRationale: input.targetingRationale || null,
    policyVersions: input.policyVersions || {},
    decidedAt: input.decidedAt || new Date().toISOString(),
  };
  return record;
}

async function tableExists(db) {
  const row = await db.query('SELECT to_regclass($1) AS t', ['public.acquisition_candidate_decisions']);
  return Boolean(row.rows?.[0]?.t);
}

function decisionId(record, digest = recordHash(record)) {
  return `acd_${hash([record.tenantId, record.candidateId, record.companyId, digest]).slice(0, 40)}`;
}

async function persistDecision(db, input = {}) {
  if (!db) throw Object.assign(new Error('database_required'), { code: 'database_required' });
  const record = buildRecord(input);
  if (!record.tenantId) throw Object.assign(new Error('tenant_required'), { code: 'tenant_required' });
  const h = recordHash(record);
  const id = decisionId(record, h);
  if (!(await tableExists(db))) {
    return { persisted: false, id, record, recordHash: h, reason: 'schema_absent' };
  }
  const inserted = await db.query(
    `INSERT INTO acquisition_candidate_decisions
      (id, tenant_id, candidate_id, prospect_id, company_id, mission_id, program_id,
       disposition, record, record_hash, evaluator_version, decided_at)
     VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9::jsonb,$10,$11,$12::timestamptz)
     ON CONFLICT (id) DO NOTHING
     RETURNING id`,
    [
      id,
      record.tenantId,
      record.candidateId,
      record.prospectId,
      record.companyId,
      record.missionId,
      record.programId,
      record.disposition,
      JSON.stringify(record),
      h,
      EVALUATOR_VERSION,
      record.decidedAt,
    ],
  );
  return {
    persisted: inserted.rows.length === 1,
    id: inserted.rows[0]?.id || id,
    record,
    recordHash: h,
  };
}

async function latestDecision(db, { tenantId, candidateId = null, companyId = null, prospectId = null }) {
  if (!db || !(await tableExists(db))) return null;
  const clauses = ['tenant_id = $1'];
  const args = [String(tenantId)];
  if (candidateId) {
    args.push(String(candidateId));
    clauses.push(`candidate_id = $${args.length}`);
  } else if (companyId) {
    args.push(String(companyId));
    clauses.push(`company_id = $${args.length}`);
  } else if (prospectId) {
    args.push(String(prospectId));
    clauses.push(`prospect_id = $${args.length}`);
  } else {
    return null;
  }
  const { rows } = await db.query(
    `SELECT * FROM acquisition_candidate_decisions
     WHERE ${clauses.join(' AND ')}
     ORDER BY decided_at DESC
     LIMIT 1`,
    args,
  );
  return rows[0] || null;
}

async function explainCandidate(db, query = {}) {
  const row = await latestDecision(db, query);
  if (!row) {
    return {
      available: false,
      reason: 'no_persisted_decision',
      query,
    };
  }
  return {
    available: true,
    disposition: row.disposition,
    record: row.record,
    recordHash: row.record_hash,
    decidedAt: row.decided_at,
    evaluatorVersion: row.evaluator_version,
  };
}

module.exports = {
  DISPOSITIONS,
  EVALUATOR_VERSION,
  buildRecord,
  recordHash,
  decisionId,
  persistDecision,
  latestDecision,
  explainCandidate,
};