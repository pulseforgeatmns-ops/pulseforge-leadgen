'use strict';

// SCOUT-P0-035: pure, non-executing maturity assessment. Nothing in this
// module reconciles research, creates prospects, enriches or authorizes contact.
const crypto = require('node:crypto');
const { ANCHOR_FACILITY_TIERS } = require('../config/anchorFacilityTiers');
const TARGETING = require('../config/anchorTriggerEventTargeting');

const VERSION = 'anchor-candidate-maturity-v1';
const TENANT = '10';
const CATEGORIES = new Set(Object.keys(ANCHOR_FACILITY_TIERS.tierByCategory));
const CITIES = new Set(ANCHOR_FACILITY_TIERS.scope.cities.map(x => x.toLowerCase()));
const EXCLUDED = new Set(TARGETING.EXCLUDED_SEGMENTS);

function canonical(value) {
  if (Array.isArray(value)) return value.map(canonical);
  if (value && typeof value === 'object') return Object.fromEntries(Object.keys(value).sort().map(k => [k, canonical(value[k])]));
  return value;
}
function sha256(value) { return crypto.createHash('sha256').update(value).digest('hex'); }
function recordHash(record) {
  const { id, created_at, record_sha256, ...content } = record;
  return sha256(JSON.stringify(canonical(content)));
}
function deny(reason) { throw Object.assign(new Error(`candidate_maturity:${reason}`), { code: reason }); }
function normalizedAddress(address) {
  return String(address || '').normalize('NFKC').toLowerCase()
    .replace(/\b(street|st\.)\b/g, 'st').replace(/\b(avenue|ave\.)\b/g, 'ave')
    .replace(/\b(parkway|pkwy)\b/g, 'pkwy').replace(/\b(suite|ste)\b/g, 'suite')
    .replace(/\b(drive|dr)\b/g, 'dr').replace(/\b(road|rd)\b/g, 'rd')
    .replace(/\b(boulevard|blvd)\b/g, 'blvd')
    .replace(/[^a-z0-9]+/g, ' ').trim().replace(/\s+/g, ' ');
}
function researchFacilityId(candidate) {
  const match = String(candidate.notes || '').match(/facility_decision:\s*(\{.*?\})(?=\s*\||$)/);
  if (!match) return null;
  try { return JSON.parse(match[1]).procurement?.facilityId || null; } catch { return null; }
}
function premisesKey(candidate) {
  if (String(candidate.tenant_id) !== TENANT || !Number.isSafeInteger(Number(candidate.id))) deny('candidate_identity');
  const known = researchFacilityId(candidate);
  const unit = normalizedAddress(candidate.location).match(/\b(?:suite|unit|apt)\s+([a-z0-9]+)\b/)?.[1] || null;
  if (known) return `research:${candidate.id}:${known}${unit ? `:unit:${unit}` : ''}`;
  const address = normalizedAddress(candidate.location);
  return address ? `address:v1:${candidate.id}:${sha256(address)}` : `unresolved:v1:${candidate.id}`;
}
function scopeRecords(candidate, records) {
  const key = premisesKey(candidate);
  for (const r of records) {
    if (String(r.tenant_id) !== TENANT || String(r.research_candidate_id) !== String(candidate.id) || r.premises_key !== key)
      deny('record_scope');
    if (r.payload?.facilityId && researchFacilityId(candidate) && r.payload.facilityId !== researchFacilityId(candidate))
      deny('premises_scope');
  }
  return records;
}
function finding(records, dimension) {
  const all = records.filter(r => r.kind === 'evidence' && r.dimension === dimension);
  const superseded = new Set(all.filter(r => r.payload?.resolution === 'supersedes')
    .flatMap(r => r.conflict_record_ids || []));
  const rows = all.filter(r => !superseded.has(r.id));
  const positive = rows.filter(r => r.finding === 'supported');
  const negative = rows.filter(r => r.finding === 'contradicted');
  const conflict = rows.some(r => r.finding === 'conflicted' ||
    ((r.conflict_record_ids || []).length && r.payload?.resolution !== 'supersedes'));
  return { status: conflict || (positive.length && negative.length) ? 'conflicted'
    : positive.length ? 'supported' : negative.length ? 'contradicted' : 'unknown',
  refs: rows.map(r => r.id), rows };
}
function evaluateCandidate(candidate, inputRecords = []) {
  const records = scopeRecords(candidate, inputRecords);
  const identity = finding(records, 'facility_identity');
  const category = finding(records, 'facility_category');
  const geography = finding(records, 'geography');
  const categories = [...new Set(category.rows.filter(r => r.finding === 'supported').map(r => r.payload.category))];
  const cities = [...new Set(geography.rows.filter(r => r.finding === 'supported').map(r => String(r.payload.city || '').toLowerCase()))];
  const states = [...new Set(geography.rows.filter(r => r.finding === 'supported').map(r => String(r.payload.state || '').toUpperCase()))];
  const classificationConflict = categories.length !== 1 || category.status === 'conflicted';
  const geographicConflict = cities.length !== 1 || states.length !== 1 || geography.status === 'conflicted';
  const segment = categories[0] === 'restaurant' ? 'restaurant_foh' : 'managed_facilities';
  const prohibited = categories.some(x => EXCLUDED.has(x)) || (categories[0] === 'restaurant' && segment !== 'restaurant_foh');
  const approvedCategory = !classificationConflict && CATEGORIES.has(categories[0]);
  const approvedGeography = !geographicConflict && CITIES.has(cities[0]) && states[0] === 'NH';
  const approvedSegment = ANCHOR_FACILITY_TIERS.scope.eligibleSubsegments.includes(segment);
  const identityScoped = Boolean(researchFacilityId(candidate)) && identity.rows.some(r => r.finding === 'supported' &&
    (r.payload?.applicablePremises || []).includes(researchFacilityId(candidate)));
  const supported = identity.status === 'supported' && identityScoped && !premisesKey(candidate).startsWith('unresolved:')
    && approvedCategory && approvedGeography && approvedSegment && !prohibited;
  const commercial = Object.fromEntries(['purchasing_authority','procurement_relationship','outsourced_cleaning',
    'confirmed_cleaning_scope','commercial_relevance','buying_signal'].map(k => {
      const scoped = records.filter(r => r.dimension !== k || r.payload?.subjectScope !== 'organization'
        || (r.payload?.applicablePremises || []).includes(premisesKey(candidate)));
      return [k, finding(scoped, k).status];
    }));
  const conflicts = [...new Set(records.filter(r => ((r.conflict_record_ids || []).length && r.payload?.resolution !== 'supersedes')
    || r.finding === 'conflicted')
    .map(r => r.dimension).concat(classificationConflict && categories.length > 1 ? ['facility_category'] : [],
      geographicConflict && cities.length > 1 ? ['geography'] : []))];
  return {
    version: VERSION, tenantId: TENANT, candidateId: Number(candidate.id), premisesKey: premisesKey(candidate),
    facilityIdentity: identity.status, facilityCategory: approvedCategory ? categories[0] : 'unknown',
    approvedGeography: approvedGeography ? `${cities[0]}, NH` : 'unknown',
    serviceSegment: supported ? segment : 'unknown', potentialServiceApplicability: supported ? 'supported' : 'unknown',
    targetProfileFit: supported ? 'supported' : 'unknown',
    maturity: supported ? 'relationship_prospect' : 'source_identity_review',
    commercial, conflicts, evidenceRecordIds: [...new Set([...identity.refs, ...category.refs, ...geography.refs])],
    unresolved: supported ? ['purchasing_authority','procurement_relationship','outsourced_cleaning',
      'confirmed_cleaning_scope','commercial_relevance','buying_signal'] : ['facility_identity','target_profile_fit'],
    enrichmentReviewRecommendation: supported ? 'separate_governed_review' : 'none',
    definitiveCommercialQualification: 'unchanged', outreachPreparationReadiness: 'unauthorized',
    outreachAuthorization: 'unauthorized',
  };
}
function currentProjection(candidate, records) {
  const assessment = evaluateCandidate(candidate, records);
  const { outreachAuthorization, outreachPreparationReadiness, ...nonExecutable } = assessment;
  return { ...nonExecutable, assessmentHistory: records.filter(r => r.kind === 'assessment')
    .map(r => ({ id: r.id, version: r.assessment_version, finding: r.finding, evidenceRecordIds: r.evidence_record_ids,
      conflictRecordIds: r.conflict_record_ids })), evidenceConflicts: records.filter(r => (r.conflict_record_ids || []).length)
    .map(r => ({ id: r.id, conflictsWith: r.conflict_record_ids })) };
}
module.exports = { VERSION, TENANT, canonical, sha256, recordHash, normalizedAddress, researchFacilityId,
  premisesKey, evaluateCandidate, currentProjection };
