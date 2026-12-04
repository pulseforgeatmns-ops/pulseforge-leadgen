'use strict';

/**
 * MAX-P0-006 -- the Tenant 10 research objective's candidate context, derived ONLY from the approved research mission that the
 * installed (open) research-only grant is bound to. Nothing here is operator-supplied or hardcoded: geography = the mission's stored
 * `structuredMission.geography.cities`, segments = its stored `structuredMission.market.eligibleSubsegments`.
 *
 * Fails closed (throws a ResearchObjectiveContextError with a stable code) BEFORE any objective or root task is persisted when the
 * grant, the mission integrity (hash / targeting hash / research-only flags / program binding), the approved ICP, or the context
 * schema the admission assembler will enforce (ObjectiveContextAssembler CANDIDATE_POLICY.acquisition_intelligence) is not satisfied.
 */
const crypto = require('crypto');
const A = require('../../packages/max/objectiveOrchestration/ObjectiveContextAssembler');

class ResearchObjectiveContextError extends Error {
  constructor(code, detail) { super(detail ? `${code}: ${detail}` : code); this.name = 'ResearchObjectiveContextError'; this.code = code; }
}
const fail = (code, detail) => { throw new ResearchObjectiveContextError(code, detail); };
const CONTROL = /[\u0000-\u001f\u007f-\u009f\u2028\u2029]/;

function canonicalList(field, value) {
  if (!Array.isArray(value) || value.length === 0) fail('research_context_missing', field);
  if (value.length > A.MAX_CANDIDATE_ITEMS) fail('research_context_invalid', `${field}_too_many`);
  const out = [];
  for (let i = 0; i < value.length; i += 1) {
    if (!Object.prototype.hasOwnProperty.call(value, i)) fail('research_context_invalid', `${field}_sparse`);
    const item = value[i];
    if (typeof item !== 'string') fail('research_context_invalid', `${field}_not_string`);
    const s = item.trim();
    if (!s || s !== item || s.length > A.MAX_CANDIDATE_ITEM_CHARS || CONTROL.test(s)) fail('research_context_invalid', `${field}_item`);
    out.push(s);
  }
  if (new Set(out).size !== out.length) fail('research_context_invalid', `${field}_duplicate`);
  return out;
}

/**
 * Pure: stored mission row -> the exact context the objective is created with. Sorted like the assembler's own normalisation so
 * the persisted context equals what admission reads back.
 */
function deriveObjectiveContext(stored, { approved } = {}) {
  const structured = stored && stored.payload && stored.payload.structuredMission;
  if (!structured || typeof structured !== 'object') fail('research_context_missing', 'structuredMission');
  const geography = canonicalList('geography', structured.geography && structured.geography.cities).slice().sort();
  const segments = canonicalList('segments', structured.market && structured.market.eligibleSubsegments).slice().sort();
  const context = { geography, segments };
  if (Buffer.byteLength(JSON.stringify(context), 'utf8') > A.MAX_CANDIDATE_BYTES) fail('research_context_invalid', 'too_large');
  if (approved) {
    const same = (a, b) => JSON.stringify([...a].sort()) === JSON.stringify([...b].sort());
    if (!same(geography, approved.SERVICE_CITIES) || !same(segments, approved.ELIGIBLE_SUBSEGMENTS)) fail('research_context_mismatch', 'approved_icp');
  }
  return context;
}

/** Deterministic objective id: one research objective per (tenant 10, grant, research mission). Same shape as deterministicUuid. */
function deterministicObjectiveId({ grantId, researchMissionId, researchMissionHash }) {
  const parts = ['max-p0-006-research-objective:v1', '10', grantId, researchMissionId, researchMissionHash];
  const h = crypto.createHash('sha256').update(parts.map((p) => `${String(p).length}:${p}`).join('|')).digest('hex');
  return `${h.slice(0, 8)}-${h.slice(8, 12)}-5${h.slice(13, 16)}-${((parseInt(h.slice(16, 18), 16) & 0x3f) | 0x80).toString(16)}${h.slice(18, 20)}-${h.slice(20, 32)}`;
}

/**
 * Read-only. The single open Tenant 10 grant -> its manifest-bound research mission (integrity verified by the same loader the grant
 * itself uses) -> derived context and deterministic objective id. Never writes.
 */
async function resolveResearchObjectiveContext(pool, { env = process.env } = {}) {
  const grants = await pool.query("SELECT grant_id, manifest, program_id, mission_id FROM scout_research_only_grants WHERE tenant_id='10' AND revoked_at IS NULL");
  if (grants.rows.length !== 1) fail('research_context_grant', grants.rows.length ? 'multiple_open_grants' : 'no_open_grant');
  const grant = grants.rows[0], manifest = grant.manifest || {};
  if (!manifest.researchMissionId || !manifest.researchMissionHash) fail('research_context_grant', 'manifest_mission_binding');
  let stored;
  try {
    stored = await require('../scoutResearchMission').loadResearchMission(pool,
      { id: manifest.researchMissionId, missionHash: manifest.researchMissionHash, program: { id: grant.program_id, source_mission_id: grant.mission_id }, lock: false });
  } catch (e) { fail('research_context_mission_integrity', e && e.code || 'research_mission_changed'); }
  const context = deriveObjectiveContext(stored, { approved: require('../../scripts/activateAnchorFacilityBuyerMission') });
  return { grantId: grant.grant_id, researchMissionId: stored.id, researchMissionHash: stored.mission_hash, context,
    objectiveId: deterministicObjectiveId({ grantId: grant.grant_id, researchMissionId: stored.id, researchMissionHash: stored.mission_hash }) };
}

module.exports = { ResearchObjectiveContextError, deriveObjectiveContext, deterministicObjectiveId, resolveResearchObjectiveContext };
