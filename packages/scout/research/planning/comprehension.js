'use strict';

/**
 * Model-driven objective comprehension. The model restates what the operator's
 * approved objective is asking Scout to find, in closed fields. It can only
 * NARROW the approved mission (categories/cities must be subsets), never widen
 * it, and it carries no budget, provider, flag or approval field.
 */

const { PlanningContractError, CATEGORIES, LIMITS } = require('./contracts');

const COMPREHENSION_VERSION = 'scout_objective_comprehension_v1';
const AMBIGUITY_KINDS = Object.freeze(['buyer_definition', 'geography', 'event_type', 'volume_target', 'other']);

const fail = (code, detail) => { throw new PlanningContractError(code, detail); };
const obj = (v, w) => { if (!v || typeof v !== 'object' || Array.isArray(v)) fail('planning_bad_type', w); return v; };
function exact(v, keys, w) {
  obj(v, w);
  for (const k of Object.keys(v)) if (!keys.includes(k)) fail('planning_unknown_field', `${w}.${k}`);
  for (const k of keys) if (!(k in v)) fail('planning_missing_field', `${w}.${k}`);
}
const text = (v, w, max = LIMITS.maxString) => {
  if (typeof v !== 'string') fail('planning_bad_type', w);
  const t = v.trim(); if (!t) fail('planning_empty_string', w); if (t.length > max) fail('planning_string_too_long', w); return t;
};
const list = (v, w, max) => { if (!Array.isArray(v)) fail('planning_bad_type', w); if (v.length > max) fail('planning_list_too_long', w); return v; };

function validateComprehension(raw) {
  exact(raw, ['version', 'objectiveRef', 'restatement', 'targetBuyer', 'categories', 'cities', 'successCriteria', 'ambiguities'], 'comprehension');
  if (raw.version !== COMPREHENSION_VERSION) fail('planning_bad_version', String(raw.version).slice(0, 40));
  exact(raw.objectiveRef, ['missionId', 'targetingHash'], 'comprehension.objectiveRef');
  return {
    version: COMPREHENSION_VERSION,
    objectiveRef: { missionId: text(raw.objectiveRef.missionId, 'comprehension.objectiveRef.missionId', LIMITS.maxScopeId), targetingHash: text(raw.objectiveRef.targetingHash, 'comprehension.objectiveRef.targetingHash', 128) },
    restatement: text(raw.restatement, 'comprehension.restatement'),
    targetBuyer: text(raw.targetBuyer, 'comprehension.targetBuyer'),
    categories: list(raw.categories, 'comprehension.categories', 8).map((c, i) => { if (!CATEGORIES.includes(c)) fail('planning_bad_enum', `comprehension.categories[${i}]`); return c; }),
    cities: list(raw.cities, 'comprehension.cities', 20).map((c, i) => text(c, `comprehension.cities[${i}]`, 80)),
    successCriteria: list(raw.successCriteria, 'comprehension.successCriteria', 6).map((c, i) => text(c, `comprehension.successCriteria[${i}]`)),
    ambiguities: list(raw.ambiguities, 'comprehension.ambiguities', 6).map((a, i) => {
      exact(a, ['kind', 'question'], `comprehension.ambiguities[${i}]`);
      if (!AMBIGUITY_KINDS.includes(a.kind)) fail('planning_bad_enum', `comprehension.ambiguities[${i}].kind`);
      return { kind: a.kind, question: text(a.question, `comprehension.ambiguities[${i}].question`) };
    }),
  };
}

const norm = (s) => String(s || '').toLowerCase().replace(/\s+/g, ' ').trim();

/** The comprehension may narrow the approved mission, never widen it; ambiguities do not block, they are reported. */
function validateComprehensionAgainstMission(c, mission) {
  const findings = [];
  if (c.objectiveRef.missionId !== mission.missionId || c.objectiveRef.targetingHash !== mission.targetingHash) findings.push({ code: 'objective_mismatch', path: 'objectiveRef' });
  if (!c.categories.length) findings.push({ code: 'no_category', path: 'categories' });
  c.categories.forEach((x, i) => { if (!mission.categories.has(x)) findings.push({ code: 'category_not_authorized', path: `categories[${i}]` }); });
  if (!c.cities.length) findings.push({ code: 'no_city', path: 'cities' });
  const allowed = new Set([...mission.cities].map(norm));
  c.cities.forEach((x, i) => { if (!allowed.has(norm(x))) findings.push({ code: 'city_not_authorized', path: `cities[${i}]` }); });
  return { ok: findings.length === 0, findings };
}

module.exports = { COMPREHENSION_VERSION, AMBIGUITY_KINDS, validateComprehension, validateComprehensionAgainstMission };
