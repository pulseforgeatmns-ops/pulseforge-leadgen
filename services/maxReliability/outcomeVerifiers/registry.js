'use strict';

/**
 * MAX-P0-005 Package D-B -- the closed, versioned verifier registry. A frozen table built at module load: there is NO runtime
 * registration API. Production resolution is default-deny: nothing resolves unless MAX_OBJECTIVE_VERIFIERS=true (read at call time,
 * default off) AND the id is in the code-level production allowlist. Provider and inbound verification are not in the production
 * registry or catalog; tests build them explicitly with `createCompositeSource({ testOnly: true })`.
 */
const catalog = require('./catalog');
const { createCompositeSource } = require('./composite');

const COMPOSITE_ID = 'ovr:composite:v1';
const VERIFIERS = Object.freeze({ [COMPOSITE_ID]: createCompositeSource({ id: COMPOSITE_ID }) });
const PRODUCTION_ALLOWLIST = Object.freeze([COMPOSITE_ID]);

const enabled = (env = process.env) => String(env.MAX_OBJECTIVE_VERIFIERS || '').toLowerCase() === 'true';
const own = (table, key) => typeof key === 'string' && Object.prototype.hasOwnProperty.call(table, key);

function resolveVerdictSource(sourceId, env = process.env) {
  if (!enabled(env) || !PRODUCTION_ALLOWLIST.includes(sourceId) || !own(VERIFIERS, sourceId)) return null;
  return VERIFIERS[sourceId];
}
/** The trusted requirement the STORE applies: kind, required level and subject step. Registration of a source never creates one. */
function resolvePredicateRequirement(predicateId, env = process.env) {
  if (!enabled(env)) return null;
  const e = catalog.resolve(predicateId);
  return e ? { kind: e.kind, requiredLevel: e.requiredLevel, subjectStep: e.subjectStep } : null;
}

module.exports = { COMPOSITE_ID, PRODUCTION_ALLOWLIST, VERIFIERS, enabled, resolveVerdictSource, resolvePredicateRequirement };
