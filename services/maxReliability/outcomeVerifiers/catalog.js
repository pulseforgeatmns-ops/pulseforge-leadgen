'use strict';

/**
 * MAX-P0-005 Package D-B -- the closed, versioned predicate catalog.
 *
 * A contract's success predicates are opaque strings; this table is the only thing that gives one a meaning: which verification kind
 * establishes it, at what evidence level, and which plan step it is ABOUT. The `subjectStep` lets the store verify a specialist step
 * against the predicates that concern it, while the canonical verifier re-verifies all of them. An id not listed here is
 * `unverifiable: predicate_not_in_catalog`; nothing infers a meaning from a name.
 *
 * The production table holds only kinds that serve the shipping Scout plan. The provider and inbound predicates exist for tests (no
 * production plan can reach an external action) and are never returned by the production lookup.
 */
const VERSION = 'ovr-catalog:v1';
const freeze = (o) => Object.freeze(Object.fromEntries(Object.entries(o).map(([k, v]) => [k, Object.freeze({ ...v })])));

const PRODUCTION = freeze({
  lead_list_ready: { kind: 'discovery_evidence', requiredLevel: 'observed', subjectStep: 'observe' },
  evidence_verified: { kind: 'specialist_deliverable', requiredLevel: 'observed', subjectStep: 'recommend' },
  objective_state_committed: { kind: 'internal_mutation', requiredLevel: 'observed', subjectStep: 'recommend' },
  // MAX-P0-006: same verification KIND (the store's closed kind list is unchanged); the composite routes this predicate to the research ledger.
  research_candidates_verified_10: { kind: 'discovery_evidence', requiredLevel: 'observed', subjectStep: 'observe' },
  research_discovery_milestone_recorded_10: { kind: 'discovery_evidence', requiredLevel: 'observed', subjectStep: 'recommend' },
});
const TEST_ONLY = freeze({
  provider_request_accepted: { kind: 'provider_acceptance', requiredLevel: 'accepted', subjectStep: 'recommend' },
  provider_message_delivered: { kind: 'provider_acceptance', requiredLevel: 'delivered', subjectStep: 'recommend' },
  customer_response_received: { kind: 'inbound_effect', requiredLevel: 'business_outcome', subjectStep: 'recommend' },
});
const has = (table, id) => typeof id === 'string' && Object.prototype.hasOwnProperty.call(table, id);

/** Own-property lookup only (no prototype keys). Returns a frozen entry or null. */
function resolve(predicateId, { testOnly = false } = {}) {
  if (has(PRODUCTION, predicateId)) return PRODUCTION[predicateId];
  if (testOnly && has(TEST_ONLY, predicateId)) return TEST_ONLY[predicateId];
  return null;
}
const productionPredicates = () => Object.keys(PRODUCTION);
const productionKinds = () => [...new Set(Object.values(PRODUCTION).map((e) => e.kind))];

module.exports = { VERSION, PRODUCTION, TEST_ONLY, resolve, productionPredicates, productionKinds };
