'use strict';

/**
 * MAX-P0-005 PR-B2-R1: the one authoritative context assembly used by BOTH the
 * admission adapter (pre-lock sufficiency decision) and the durable store (the
 * binding, transaction-consistent decision made under the root and objective
 * locks). Sharing it means the adapter's verdict can never silently differ from
 * the store's, and no caller can substitute a reader: the only inputs are
 * database rows the caller already read authoritatively and a database client.
 *
 * Evidence is read through objectiveEvidenceReader (genuine READ ONLY
 * transaction). Root and objective rows are the rows the caller holds (the
 * store passes the rows it has locked). Nothing here writes.
 */
const X = require('../../packages/max/objectiveOrchestration/ObjectiveContextAssembler');
const { createObjectiveEvidenceReaders } = require('./objectiveEvidenceReader');

const CONTEXT_STEP = 'observe';
const SCOUT_NEED = 'acquisition_intelligence';

function iso(value) {
  const d = value instanceof Date ? value : new Date(value);
  return Number.isNaN(d.getTime()) ? null : d;
}

/**
 * @param {{ db: object, tenantId: string, rootTaskId: string, objectiveId: string, contract: object,
 *   objective: { id: string, tenantId: string, status: string, updatedAt: Date|string, context: object },
 *   now: Date, evidenceNeeds?: { domains: string[], minItems: number } }} args
 */
async function assembleAuthoritativeContext(args) {
  const { db, tenantId, rootTaskId, objectiveId, contract, objective, now } = args;
  const needs = args.evidenceNeeds === undefined ? { domains: [], minItems: 0 } : args.evidenceNeeds;
  const retrievedAt = now.toISOString();
  const evidence = createObjectiveEvidenceReaders({ db, now });
  const readers = {
    async root() { return { tenantId, objectiveId, rootTaskId, role: 'root', contract, retrievedAt }; },
    async objective() {
      const updated = iso(objective.updatedAt);
      return { id: String(objective.id), tenantId: String(objective.tenantId), status: objective.status,
        updatedAt: updated, context: objective.context, retrievedAt };
    },
    evidence: evidence.evidence,
    evidenceByRef: evidence.evidenceByRef,
  };
  return X.assembleObjectiveContext({
    tenantId, objectiveId, rootTaskId, now,
    steps: [{ stepId: CONTEXT_STEP, capabilityNeed: SCOUT_NEED, evidenceNeeds: needs }],
  }, readers);
}

module.exports = { assembleAuthoritativeContext, CONTEXT_STEP, SCOUT_NEED };
