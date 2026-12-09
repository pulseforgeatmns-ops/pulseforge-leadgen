'use strict';

/**
 * Canonical Execution Router's Max-owned Sketch ingress. Phase 1 admits no
 * durable work: ObjectiveContract/Selection remain closed to Sketch and its
 * registry entries are non-callable. No caller-supplied dependency can open it.
 */
const { validateSketchExecutionRequestV1, CAPABILITY_AUTHORITY, SketchContractError } = require('./Contract');
const { createDefaultCapabilityRegistry } = require('../specialistDelegation/CapabilityRegistry');

function deny(field) { throw new SketchContractError('sketch_admission_denied', field); }

function reviewSketchAdmission(cer, context = {}) {
  if (!cer || cer.intent !== 'SKETCH_ADMISSION' || !Object.isFrozen(cer)) deny('cer');
  if (cer.missionId !== null || cer.runtimeOwner !== 'max_objective') deny('runtimeOwner');
  if (!context.tenantId || !context.authorizedTenantId
      || String(context.tenantId) !== String(context.authorizedTenantId)) deny('tenant');
  if (!cer.payload || Object.keys(cer.payload).length !== 1 || !cer.payload.sketch) deny('payload');
  const request = validateSketchExecutionRequestV1(cer.payload.sketch);
  if (request.requestId !== cer.id || request.source !== cer.source
      || request.actor.id !== cer.operatorId || request.tenantId !== String(context.tenantId)
      || cer.objective !== request.objective.id
      || String(cer.metadata.tenantId || '') !== request.tenantId) deny('binding');
  const capability = createDefaultCapabilityRegistry().get('sketch', request.capability);
  if (!capability || !capability.authoritySupported.includes(CAPABILITY_AUTHORITY[request.capability])) deny('capability');
  // ObjectiveContract and SpecialistSelection remain unchanged and closed.
  // No task or delegation can be admitted through this review-only seam.
  return Object.freeze({ admitted: false, status: 'blocked', reason: 'sketch_phase1_noncallable',
    requestId: cer.id, tenantId: request.tenantId, objectiveId: request.objective.id,
    capability: request.capability, authority: request.authority });
}

module.exports = { reviewSketchAdmission };
