'use strict';

/**
 * Phase 1 interface only. This module is deliberately absent from the
 * SpecialistDelegation ADAPTERS map and performs no provider, storage or host I/O.
 */
const { validateSketchExecutionRequestV1, validateSketchResultV1 } = require('./Contract');

function runSketchAdapter(input, now = new Date().toISOString()) {
  const request = validateSketchExecutionRequestV1(input);
  return validateSketchResultV1({
    schemaVersion: 'sketch.result.v1',
    requestId: request.requestId, delegationId: request.delegationId,
    taskId: request.taskId, tenantId: request.tenantId, capability: request.capability,
    status: 'blocked', summary: 'Sketch execution is not enabled.',
    contributions: [], artifactRefs: [], evaluation: null, metering: [],
    verification: { state: 'pending', verifierRef: null, evidenceRefs: [] },
    errors: [{ code: 'sketch_adapter_unavailable', phase: 'admission', retryClass: 'none',
      safeMessage: 'Sketch execution requires a separately approved callable adapter.', evidenceRefs: [] }],
    startedAt: now, completedAt: now,
  }, request);
}

module.exports = { runSketchAdapter };
