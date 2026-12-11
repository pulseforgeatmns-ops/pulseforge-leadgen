'use strict';

const { fingerprint, canonical } = require('../objectiveOrchestration/ObjectiveContract');
const { fingerprintSketchRequest, validateSketchExecutionRequestV1 } = require('./Contract');
const { validateSketchAdmissionContextSnapshotV1 } = require('./StageAContracts');

function bad(field) { const e = new Error(`Invalid Sketch turn: ${field}`); e.code = 'sketch_turn_invalid'; throw e; }
function exact(value, fields, at) {
  const keys=value && typeof value==='object' ? Reflect.ownKeys(value) : [];
  if (!value || typeof value !== 'object' || Array.isArray(value)
      || ![Object.prototype,null].includes(Object.getPrototypeOf(value))
      || keys.some(key=>typeof key!=='string') || keys.sort().join() !== [...fields].sort().join()) bad(at);
  for (const key of fields) if (!Object.hasOwn(Object.getOwnPropertyDescriptor(value,key)||{},'value')) bad(`${at}.${key}`);
}
function validateSketchTurnPolicyV1(value) {
  if (!process.env.NODE_TEST_CONTEXT) bad('policy_unapproved');
  exact(value, ['schemaVersion','mode','maxTurns','maxActiveTurns','synthetic'], 'policy');
  if (value.schemaVersion !== 'sketch.turn-policy.v1' || value.mode !== 'sketch_turns_v1' || value.synthetic !== true
      || !Number.isSafeInteger(value.maxTurns) || value.maxTurns < 1
      || !Number.isSafeInteger(value.maxActiveTurns) || value.maxActiveTurns < 1
      || value.maxActiveTurns > value.maxTurns) bad('policy');
  return Object.freeze({ ...value });
}
function createSketchTurnRequest(snapshot, {cerId,taskId,delegationId}) {
  const s = validateSketchAdmissionContextSnapshotV1(snapshot);
  const {pins: _pins, ...context} = s.context;
  const request = {schemaVersion:'sketch.execution.v1',requestId:cerId,taskId,delegationId,
    tenantId:s.tenantId,objective:s.objective,actor:s.actor,source:s.source,
    capability:s.capability,authority:s.authority,target:s.target,baseline:s.baseline,
    context,limits:s.limits,publication:null,
    idempotency:{logicalKey:s.logicalRequestKey,requestFingerprint:''}};
  request.idempotency.requestFingerprint = fingerprintSketchRequest(request);
  return validateSketchExecutionRequestV1(request);
}
function validateSketchObjectiveTurnV1(row, snapshot) {
  const request = validateSketchExecutionRequestV1(row.finalized_request);
  const s = validateSketchAdmissionContextSnapshotV1(snapshot);
  const expected = createSketchTurnRequest(s,{cerId:row.cer_id,taskId:String(row.child_task_id),delegationId:String(row.delegation_id)});
  if (row.tenant_id !== s.tenantId || row.logical_request_key !== s.logicalRequestKey
      || typeof row.turn_id !== 'string' || !/^[a-f0-9-]{36}$/.test(row.turn_id)
      || row.objective_id !== s.objective.id || row.site_id !== s.target.siteId
      || row.cer_id !== request.requestId || String(row.child_task_id) !== request.taskId
      || String(row.delegation_id) !== request.delegationId || row.snapshot_hash !== s.canonicalHash
      || row.execution_fingerprint !== request.idempotency.requestFingerprint
      || row.capability !== request.capability || row.authority !== request.authority
      || (row.parent_revision_id || null) !== s.baseline.siteRevisionId
      || (row.source_hash || null) !== s.baseline.contentHash
      || canonical(request) !== canonical(expected)
      || row.synthetic !== true) bad('binding');
  return Object.freeze({ request, ordinal:Number(row.ordinal), rootTaskId:String(row.root_task_id) });
}
module.exports = {validateSketchTurnPolicyV1,createSketchTurnRequest,validateSketchObjectiveTurnV1,fingerprint};
