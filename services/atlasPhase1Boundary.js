'use strict';

// Offline PLAN-010/SPEC-098 contract proof. No registry, router, database,
// provider, publisher, queue, or worker imports are permitted here.
const { createHash } = require('node:crypto');
const { canonical, DIGEST, instant, sortRefs } = require('./atlasCanonicalContracts');
const { RESULT_STATUSES } = require('../packages/max/specialistDelegation/Types');
const { evidence: validateEvidence } = require('./atlasArtifactValidators');

function fail(code) { const error = new Error(`atlas_phase1_${code}`); error.code = `atlas_phase1_${code}`; throw error; }
function required(value, name) { if (typeof value !== 'string' || !value.trim()) fail(`${name}_required`); return value; }
function array(value, name) { if (!Array.isArray(value)) fail(`${name}_required`); return value; }
function sameScope(value, scope) {
  if (!value || value.tenantId !== scope.tenantId || value.missionId !== scope.missionId)
    fail('scope_invalid');
}
function artifactRef(value, scope) {
  sameScope(value, scope);
  for (const key of ['logicalId','physicalId','artifactType']) required(value[key], `ref_${key}`);
  if (!Number.isSafeInteger(value.version) || value.version < 1 || !DIGEST.test(value.digest)
      || !Array.isArray(value.inputRefs)) fail('reference_invalid');
  if (value.version > 1 && !value.parent || value.version === 1 && value.parent != null)
    fail('reference_parent_invalid');
  return value;
}
function trustedContext(resolveContext, request, operation) {
  if (typeof resolveContext !== 'function') fail('trusted_resolver_required');
  const context = resolveContext(request, operation);
  if (!context || !context.principalId || !context.tenantId || !context.missionId
      || context.runtimeOwner !== 'amo' || !Array.isArray(context.permissions)
      || !context.permissions.includes(operation)) fail('authorization_required');
  return context;
}
function fingerprint(delegation) {
  const fields = {
    schema:'atlas.delegation.input.v1', tenantId:delegation.tenantId,
    missionId:delegation.missionId, runtimeOwner:delegation.runtimeOwner,
    objectiveRef:delegation.objectiveRef, specialist:delegation.specialist,
    capability:delegation.capability, operation:delegation.operation,
    authority:delegation.authority, inputRefs:sortRefs(delegation.inputRefs),
    evidenceRefs:sortRefs(delegation.evidenceRefs), constraints:delegation.constraints,
    expectedOutputType:delegation.expectedOutputType, requestedBy:'max',
  };
  if (delegation.requestedAt) fields.requestedAt=instant(delegation.requestedAt);
  if (delegation.artifactTarget) fields.artifactTarget=delegation.artifactTarget;
  return `sha256:${createHash('sha256').update('PF-ATLAS-DELEGATION/v1\n'+canonical(fields)).digest('hex')}`;
}
function validateDelegation(delegation, context) {
  sameScope(delegation, context);
  if (delegation.runtimeOwner !== 'amo' || delegation.requestedBy !== 'max'
      || context.principalId !== 'max') fail('max_owner_required');
  for (const key of ['id','specialist','capability','operation','expectedOutputType']) required(delegation[key], key);
  if (!['observe','recommend','draft'].includes(delegation.authority)) fail('authority_invalid');
  artifactRef(delegation.objectiveRef, context);
  array(delegation.inputRefs,'input_refs').forEach((ref)=>artifactRef(ref,context));
  array(delegation.evidenceRefs,'evidence_refs').forEach((ref)=>validateEvidence(ref,context));
  array(delegation.constraints,'constraints');
  if (delegation.artifactTarget) {
    required(delegation.artifactTarget.logicalId,'artifact_logical_id');
    if (!Number.isSafeInteger(delegation.artifactTarget.version)
        || delegation.artifactTarget.version<1) fail('artifact_version_invalid');
    if (delegation.artifactTarget.version>1) {
      artifactRef(delegation.artifactTarget.parentRef,context);
      if (delegation.artifactTarget.parentRef.logicalId!==delegation.artifactTarget.logicalId
          || delegation.artifactTarget.parentRef.version!==delegation.artifactTarget.version-1)
        fail('artifact_parent_invalid');
    } else if (delegation.artifactTarget.parentRef) fail('artifact_parent_invalid');
  }
  if (delegation.idempotencyKey !== fingerprint(delegation)) fail('idempotency_mismatch');
  return true;
}
function validateResult(result, delegation, context, resolveArtifact) {
  sameScope(result,context);
  if (result.delegationId !== delegation.id || result.specialist !== delegation.specialist
      || result.capability !== delegation.capability || result.operation !== delegation.operation)
    fail('result_delegation_mismatch');
  required(result.id,'result_id');
  if (!RESULT_STATUSES.includes(result.status)) fail('result_status_invalid');
  if ('authority' in result || 'transition' in result || 'actionsTaken' in result)
    fail('result_authority_expansion');
  array(result.outputRefs,'output_refs'); array(result.evidenceRefs,'evidence_refs');
  array(result.established,'established'); array(result.unknowns,'unknowns');
  array(result.blockingReasons,'blocking_reasons');
  for (const ref of result.outputRefs) {
    artifactRef(ref,context);
    if (ref.artifactType !== delegation.expectedOutputType) fail('output_type_invalid');
    const stored = resolveArtifact(ref,context);
    if (!stored || stored.digest !== ref.digest || stored.physicalId !== ref.physicalId
        || stored.tenantId !== context.tenantId || stored.missionId !== context.missionId)
      fail('output_integrity_invalid');
  }
  for (const ref of result.evidenceRefs) validateEvidence(ref,context);
  return true;
}
function evaluate(delegation,result,context,resolveArtifact) {
  validateDelegation(delegation,context);
  validateResult(result,delegation,context,resolveArtifact);
  const accepted = result.status === 'completed' && result.outputRefs.length > 0
    && result.evidenceRefs.length > 0 && result.blockingReasons.length === 0;
  return { tenantId:context.tenantId,missionId:context.missionId,delegationId:delegation.id,
    resultId:result.id,acceptedForDecision:accepted,
    reason:accepted ? 'complete_evidenced_result' : result.status === 'completed'
      ? 'completed_result_missing_required_evidence_or_output' : `specialist_${result.status}`,
    uncertainties:[...result.unknowns],transition:null };
}
function validateTransition(transition,evaluation,context) {
  sameScope(transition,context);
  sameScope(evaluation,context);
  if (!evaluation.acceptedForDecision || transition.evaluationId !== evaluation.id
      || transition.authorizedBy !== 'max' || context.principalId !== 'max'
      || !context.permissions.includes('mission.transition')) fail('transition_authority_invalid');
  required(transition.authorizationRef,'authorization_ref');
  required(transition.from,'transition_from'); required(transition.to,'transition_to');
  array(transition.reasonCodes,'reason_codes');
  return true;
}
function createOfflineJournal(snapshot = []) {
  const events = [];
  const byId = new Map();
  function append(event) {
    required(event.id,'event_id'); required(event.tenantId,'tenant_id');
    required(event.missionId,'mission_id'); required(event.kind,'event_kind');
    required(event.actor,'event_actor'); instant(event.at);
    array(event.relatedRefs,'event_refs').forEach((ref)=>artifactRef(ref,event));
    const { digest: claimedDigest, previousDigest: claimedPrevious, ...base } = event;
    const bytes = canonical(base);
    if (byId.has(event.id)) {
      if (byId.get(event.id).bytes !== bytes) fail('event_replay_conflict');
      if (claimedDigest != null && (claimedDigest!==byId.get(event.id).event.digest
          || claimedPrevious!==byId.get(event.id).event.previousDigest)) fail('audit_integrity_invalid');
      return { ...byId.get(event.id).event, replay:true };
    }
    if (event.kind === 'delegation_created') {
      if (event.actor!=='max' || !event.delegation
          || event.delegationId!==event.delegation.id
          || event.idempotencyKey!==event.delegation.idempotencyKey) fail('delegation_event_invalid');
      validateDelegation(event.delegation,{tenantId:event.tenantId,missionId:event.missionId,
        principalId:'max',runtimeOwner:'amo'});
      const prior = events.find((old)=>old.kind==='delegation_created'
        && old.tenantId===event.tenantId && old.missionId===event.missionId
        && old.idempotencyKey===event.idempotencyKey);
      if (prior) return { ...JSON.parse(canonical(prior)),replay:true };
      if (events.some((old)=>old.kind==='delegation_created' && old.delegationId===event.delegationId))
        fail('delegation_replay_conflict');
    }
    if (event.kind === 'result_recorded') {
      const prior=events.find((old)=>old.kind==='delegation_created'
        && old.tenantId===event.tenantId && old.missionId===event.missionId
        && old.delegationId===event.delegationId);
      if (!prior || !event.result || event.resultId!==event.result.id
          || event.result.delegationId!==prior.delegationId
          || event.result.specialist!==prior.delegation.specialist
          || event.result.capability!==prior.delegation.capability
          || event.result.operation!==prior.delegation.operation
          || !RESULT_STATUSES.includes(event.result.status)
          || !Array.isArray(event.result.outputRefs) || !Array.isArray(event.result.evidenceRefs)
          || 'authority' in event.result || 'transition' in event.result) fail('result_event_invalid');
      if (events.some((old)=>old.kind==='result_recorded'
          && old.tenantId===event.tenantId && old.missionId===event.missionId
          && old.delegationId===event.delegationId)) fail('duplicate_result');
    }
    if (event.kind === 'evaluation_recorded') {
      const prior=events.find((old)=>old.kind==='result_recorded'
        && old.tenantId===event.tenantId && old.missionId===event.missionId
        && old.resultId===event.resultId && old.delegationId===event.delegationId);
      const canAccept=prior?.result.status==='completed' && prior.result.outputRefs.length>0
        && prior.result.evidenceRefs.length>0 && prior.result.blockingReasons?.length===0;
      if (event.actor!=='max' || !prior || event.acceptedForDecision!==canAccept)
        fail('evaluation_event_invalid');
    }
    if (event.kind === 'max_transition' && (event.actor!=='max'
        || !events.some((old)=>old.kind==='evaluation_recorded'
          && old.id===event.evaluationId && old.tenantId===event.tenantId
          && old.missionId===event.missionId && old.acceptedForDecision===true)))
      fail('transition_evaluation_missing');
    if (['approval_decision_recorded','package_invalidated'].includes(event.kind)) {
      artifactRef(event.packageRef,event);
      if (event.actor!=='max' || !events.some((old)=>old.kind==='package_sealed'
          && old.tenantId===event.tenantId && old.missionId===event.missionId
          && old.relatedRefs.some((ref)=>ref.physicalId===event.packageRef.physicalId
            && ref.digest===event.packageRef.digest))) fail('package_history_missing');
    }
    if (event.kind === 'approval_decision_recorded' && !['approved_for_internal_handoff','declined']
      .includes(event.decision)) fail('approval_decision_invalid');
    if (event.kind === 'handoff_recorded' && (event.actor!=='max'
        || !events.some((old)=>old.kind==='approval_decision_recorded'
          && old.id===event.approvalEventId && old.tenantId===event.tenantId
          && old.missionId===event.missionId && old.decision==='approved_for_internal_handoff'
          && old.packageRef.physicalId===event.packageRef?.physicalId
          && old.packageRef.digest===event.packageRef?.digest)
        || events.some((old)=>old.kind==='package_invalidated' && old.tenantId===event.tenantId
          && old.missionId===event.missionId && old.packageRef.physicalId===event.packageRef?.physicalId)))
      fail('handoff_approval_missing');
    const priorForScope=[...events].reverse().find((old)=>old.tenantId===event.tenantId
      && old.missionId===event.missionId);
    const previousDigest=priorForScope?.digest||null;
    const eventDigest=`sha256:${createHash('sha256')
      .update('PF-ATLAS-AUDIT/v1\n'+canonical({previousDigest,event:base})).digest('hex')}`;
    if (claimedDigest != null && (claimedDigest!==eventDigest || claimedPrevious!==previousDigest))
      fail('audit_integrity_invalid');
    const copy = { ...JSON.parse(bytes),previousDigest,digest:eventDigest };
    events.push(copy); byId.set(event.id,{bytes,event:copy});
    return { ...copy,replay:false };
  }
  snapshot.forEach(append);
  function history(tenantId,missionId) { return events.filter((event)=>event.tenantId===tenantId
    && event.missionId===missionId).map((event)=>JSON.parse(canonical(event))); }
  function state(tenantId,missionId) {
    const relevant=history(tenantId,missionId);
    const last=relevant.at(-1);
    const transition=[...relevant].reverse().find((event)=>event.kind==='max_transition');
    return { lastDurableEventId:last?.id||null, lastDurableKind:last?.kind||'none',
      missionState:transition?.state||'unknown',
      externalOutcome:relevant.some((event)=>event.kind==='external_outcome_unknown')?'unknown':'not_observed',
      history:relevant };
  }
  function packageStatus(packageRef,context) {
    artifactRef(packageRef,context);
    const scoped=history(packageRef.tenantId,packageRef.missionId);
    if (!scoped.some((event)=>event.kind==='package_sealed'
        && event.relatedRefs.some((ref)=>ref.physicalId===packageRef.physicalId
          && ref.digest===packageRef.digest))) fail('package_history_missing');
    const relevant=scoped.filter((event)=>
      event.packageRef?.physicalId===packageRef.physicalId && event.packageRef?.digest===packageRef.digest);
    const approval=[...relevant].reverse().find((event)=>event.kind==='approval_decision_recorded');
    const invalidated=relevant.some((event)=>event.kind==='package_invalidated');
    return {applicable:!invalidated,invalidated,approvalEventId:approval?.id||null,
      decision:approval?.decision||null};
  }
  return Object.freeze({append,history,state,packageStatus,snapshot:()=>JSON.parse(canonical(events))});
}
module.exports={trustedContext,fingerprint,validateDelegation,validateResult,evaluate,
  validateTransition,createOfflineJournal};
