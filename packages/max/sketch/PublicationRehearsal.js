'use strict';

/** Controlled Phase 8 execution seam. Not registered in Max, Express or a worker. */
const { validateSketchExecutionRequestV1 } = require('./Contract');
const { validateSketchPublicationApprovalV1,validateSketchPublicationCandidateV1,fingerprint } = require('./PublicationContracts');
const { validateSketchArtifactManifestV1,sha256 } = require('./ArtifactManifest');
const { isControlledPublicationAdapter } = require('./ControlledPublicationAdapter');
const { verifyControlledDeployment } = require('./PublicationVerifier');
function deny(code) { const e=new Error(code);e.code=code;throw e; }
const same=(...values)=>values.every(x=>x===values[0]);
function effectKey(candidate, phase) { return `sketch:${phase}:${candidate.candidateHash}`; }
function effectFingerprint(candidate, approval, phase) { return fingerprint({phase,candidateHash:candidate.candidateHash,approvalHash:approval.approvalHash}); }
function deploymentId(candidate) { return candidate.operation==='rollback' ? candidate.previousDeploymentId : `sketch-deploy:${candidate.candidateHash.slice(0,32)}`; }
function stageId(candidate) { return `sketch-stage:${candidate.candidateHash.slice(0,32)}`; }
function validateBindings(request, approval, candidate, now) {
  const r=validateSketchExecutionRequestV1(request), a=validateSketchPublicationApprovalV1(approval), c=validateSketchPublicationCandidateV1(candidate);
  if (r.capability!=='approved_publication' || r.authority!=='execute_after_approval') deny('sketch_publication_authority');
  if (!same(r.tenantId,a.tenantId,c.tenantId) || !same(r.objective.id,a.objectiveId,c.objectiveId)
      || a.candidateHash!==c.candidateHash || fingerprint(r.context.paigeMessageRefs)!==fingerprint(c.paigeMessageRefs)
      || !same(r.target.siteId,a.siteId,c.siteId) || !same(r.target.canonicalDestinationId,a.destinationId,c.destinationId)
      || !same(r.target.environmentId,a.environmentId,c.environmentId) || !same(r.actor.id,a.actor.id)
      || !same(r.actor.role,a.actor.role) || !same(r.taskId,a.taskId) || !same(r.delegationId,a.delegationId)
      || !same(r.publication.operation,a.operation,c.operation)
      || !same(r.baseline.siteRevisionId,a.sourceRevisionId,c.sourceRevisionId)
      || !same(r.baseline.parentArtifactId,a.sourceArtifactId,c.sourceArtifactId)
      || !same(r.publication.approvedManifestHash,a.sourceManifestHash,c.sourceManifestHash)
      || !same(r.publication.approvedArtifactHash,a.sourceContentHash,c.sourceContentHash)
      || !same(r.publication.approvedDestinationId,a.destinationId,c.destinationId)
      || !same(r.publication.approvalId,a.approvalId)
      || !same(r.publication.expiresAt,a.expiresAt)
      || !same(a.expectedLiveDeploymentId,c.expectedLiveDeploymentId)
      || !same(a.previousDeploymentId,c.previousDeploymentId)
      || !same(r.baseline.contentHash,c.sourceContentHash)
      || r.target.routeSet.length!==c.routes.length || r.target.routeSet.some(x=>!c.routes.includes(x))) deny('sketch_publication_binding');
  if (a.revokedAt!==null) deny('sketch_approval_revoked');
  if (Date.parse(a.issuedAt)>now || Date.parse(a.expiresAt)<=now) deny('sketch_approval_expired');
  return {request:r,approval:a,candidate:c};
}
function dependencies(d) {
  if (!isControlledPublicationAdapter(d.adapter) || typeof d.canonicalAdmission?.assertAdmitted!=='function'
      || typeof d.actorAuthority?.assertAuthorized!=='function' || typeof d.approvalStore?.loadApproval!=='function'
      || typeof d.taskOwner?.requireOwner!=='function'
      || typeof d.ledger?.claim!=='function' || typeof d.ledger?.markDispatchAttempted!=='function'
      || typeof d.ledger?.recordProviderResult!=='function' || typeof d.ledger?.markOutcomeUnknown!=='function'
      || typeof d.ledger?.reconcile!=='function' || typeof d.sourceStore?.getArtifact!=='function'
      || typeof d.journal?.append!=='function' || typeof d.journal?.get!=='function') deny('sketch_publication_dependencies_unavailable');
}
async function authorize(d, r, a, c, fence) {
  if (!fence || fence.taskId!==r.taskId || fence.fenceEpoch!==a.fenceEpoch || !fence.ownershipToken) deny('sketch_stale_fence');
  const stored=validateSketchPublicationApprovalV1(await d.approvalStore.loadApproval({tenantId:a.tenantId,approvalId:a.approvalId}));
  if (stored.approvalHash!==a.approvalHash || stored.revokedAt!==null || Date.parse(stored.expiresAt)<=Date.now()) deny('sketch_approval_unavailable');
  const admitted=await d.canonicalAdmission.assertAdmitted(r);
  if (admitted!==true) deny('sketch_canonical_admission_required');
  const allowed=await d.actorAuthority.assertAuthorized({actor:a.actor,operation:a.operation,tenantId:a.tenantId,destinationId:a.destinationId});
  if (allowed!==true) deny('sketch_publication_actor_forbidden');
  const owner=await d.taskOwner.requireOwner({tenantId:r.tenantId,...fence});
  if (!owner || owner.tenantId!==r.tenantId || owner.id!==r.taskId || owner.objectiveId!==r.objective.id
      || owner.fenceEpoch!==fence.fenceEpoch || owner.ownershipToken!==fence.ownershipToken) deny('sketch_stale_fence');
  const item=await d.sourceStore.getArtifact({authenticated:true,tenantId:r.tenantId,actorId:a.actor.id},
    {tenantId:r.tenantId,artifactId:c.sourceArtifactId});
  const m=validateSketchArtifactManifestV1(item?.manifest);
  if (m.kind!=='source_bundle' || m.tenantId!==r.tenantId || m.objectiveId!==r.objective.id
      || m.siteId!==c.siteId || m.revisionId!==c.sourceRevisionId || m.artifactId!==c.sourceArtifactId
      || m.manifestHash!==c.sourceManifestHash || m.blob.sha256!==c.sourceContentHash
      || !Buffer.isBuffer(item.bytes) || sha256(item.bytes)!==c.sourceContentHash) deny('sketch_publication_source_integrity');
  return item.bytes;
}
async function effect(d,{request,approval,candidate,fence,phase,invoke,inspect}) {
  const idempotencyKey=effectKey(candidate,phase), requestFingerprint=effectFingerprint(candidate,approval,phase);
  const claim=await d.ledger.claim({tenantId:request.tenantId,idempotencyKey,actionKind:`sketch_${phase}`,
    requestFingerprint,taskId:request.taskId,subjectRef:`${candidate.siteId}:${candidate.destinationId}`,
    provider:'sketch_controlled_fixture'});
  if (claim.outcome==='blocked') return {state:'uncertain',reason:claim.code||'claim_blocked'};
  if (claim.outcome==='replay') {
    const observed=await inspect();
    return observed ? {state:'acknowledged',replay:true,observed} : {state:'uncertain',reason:'acknowledged_without_independent_observation'};
  }
  if (claim.outcome!=='claimed' || !claim.ownerToken) deny('sketch_publication_ledger_invalid');
  const marker={tenantId:request.tenantId,idempotencyKey,ownerToken:claim.ownerToken,taskFence:fence};
  try { await d.taskOwner.requireOwner({tenantId:request.tenantId,...fence}); await d.ledger.markDispatchAttempted(marker); }
  catch(error) { await d.ledger.releaseUndispatched?.(marker,'fence_or_marker_failed'); throw error; }
  try {
    const result=await invoke();
    await d.ledger.recordProviderResult(marker,{success:true,providerMessageId:result.stageId||result.deploymentId});
    return {state:'acknowledged',observed:result};
  } catch(error) {
    await d.ledger.markOutcomeUnknown(marker,error.code||'provider_exception');
    return {state:'uncertain',reason:'outcome_unknown'};
  }
}
async function executeControlledPublication({request,approval,candidate,fence,now=Date.now(),...d}) {
  dependencies(d);
  const bound=validateBindings(request,approval,candidate,now);const {request:r,approval:a,candidate:c}=bound;
  const append=record=>d.journal.append({tenantId:r.tenantId,objectiveId:r.objective.id,siteId:c.siteId,
    sourceRevisionId:c.sourceRevisionId,candidateHash:c.candidateHash,approvalHash:a.approvalHash,...record});
  const prior=await d.journal.get({tenantId:r.tenantId,candidateHash:c.candidateHash});
  if (prior?.candidateHash===c.candidateHash && prior?.approvalHash===a.approvalHash && prior?.state==='verified') return {...prior,replay:true};
  if (prior && prior.approvalHash!==a.approvalHash) deny('sketch_publication_replay_conflict');
  if (prior && ['uncertain','live_unverified','failed'].includes(prior.state)) return {...prior,replay:true};
  const sourceBytes=await authorize(d,r,a,c,fence);
  const destination=await d.adapter.inspectDestination(c);
  if (destination.liveDeploymentId!==c.expectedLiveDeploymentId) deny('sketch_stale_baseline');
  await d.adapter.validateCandidate(c);
  const staged=await effect(d,{...bound,fence,phase:'stage',invoke:()=>d.adapter.stage(c,stageId(c),sourceBytes),inspect:()=>d.adapter.inspectStage(c,stageId(c))});
  if (staged.state!=='acknowledged') return append({state:'uncertain',phase:'stage',reason:staged.reason});
  const stage=await d.adapter.inspectStage(c,stageId(c));
  if (!stage || stage.candidateHash!==c.candidateHash || stage.sourceManifestHash!==c.sourceManifestHash
      || stage.sourceContentHash!==c.sourceContentHash || stage.destinationId!==c.destinationId) deny('sketch_stage_integrity');
  await authorize(d,r,a,c,fence);
  if ((await d.adapter.inspectDestination(c)).liveDeploymentId!==c.expectedLiveDeploymentId) deny('sketch_stale_baseline');
  const activated=await effect(d,{...bound,fence,phase:'activate',invoke:()=>d.adapter.activate(c,stageId(c),deploymentId(c)),
    inspect:async()=>{const live=await d.adapter.inspectDestination(c);return live.liveDeploymentId===deploymentId(c)
      ? d.adapter.inspectDeployment(c,deploymentId(c)):null;}});
  if (activated.state!=='acknowledged') return append({state:'uncertain',phase:'activate',reason:activated.reason});
  let effectiveId;
  try { effectiveId=(await d.adapter.inspectDestination(c)).liveDeploymentId; }
  catch { return append({state:'uncertain',phase:'verification',reason:'destination_inspection_unavailable'}); }
  let verification;
  try { verification=await verifyControlledDeployment({inspector:d.adapter.inspector(),probe:d.probe,candidate:c,deploymentId:effectiveId}); }
  catch { return append({state:'uncertain',phase:'verification',deploymentId:effectiveId,reason:'independent_verification_unavailable'}); }
  const state=verification.state==='verified'?'verified':'live_unverified';
  if (state==='verified') await d.ledger.reconcile({tenantId:r.tenantId,idempotencyKey:effectKey(c,'activate'),resolution:'verified',
    evidence:{source:'sketch_independent_fixture_inspection',providerRef:effectiveId,evidenceHash:verification.evidenceHash}});
  return append({
    operation:c.operation,sourceRevisionId:c.sourceRevisionId,sourceManifestHash:c.sourceManifestHash,sourceContentHash:c.sourceContentHash,
    destinationId:c.destinationId,environmentId:c.environmentId,deploymentId:effectiveId,state,verification,
    receiptHash:fingerprint({candidateHash:c.candidateHash,approvalHash:a.approvalHash,deploymentId:effectiveId,verificationHash:verification.evidenceHash,state})});
}
async function reconcileControlledPublication({candidate,approval,journal,ledger,adapter,probe,reconciler,reviewAuthority}) {
  if (!isControlledPublicationAdapter(adapter) || !journal || !ledger || typeof reviewAuthority?.assertReconciliation!=='function') deny('sketch_publication_dependencies_unavailable');
  const c=validateSketchPublicationCandidateV1(candidate),a=validateSketchPublicationApprovalV1(approval);
  if (c.tenantId!==a.tenantId || c.candidateHash!==candidate.candidateHash || c.destinationId!==a.destinationId) deny('sketch_reconciliation_binding');
  if (await reviewAuthority.assertReconciliation({reconciler,tenantId:c.tenantId,destinationId:c.destinationId,operation:c.operation})!==true) deny('sketch_reconciliation_forbidden');
  const prior=await journal.get({tenantId:c.tenantId,candidateHash:c.candidateHash});
  if (!prior || prior.state!=='uncertain' || prior.approvalHash!==a.approvalHash) deny('sketch_reconciliation_not_applicable');
  if (prior.phase==='stage') {
    const stage=await adapter.inspectStage(c,stageId(c));
    if (!stage || stage.candidateHash!==c.candidateHash || stage.sourceManifestHash!==c.sourceManifestHash
        || stage.sourceContentHash!==c.sourceContentHash || stage.destinationId!==c.destinationId) return prior;
    await ledger.reconcile({tenantId:c.tenantId,idempotencyKey:effectKey(c,'stage'),resolution:'provider_acknowledged',
      evidence:{source:'sketch_controlled_stage_inspection',providerRef:stage.stageId,evidenceHash:fingerprint(stage)}});
    return journal.append({...prior,state:'approved',phase:'stage_reconciled'});
  }
  if (!['activate','verification'].includes(prior.phase)) deny('sketch_reconciliation_not_applicable');
  const live=await adapter.inspectDestination(c);
  if (!live.liveDeploymentId) return prior;
  const verification=await verifyControlledDeployment({inspector:adapter.inspector(),probe,candidate:c,deploymentId:live.liveDeploymentId});
  if (verification.state!=='verified') return journal.append({...prior,state:'live_unverified',verification});
  await ledger.reconcile({tenantId:c.tenantId,idempotencyKey:effectKey(c,'activate'),resolution:'verified',
    evidence:{source:'sketch_independent_fixture_reconciliation',providerRef:live.liveDeploymentId,evidenceHash:verification.evidenceHash}});
  return journal.append({...prior,state:'verified',phase:'reconciled',deploymentId:live.liveDeploymentId,verification,
    receiptHash:fingerprint({candidateHash:c.candidateHash,approvalHash:a.approvalHash,deploymentId:live.liveDeploymentId,verificationHash:verification.evidenceHash,state:'verified'})});
}
module.exports={validateBindings,effectKey,executeControlledPublication,reconcileControlledPublication};
