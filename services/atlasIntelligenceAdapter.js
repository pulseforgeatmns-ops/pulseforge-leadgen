'use strict';

// Isolated Phase 2 adapter: supplied snapshots only. No capability registration.
const { createHash } = require('node:crypto');
const { canonical, instant } = require('./atlasCanonicalContracts');
const boundary = require('./atlasPhase1Boundary');
const intelligence = require('./atlasSeoIntelligence');

const OPERATIONS=Object.freeze({
  qualify_organic_opportunity:{kind:'organic',type:'atlas.organic_qualification',authority:'recommend',
    run:intelligence.qualifyOrganic},
  review_technical_seo:{kind:'technical',type:'atlas.technical_seo_finding',authority:'observe',
    run:intelligence.reviewTechnicalSeo},
  qualify_earned_link:{kind:'earned_link',type:'atlas.publication_qualification',authority:'recommend',
    run:intelligence.qualifyEarnedLink},
});
function fail(code){const error=new Error(`atlas_adapter_${code}`);error.code=`atlas_adapter_${code}`;throw error;}
function snapshotDigest(snapshot){return `sha256:${createHash('sha256')
  .update('PF-ATLAS-SNAPSHOT/v1\n'+canonical(snapshot)).digest('hex')}`;}
function sameRef(a,b){return a&&b&&a.physicalId===b.physicalId&&a.digest===b.digest
  &&a.tenantId===b.tenantId&&a.missionId===b.missionId;}
function createAdapter({artifactStore,resultStore,resolveContext,resolveEvidence,freshnessPolicy}){
  if(!artifactStore||!resultStore||typeof resolveContext!=='function'
      ||typeof resolveEvidence!=='function')fail('dependencies_required');
  if(!freshnessPolicy||typeof freshnessPolicy!=='object')fail('freshness_policy_required');
  async function run(request,delegation,snapshot){
    const context=boundary.trustedContext(resolveContext,request,'delegate');
    boundary.validateDelegation(delegation,context);
    if(delegation.specialist!=='atlas'||delegation.capability!=='atlas.seo_intelligence')fail('capability_invalid');
    const operation=OPERATIONS[delegation.operation];
    if(!operation||delegation.expectedOutputType!==operation.type||delegation.authority!==operation.authority)
      fail('operation_authority_invalid');
    if(!delegation.artifactTarget||!delegation.requestedAt)fail('artifact_target_required');
    if(delegation.artifactTarget.version===1
        && delegation.artifactTarget.logicalId!==`atlas-intelligence-${delegation.id}`)
      fail('artifact_identity_invalid');
    if(!sameRef(context.objectiveRef,delegation.objectiveRef))fail('objective_scope_invalid');
    if(!snapshot||snapshot.kind!==operation.kind||snapshot.tenantId!==context.tenantId
        ||snapshot.missionId!==context.missionId)fail('snapshot_scope_invalid');
    if(!context.ownedSiteId || !Array.isArray(context.authorizedTargetUrls)
        || !Array.isArray(context.authorizedPaths)
        || !Array.isArray(context.authorizedSourceRefs)) fail('source_policy_missing');
    if(operation.kind==='organic' && (snapshot.ownedSiteId!==context.ownedSiteId
        || !context.authorizedPaths.includes(snapshot.proposedDestination))) fail('destination_unauthorized');
    if(operation.kind==='technical' && (snapshot.ownedSiteId!==context.ownedSiteId
        || !context.authorizedTargetUrls.includes(snapshot.requestedUrl))) fail('destination_unauthorized');
    if(operation.kind==='earned_link' && (!context.authorizedTargetUrls.includes(snapshot.targetUrl)
        || !Array.isArray(context.authorizedPublicationUrls)
        || !context.authorizedPublicationUrls.includes(snapshot.publicationUrl)))
      fail('destination_unauthorized');
    const digest=snapshotDigest(snapshot);
    if(!delegation.constraints.includes(`snapshot:${digest}`))fail('snapshot_digest_mismatch');
    const reservation=await resultStore.reserve(delegation.id,delegation.idempotencyKey);
    if(reservation?.key!==delegation.idempotencyKey)fail('result_replay_conflict');
    if(reservation?.result){
      if(!Array.isArray(reservation.result.outputRefs)||reservation.result.outputRefs.length!==1)
        fail('result_replay_corrupt');
      const existing=await artifactStore.read(request,reservation.result.outputRefs[0].physicalId);
      boundary.validateResult(reservation.result,delegation,context,(ref)=>
        ref.physicalId===existing.ref.physicalId?existing.ref:null);
      return {...reservation.result,replay:true};
    }
    const scope={...context,objectiveRef:delegation.objectiveRef,snapshotDigest:digest};
    const finding=operation.run(snapshot,scope,instant(delegation.requestedAt),freshnessPolicy);
    if(finding.artifactType!==operation.type)fail('artifact_type_invalid');
    if(finding.evidenceRefs.some((ref)=>!context.authorizedSourceRefs.includes(ref.sourceUrlOrAuthorizedRef)))
      fail('source_unauthorized');
    for(const ref of finding.evidenceRefs){
      const trusted=await resolveEvidence(ref.evidenceId,context);
      if(!trusted||canonical(trusted)!==canonical(ref))fail('evidence_record_mismatch');
    }
    const key=delegation.idempotencyKey.slice(7);
    const stored=await artifactStore.write(request,{
      physicalId:`atlas_${key}`,logicalId:delegation.artifactTarget.logicalId,
      artifactType:operation.type,version:delegation.artifactTarget.version,
      parentPhysicalId:delegation.artifactTarget.parentRef?.physicalId,
      createdAt:instant(delegation.requestedAt),responsibleActor:'atlas',
      dependencies:delegation.inputRefs,evidence:finding.evidenceRefs,payload:{...finding.payload,snapshotDigest:digest},
    });
    const result={id:`result_${key}`,delegationId:delegation.id,tenantId:context.tenantId,
      missionId:context.missionId,specialist:'atlas',capability:delegation.capability,
      operation:delegation.operation,status:finding.evidenceRefs.length?'completed':'partial',
      outputRefs:[stored.ref],evidenceRefs:finding.evidenceRefs,
      established:finding.established,unknowns:finding.unknowns,
      blockingReasons:[],recommendedNextAction:operation.kind==='technical'
        ? 'Max may review technical findings'
        : finding.payload.decision==='qualified'?'Max may evaluate the qualified opportunity'
          : finding.payload.decision==='rejected'?'Max may record the rejection'
            :'Max may request review of missing or conflicting evidence'};
    boundary.validateResult(result,delegation,context,(ref)=>
      ref.physicalId===stored.ref.physicalId?stored.ref:null);
    const completed=await resultStore.complete(delegation.id,delegation.idempotencyKey,result);
    if(completed.id!==result.id||completed.outputRefs[0].digest!==stored.ref.digest)
      fail('result_replay_conflict');
    return {...completed,replay:stored.replay};
  }
  return Object.freeze({run});
}
module.exports={OPERATIONS,snapshotDigest,createAdapter};
