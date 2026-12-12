'use strict';

// Offline Max boundary for Phase 5. Callers supply all source bytes and measurements.
const {createHash}=require('node:crypto');
const {canonical,instant}=require('./atlasCanonicalContracts');
const boundary=require('./atlasPhase1Boundary');
const measure=require('./atlasMeasurement');

const OPERATIONS=Object.freeze({
  verify_organic_page:{specialist:'atlas',authority:'observe',type:'atlas.organic_page_verification',run:measure.verifyOrganic},
  verify_earned_link:{specialist:'atlas',authority:'observe',type:'atlas.earned_link_verification',run:measure.verifyLink},
  observe_search_visibility:{specialist:'atlas',authority:'observe',type:'atlas.search_visibility_observation',run:measure.visibility},
  measure_organic_outcomes:{specialist:'rex',authority:'observe',type:'rex.outcome_observation',run:measure.outcome},
  measure_referral_outcomes:{specialist:'rex',authority:'observe',type:'rex.outcome_observation',run:measure.outcome},
  recommend_seo_learning:{specialist:'atlas',authority:'recommend',type:'atlas.learning_recommendation',run:measure.learning},
  recommend_outcome_learning:{specialist:'rex',authority:'recommend',type:'atlas.learning_recommendation',run:measure.learning},
});
const INPUT_TYPES=Object.freeze({
  verify_organic_page:{subject:['paige.article_draft'],claim:['max.external_result_claim']},
  verify_earned_link:{subject:['atlas.publication_qualification'],claim:['max.external_result_claim']},
  observe_search_visibility:{subject:['atlas.organic_page_verification','paige.article_draft']},
  measure_organic_outcomes:{subject:['atlas.organic_page_verification','max.external_result_claim','atlas.evidence']},
  measure_referral_outcomes:{subject:['atlas.earned_link_verification','max.external_result_claim','atlas.evidence']},
  recommend_seo_learning:{subject:['max.objective']},
  recommend_outcome_learning:{subject:['max.objective']},
});
function fail(code){const e=new Error(`atlas_measurement_adapter_${code}`);e.code=`atlas_measurement_adapter_${code}`;throw e;}
function digestSnapshot(value){return `sha256:${createHash('sha256')
  .update('PF-ATLAS-MEASUREMENT-SNAPSHOT/v1\n'+canonical(value)).digest('hex')}`;}
function same(a,b){return !!a&&!!b&&a.physicalId===b.physicalId&&a.digest===b.digest
  &&a?.tenantId===b?.tenantId&&a?.missionId===b?.missionId;}
function createAdapter({artifactStore,resultStore,journal,resolveContext,resolveEvidence}){
  if(!artifactStore||!resultStore||!journal||typeof journal.append!=='function'
    ||typeof resolveContext!=='function'||typeof resolveEvidence!=='function')
    fail('dependencies_required');
  async function run(request,delegation,snapshot){
    const ctx=boundary.trustedContext(resolveContext,request,'delegate');
    boundary.validateDelegation(delegation,ctx);
    const op=OPERATIONS[delegation.operation];
    if(!op||delegation.specialist!==op.specialist||delegation.authority!==op.authority
      ||delegation.expectedOutputType!==op.type||delegation.capability!=='atlas.offline_measurement')
      fail('operation_invalid');
    if(!delegation.artifactTarget||!delegation.requestedAt||!snapshot
      ||snapshot.tenantId!==ctx.tenantId||snapshot.missionId!==ctx.missionId
      ||snapshot.delegationId!==delegation.id)fail('snapshot_scope_invalid');
    if(!same(ctx.objectiveRef,delegation.objectiveRef))fail('objective_mismatch');
    if(!Array.isArray(ctx.authorizedSourceRefs)||!ctx.authorizedSourceRefs.includes(snapshot.authorizedSourceRef)
      ||!delegation.constraints.includes(`source:${snapshot.authorizedSourceRef}`))fail('source_not_authorized');
    if(!Array.isArray(ctx.authorizedMethods)||!ctx.authorizedMethods.includes(snapshot.method))
      fail('method_not_authorized');
    const types=INPUT_TYPES[delegation.operation];
    if(!types.subject.includes((snapshot.subjectRef||snapshot.objectiveRef)?.artifactType))fail('subject_type_invalid');
    if(types.claim&&!types.claim.includes((snapshot.publicationClaimRef||snapshot.placementClaimRef)?.artifactType))
      fail('claim_type_invalid');
    if(delegation.operation.startsWith('recommend_')&&snapshot.author!==op.specialist)fail('learning_author_invalid');
    if(snapshot.indexingSourceCredible===true
      &&!ctx.authorizedIndexingSources?.includes(snapshot.authorizedSourceRef))fail('indexing_source_untrusted');
    const snapDigest=digestSnapshot(snapshot);
    if(!delegation.constraints.includes(`snapshot:${snapDigest}`))fail('snapshot_digest_mismatch');
    if(snapshot.kind&&((delegation.operation==='measure_organic_outcomes'&&snapshot.kind!=='organic')
      ||(delegation.operation==='measure_referral_outcomes'&&snapshot.kind!=='referral')))fail('kind_mismatch');
    const refs=delegation.inputRefs,loaded=new Map();
    for(const ref of refs){const saved=await artifactStore.read(request,ref.physicalId);
      if(!same(saved.ref,ref))fail('input_reference_invalid');loaded.set(ref.physicalId,saved);}
    if(types.claim){const claimRef=snapshot.publicationClaimRef||snapshot.placementClaimRef;
      const claim=loaded.get(claimRef.physicalId)?.content.payload;
      const expectedKind=delegation.operation==='verify_organic_page'?'organic_publication':'earned_placement';
      if(!claim||claim.kind!==expectedKind||!same(claim.subjectRef,snapshot.subjectRef)
        ||claim.claimedUrl!==(snapshot.reportedUrl||snapshot.claimedSourceUrl))fail('claim_lineage_invalid');}
    journal.append({id:`delegation_${delegation.id}`,kind:'delegation_created',actor:'max',
      tenantId:ctx.tenantId,missionId:ctx.missionId,at:instant(delegation.requestedAt),
      relatedRefs:refs,delegationId:delegation.id,idempotencyKey:delegation.idempotencyKey,delegation});
    const result=op.run(snapshot);
    if(result.artifactType!==op.type)fail('output_type_invalid');
    for(const ref of result.evidenceRefs){
      if(!ctx.authorizedSourceRefs.includes(ref.sourceUrlOrAuthorizedRef))fail('source_not_authorized');
      const stored=await resolveEvidence(ref.evidenceId,ctx);
      if(!stored||canonical(stored)!==canonical(ref))fail('evidence_mismatch');
    }
    const approvedEvidence=new Map(result.evidenceRefs.map((e)=>[e.evidenceId,canonical(e)]));
    const checkEvidence=(value)=>{if(!value||typeof value!=='object')return;
      for(const [key,child] of Object.entries(value)){
        if((key==='evidenceRefs'||key==='sourceRefs')&&Array.isArray(child)){
          for(const e of child)if(!approvedEvidence.has(e.evidenceId)
            ||approvedEvidence.get(e.evidenceId)!==canonical(e))fail('unapproved_evidence');
        }else if(Array.isArray(child))child.forEach(checkEvidence);
        else checkEvidence(child);
      }};
    checkEvidence(result.payload);
    // Every embedded exact reference must be in the Max-approved input set.
    const visit=(value,key='')=>{if(!value||typeof value!=='object')return;
      if(key.endsWith('Ref')&&value.physicalId){
        if(!refs.some((ref)=>same(ref,value)))fail('unapproved_dependency');return;}
      if(Array.isArray(value))value.forEach((x)=>visit(x));
      else Object.entries(value).forEach(([k,v])=>visit(v,k));};
    visit(result.payload);
    if(op.type==='atlas.learning_recommendation')
      for(const ref of [...result.payload.supportingRefs,...result.payload.contradictingRefs])
        if(!refs.some((approved)=>same(approved,ref)))fail('unapproved_dependency');
    const reservation=await resultStore.reserve(delegation.id,delegation.idempotencyKey);
    if(reservation?.key!==delegation.idempotencyKey)fail('result_replay_conflict');
    if(reservation.result){
      const prior=reservation.result;
      if(prior.outputRefs?.length!==1)fail('result_replay_corrupt');
      const read=await artifactStore.read(request,prior.outputRefs[0].physicalId);
      boundary.validateResult(prior,delegation,ctx,(ref)=>same(ref,read.ref)?read.ref:null);
      if(read.content.payload.suppliedSnapshotDigest!==snapDigest)fail('result_replay_conflict');
      journal.append({id:`result_${delegation.id}`,kind:'result_recorded',actor:op.specialist,
        tenantId:ctx.tenantId,missionId:ctx.missionId,at:instant(delegation.requestedAt),
        relatedRefs:prior.outputRefs,delegationId:delegation.id,resultId:prior.id,result:prior});
      return {...prior,replay:true};
    }
    const key=delegation.idempotencyKey.slice(7);
    const saved=await artifactStore.write(request,{physicalId:`atlas_measurement_${key}`,
      logicalId:delegation.artifactTarget.logicalId,version:delegation.artifactTarget.version,
      parentPhysicalId:delegation.artifactTarget.parentRef?.physicalId,
      artifactType:op.type,responsibleActor:op.specialist,createdAt:instant(delegation.requestedAt),
      dependencies:refs,evidence:result.evidenceRefs,
      payload:{...result.payload,suppliedSnapshotDigest:snapDigest}});
    const complete={id:`result_${key}`,delegationId:delegation.id,tenantId:ctx.tenantId,
      missionId:ctx.missionId,specialist:op.specialist,capability:delegation.capability,
      operation:delegation.operation,status:result.evidenceRefs.length?'completed':'partial',
      outputRefs:[saved.ref],evidenceRefs:result.evidenceRefs,established:result.established,
      unknowns:result.unknowns,blockingReasons:[],recommendedNextAction:'Max may review dated evidence'};
    boundary.validateResult(complete,delegation,ctx,(ref)=>same(ref,saved.ref)?saved.ref:null);
    const committed=await resultStore.complete(delegation.id,delegation.idempotencyKey,complete);
    if(canonical(committed)!==canonical(complete)||!same(committed.outputRefs?.[0],saved.ref))
      fail('result_replay_conflict');
    journal.append({id:`result_${delegation.id}`,kind:'result_recorded',actor:op.specialist,
      tenantId:ctx.tenantId,missionId:ctx.missionId,at:instant(delegation.requestedAt),
      relatedRefs:committed.outputRefs,delegationId:delegation.id,resultId:committed.id,result:committed});
    return {...committed,replay:saved.replay};
  }
  return Object.freeze({run});
}
module.exports={OPERATIONS,digestSnapshot,createAdapter};
