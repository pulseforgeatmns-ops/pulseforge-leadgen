'use strict';

// Isolated Max-only decision writer. No registry, router, publisher or provider import.
const {canonical,instant}=require('./atlasCanonicalContracts');
const {compare,PROFILE}=require('./atlasCosmeticDiff');
const {trustedContext}=require('./atlasPhase1Boundary');
function fail(code){const error=new Error(`atlas_review_${code}`);error.code=`atlas_review_${code}`;throw error;}
function same(a,b){return a&&b&&canonical(a)===canonical(b);}
function createService({store,resolveMaxContext,resolveEvidence}){
  if(!store||typeof resolveMaxContext!=='function'||typeof resolveEvidence!=='function')
    fail('trusted_dependencies_required');
  async function exact(request,ref,type,context){
    if(!ref||ref.tenantId!==context.tenantId||ref.missionId!==context.missionId
        ||ref.artifactType!==type)fail('reference_scope_invalid');
    const row=await store.read(request,ref.physicalId);
    if(!same(row.ref,ref))fail('reference_digest_invalid');
    return row;
  }
  async function validate(request,input,context){
    const original=await exact(request,input.originalDraftRef,'paige.article_draft',context);
    const previous=await exact(request,input.previousDraftRef,'paige.article_draft',context);
    const revised=await exact(request,input.revisedDraftRef,'paige.article_draft',context);
    const review=await exact(request,input.reviewRef,'atlas.seo_review',context);
    if(!same(review.content.payload.draftRef,original.ref)
        ||original.ref.logicalId!==previous.ref.logicalId||original.ref.logicalId!==revised.ref.logicalId
        ||revised.ref.version!==previous.ref.version+1||!same(revised.ref.parent,previous.ref)
        ||revised.ref.version<=original.ref.version
        ||review.content.payload.assessment!=='clear'||review.content.payload.findings.length)
      fail('review_lineage_or_findings_invalid');
    const stepNumber=revised.ref.version-original.ref.version;
    if(stepNumber<1||stepNumber>2)fail('chain_limit');
    let predecessor;
    if(stepNumber===1){if(input.previousDecisionRef||!same(previous.ref,original.ref))fail('chain_invalid');}
    else{
      predecessor=await exact(request,input.previousDecisionRef,'max.seo_review_applicability_decision',context);
      const p=predecessor.content.payload;
      if(!same(p.originalDraftRef,original.ref)||!same(p.revisedDraftRef,previous.ref)
          ||!same(p.reviewRef,review.ref)||p.revisedDraftRef.version-original.ref.version!==1)
        fail('chain_invalid');
    }
    const step=compare(previous.content.payload,revised.content.payload,previous.ref.digest,revised.ref.digest);
    const cumulative=compare(original.content.payload,revised.content.payload,original.ref.digest,revised.ref.digest);
    if(!input.stepDiff||!same(input.stepDiff,step))fail('step_diff_mismatch');
    if(!input.cumulativeDiff||!same(input.cumulativeDiff,cumulative))fail('cumulative_diff_mismatch');
    return {original,previous,revised,review,predecessor,step,cumulative};
  }
  async function decide(request,input){
    const context=trustedContext(resolveMaxContext,request,'review.applicability.decide');
    if(context.principalId!=='max'||context.runtimeOwner!=='amo'
        ||context.authorizationRef!==input.authorizationRef||!context.objectiveRef)
      fail('max_authority_required');
    if(typeof input.decisionId!=='string'||!input.decisionId||typeof input.nonmaterialRationale!=='string'
        ||!input.nonmaterialRationale.trim())fail('decision_required');
    if(input.classification!=='cosmetic')fail('classification_invalid');
    if(!Array.isArray(input.evidenceRefs)||!input.evidenceRefs.length)fail('evidence_required');
    for(const evidence of input.evidenceRefs){
      if(evidence.tenantId!==context.tenantId||evidence.missionId!==context.missionId
          ||canonical(await resolveEvidence(evidence.evidenceId,context))!==canonical(evidence))
        fail('evidence_invalid');
    }
    const checked=await validate(request,input,context);
    const refs=[...new Map([checked.original.ref,checked.previous.ref,checked.revised.ref,checked.review.ref,
      ...(checked.predecessor?[checked.predecessor.ref]:[])].map((ref)=>[ref.physicalId,ref])).values()];
    await exact(request,context.objectiveRef,'max.objective',context);
    const at=instant(input.decidedAt);
    const audit=(await store.write(request,{physicalId:`atlas_review_audit_${input.decisionId}`,
      logicalId:`atlas_review_audit_${input.decisionId}`,artifactType:'max.mission_audit_event',version:1,
      createdAt:at,responsibleActor:'max',dependencies:refs,evidence:input.evidenceRefs,
      payload:{id:`atlas_review_audit_${input.decisionId}`,tenantId:context.tenantId,
        missionId:context.missionId,runtimeOwner:'amo',actor:'max',kind:'seo_review_applicability_authorized',
        at,relatedRefs:refs,evidenceRefs:input.evidenceRefs,resultOrDecision:'cosmetic_carry_forward',
        reason:input.nonmaterialRationale,authorizationRef:input.authorizationRef,
        decisionId:input.decisionId}})).ref;
    const payload={runtimeOwner:'amo',originalDraftRef:checked.original.ref,
      previousDraftRef:checked.previous.ref,revisedDraftRef:checked.revised.ref,reviewRef:checked.review.ref,
      ...(checked.predecessor?{previousDecisionRef:checked.predecessor.ref}:{}),
      classification:'cosmetic',comparisonProfile:PROFILE,stepDiff:checked.step,
      cumulativeDiff:checked.cumulative,protectedFieldsUnchanged:true,
      seoClaimsAndFindingsUnchanged:true,nonmaterialRationale:input.nonmaterialRationale,
      decisionId:input.decisionId,authorizationRef:input.authorizationRef,authorizedBy:'max',
      decidedAt:at,evidenceRefs:input.evidenceRefs,auditEventRef:audit};
    return store.write(request,{physicalId:`atlas_review_decision_${input.decisionId}`,
      logicalId:`atlas_review_decision_${input.decisionId}`,artifactType:'max.seo_review_applicability_decision',
      version:1,createdAt:at,responsibleActor:'max',dependencies:[...refs,audit],
      evidence:input.evidenceRefs,payload});
  }
  async function invalidate(request,{decisionRef,invalidationId,reason,at}){
    const context=trustedContext(resolveMaxContext,request,'review.applicability.decide');
    if(context.principalId!=='max'||!context.authorizationRef||!invalidationId
        ||typeof reason!=='string'||!reason.trim())fail('max_authority_required');
    await exact(request,decisionRef,'max.seo_review_applicability_decision',context);
    return store.write(request,{physicalId:`atlas_review_invalidation_${invalidationId}`,
      logicalId:`atlas_review_invalidation_${invalidationId}`,artifactType:'max.mission_audit_event',
      version:1,createdAt:instant(at),responsibleActor:'max',dependencies:[decisionRef],
      payload:{id:`atlas_review_invalidation_${invalidationId}`,tenantId:context.tenantId,
        missionId:context.missionId,runtimeOwner:'amo',actor:'max',
        kind:'seo_review_applicability_invalidated',at:instant(at),relatedRefs:[decisionRef],
        evidenceRefs:[],resultOrDecision:'invalidated',reason,
        authorizationRef:context.authorizationRef,decisionRef}});
  }
  return Object.freeze({decide,validate,invalidate});
}
module.exports={createService};
