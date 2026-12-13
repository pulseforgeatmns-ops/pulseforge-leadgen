'use strict';

// Isolated Phase 3 domain boundary. Inputs are supplied offline; this module
// neither invokes Paige/Atlas models nor registers a Max capability or publisher.
const { canonical, instant, sortRefs } = require('./atlasCanonicalContracts');
const { createHash } = require('node:crypto');
const { validate: validatePayload, evidence: validateEvidence } = require('./atlasArtifactValidators');
const { FRESHNESS_POLICY } = require('./atlasSeoIntelligence');
const { compare: compareCosmetic } = require('./atlasCosmeticDiff');
const phase1 = require('./atlasPhase1Boundary');

const STATES = Object.freeze(['opportunity_qualified','brief_requested','brief_complete',
  'draft_requested','draft_received','seo_review_requested','findings_received',
  'awaiting_paige_disposition','revision_required','fresh_review_required',
  'final_package_validation','final_package_blocked','awaiting_operator_approval',
  'approval_rejected','approved_for_handoff','internal_handoff_recorded']);
const NEXT = Object.freeze({opportunity_qualified:['brief_requested'],brief_requested:['brief_complete'],
  brief_complete:['draft_requested'],draft_requested:['draft_received'],
  draft_received:['seo_review_requested','revision_required'],seo_review_requested:['findings_received'],
  findings_received:['awaiting_paige_disposition'],awaiting_paige_disposition:['revision_required','final_package_validation'],
  revision_required:['fresh_review_required','final_package_validation'],
  fresh_review_required:['seo_review_requested'],final_package_validation:['final_package_blocked','awaiting_operator_approval'],
  final_package_blocked:['final_package_validation','fresh_review_required'],
  awaiting_operator_approval:['approval_rejected','approved_for_handoff'],
  approved_for_handoff:['internal_handoff_recorded']});
const REVIEW_DIMENSIONS = Object.freeze(['search_intent','topic_and_keyword_coverage','reader_value',
  'competitive_differentiation','heading_structure','title_and_metadata','internal_linking',
  'existing_content_overlap','technical_seo','unsupported_seo_claims','qualified_opportunity_alignment']);
function fail(code){const e=new Error(`atlas_organic_${code}`);e.code=`atlas_organic_${code}`;throw e;}
function same(a,b){return !!a&&!!b&&a.tenantId===b.tenantId&&a.missionId===b.missionId
  &&a.physicalId===b.physicalId&&a.digest===b.digest&&a.version===b.version
  &&a.artifactType===b.artifactType;}
function assertScope(ref,ctx,type){if(!ref||ref.tenantId!==ctx.tenantId||ref.missionId!==ctx.missionId
  ||(type&&ref.artifactType!==type))fail('reference_scope_or_type_invalid');}
function requireText(value,code){if(typeof value!=='string'||!value.trim())fail(code);return value;}
function uniqueEvidence(refs){return [...new Map(refs.map((ref)=>[ref.evidenceId,ref])).values()];}
async function exact(store,request,ref,ctx,type){assertScope(ref,ctx,type);
  const item=await store.read(request,ref.physicalId);
  if(!item||!same(item.ref,ref))fail('artifact_readback_mismatch');
  return {...item,payload:item.content.payload};}
function assertQualified(qualification,objective,ctx){
  if(!same(qualification.payload.objectiveRef,objective.ref)||qualification.payload.decision!=='qualified'
    ||qualification.payload.ownedSiteId!==ctx.ownedSiteId
    ||!ctx.authorizedPaths?.includes(qualification.payload.proposedDestination))fail('qualification_not_current');
  const assessments=qualification.payload.assessments;
  if(!assessments||Object.values(assessments).some((a)=>a.state!=='current'))fail('qualification_evidence_not_current');
  if(!qualification.content.evidence.length)fail('qualification_evidence_missing');
}
function completeCoverage(value,name){if(!value||!Array.isArray(value.items)
  ||value.coverage?.status!=='complete'||!value.coverage.evidenceRefs?.length)fail(`${name}_incomplete`);}
function validateBrief(brief,qualification,objective,ctx){
  validatePayload('atlas.content_brief',brief,{...ctx,dependencies:[qualification.ref,objective.ref]});
  if(!same(brief.qualificationRef,qualification.ref)||!same(brief.objectiveRef,objective.ref)
    ||brief.intendedSiteId!==ctx.ownedSiteId
    ||brief.intendedPath!==qualification.payload.proposedDestination
    ||brief.audience!==qualification.payload.audience||brief.topic!==qualification.payload.topic
    ||brief.primaryKeyword!==qualification.payload.primaryKeyword||brief.intent!==qualification.payload.intent)
    fail('brief_lineage_invalid');
  for(const name of ['supportingKeywords','competitiveGaps','internalLinks'])completeCoverage(brief[name],name);
  if(brief.uncertainties.length||brief.limitations.some((x)=>/blocking/i.test(x)))fail('brief_incomplete');
}
function validateDraft(draft,brief,objective,ctx){
  validatePayload('paige.article_draft',draft,{...ctx,dependencies:[brief.ref,objective.ref]});
  if(!same(draft.briefRef,brief.ref)||!same(draft.objectiveRef,objective.ref)
    ||draft.siteId!==ctx.ownedSiteId||draft.publicationPath!==brief.payload.intendedPath
    ||draft.completion!=='complete'||!draft.body.trim()||!draft.sourceRefs.length
    ||draft.unresolvedClaims.length)
    fail('draft_not_complete');
  requireText(draft.canonicalUrl,'canonical_required');
}
function validateReview(review,draft,brief,ctx){
  validatePayload('atlas.seo_review',review,{...ctx,dependencies:[draft.ref,brief.ref]});
  if(!same(review.draftRef,draft.ref)||!same(review.briefRef,brief.ref)
    ||review.assessment==='partial')fail('review_not_applicable');
  const names=new Set(review.evaluatedDimensions.map((d)=>d.name));
  if(REVIEW_DIMENSIONS.some((d)=>!names.has(d)))fail('review_dimensions_incomplete');
  if(review.evaluatedDimensions.some((d)=>!d.evidenceRefs.length&&!d.unknowns.length))
    fail('review_dimension_unsupported');
  if(review.assessment!=='partial'&&review.evaluatedDimensions.some((d)=>d.unknowns.length))
    fail('review_uncertainty_not_resolved');
  const ids=new Set();
  for(const finding of review.findings){
    if(ids.has(finding.id))fail('duplicate_finding');ids.add(finding.id);
    if(finding.severity==='blocking'&&!finding.evidenceRefs.length)fail('unsupported_blocker');
    if(finding.severity==='blocking'&&!finding.resolutionCriterion.trim())fail('blocker_resolution_missing');
  }
  if(review.assessment==='clear'&&review.findings.length)fail('review_assessment_mismatch');
  if(review.assessment==='advisory_only'&&review.findings.some((f)=>f.severity==='blocking'))fail('review_assessment_mismatch');
  if(review.assessment==='blocking'&&!review.findings.some((f)=>f.severity==='blocking'))fail('review_assessment_mismatch');
}
function validateDispositions(dispositions,review,ctx,{forPackage=false}={}){
  const dependencies=[review.ref,review.payload.draftRef,
    ...dispositions.items.map((item)=>item.resultingDraftRef).filter(Boolean)];
  validatePayload('paige.finding_dispositions',dispositions,{...ctx,dependencies});
  if(!same(dispositions.reviewRef,review.ref))fail('disposition_review_mismatch');
  const findings=new Map(review.payload.findings.map((f)=>[f.id,f]));
  const seen=new Set();
  for(const item of dispositions.items){
    if(seen.has(item.findingId)||!findings.has(item.findingId)
      ||!same(item.reviewedDraftRef,review.payload.draftRef))fail('disposition_finding_mismatch');
    seen.add(item.findingId);
    if(forPackage&&findings.get(item.findingId).severity==='blocking'
      &&item.decision!=='addressed')fail('blocking_finding_unresolved');
    if(forPackage&&item.decision==='superseded_by_new_review')fail('review_superseded');
    if(item.decision==='addressed'&&!item.resultingDraftRef)fail('addressed_without_revision');
    if(item.resultingDraftRef)assertScope(item.resultingDraftRef,ctx,'paige.article_draft');
  }
  if(forPackage&&seen.size!==findings.size)fail('dispositions_incomplete');
}
function revisionDecision(previous,current,review,classification,decision){
  if(!same(previous.ref,current.ref.parent)||previous.ref.logicalId!==current.ref.logicalId)
    fail('revision_chain_invalid');
  if(classification!=='cosmetic')return {requiresFreshReview:true,reason:'material_or_uncertain'};
  if(!decision||!same(decision.payload.revisedDraftRef,current.ref)
    ||!same(decision.payload.reviewRef,review.ref))fail('applicability_decision_required');
  compareCosmetic(previous.payload,current.payload,previous.ref.digest,current.ref.digest,
    {findingAnchors:review.payload.findings.map((f)=>f.passageAnchor).filter(Boolean)});
  return {requiresFreshReview:false,decisionRef:decision.ref,reason:'validated_cosmetic_carry_forward'};
}
function createService({store,journal,resolveMaxContext,resolveSpecialistContext,now,
  checkEvidenceFreshness,checkLinkAndDestination,resolveEvidence,
  resolveApprovalContext,resolveReviewContext}){
  if(!store||!journal||typeof resolveMaxContext!=='function'
    ||typeof resolveSpecialistContext!=='function'||typeof now!=='function'
    ||typeof checkEvidenceFreshness!=='function'||typeof checkLinkAndDestination!=='function'
    ||typeof resolveEvidence!=='function'||typeof resolveApprovalContext!=='function'
    ||typeof resolveReviewContext!=='function')
    fail('dependencies_required');
  async function max(request,permission){const ctx=await resolveMaxContext(request,permission);
    if(!ctx||ctx.principalId!=='max'||ctx.runtimeOwner!=='amo'||!ctx.permissions?.includes(permission)
      ||!ctx.tenantId||!ctx.missionId||!ctx.objectiveRef||!ctx.ownedSiteId)fail('max_authority_required');
    return ctx;}
  async function specialist(request,name,permission){const ctx=await resolveSpecialistContext(request,name,permission);
    if(!ctx||ctx.principalId!==name||ctx.runtimeOwner!=='amo'||!ctx.permissions?.includes(permission))
      fail('specialist_authority_required');return ctx;}
  async function append(request,ctx,kind,refs=[],details={}){
    const id=details.id||`${kind}:${ctx.missionId}:${refs.map((r)=>r.physicalId).join(':')}`;
    const prior=journal.history(ctx.tenantId,ctx.missionId).find((item)=>item.id===id);
    const at=prior?.at||instant(now());
    const event={id,
      tenantId:ctx.tenantId,missionId:ctx.missionId,actor:ctx.principalId,kind,at,
      relatedRefs:refs,...details};
    // Stage the Phase 1 journal rules before writing the durable audit artifact.
    const staged=phase1.createOfflineJournal(journal.snapshot()).append(event);
    const auditId=`atlas_organic_audit_${createHash('sha256').update(event.id).digest('hex')}`;
    const saved=await store.write(request,{physicalId:auditId,logicalId:auditId,
      artifactType:'max.mission_audit_event',version:1,createdAt:at,responsibleActor:'max',
      dependencies:refs,evidence:[],payload:{id:event.id,tenantId:ctx.tenantId,
        missionId:ctx.missionId,runtimeOwner:'amo',actor:ctx.principalId,kind,at,
        relatedRefs:refs,evidenceRefs:[],resultOrDecision:event.resultOrDecision||event.state
          ||event.decision||kind,reason:event.reason||kind,
        journalEvent:canonical(event),journalDigest:staged.digest,
        previousJournalDigest:staged.previousDigest}});
    const committed=journal.append(event);
    return {...committed,auditRef:saved.ref};}
  function requireDelegation(ctx,delegation){
    phase1.validateDelegation(delegation,ctx);
    const recorded=journal.history(ctx.tenantId,ctx.missionId).some((event)=>
      event.kind==='delegation_created'&&event.delegationId===delegation.id
      &&event.idempotencyKey===delegation.idempotencyKey);
    if(!recorded)fail('delegation_not_recorded');
  }
  function outputTarget(input,delegation){
    const target=delegation.artifactTarget;
    if(!target||input.logicalId!==target.logicalId||input.version!==target.version
      ||(target.version>1&&input.parentPhysicalId!==target.parentRef?.physicalId)
      ||(target.version===1&&input.parentPhysicalId))fail('output_target_mismatch');
  }
  async function recordDelegation(request,delegation){
    const ctx=await max(request,'organic.delegate');
    await loadObjective(request,ctx);
    phase1.validateDelegation(delegation,ctx);
    for(const ref of delegation.inputRefs)await exact(store,request,ref,ctx);
    await verifyEvidence(delegation.evidenceRefs,ctx);
    const event=await append(request,ctx,'delegation_created',delegation.inputRefs,
      {id:`delegation:${delegation.id}`,delegationId:delegation.id,
        idempotencyKey:delegation.idempotencyKey,delegation});
    return event;
  }
  async function recordResult(request,delegation,result){
    const ctx=await max(request,'organic.result.evaluate');requireDelegation(ctx,delegation);
    const outputs=[];
    for(const ref of result.outputRefs||[])outputs.push(await exact(store,request,ref,ctx));
    await verifyEvidence(result.evidenceRefs||[],ctx);
    for(const item of outputs)if(!delegation.artifactTarget
      ||item.ref.logicalId!==delegation.artifactTarget.logicalId
      ||item.ref.version!==delegation.artifactTarget.version)fail('result_output_target_mismatch');
    phase1.validateResult(result,delegation,ctx,(ref)=>outputs.find((item)=>same(item.ref,ref))?.ref);
    return append(request,ctx,'result_recorded',result.outputRefs,
      {id:`result:${delegation.id}`,delegationId:delegation.id,resultId:result.id,result});
  }
  async function evaluateResult(request,delegation,result){
    const ctx=await max(request,'organic.result.evaluate');requireDelegation(ctx,delegation);
    const recorded=journal.history(ctx.tenantId,ctx.missionId).find((event)=>
      event.kind==='result_recorded'&&event.delegationId===delegation.id&&event.resultId===result.id);
    if(!recorded)fail('result_not_recorded');
    const outputs=[];
    for(const ref of result.outputRefs||[])outputs.push(await exact(store,request,ref,ctx));
    const evaluated=phase1.evaluate(delegation,result,ctx,
      (ref)=>outputs.find((item)=>same(item.ref,ref))?.ref);
    const id=`evaluation:${delegation.id}`;
    await append(request,ctx,'evaluation_recorded',result.outputRefs,
      {id,delegationId:delegation.id,resultId:result.id,
        acceptedForDecision:evaluated.acceptedForDecision});
    return {...evaluated,id};
  }
  async function transition(request,{from,to,evaluation,authorizationRef,relatedRefs=[]}){
    const ctx=await max(request,'mission.transition');
    if(journal.history(ctx.tenantId,ctx.missionId).some((event)=>
      event.kind==='max_transition'&&event.evaluationId===evaluation?.id))
      fail('evaluation_already_used');
    const current=journal.state(ctx.tenantId,ctx.missionId).missionState;
    if(current==='unknown'){
      if(from!=='unknown'||to!=='opportunity_qualified')fail('transition_invalid');
      const qualified=relatedRefs.find((ref)=>ref.artifactType==='atlas.organic_qualification');
      if(!qualified)fail('qualification_missing');
      const evaluated=journal.history(ctx.tenantId,ctx.missionId).find((event)=>
        event.kind==='evaluation_recorded'&&event.id===evaluation.id);
      if(!evaluated?.relatedRefs.some((ref)=>same(ref,qualified)))fail('qualification_evaluation_mismatch');
      const opportunity=await exact(store,request,qualified,ctx,'atlas.organic_qualification');
      const objective=await loadObjective(request,ctx);
      assertQualified(opportunity,objective,ctx);
    }else if(current!==from||!STATES.includes(from)||!NEXT[from]?.includes(to))
      fail('transition_invalid');
    phase1.validateTransition({tenantId:ctx.tenantId,missionId:ctx.missionId,
      evaluationId:evaluation.id,authorizedBy:'max',authorizationRef,from,to,reasonCodes:[to]},
    evaluation,ctx);
    return append(request,ctx,'max_transition',relatedRefs,{id:`transition:${evaluation.id}:${to}`,
      evaluationId:evaluation.id,state:to,from,authorizationRef,resultOrDecision:to});
  }
  async function loadObjective(request,ctx){return exact(store,request,ctx.objectiveRef,ctx,'max.objective');}
  async function verifyEvidence(refs,ctx){
    const values=uniqueEvidence(refs);
    for(const ref of values){validateEvidence(ref,ctx);
      const trusted=await resolveEvidence(ref.evidenceId,ctx);
      if(!trusted||canonical(trusted)!==canonical(ref))fail('evidence_readback_mismatch');}
    return values;
  }
  async function makeBrief(request,{qualificationRef,brief,input,delegation}){
    const ctx=await max(request,'organic.delegate');const objective=await loadObjective(request,ctx);
    const qualification=await exact(store,request,qualificationRef,ctx,'atlas.organic_qualification');
    assertQualified(qualification,objective,ctx);
    if(!delegation||delegation.specialist!=='atlas'||delegation.operation!=='prepare_paige_brief'
      ||delegation.authority!=='draft'||delegation.expectedOutputType!=='atlas.content_brief'
      ||!same(delegation.objectiveRef,objective.ref)
      ||!delegation.inputRefs.some((r)=>same(r,qualification.ref)))fail('brief_delegation_invalid');
    requireDelegation(ctx,delegation);
    outputTarget(input,delegation);
    const atlas=await specialist(request,'atlas','organic.brief.write');
    if(atlas.tenantId!==ctx.tenantId||atlas.missionId!==ctx.missionId)fail('specialist_scope_invalid');
    validateBrief(brief,qualification,objective,ctx);
    if(await checkEvidenceFreshness(qualification.content.evidence,ctx,FRESHNESS_POLICY)!==true)
      fail('evidence_stale_or_conflicted');
    const evidence=await verifyEvidence([...(qualification.content.evidence),
      ...brief.supportingKeywords.coverage.evidenceRefs,
      ...brief.competitiveGaps.coverage.evidenceRefs,
      ...brief.internalLinks.coverage.evidenceRefs],ctx);
    const saved=await store.write(request,{...input,artifactType:'atlas.content_brief',
      responsibleActor:'atlas',dependencies:[qualification.ref,objective.ref],evidence,payload:brief});
    await append(request,ctx,'organic_brief_recorded',[saved.ref,qualification.ref],{delegationId:delegation.id});
    return saved;
  }
  async function recordDraft(request,{briefRef,draft,input,delegation}){
    const ctx=await max(request,'organic.delegate');const objective=await loadObjective(request,ctx);
    const brief=await exact(store,request,briefRef,ctx,'atlas.content_brief');
    const qualification=await exact(store,request,brief.payload.qualificationRef,ctx,'atlas.organic_qualification');
    assertQualified(qualification,objective,ctx);validateBrief(brief.payload,qualification,objective,ctx);
    if(!delegation||delegation.specialist!=='paige'||delegation.operation!=='draft_article'
      ||delegation.authority!=='draft'||delegation.expectedOutputType!=='paige.article_draft'
      ||!same(delegation.objectiveRef,objective.ref)
      ||!delegation.inputRefs.some((r)=>same(r,brief.ref))
      ||!delegation.constraints.some((x)=>x.startsWith('editorial_standards:'))
      ||!delegation.constraints.some((x)=>x.startsWith('source_requirements:')))
      fail('draft_delegation_invalid');
    requireDelegation(ctx,delegation);
    outputTarget(input,delegation);
    const paige=await specialist(request,'paige','organic.draft.write');
    if(paige.tenantId!==ctx.tenantId||paige.missionId!==ctx.missionId)fail('specialist_scope_invalid');
    validatePayload('paige.article_draft',draft,{...ctx,dependencies:[brief.ref,objective.ref]});
    if(draft.completion==='complete')validateDraft(draft,brief,objective,ctx);
    const evidence=await verifyEvidence(draft.sourceRefs,ctx);
    const saved=await store.write(request,{...input,artifactType:'paige.article_draft',
      responsibleActor:'paige',dependencies:[brief.ref,objective.ref],evidence,payload:draft});
    await append(request,ctx,draft.completion==='complete'?'organic_draft_received':'organic_draft_partial',
      [saved.ref,brief.ref],{delegationId:delegation.id});return saved;
  }
  async function recordReview(request,{draftRef,briefRef,review,input,delegation}){
    const ctx=await max(request,'organic.delegate');const draft=await exact(store,request,draftRef,ctx,'paige.article_draft');
    const brief=await exact(store,request,briefRef,ctx,'atlas.content_brief');
    if(!same(draft.payload.briefRef,brief.ref)||draft.payload.completion!=='complete')fail('draft_not_reviewable');
    if(!delegation||delegation.specialist!=='atlas'||delegation.operation!=='review_draft'
      ||delegation.authority!=='recommend'||delegation.expectedOutputType!=='atlas.seo_review'
      ||!delegation.inputRefs.some((r)=>same(r,draft.ref))
      ||!delegation.inputRefs.some((r)=>same(r,brief.ref)))fail('review_delegation_invalid');
    requireDelegation(ctx,delegation);
    outputTarget(input,delegation);
    const atlas=await specialist(request,'atlas','organic.review.write');
    if(atlas.tenantId!==ctx.tenantId||atlas.missionId!==ctx.missionId)fail('specialist_scope_invalid');
    validateReview(review,draft,brief,ctx);
    const evidence=await verifyEvidence(review.evaluatedDimensions.flatMap((d)=>d.evidenceRefs)
      .concat(review.findings.flatMap((f)=>f.evidenceRefs)),ctx);
    const saved=await store.write(request,{...input,artifactType:'atlas.seo_review',
      responsibleActor:'atlas',dependencies:[draft.ref,brief.ref],evidence,payload:review});
    await append(request,ctx,'organic_review_recorded',[saved.ref,draft.ref],{delegationId:delegation.id});return saved;
  }
  async function recordDispositions(request,{reviewRef,dispositions,input,delegation}){
    const ctx=await max(request,'organic.delegate');const review=await exact(store,request,reviewRef,ctx,'atlas.seo_review');
    if(!delegation||delegation.specialist!=='paige'||delegation.operation!=='resolve_findings'
      ||delegation.expectedOutputType!=='paige.finding_dispositions'
      ||!delegation.inputRefs.some((r)=>same(r,review.ref)))fail('disposition_delegation_invalid');
    requireDelegation(ctx,delegation);
    outputTarget(input,delegation);
    const paige=await specialist(request,'paige','organic.disposition.write');
    if(paige.tenantId!==ctx.tenantId||paige.missionId!==ctx.missionId)fail('specialist_scope_invalid');
    validateDispositions(dispositions,review,ctx);
    const saved=await store.write(request,{...input,artifactType:'paige.finding_dispositions',
      responsibleActor:'paige',dependencies:[review.ref,review.payload.draftRef,
        ...dispositions.items.map((item)=>item.resultingDraftRef).filter(Boolean)],payload:dispositions});
    await append(request,ctx,'organic_dispositions_recorded',[saved.ref,review.ref],{delegationId:delegation.id});return saved;
  }
  async function packageInputs(request,ctx,{articleRef,reviewRef,dispositionsRef,applicabilityRef}){
    const objective=await loadObjective(request,ctx);
    const article=await exact(store,request,articleRef,ctx,'paige.article_draft');
    const review=await exact(store,request,reviewRef,ctx,'atlas.seo_review');
    const dispositions=await exact(store,request,dispositionsRef,ctx,'paige.finding_dispositions');
    const brief=await exact(store,request,article.payload.briefRef,ctx,'atlas.content_brief');
    const qualification=await exact(store,request,brief.payload.qualificationRef,ctx,'atlas.organic_qualification');
    assertQualified(qualification,objective,ctx);validateBrief(brief.payload,qualification,objective,ctx);
    validateDraft(article.payload,brief,objective,ctx);validateReview(review.payload,
      await exact(store,request,review.payload.draftRef,ctx,'paige.article_draft'),brief,ctx);
    validateDispositions(dispositions.payload,review,ctx,{forPackage:true});
    if(!same(review.payload.draftRef,article.ref)){
      if(!applicabilityRef)fail('fresh_review_required');
      const decision=await exact(store,request,applicabilityRef,ctx,'max.seo_review_applicability_decision');
      if(!same(decision.payload.revisedDraftRef,article.ref)
        ||!same(decision.payload.originalDraftRef,review.payload.draftRef)
        ||!same(decision.payload.reviewRef,review.ref))fail('applicability_mismatch');
    }else if(applicabilityRef)fail('unnecessary_applicability_decision');
    if(await checkEvidenceFreshness([...qualification.content.evidence,...article.payload.sourceRefs],
      ctx,FRESHNESS_POLICY)!==true)
      fail('evidence_stale_or_conflicted');
    if(!ctx.authorizedPaths?.includes(article.payload.publicationPath)
      ||!ctx.authorizedCanonicalUrls?.includes(article.payload.canonicalUrl))fail('destination_unauthorized');
    const technical=await checkLinkAndDestination(article.payload,ctx);
    if(!technical||technical.status!=='validated'||!Array.isArray(technical.evidenceRefs)
      ||!Array.isArray(technical.internalLinkPlan)
      ||technical.internalLinkPlan.length!==article.payload.internalLinks.length
      ||technical.internalLinkPlan.some((link,i)=>link.targetUrl!==article.payload.internalLinks[i].href
        ||link.context!==article.payload.internalLinks[i].anchor
        ||link.status!=='validated'))fail('technical_validation_incomplete');
    for(const ref of technical.evidenceRefs)validateEvidence(ref,ctx);
    await verifyEvidence(technical.evidenceRefs,ctx);
    return {objective,article,review,dispositions,brief,qualification,technical};
  }
  async function sealPackage(request,{articleRef,reviewRef,dispositionsRef,applicabilityRef,input}){
    const ctx=await max(request,'organic.package.seal');
    let v;
    try{v=await packageInputs(request,ctx,{articleRef,reviewRef,dispositionsRef,applicabilityRef});}
    catch(error){
      await append(request,ctx,'final_package_blocked',[],{
        id:`final_package_blocked:${ctx.missionId}:${input?.physicalId||'missing'}`,
        resultOrDecision:'blocked',reason:error.code||'validation_failed'});
      throw error;
    }
    const links=v.technical.internalLinkPlan;
    const bindings=sortRefs([{...v.objective.ref,role:'objective'},
      {...v.article.ref,role:'article'},{...v.review.ref,role:'atlas_review'},
      {...v.dispositions.ref,role:'paige_dispositions'},
      ...(applicabilityRef?[{...applicabilityRef,role:'review_applicability'}]:[])]);
    const payload={packageType:'atlas.publication_package',objective:v.objective.payload.objective,
      bindings,siteId:v.article.payload.siteId,publicationPath:v.article.payload.publicationPath,
      canonicalUrl:v.article.payload.canonicalUrl,title:v.article.payload.title,
      metadata:v.article.payload.metadata,internalLinkPlan:links,blockingFindingIds:[],
      validationEvidenceRefs:[...v.qualification.content.evidence,...v.technical.evidenceRefs],
      presentedAt:instant(now())};
    const saved=await store.write(request,{...input,artifactType:'atlas.publication_package',
      responsibleActor:'max',dependencies:bindings,payload});
    await append(request,ctx,'package_sealed',[saved.ref],{packageRef:saved.ref});return saved;
  }
  async function decide(request,{packageRef,decision,input}){
    const ctx=await resolveApprovalContext(request,'organic.approve');
    if(!ctx||!ctx.permissions?.includes('organic.approve')||!ctx.approvedBy||ctx.runtimeOwner!=='amo')
      fail('approval_authority_required');
    assertScope(packageRef,ctx,'atlas.publication_package');
    const pkg=await exact(store,request,packageRef,ctx,'atlas.publication_package');
    const status=await store.packageApplicability(request,packageRef.physicalId);
    if(!status.applicable)fail('package_invalidated');
    const bindings=Object.fromEntries(pkg.content.dependencies.map((r)=>[r.role,r]));
    await packageInputs(request,ctx,{articleRef:bindings.article,reviewRef:bindings.atlas_review,
      dispositionsRef:bindings.paige_dispositions,applicabilityRef:bindings.review_applicability});
    if(decision!=='approved_for_internal_handoff'&&decision!=='declined')fail('decision_invalid');
    const payload={kind:'publication',packageRef,expectedPackageDigest:packageRef.digest,
      decision,approverId:ctx.approvedBy,decidedAt:instant(now())};
    const saved=await store.write(request,{...input,artifactType:'max.approval_decision',
      responsibleActor:'max',dependencies:[{...packageRef,role:'package'}],payload});
    await append(request,{...ctx,principalId:'max'},'approval_decision_recorded',[saved.ref,packageRef],
      {id:`approval:${saved.ref.physicalId}`,packageRef,decision});
    return saved;
  }
  async function handoff(request,{packageRef,approvalRef}){
    const ctx=await max(request,'organic.handoff.record');
    const approval=await exact(store,request,approvalRef,ctx,'max.approval_decision');
    if(approval.payload.decision!=='approved_for_internal_handoff'||!same(approval.payload.packageRef,packageRef))
      fail('handoff_approval_invalid');
    const status=await store.packageApplicability(request,packageRef.physicalId);
    if(!status.applicable)fail('package_invalidated');
    return append(request,ctx,'handoff_recorded',[packageRef,approvalRef],{packageRef,
      approvalEventId:`approval:${approvalRef.physicalId}`,resultOrDecision:'internal_handoff_only'});
  }
  async function reviewModel(request,{packageRef}){
    const ctx=await resolveReviewContext(request,'organic.review.read');
    if(!ctx||ctx.runtimeOwner!=='amo'||!ctx.permissions?.includes('organic.review.read')
      ||!ctx.tenantId||!ctx.missionId)fail('review_authority_required');
    const pkg=await exact(store,request,packageRef,ctx,'atlas.publication_package');
    const refs=Object.fromEntries(pkg.content.dependencies.map((r)=>[r.role,r]));
    const [article,review,dispositions]=await Promise.all([
      exact(store,request,refs.article,ctx,'paige.article_draft'),
      exact(store,request,refs.atlas_review,ctx,'atlas.seo_review'),
      exact(store,request,refs.paige_dispositions,ctx,'paige.finding_dispositions')]);
    const brief=await exact(store,request,article.payload.briefRef,ctx,'atlas.content_brief');
    const qualification=await exact(store,request,brief.payload.qualificationRef,ctx,'atlas.organic_qualification');
    const status=await store.packageApplicability(request,packageRef.physicalId);
    return {missionId:ctx.missionId,objective:pkg.content.payload.objective,
      opportunity:{ref:qualification.ref,...qualification.payload},
      brief:{ref:brief.ref,...brief.payload},
      article:{ref:article.ref,...article.payload},review:{ref:review.ref,...review.payload},
      dispositions:{ref:dispositions.ref,...dispositions.payload},
      packageRef,metadata:pkg.content.payload.metadata,destination:pkg.content.payload.canonicalUrl,
      blockingFindingIds:pkg.content.payload.blockingFindingIds,
      evidenceRefs:pkg.content.payload.validationEvidenceRefs,applicable:status.applicable,
      consequence:'Approve article for publishing handoff. This does not publish the article.'};
  }
  async function state(request){
    const ctx=await resolveReviewContext(request,'organic.review.read');
    if(!ctx||ctx.runtimeOwner!=='amo'||!ctx.permissions?.includes('organic.review.read'))
      fail('review_authority_required');
    const base=journal.state(ctx.tenantId,ctx.missionId);
    const last=[...base.history].reverse().find((event)=>
      ['max_transition','handoff_recorded','approval_decision_recorded','package_sealed',
        'final_package_blocked','organic_dispositions_recorded',
        'organic_review_recorded','organic_draft_received','organic_draft_partial',
        'organic_brief_recorded'].includes(event.kind));
    const projected={handoff_recorded:'internal_handoff_recorded',package_sealed:'awaiting_operator_approval',
      final_package_blocked:'final_package_blocked'};
    const state=last?.kind==='approval_decision_recorded'
      ?last.decision==='approved_for_internal_handoff'?'approved_for_handoff':'approval_rejected'
      :last?.kind==='max_transition'?last.state:projected[last?.kind]||base.missionState;
    return {...base,organicState:state,latestContributionKind:last?.kind||null,
      sourceEventId:last?.id||base.lastDurableEventId};
  }
  return Object.freeze({recordDelegation,recordResult,evaluateResult,transition,
    makeBrief,recordDraft,recordReview,recordDispositions,sealPackage,
    decide,handoff,reviewModel,state});
}
module.exports={STATES,NEXT,REVIEW_DIMENSIONS,same,assertQualified,validateBrief,validateDraft,
  validateReview,validateDispositions,revisionDecision,createService};
