'use strict';

// Phase 6 test-only presentation boundary. No production route or capability imports.
const {canonical}=require('./atlasCanonicalContracts');

const LISTS=Object.freeze({
  opportunities:['atlas.organic_qualification','atlas.publication_qualification'],
  briefs:['atlas.content_brief'],drafts:['paige.article_draft'],reviews:['atlas.seo_review'],
  dispositions:['paige.finding_dispositions'],qualifications:['atlas.publication_qualification'],
  contacts:['scout.verified_contact'],pitches:['paige.outreach_pitch'],
  contributions:['paige.editorial_contribution'],assessments:['emmett.safety_assessment'],
  publicationPackages:['atlas.publication_package'],outreachPackages:['atlas.outreach_package'],
  verifications:['atlas.organic_page_verification','atlas.earned_link_verification'],
  visibility:['atlas.search_visibility_observation'],outcomes:['rex.outcome_observation'],
  learnings:['atlas.learning_recommendation'],audits:['max.mission_audit_event'],
});
const PROTECTED=Object.freeze({
  drafts:'atlas.paige.read',dispositions:'atlas.paige.read',pitches:'atlas.paige.read',
  contributions:'atlas.paige.read',assessments:'atlas.emmett.read',
  verifications:'atlas.measurement.read',visibility:'atlas.measurement.read',
  outcomes:'atlas.measurement.read',learnings:'atlas.measurement.read',
  audits:'atlas.audit.read',
});
const SAFE_REASONS=Object.freeze({qualified:'Qualified with sourced evidence',
  rejected:'Rejected against qualification requirements',
  missing_evidence:'Required evidence is missing',stale_evidence:'Evidence requires a fresh check',
  conflicting_evidence:'Sources conflict',blocking_finding:'Blocking SEO finding remains',
  contact_unverified:'Publication contact is not verified',policy_declined:'Policy declined the action',
  digest_mismatch:'Artifact content changed',input_changed:'Bound input changed',
  operator_approved:'Human approved the exact package for handoff',
  operator_declined:'Human declined the exact package',
  approval_invalidated:'Prior approval is historical and invalidated'});
function fail(code){const e=new Error(`atlas_workspace_${code}`);e.code=`atlas_workspace_${code}`;throw e;}
function has(ctx,p){return ctx.permissions.includes(p);}
function same(a,b){return !!a&&!!b&&a.physicalId===b.physicalId&&a.digest===b.digest
  &&a.tenantId===b.tenantId&&a.missionId===b.missionId;}
function safeRef(ref){return {tenantId:ref.tenantId,missionId:ref.missionId,
  logicalId:ref.logicalId,physicalId:ref.physicalId,artifactType:ref.artifactType,
  version:ref.version,digest:ref.digest,...(ref.role?{role:ref.role}:{})};}
function protectedRef(ref,ctx){return !has(ctx,'atlas.contact.detail.read')
  &&['scout.verified_contact','max.recipient_identity','max.sender_identity'].includes(ref.artifactType)
  ?{role:ref.role||'protected',restricted:true}:safeRef(ref);}
function safeReason(event){const codes=Array.isArray(event.reasonCodes)?event.reasonCodes:[];
  const labels=codes.filter(code=>Object.hasOwn(SAFE_REASONS,code)).map(code=>SAFE_REASONS[code]);
  return labels.length?labels.join('; '):'Recorded mission event';}
function evidence(ref,actor,relatedRef,canRead){return {claim:ref.claimId,
  source:canRead?ref.sourceUrlOrAuthorizedRef:'Restricted source',
  sourceType:canRead?ref.sourceType:'restricted',observedAt:ref.observedAt,recordedAt:ref.recordedAt,
  classification:ref.classification,checkProvenance:ref.checkProvenance,
  verdict:ref.verdict||'unknown',freshness:ref.freshness||'dated_observation',
  limitations:canRead?ref.limitations:['Details restricted'],contradictions:ref.contradictions||[],
  specialist:actor,artifactRef:safeRef(relatedRef)};}
function projection(row,ctx,group){
  const p=row.content.payload, ref=safeRef(row.ref), basic={ref,createdAt:row.content.createdAt,
    specialist:row.content.responsibleActor};
  if(group==='contacts')return {...basic,kind:p.kind,verification:p.verification,verifiedAt:p.verifiedAt,
    investigationCoverage:p.investigationCoverage?.status||'unknown',
    detailRestricted:!has(ctx,'atlas.contact.detail.read'),
    ...(has(ctx,'atlas.contact.detail.read')?{name:p.name||null,role:p.role||null,
      affiliation:p.affiliation||null,professionalRouteRef:p.professionalRouteRef,
      limitations:p.limitations,evidence:(row.content.evidence||[]).map((e)=>evidence(e,'scout',row.ref,true))}:{})};
  if(group==='outreachPackages')return {...basic,packageType:'outreach',
    publicationUrl:p.publicationUrl,targetUrl:p.targetUrl,recipient:has(ctx,'atlas.contact.detail.read')
      ?p.recipient:'Protected contact route',sender:has(ctx,'atlas.contact.detail.read')
        ?p.sender:'Protected sender',assessmentObservedAt:p.assessmentObservedAt,
    contactAuthorization:p.contactAuthorization,contactRestrictions:p.contactRestrictions,
    blockers:p.unresolvedBlockers,bindings:p.bindings.map((r)=>protectedRef(r,ctx)),digest:ref.digest,
    ...(!has(ctx,'atlas.contact.detail.read')?{contactRestrictions:p.contactRestrictions.length
      ?['Restrictions recorded; details restricted']:[],blockers:p.unresolvedBlockers.length
        ?['Blocked; details restricted']:[]}:{})};
  if(group==='publicationPackages')return {...basic,packageType:'publication',siteId:p.siteId,
    path:p.publicationPath,canonicalUrl:p.canonicalUrl,title:p.title,metadata:p.metadata,
    internalLinkPlan:p.internalLinkPlan,blockers:p.blockingFindingIds,
    bindings:p.bindings.map(safeRef),digest:ref.digest};
  if(group==='audits')return {...basic,kind:p.kind,at:p.at,actor:p.actor,
    resultOrDecision:'Recorded',reason:'Recorded mission event',
    relatedRefs:p.relatedRefs.map((r)=>protectedRef(r,ctx))};
  if(group==='opportunities'||group==='qualifications')return {...basic,
    category:ref.artifactType==='atlas.organic_qualification'?'organic':'earned_link',
    title:p.topic||p.publicationUrl,objectiveRef:safeRef(p.objectiveRef),
    siteOrPublication:p.ownedSiteId||p.publicationUrl,destination:p.proposedDestination||p.targetUrl,
    decision:p.decision,priority:p.priority||null,evidenceReliability:p.evidenceReliability,
    commercialRelevance:p.commercialRationale,reasonCodes:p.reasonCodes,
    unknowns:p.unknowns,topic:p.topic,audience:p.audience||p.publicationAudience,
    intent:p.intent,overlap:p.overlap,competitiveGap:p.competitiveGap,
    editorialPolicies:p.editorialPolicies,paymentTerms:p.paymentTerms,spamChecks:p.spamChecks,
    evidence:(row.content.evidence||[]).map((e)=>evidence(e,'atlas',row.ref,has(ctx,'atlas.evidence.read')))};
  if(group==='drafts')return {...basic,owner:'Paige',title:p.title,body:p.body,headings:p.headings,
    metadata:p.metadata,internalLinks:p.internalLinks,editorialLimitations:p.editorialLimitations,
    completion:p.completion,sourceRefs:p.sourceRefs?.map((e)=>evidence(e,'paige',row.ref,
      has(ctx,'atlas.evidence.read')))||[]};
  if(group==='briefs')return {...basic,audience:p.audience,topic:p.topic,primaryKeyword:p.primaryKeyword,
    supportingKeywords:p.supportingKeywords,intent:p.intent,competitiveGaps:p.competitiveGaps,
    existingContentOverlap:p.existingContentOverlap,editorialAngle:p.editorialAngle,
    readerValue:p.readerValue,internalLinks:p.internalLinks,proposedTitle:p.proposedTitle,
    proposedMetadata:p.proposedMetadata,destination:p.intendedPath,
    uncertainties:p.uncertainties,limitations:p.limitations,
    evidence:(row.content.evidence||[]).map((e)=>evidence(e,'atlas',row.ref,has(ctx,'atlas.evidence.read')))};
  if(group==='reviews')return {...basic,draftRef:safeRef(p.draftRef),assessment:p.assessment,
    findings:p.findings.map((f)=>({id:f.id,severity:f.severity,component:f.component,
      passageAnchor:f.passageAnchor||null,reason:f.explanation,remedy:f.recommendedRemedy,
      evidence:f.evidenceRefs.map((e)=>evidence(e,'atlas',row.ref,has(ctx,'atlas.evidence.read')))})),
    limitations:p.limitations};
  if(group==='dispositions')return {...basic,reviewRef:safeRef(p.reviewRef),items:p.items};
  if(group==='pitches')return {...basic,owner:'Paige',subject:p.subject,body:p.body,cta:p.cta,
    personalizationRationale:has(ctx,'atlas.contact.detail.read')?p.personalizationRationale:'Restricted',
    targetUrl:p.targetUrl,
    recipient:has(ctx,'atlas.contact.detail.read')?p.recipient:'Protected contact route',
    limitations:has(ctx,'atlas.contact.detail.read')?p.limitations:['Details restricted'],
    ...(!has(ctx,'atlas.contact.detail.read')?{subject:'Restricted pitch',body:'Contact details restricted',
      cta:'Restricted'}:{})};
  if(group==='contributions')return {...basic,owner:'Paige',kind:p.kind,
    content:has(ctx,'atlas.contact.detail.read')?p.fullContentOrResourceRef:'Protected contribution',
    readerValue:p.readerValue,limitations:has(ctx,'atlas.contact.detail.read')?p.limitations:[]};
  if(group==='assessments')return {...basic,assessedAt:p.assessedAt||p.observedAt,
    infrastructure:p.infrastructure,capacity:p.capacity,pacing:p.pacing,
    governorObservation:p.governorObservation,
    restrictions:has(ctx,'atlas.contact.detail.read')?p.restrictions:p.restrictions.length
      ?['Restrictions recorded; details restricted']:[],
    blockingReasons:has(ctx,'atlas.contact.detail.read')?p.blockingReasons:p.blockingReasons.length
      ?['Blocked; details restricted']:[],isFutureSendAuthorization:false};
  if(group==='verifications')return {...basic,kind:ref.artifactType==='atlas.organic_page_verification'
    ?'organic':'earned_link',observedAt:p.observedAt,reportedClaimRef:safeRef(p.publicationClaimRef||p.placementClaimRef),
    requestedUrl:p.requestedUrl||p.claimedSourceUrl,resolvedUrl:p.resolvedUrl||p.observedSourceUrl||null,
    targetUrl:p.actualTargetUrl||null,canonical:p.declaredCanonical||null,
    checks:{accessibility:p.accessibility,crawlability:p.crawlability,indexability:p.indexability,
      indexing:p.indexing,linkPresence:p.linkPresence,target:p.targetCheck},
    anchorText:p.anchorText,context:p.context,relAttributes:p.relAttributes,
    contradictions:p.contradictions};
  if(group==='visibility')return {...basic,period:p.period,queryOrCluster:p.queryOrCluster,
    geography:p.geography,device:p.device,position:p.position,impressions:p.impressions,
    clicks:p.clicks,ctr:p.ctr,limitations:p.limitations};
  if(group==='outcomes')return {...basic,kind:p.kind,period:p.period,sessions:p.sessions,
    qualifiedActivity:p.qualifiedActivity,conversions:p.conversions,
    commercialOutcomes:p.commercialOutcomes,limitations:p.limitations};
  if(group==='learnings')return {...basic,statement:p.statement,level:p.level,confidence:p.confidence,
    supportingRefs:p.supportingRefs.map(safeRef),contradictingRefs:p.contradictingRefs.map(safeRef),
    alternativeExplanations:p.alternativeExplanations,effect:'advisory_only'};
  return basic;
}
function createAdapter({store,journal,resolveContext,resolveContactSummary,decidePublication,decideOutreach}){
  if(!store||!journal||typeof resolveContext!=='function'||typeof resolveContactSummary!=='function')
    fail('dependencies_required');
  async function context(request,permission){const ctx=await resolveContext(request,permission);
    if(!ctx||ctx.runtimeOwner!=='amo'||!ctx.tenantId||!ctx.missionId||!Array.isArray(ctx.permissions)
      ||!has(ctx,permission))fail('denied');return ctx;}
  async function exact(request,ctx,ref,types){
    if(!ref||ref.tenantId!==ctx.tenantId||ref.missionId!==ctx.missionId
      ||!types.includes(ref.artifactType))fail('unavailable');
    try{const row=await store.read(request,ref.physicalId);
      if(!same(row.ref,ref)||row.ref.artifactType!==ref.artifactType)fail('unavailable');return row;
    }catch{fail('unavailable');}
  }
  async function load(request,selection={}){
    const ctx=await context(request,'atlas.mission.read');
    const objective=await exact(request,ctx,ctx.objectiveRef,['max.objective']);
    const groups={};
    for(const [group,types] of Object.entries(LISTS)){
      if(!has(ctx,PROTECTED[group]||'atlas.mission.read')){groups[group]=[];continue;}
      const refs=selection[group]||[];if(!Array.isArray(refs))fail('unavailable');
      groups[group]=[];
      for(const ref of refs){
        if(!ref||ref.tenantId!==ctx.tenantId||ref.missionId!==ctx.missionId
          ||!types.includes(ref.artifactType))fail('unavailable');
        if(group==='contacts'&&!has(ctx,'atlas.contact.summary.read'))continue;
        if(group==='contacts'&&!has(ctx,'atlas.contact.detail.read')){
          const summary=await resolveContactSummary(request,ref,ctx);
          if(!summary||!['named_person','official_publication_route'].includes(summary.kind)
            ||!['verified','unverified','conflicted','stale'].includes(summary.verification)
            ||summary.readbackVerified!==true||!same(summary.ref,ref))fail('unavailable');
          groups[group].push({specialist:'scout',kind:summary.kind,
            verification:summary.verification,verifiedAt:summary.verifiedAt,
            investigationCoverage:summary.investigationCoverage||'unknown',detailRestricted:true});continue;
        }
        const row=await exact(request,ctx,ref,types);
        groups[group].push(projection(row,ctx,group));
      }
    }
    const rawHistory=journal.history(ctx.tenantId,ctx.missionId);
    const history=has(ctx,'atlas.audit.read')?rawHistory.map((e)=>({
      eventId:e.id,kind:e.kind,at:e.at,actor:e.actor,
      relatedRefs:(e.relatedRefs||[]).map((r)=>protectedRef(r,ctx)),
      reason:safeReason(e),result:null})):[];
    const stage=journal.state(ctx.tenantId,ctx.missionId);
    const opportunities=groups.opportunities.map((o)=>({...o,missionStage:stage.missionState,
      blockingReason:o.decision==='needs_review'?o.unknowns.join('; '):null,
      nextAction:o.decision==='qualified'?'Await Max decision':o.decision==='needs_review'
        ?'Max may request missing evidence':'Inspect historical reasons',
      latestEvidenceAt:o.evidence.map((e)=>e.observedAt).sort().at(-1)||null}));
    const packages=[];
    for(const p of [...groups.publicationPackages,...groups.outreachPackages]){
      let applicable=false;
      try{applicable=(await store.packageApplicability(request,p.ref.physicalId)).applicable;}catch{}
      const permission=p.packageType==='publication'?'atlas.approval.publication':'atlas.approval.outreach';
      const canDecide=has(ctx,permission)&&(p.packageType==='publication'||has(ctx,'atlas.contact.detail.read'));
      const bound=(role)=>p.bindings.find((ref)=>ref.role===role);
      const visible=(role,group)=>{const ref=bound(role);return !!ref
        &&groups[group].some((item)=>same(item.ref,ref));};
      const reviewContentPresent=p.packageType==='publication'
        ?visible('article','drafts')&&visible('atlas_review','reviews')
          &&visible('paige_dispositions','dispositions')
        :visible('qualification','qualifications')&&visible('scout_contact','contacts')
          &&visible('paige_pitch','pitches')&&visible('emmett_assessment','assessments')
          &&(!bound('contribution')||visible('contribution','contributions'));
      const outreachGates=p.packageType==='publication'||(groups.contacts.find((item)=>same(item.ref,bound('scout_contact')))
        ?.verification==='verified'
        &&['proceed','slow'].includes(groups.assessments.find((item)=>same(item.ref,bound('emmett_assessment')))
          ?.governorObservation)
        &&p.contactAuthorization==='authorized_for_preparation');
      const decisions=rawHistory.filter(e=>e.kind==='approval_decision_recorded'
        &&same(e.packageRef,p.ref));
      const approval=decisions.at(-1)||null;
      const invalidated=rawHistory.some(e=>e.kind==='package_invalidated'&&same(e.packageRef,p.ref));
      const handedOff=rawHistory.some(e=>e.kind==='handoff_recorded'&&same(e.packageRef,p.ref));
      const approvalStatus=invalidated||!applicable?'invalidated':handedOff?'internal_handoff_recorded'
        :approval?.decision==='approved_for_internal_handoff'?'approved_for_handoff'
          :approval?.decision==='declined'?'approval_rejected':'awaiting_operator_approval';
      packages.push({...p,applicable,canDecide,approvalReady:applicable&&canDecide
        &&reviewContentPresent&&outreachGates&&p.blockers.length===0&&!approval,
        canDecline:applicable&&canDecide&&!approval,
        reviewContentPresent,approvalStatus,approvalEventId:approval?.id||null,
        boundArticle:p.packageType==='publication'?groups.drafts.find((item)=>same(item.ref,bound('article'))):null,
        boundPitch:p.packageType==='outreach'?groups.pitches.find((item)=>same(item.ref,bound('paige_pitch'))):null,
        consequence:p.packageType==='publication'
          ?'Approve article for publishing handoff. This does not publish the article.'
          :'Approve outreach package for internal handoff. This does not send outreach.'});
    }
    return {mission:{tenantId:ctx.tenantId,missionId:ctx.missionId,runtimeOwner:'amo',
      objective:objective.content.payload.objective,objectiveRef:safeRef(objective.ref),
      stage:stage.missionState,lastDurableEventId:stage.lastDurableEventId},
      opportunities,groups:{...groups,opportunities},packages,history,
      readPermissions:{evidence:has(ctx,'atlas.evidence.read'),
        contactDetail:has(ctx,'atlas.contact.detail.read'),audit:has(ctx,'atlas.audit.read')}};
  }
  async function decide(request,{packageRef,expectedDigest,decision}){
    const ctx=await context(request,'atlas.mission.read');
    if(!['approved_for_internal_handoff','declined'].includes(decision))fail('decision_invalid');
    const type=packageRef?.artifactType;
    const publication=type==='atlas.publication_package';
    if(!publication&&type!=='atlas.outreach_package')fail('unavailable');
    const permission=publication?'atlas.approval.publication':'atlas.approval.outreach';
    if(!has(ctx,permission)||(!publication&&!has(ctx,'atlas.contact.detail.read')))
      fail('denied');
    const row=await exact(request,ctx,packageRef,[type]);
    if(expectedDigest!==row.ref.digest||!(await store.packageApplicability(request,row.ref.physicalId)).applicable)
      fail('package_invalidated');
    if(journal.history(ctx.tenantId,ctx.missionId).some(e=>e.kind==='approval_decision_recorded'
      &&same(e.packageRef,row.ref)))fail('decision_already_recorded');
    const blockers=publication?row.content.payload.blockingFindingIds:row.content.payload.unresolvedBlockers;
    if(decision==='approved_for_internal_handoff'&&blockers.length)fail('package_blocked');
    if(decision==='approved_for_internal_handoff'){
      const refs=row.content.payload.bindings||[];
      const bound=(role)=>refs.find((ref)=>ref.role===role);
      if(publication){
        for(const [role,type] of [['article','paige.article_draft'],['atlas_review','atlas.seo_review'],
          ['paige_dispositions','paige.finding_dispositions']])
          await exact(request,ctx,bound(role),[type]);
      }else{
        const contact=await exact(request,ctx,bound('scout_contact'),['scout.verified_contact']);
        const assessment=await exact(request,ctx,bound('emmett_assessment'),['emmett.safety_assessment']);
        await exact(request,ctx,bound('paige_pitch'),['paige.outreach_pitch']);
        if(contact.content.payload.verification!=='verified'
          ||!['proceed','slow'].includes(assessment.content.payload.governorObservation)
          ||row.content.payload.contactAuthorization!=='authorized_for_preparation')
          fail('package_blocked');
      }
    }
    const handler=publication?decidePublication:decideOutreach;
    if(typeof handler!=='function')fail('decision_handler_unavailable');
    // The supplied handler is an isolated Phase 3/4 approval-only boundary.
    return handler(request,{packageRef:row.ref,expectedDigest:row.ref.digest,decision});
  }
  return Object.freeze({load,decide});
}
module.exports={createAdapter,LISTS};
