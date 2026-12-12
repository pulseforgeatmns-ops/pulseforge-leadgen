'use strict';

// Phase 5: supplied observations only. No transport, provider, publisher or worker imports.
const {canonical, instant} = require('./atlasCanonicalContracts');
const {validate, metric: validateMetric, evidence: validateEvidence} = require('./atlasArtifactValidators');

function fail(code) { const e=new Error(`atlas_measurement_${code}`); e.code=`atlas_measurement_${code}`; throw e; }
function same(a,b) { return !!a&&!!b&&a.physicalId===b.physicalId && a.digest===b.digest
  && a?.tenantId===b?.tenantId && a?.missionId===b?.missionId; }
function scope(input) { const s={tenantId:input.tenantId,missionId:input.missionId};
  if(!s.tenantId||!s.missionId) fail('scope_required'); return s; }
function source(input) {
  if(!input.authorizedSourceRef||!input.method||!input.delegationId) fail('source_authority_required');
  instant(input.observedAt); instant(input.recordedAt);
  if(Date.parse(input.recordedAt)<Date.parse(input.observedAt)) fail('recorded_before_observed');
  if(!Array.isArray(input.evidenceRefs)) fail('evidence_required');
  const s=scope(input);
  for(const e of input.evidenceRefs) {
    validateEvidence(e,s);
    if(e.sourceUrlOrAuthorizedRef!==input.authorizedSourceRef) fail('source_mismatch');
    if(Date.parse(e.observedAt)>Date.parse(input.observedAt)) fail('future_evidence');
  }
  return s;
}
function check(input,id,verdict,refs,limitations=[]) {
  const proven=refs.length>0 && input.checkProvenance==='independently_checked';
  return {claimId:id,checkProvenance:proven?'independently_checked':
    ['source_reported','check_unavailable'].includes(input.checkProvenance)?input.checkProvenance:'not_checked',
    verdict:proven?verdict:'unknown',method:input.method,
    ...(proven?{checkedAt:instant(input.observedAt)}:{}),evidenceRefs:proven?refs:[],limitations};
}
function selected(input,key) { const ids=input.claimEvidenceIds?.[key]||[];
  if(!Array.isArray(ids)) fail('claim_evidence_invalid');
  if(ids.some((id)=>!input.evidenceRefs.some((e)=>e.evidenceId===id)))fail('claim_evidence_missing');
  return input.evidenceRefs.filter((e)=>ids.includes(e.evidenceId)); }
function verifyOrganic(input) {
  const s=source(input);
  if(!input.articleRef||!input.publicationClaimRef||!input.reportedUrl||!input.intendedCanonical)
    fail('organic_input_incomplete');
  if(!same(input.articleRef,input.subjectRef)) fail('subject_mismatch');
  const o=input.observation||{}; const refs=(key)=>selected(input,key);
  const available=Number.isInteger(o.httpStatus)&&o.httpStatus>=200&&o.httpStatus<400;
  const accessibility=check(input,'accessibility',o.httpStatus==null?'unknown':
    available?'confirmed':'contradicted',refs('http'),
    refs('http').length?[]:['HTTP observation unavailable']);
  const crawlability=check(input,'crawlability',o.crawlerAllowed===true?'confirmed':o.crawlerAllowed===false?'contradicted':'unknown',
    refs('crawl'),o.crawlerAllowed==null?['Crawler access not established']:[]);
  const indexability=check(input,'indexability',o.noindex===true||o.declaredCanonical&&o.declaredCanonical!==input.intendedCanonical
    ?'contradicted':available&&o.noindex===false&&o.declaredCanonical===input.intendedCanonical
      ?'confirmed':'unknown',refs('indexability'),o.noindex==null?['Exclusion directive not established']:[]);
  const indexing=check(input,'indexing',o.indexingEvidence==='indexed'?'confirmed':
    o.indexingEvidence==='not_indexed'?'contradicted':'unknown',refs('indexing'),
    !o.indexingEvidence?['No credible dated index-status evidence']:[]);
  if(indexing.verdict==='confirmed'&&input.indexingSourceCredible!==true) fail('indexing_source_untrusted');
  const canonicalCheck=check(input,'canonical',o.declaredCanonical===input.intendedCanonical?'confirmed':
    o.declaredCanonical?'contradicted':'unknown',refs('canonical'));
  const contradictions=[];
  if(accessibility.verdict==='contradicted')contradictions.push('page_unavailable');
  if(canonicalCheck.verdict==='contradicted')contradictions.push('canonical_mismatch');
  if(indexability.verdict==='contradicted')contradictions.push('indexability_restricted');
  const payload={articleRef:input.articleRef,publicationClaimRef:input.publicationClaimRef,
    delegationId:input.delegationId,
    requestedUrl:input.reportedUrl,headings:Array.isArray(o.headings)?o.headings:[],
    robots:Array.isArray(o.robots)?o.robots:[],internalLinks:Array.isArray(o.internalLinks)?o.internalLinks:[],
    accessibility,crawlability,indexability,indexing,canonicalCheck,contradictions,
    unknowns:[accessibility,crawlability,indexability,indexing,canonicalCheck]
      .filter((c)=>c.verdict==='unknown').map((c)=>c.claimId),limitations:input.limitations||[],
    authorizedSourceRef:input.authorizedSourceRef,verificationMethod:input.method,
    observedAt:instant(input.observedAt),recordedAt:instant(input.recordedAt),
    freshnessPolicy:input.freshnessPolicy||'point_in_time',
    reportedUrl:input.reportedUrl, intendedCanonical:input.intendedCanonical,
    ...(o.resolvedUrl?{resolvedUrl:o.resolvedUrl}:{}),
    ...(o.httpStatus!=null?{httpStatus:o.httpStatus}:{}),
    ...(o.declaredCanonical?{declaredCanonical:o.declaredCanonical}:{}),
    ...(o.title?{title:o.title}:{}),...(o.description?{description:o.description}:{})};
  validate('atlas.organic_page_verification',payload,{...s,dependencies:[input.articleRef,input.publicationClaimRef],evidence:input.evidenceRefs});
  return {artifactType:'atlas.organic_page_verification',payload,evidenceRefs:input.evidenceRefs,
    established:contradictions.length?['dated check with contradictions']:['dated claim checks'],
    unknowns:[...new Set([accessibility,crawlability,indexability,indexing,canonicalCheck]
      .filter((c)=>c.verdict==='unknown').map((c)=>c.claimId))]};
}
function verifyLink(input) {
  const s=source(input);
  if(!input.qualificationRef||!input.placementClaimRef||!input.claimedSourceUrl||!input.intendedTargetUrl)
    fail('link_input_incomplete');
  if(!same(input.qualificationRef,input.subjectRef))fail('subject_mismatch');
  const o=input.observation||{}; const r=selected(input,'link');
  const sourceCheck=check(input,'source_page',o.sourceAvailable===true?'confirmed':
    o.sourceAvailable===false?'contradicted':'unknown',selected(input,'source'));
  const linkPresence=check(input,'link_presence',o.linkPresent===true?'confirmed':
    o.linkPresent===false?'contradicted':'unknown',r);
  const targetCheck=check(input,'target',o.linkPresent===true&&o.actualTargetUrl===input.intendedTargetUrl
    ?'confirmed':o.linkPresent===true&&o.actualTargetUrl?'contradicted':'unknown',selected(input,'target'));
  const contradictions=[];
  if(linkPresence.verdict==='contradicted') contradictions.push('link_absent');
  if(targetCheck.verdict==='contradicted') contradictions.push('wrong_target');
  if(sourceCheck.verdict==='contradicted') contradictions.push('source_unavailable');
  if(o.observedSourceUrl&&o.observedSourceUrl!==input.claimedSourceUrl)contradictions.push('source_redirected');
  const payload={qualificationRef:input.qualificationRef,placementClaimRef:input.placementClaimRef,
    delegationId:input.delegationId,
    claimedSourceUrl:input.claimedSourceUrl,intendedTargetUrl:input.intendedTargetUrl,
    linkPresence,sourceCheck,targetCheck,relAttributes:Array.isArray(o.relAttributes)?o.relAttributes:[],
    redirectChain:Array.isArray(o.redirectChain)?o.redirectChain:[],contradictions,
    unknowns:[sourceCheck,linkPresence,targetCheck].filter((c)=>c.verdict==='unknown').map((c)=>c.claimId),
    limitations:input.limitations||[],
    authorizedSourceRef:input.authorizedSourceRef,verificationMethod:input.method,
    observedAt:instant(input.observedAt),recordedAt:instant(input.recordedAt),
    freshnessPolicy:input.freshnessPolicy||'point_in_time',
    ...(o.observedSourceUrl?{observedSourceUrl:o.observedSourceUrl}:{}),
    ...(o.actualTargetUrl?{actualTargetUrl:o.actualTargetUrl}:{}),
    ...(o.anchorText?{anchorText:o.anchorText}:{}),...(o.context?{context:o.context}:{})};
  validate('atlas.earned_link_verification',payload,{...s,dependencies:[input.qualificationRef,input.placementClaimRef],evidence:input.evidenceRefs});
  return {artifactType:'atlas.earned_link_verification',payload,evidenceRefs:input.evidenceRefs,
    established:linkPresence.verdict==='confirmed'?['link observed at a dated check']:[],
    unknowns:[sourceCheck,linkPresence,targetCheck].filter((c)=>c.verdict==='unknown').map((c)=>c.claimId)};
}
function unknownMetric(reason,unit,sourceRefs=[]) { return {state:'unknown',reason,unit,sourceRefs}; }
function visibility(input) {
  const s=source(input); if(!same(input.pageRef,input.subjectRef))fail('subject_mismatch');
  if(!input.sourceDefinition||!input.queryOrCluster||!input.comparabilityKey)fail('visibility_scope_missing');
  const m=input.metrics||{}; const unknown=(unit)=>unknownMetric('source_not_supplied',unit);
  const payload={pageRef:input.pageRef,queryOrCluster:input.queryOrCluster,source:input.authorizedSourceRef,
    delegationId:input.delegationId,
    period:input.period,position:m.position||unknown('rank'),impressions:m.impressions||unknown('count'),
    clicks:m.clicks||unknown('count'),ctr:m.ctr||unknown('ratio'),
    comparabilityKey:input.comparabilityKey,limitations:input.limitations||[],
    geography:input.geography||'unspecified',device:input.device||'unspecified',
    sourceDefinition:input.sourceDefinition,observedAt:instant(input.observedAt),
    recordedAt:instant(input.recordedAt)};
  if(input.sampledPresence)payload.sampledPresence=input.sampledPresence;
  for(const key of ['position','impressions','clicks','ctr'])validateMetric(payload[key],s);
  for(const key of ['position','impressions','clicks','ctr'])
    if(payload[key].state.startsWith('measured')&&canonical(payload[key].period)!==canonical(payload.period))
      fail('metric_period_mismatch');
  if(payload.position.state.startsWith('measured')&&input.positionScope!=='defined')fail('ranking_scope_missing');
  if(input.calculateCtr){
    const clicks=payload.clicks,impressions=payload.impressions;
    if(!clicks.state.startsWith('measured')||!impressions.state.startsWith('measured')
      ||canonical(clicks.period)!==canonical(impressions.period)
      ||clicks.definitionId!==impressions.definitionId||impressions.value===0)fail('ctr_incomparable');
    const value=clicks.value/impressions.value;
    payload.ctr={state:value===0?'measured_zero':'measured_nonzero',value,unit:'ratio',
      period:clicks.period,definitionId:clicks.definitionId,sourceRefs:[...clicks.sourceRefs,...impressions.sourceRefs]};
  }
  if(payload.ctr.state.startsWith('measured')&&!input.calculateCtr
    &&(payload.clicks.state.startsWith('measured')||payload.impressions.state.startsWith('measured'))
    &&(canonical(payload.ctr.period)!==canonical(payload.clicks.period)
      ||canonical(payload.ctr.period)!==canonical(payload.impressions.period)))fail('ctr_incomparable');
  if(payload.ctr.state.startsWith('measured')&&payload.clicks.state.startsWith('measured')
    &&payload.impressions.state.startsWith('measured')){
    if(payload.clicks.definitionId!==payload.impressions.definitionId
      ||payload.impressions.value===0||Math.abs(payload.ctr.value-
        payload.clicks.value/payload.impressions.value)>1e-12)fail('ctr_incomparable');
  }
  validate('atlas.search_visibility_observation',payload,{...s,dependencies:[input.pageRef],evidence:input.evidenceRefs});
  return {artifactType:'atlas.search_visibility_observation',payload,evidenceRefs:input.evidenceRefs,
    established:['dated visibility observation'],unknowns:['position','impressions','clicks','ctr']
      .filter((key)=>!payload[key].state.startsWith('measured'))};
}
function outcome(input) {
  const s=source(input);if(!same(input.subjectRef,input.measuredSubjectRef))fail('subject_mismatch');
  if(!['organic','referral'].includes(input.kind)||!input.sourceDefinition||!input.sourceCoverage)
    fail('outcome_input_incomplete');
  const m=input.metrics||{};
  const payload={subjectRef:input.subjectRef,kind:input.kind,
    delegationId:input.delegationId,
    canonicalPageOrTarget:input.canonicalPageOrTarget,source:input.authorizedSourceRef,
    sourceDefinition:input.sourceDefinition,sourceCoverage:input.sourceCoverage,
    period:input.period,sessions:m.sessions||unknownMetric('source_not_supplied','sessions'),
    qualifiedActivity:m.qualifiedActivity||unknownMetric('definition_not_established','events'),
    conversions:m.conversions||[],commercialOutcomes:m.commercialOutcomes||[],
    completeness:input.completeness||'partial',unknownFields:input.unknownFields||[],
    limitations:input.limitations||[],observedAt:instant(input.observedAt),
    recordedAt:instant(input.recordedAt),
    qualificationRule:input.qualificationRule||'unknown',attributionMethod:input.attributionMethod||'unknown'};
  if(payload.commercialOutcomes.some((x)=>x.value.state.startsWith('measured')&&!x.confirmationRef))
    fail('commercial_confirmation_missing');
  for(const m of [payload.sessions,payload.qualifiedActivity,
    ...payload.conversions.map((x)=>x.count),...payload.commercialOutcomes.map((x)=>x.value)])
    if(m.state.startsWith('measured')&&canonical(m.period)!==canonical(payload.period))
      fail('metric_period_mismatch');
  for(const item of payload.commercialOutcomes)if(item.confirmationRef){
    validateEvidence(item.confirmationRef,s);
    if(!input.evidenceRefs.some((e)=>canonical(e)===canonical(item.confirmationRef)))
      fail('commercial_confirmation_unapproved');
  }
  validate('rex.outcome_observation',payload,{...s,dependencies:[input.subjectRef],evidence:input.evidenceRefs});
  return {artifactType:'rex.outcome_observation',payload,evidenceRefs:input.evidenceRefs,
    established:['dated measured outcome scope'],unknowns:payload.unknownFields};
}
function comparable(a,b,kind) {
  const fields=kind==='visibility'
    ?['pageRef','source','sourceDefinition','queryOrCluster','geography','device','comparabilityKey']
    :['subjectRef','kind','source','sourceDefinition','canonicalPageOrTarget','sourceCoverage',
      'qualificationRule','attributionMethod'];
  const differences=fields.filter((key)=>canonical(a[key]??null)!==canonical(b[key]??null));
  for(const key of ['timezone','sourceWindowDefinition'])if(a.period?.[key]!==b.period?.[key])differences.push(`period.${key}`);
  const duration=(p)=>Date.parse(p.end)-Date.parse(p.start);
  if(duration(a.period)!==duration(b.period))differences.push('period.duration');
  if(Date.parse(a.period.start)<Date.parse(b.period.end)
    &&Date.parse(b.period.start)<Date.parse(a.period.end)
    &&canonical(a.period)!==canonical(b.period))differences.push('period.overlap');
  const metricNames=kind==='visibility'?['position','impressions','clicks','ctr']:['sessions','qualifiedActivity'];
  for(const key of metricNames)if(a[key]?.definitionId!==b[key]?.definitionId||a[key]?.unit!==b[key]?.unit)
    differences.push(`${key}.definition`);
  if(kind==='outcome'&&canonical(a.conversions?.map((c)=>[c.definitionId,c.attributionMethod]))
    !==canonical(b.conversions?.map((c)=>[c.definitionId,c.attributionMethod])))differences.push('conversion_definition');
  return {directlyComparable:differences.length===0,differences};
}
function learning(input) {
  const s=source(input);
  if(!input.objectiveRef||!['atlas','rex'].includes(input.author)||!Array.isArray(input.supportingRefs)
    ||!input.supportingRefs.length)fail('learning_input_incomplete');
  if((input.claimsCausation===true||/\b(caused|because of|resulted in|due to)\b/i.test(input.statement||''))
    &&input.causalEvidenceValidated!==true)fail('causation_unsupported');
  if(input.level==='validated_finding'&&(input.contradictingRefs?.length||input.coverage!=='complete'))
    fail('validated_finding_unsupported');
  if(input.level==='validated_finding'
    &&new Set(input.supportingRefs.map((r)=>r.physicalId)).size<2)
    fail('validated_finding_single_observation');
  const payload={objectiveRef:input.objectiveRef,author:input.author,level:input.level,
    delegationId:input.delegationId,
    statement:input.statement,supportingRefs:input.supportingRefs,
    contradictingRefs:input.contradictingRefs||[],alternativeExplanations:input.alternativeExplanations||[],
    confidence:input.confidence,effect:'advisory_only',
    measurementPeriod:input.measurementPeriod,evidenceCoverage:input.coverage,
    attributionLimitations:input.attributionLimitations||[],
    ...(input.proposedFutureInvestigation?{proposedFutureInvestigation:input.proposedFutureInvestigation}:{})};
  validate('atlas.learning_recommendation',payload,{...s,
    dependencies:[input.objectiveRef,...input.supportingRefs,...payload.contradictingRefs],evidence:input.evidenceRefs});
  return {artifactType:'atlas.learning_recommendation',payload,evidenceRefs:input.evidenceRefs,
    established:['advisory statement with cited evidence'],unknowns:input.attributionLimitations||[]};
}
async function reviewModel({store,request,verificationRef,visibilityRefs=[],outcomeRefs=[],learningRefs=[],
  maxEvaluationRefs=[]}) {
  if(!store||!request||!verificationRef)fail('review_input_required');
  const load=async(ref)=>{const row=await store.read(request,ref.physicalId);
    if(!same(row.ref,ref))fail('review_reference_mismatch');return row;};
  const verified=await load(verificationRef);
  if(!['atlas.organic_page_verification','atlas.earned_link_verification'].includes(verified.ref.artifactType))
    fail('review_type_invalid');
  const related=await Promise.all([...visibilityRefs,...outcomeRefs,...learningRefs,...maxEvaluationRefs].map(load));
  if(related.some((r)=>r.ref.tenantId!==verified.ref.tenantId||r.ref.missionId!==verified.ref.missionId))
    fail('review_scope_invalid');
  const v=verified.content.payload;
  for(const r of related){
    if(r.ref.artifactType==='atlas.search_visibility_observation'
        &&!same(r.content.payload.pageRef,verified.ref))fail('review_subject_invalid');
    if(r.ref.artifactType==='rex.outcome_observation'
        &&!same(r.content.payload.subjectRef,verified.ref)
        &&!same(r.content.payload.subjectRef,v.publicationClaimRef||v.placementClaimRef))
      fail('review_subject_invalid');
  }
  for(const r of related.filter((row)=>row.ref.artifactType==='max.mission_audit_event')){
    if(r.content.payload.actor!=='max'||r.content.payload.kind!=='learning_evaluated'
      ||!r.content.payload.relatedRefs?.some((ref)=>learningRefs.some((item)=>same(item,ref))))
      fail('review_evaluation_invalid');
  }
  return Object.freeze({kind:verified.ref.artifactType==='atlas.organic_page_verification'?'organic':'earned_link',
    verification:{ref:verified.ref,observedAt:v.observedAt,recordedAt:v.recordedAt,
      sourceReportedClaimRef:v.publicationClaimRef||v.placementClaimRef,
      checks:verified.ref.artifactType==='atlas.organic_page_verification'
        ?{accessibility:v.accessibility,crawlability:v.crawlability,indexability:v.indexability,
          indexing:v.indexing,canonical:v.canonicalCheck}
        :{source:v.sourceCheck,link:v.linkPresence,target:v.targetCheck},
      contradictions:v.contradictions,source:v.authorizedSourceRef},
    visibility:related.filter((r)=>r.ref.artifactType==='atlas.search_visibility_observation')
      .map((r)=>({ref:r.ref,period:r.content.payload.period,metrics:{position:r.content.payload.position,
        impressions:r.content.payload.impressions,clicks:r.content.payload.clicks,ctr:r.content.payload.ctr}})),
    outcomes:related.filter((r)=>r.ref.artifactType==='rex.outcome_observation')
      .map((r)=>({ref:r.ref,period:r.content.payload.period,sessions:r.content.payload.sessions,
        conversions:r.content.payload.conversions,commercialOutcomes:r.content.payload.commercialOutcomes})),
    learning:related.filter((r)=>r.ref.artifactType==='atlas.learning_recommendation')
      .map((r)=>({ref:r.ref,statement:r.content.payload.statement,effect:'advisory_only',
        supportingRefs:r.content.payload.supportingRefs,contradictingRefs:r.content.payload.contradictingRefs})),
    maxEvaluation:related.filter((r)=>r.ref.artifactType==='max.mission_audit_event')
      .map((r)=>({ref:r.ref,result:r.content.payload.resultOrDecision,reason:r.content.payload.reason})),
    learningEvaluationStatus:maxEvaluationRefs.length?'recorded':'awaiting_max_evaluation'});
}
module.exports={verifyOrganic,verifyLink,visibility,outcome,comparable,learning,reviewModel,fail};
