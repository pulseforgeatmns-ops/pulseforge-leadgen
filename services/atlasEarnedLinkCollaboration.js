'use strict';

// Offline Phase 4 contract boundary. It ingests supplied specialist outputs;
// no Max registry, Scout/Paige/Emmett production facade, provider or queue is imported.
const {createHash}=require('node:crypto');
const {canonical,instant,sortRefs}=require('./atlasCanonicalContracts');
const {validate:validatePayload,evidence:validateEvidence}=require('./atlasArtifactValidators');
const {FRESHNESS_POLICY}=require('./atlasSeoIntelligence');
const phase1=require('./atlasPhase1Boundary');

const STATES=Object.freeze(['publication_qualified','contact_investigation_requested',
  'contact_evidence_received','contact_verification_blocked','pitch_requested','pitch_received',
  'contribution_requested','contribution_complete','emmett_preparation_requested',
  'preparation_complete','preparation_blocked','approval_package_validation',
  'awaiting_operator_approval','approval_rejected','approved_for_internal_handoff',
  'handoff_recorded','interrupted']);
const NEXT=Object.freeze({publication_qualified:['contact_investigation_requested'],
  contact_investigation_requested:['contact_evidence_received','contact_verification_blocked'],
  contact_evidence_received:['pitch_requested','contact_verification_blocked'],
  contact_verification_blocked:['contact_investigation_requested'],
  pitch_requested:['pitch_received','contribution_requested'],
  contribution_requested:['contribution_complete'],
  contribution_complete:['pitch_received'],pitch_received:['emmett_preparation_requested'],
  emmett_preparation_requested:['preparation_complete','preparation_blocked'],
  preparation_blocked:['emmett_preparation_requested'],
  preparation_complete:['approval_package_validation'],
  approval_package_validation:['awaiting_operator_approval','preparation_blocked'],
  awaiting_operator_approval:['approval_rejected','approved_for_internal_handoff'],
  approved_for_internal_handoff:['handoff_recorded']});
const OPERATIONS=Object.freeze({qualify_earned_link:{specialist:'atlas',authority:'recommend',
  output:'atlas.publication_qualification'},
  investigate_publication_contact:{specialist:'scout',authority:'observe',output:'scout.verified_contact'},
  draft_editorial_contribution:{specialist:'paige',authority:'draft',output:'paige.editorial_contribution'},
  draft_outreach_pitch:{specialist:'paige',authority:'draft',output:'paige.outreach_pitch'},
  prepare_outreach:{specialist:'emmett',authority:'draft',output:'emmett.safety_assessment'}});
function fail(code){const e=new Error(`atlas_earned_${code}`);e.code=`atlas_earned_${code}`;throw e;}
function same(a,b){return !!a&&!!b&&a.tenantId===b.tenantId&&a.missionId===b.missionId
  &&a.artifactType===b.artifactType&&a.physicalId===b.physicalId&&a.digest===b.digest;}
function checkScope(ref,ctx,type){if(!ref||ref.tenantId!==ctx.tenantId||ref.missionId!==ctx.missionId
  ||(type&&ref.artifactType!==type))fail('reference_scope_or_type_invalid');}
async function exact(store,request,ref,ctx,type){checkScope(ref,ctx,type);
  const saved=await store.read(request,ref.physicalId);
  if(!saved||!same(saved.ref,ref))fail('reference_readback_mismatch');
  return {...saved,payload:saved.content.payload};}
function text(value,code){if(typeof value!=='string'||!value.trim())fail(code);return value;}
function uniqueEvidence(refs){const map=new Map();for(const ref of refs){
  const prior=map.get(ref.evidenceId);if(prior&&canonical(prior)!==canonical(ref))fail('evidence_identity_conflict');
  map.set(ref.evidenceId,ref);}return [...map.values()];}
function validateQualification(q,objective,ctx){
  if(!same(q.payload.objectiveRef,objective.ref)||q.payload.decision!=='qualified'
    ||q.payload.paymentTerms!=='unpaid_observed'||!q.payload.editorialControlEvidence?.length
    ||!ctx.authorizedPublicationUrls?.includes(q.payload.publicationUrl)
    ||!ctx.authorizedTargetUrls?.includes(q.payload.targetUrl)
    ||!q.payload.sectionUrl.startsWith(q.payload.publicationUrl)
    ||!q.payload.reasonCodes?.length||q.payload.unknowns?.length)
    fail('publication_not_qualified');
  if(!q.content.evidence.length)fail('publication_evidence_missing');
  if(!q.payload.assessments||Object.values(q.payload.assessments).some((a)=>a.state!=='current'))
    fail('publication_evidence_not_current');
}
function validateContact(contact,qualification,ctx){
  validatePayload('scout.verified_contact',contact,{...ctx,dependencies:[qualification.ref]});
  if(!same(contact.qualificationRef,qualification.ref)||contact.verification!=='verified'
    ||contact.investigationCoverage.status!=='complete'
    ||!contact.investigationCoverage.evidenceRefs.length
    ||contact.publicationUrl!==qualification.payload.publicationUrl
    ||contact.sectionUrl!==qualification.payload.sectionUrl
    ||!ctx.allowedContactKinds?.includes(contact.kind)
    ||contact.recipient!==contact.professionalRouteRef)
    fail('contact_not_verified_or_permitted');
  text(contact.confidence,'contact_confidence_required');
  if(!contact.investigation||!Array.isArray(contact.investigation.sourceTypesChecked)
    ||!contact.investigation.sourceTypesChecked.length
    ||!Array.isArray(contact.investigation.sourceTypesUnavailable)
    ||!Array.isArray(contact.investigation.limitations)
    ||!contact.investigation.scope||!contact.investigation.completedAt)
    fail('investigation_provenance_missing');
  instant(contact.investigation.completedAt);
  if(contact.kind==='named_person'){
    text(contact.editorialResponsibility,'editorial_responsibility_required');
    if(!contact.identityEvidence.length||!contact.roleEvidence.length
      ||!contact.affiliationEvidence.length||!contact.routeEvidence.length)
      fail('named_contact_evidence_missing');
  }else if(contact.kind==='official_publication_route'){
    if('name' in contact||contact.publicationUrl!==qualification.payload.publicationUrl
      ||(contact.sectionUrl&&contact.sectionUrl!==qualification.payload.sectionUrl)
      ||!contact.controlEvidence.length||!contact.purposeEvidence.length
      ||!contact.routeEvidence.length)fail('official_route_evidence_missing');
  }else fail('contact_kind_invalid');
  if(Date.parse(contact.verifiedAt)>Date.parse(instant(ctx.now)))fail('contact_verification_future_dated');
}
function validateAuthorization(authorization,contact,ctx){
  if(authorization.payload.status!=='authorized_for_preparation'
    ||!authorization.payload.allowedContactKinds?.includes(contact.payload.kind)
    ||authorization.payload.recipient!==contact.payload.recipient
    ||authorization.payload.restrictions?.some((r)=>r.blocksPreparation===true)
    ||!Array.isArray(authorization.payload.restrictions))fail('contact_authorization_missing');
  checkScope(authorization.ref,ctx,'max.contact_authorization');
}
function validatePitch(pitch,qualification,contact,recipient,ctx){
  validatePayload('paige.outreach_pitch',pitch,{...ctx,
    dependencies:[qualification.ref,contact.ref,recipient.ref,
      ...(pitch.contributionRef?[pitch.contributionRef]:[])]});
  if(!same(pitch.qualificationRef,qualification.ref)||!same(pitch.contactRef,contact.ref)
    ||!same(pitch.recipientRef,recipient.ref)
    ||pitch.publicationUrl!==qualification.payload.publicationUrl
    ||pitch.targetUrl!==qualification.payload.targetUrl||pitch.recipient!==recipient.payload.route
    ||pitch.recipient!==contact.payload.recipient||pitch.unresolvedClaims?.length
    ||pitch.completion!=='complete'||!pitch.claimEvidenceRefs.length
    ||!pitch.personalizationEvidenceRefs?.length)
    fail('pitch_incomplete_or_mismatched');
  for(const key of ['subject','body','cta','personalizationRationale'])text(pitch[key],`pitch_${key}_required`);
}
function validateContribution(c,qualification,ctx){
  validatePayload('paige.editorial_contribution',c,{...ctx,dependencies:[qualification.ref]});
  if(!same(c.qualificationRef,qualification.ref)||!c.claimEvidenceRefs.length
    ||c.unresolvedClaims?.length||c.completion!=='complete')fail('contribution_incomplete');
}
function validateEmmett(item,assessment,refs,ctx,{requireReady=false}={}){
  const {qualification,contact,pitch,recipient,sender,authorization,contribution}=refs;
  const deps=[qualification.ref,contact.ref,pitch.ref,recipient.ref,sender.ref,authorization.ref,
    ...(contribution?[contribution.ref]:[])];
  validatePayload('emmett.prepared_item',item,{...ctx,dependencies:deps});
  if(!same(item.qualificationRef,qualification.ref)||!same(item.contactRef,contact.ref)
    ||!same(item.pitchRef,pitch.ref)||!same(item.recipientRef,recipient.ref)
    ||!same(item.senderRef,sender.ref)||!same(item.authorizationRef,authorization.ref)
    ||Boolean(item.contributionRef)!==Boolean(contribution)
    ||(contribution&&!same(item.contributionRef,contribution.ref))
    ||item.exactCopyDigest!==pitch.ref.digest||item.recipient!==recipient.payload.route
    ||item.sender!==sender.payload.route||item.targetUrl!==qualification.payload.targetUrl
    ||item.status!=='prepared')fail('preparation_binding_invalid');
  if(['subject','body','cta'].some((field)=>field in item))fail('emmett_copy_rewrite_forbidden');
  if(!assessment)fail('assessment_missing');
  if(!Array.isArray(assessment.evidenceRefs)||!assessment.evidenceRefs.length
    ||!['proceed','slow','pause','emergency','unknown'].includes(assessment.governorObservation)
    ||!['supported','unknown','unavailable'].includes(assessment.deliverabilityStatus)
    ||!['clear','blocked','partial'].includes(assessment.status)
    ||!Array.isArray(assessment.blockingReasons)
    ||assessment.isFutureSendAuthorization!==false||!assessment.infrastructure
    ||!assessment.capacity||!assessment.pacing||!assessment.queueSuitability)
    fail('safety_assessment_invalid');
  if(requireReady&&(!['proceed','slow'].includes(assessment.governorObservation)
    ||assessment.status!=='clear'||assessment.blockingReasons.length
    ||assessment.deliverabilityStatus!=='supported'))
    fail('safety_assessment_blocked');
  if(Date.parse(instant(assessment.assessedAt))>Date.parse(instant(ctx.now)))fail('assessment_future_dated');
}
function createService({store,journal,resolveMaxContext,resolveSpecialistContext,
  resolveApprovalContext,resolveReviewContext,resolveContactContext,resolveEvidence,
  resolveContactSummary,checkFreshness,checkSafetyCurrent,now}){
  if(!store||!journal||[resolveMaxContext,resolveSpecialistContext,resolveApprovalContext,
    resolveReviewContext,resolveContactContext,resolveContactSummary,
    resolveEvidence,checkFreshness,checkSafetyCurrent,now]
    .every((fn)=>typeof fn==='function')===false)fail('dependencies_required');
  async function max(request,permission){const ctx=await resolveMaxContext(request,permission);
    if(!ctx||ctx.principalId!=='max'||ctx.runtimeOwner!=='amo'||!ctx.permissions?.includes(permission)
      ||!ctx.objectiveRef||!ctx.tenantId||!ctx.missionId)fail('max_authority_required');
    return {...ctx,now:instant(now())};}
  async function specialist(request,name,permission,ctx){const actor=await resolveSpecialistContext(request,name,permission);
    if(!actor||actor.principalId!==name||actor.runtimeOwner!=='amo'
      ||actor.tenantId!==ctx.tenantId||actor.missionId!==ctx.missionId
      ||!actor.permissions?.includes(permission))fail('specialist_authority_required');}
  async function evidence(refs,ctx){const values=uniqueEvidence(refs);
    for(const ref of values){validateEvidence(ref,ctx);
      const actual=await resolveEvidence(ref.evidenceId,ctx);
      if(!actual||canonical(actual)!==canonical(ref))fail('evidence_readback_mismatch');}
    return values;}
  async function audit(request,ctx,kind,refs=[],details={}){
    const id=details.id||`${kind}:${ctx.missionId}:${refs.map((r)=>r.physicalId).join(':')}`;
    const prior=journal.history(ctx.tenantId,ctx.missionId).find((e)=>e.id===id);
    const at=prior?.at||instant(now());
    const event={id,tenantId:ctx.tenantId,missionId:ctx.missionId,actor:'max',kind,at,
      relatedRefs:refs,...details};
    const checked=phase1.createOfflineJournal(journal.snapshot()).append(event);
    const physicalId=`atlas_earned_audit_${createHash('sha256').update(id).digest('hex')}`;
    const saved=await store.write(request,{physicalId,logicalId:physicalId,
      artifactType:'max.mission_audit_event',version:1,createdAt:at,responsibleActor:'max',
      dependencies:refs,payload:{id,tenantId:ctx.tenantId,missionId:ctx.missionId,runtimeOwner:'amo',
        actor:'max',kind,at,relatedRefs:refs,evidenceRefs:[],
        resultOrDecision:event.resultOrDecision||event.decision||kind,reason:event.reason||kind,
        journalEvent:canonical(event),journalDigest:checked.digest,
        previousJournalDigest:checked.previousDigest}});
    return {...journal.append(event),auditRef:saved.ref};
  }
  async function objective(request,ctx){return exact(store,request,ctx.objectiveRef,ctx,'max.objective');}
  async function qualification(request,ctx,ref){const o=await objective(request,ctx);
    const q=await exact(store,request,ref,ctx,'atlas.publication_qualification');
    validateQualification(q,o,ctx);
    if(await checkFreshness(q.content.evidence,ctx,FRESHNESS_POLICY)!==true)
      fail('publication_evidence_stale_or_conflicted');
    await evidence([...q.content.evidence,...q.payload.editorialControlEvidence],ctx);
    return {objective:o,qualification:q};}
  function requireDelegation(ctx,d,specialistName,operation,output,refs){
    if(!d||d.specialist!==specialistName||d.operation!==operation
      ||d.expectedOutputType!==output||d.authority!==(specialistName==='scout'?'observe':'draft')
      ||!same(d.objectiveRef,ctx.objectiveRef)
      ||refs.some((ref)=>!d.inputRefs.some((input)=>same(input,ref))))fail('delegation_invalid');
    phase1.validateDelegation(d,ctx);
    if(!journal.history(ctx.tenantId,ctx.missionId).some((e)=>e.kind==='delegation_created'
      &&e.delegationId===d.id&&e.idempotencyKey===d.idempotencyKey))fail('delegation_not_recorded');
  }
  function target(input,d){if(!d.artifactTarget||input.logicalId!==d.artifactTarget.logicalId
    ||input.version!==d.artifactTarget.version)fail('output_target_mismatch');}
  async function recordDelegation(request,d){const ctx=await max(request,'earned.delegate');
    const allowed=OPERATIONS[d?.operation];
    if(!allowed||d.specialist!==allowed.specialist||d.authority!==allowed.authority
      ||d.expectedOutputType!==allowed.output)fail('operation_not_authorized');
    await objective(request,ctx);phase1.validateDelegation(d,ctx);
    for(const ref of d.inputRefs)await exact(store,request,ref,ctx);
    await evidence(d.evidenceRefs,ctx);
    return audit(request,ctx,'delegation_created',d.inputRefs,{id:`delegation:${d.id}`,
      delegationId:d.id,idempotencyKey:d.idempotencyKey,delegation:d});}
  async function recordResult(request,delegation,result){
    const ctx=await max(request,'earned.result.evaluate');
    phase1.validateDelegation(delegation,ctx);
    if(!journal.history(ctx.tenantId,ctx.missionId).some((e)=>e.kind==='delegation_created'
      &&e.delegationId===delegation.id&&e.idempotencyKey===delegation.idempotencyKey))
      fail('delegation_not_recorded');
    const outputs=[];
    for(const ref of result.outputRefs||[])outputs.push(await exact(store,request,ref,ctx));
    for(const item of outputs)if(!delegation.artifactTarget
      ||item.ref.logicalId!==delegation.artifactTarget.logicalId
      ||item.ref.version!==delegation.artifactTarget.version)fail('result_output_target_mismatch');
    await evidence(result.evidenceRefs||[],ctx);
    phase1.validateResult(result,delegation,ctx,(ref)=>outputs.find((item)=>same(item.ref,ref))?.ref);
    return audit(request,ctx,'result_recorded',result.outputRefs,
      {id:`result:${delegation.id}`,delegationId:delegation.id,resultId:result.id,result});
  }
  async function evaluateResult(request,delegation,result){
    const ctx=await max(request,'earned.result.evaluate');
    if(!journal.history(ctx.tenantId,ctx.missionId).some((e)=>e.kind==='result_recorded'
      &&e.delegationId===delegation.id&&e.resultId===result.id))fail('result_not_recorded');
    const outputs=[];
    for(const ref of result.outputRefs||[])outputs.push(await exact(store,request,ref,ctx));
    const evaluated=phase1.evaluate(delegation,result,ctx,
      (ref)=>outputs.find((item)=>same(item.ref,ref))?.ref);
    const id=`evaluation:${delegation.id}`;
    await audit(request,ctx,'evaluation_recorded',result.outputRefs,{id,
      delegationId:delegation.id,resultId:result.id,
      acceptedForDecision:evaluated.acceptedForDecision});
    return {...evaluated,id};
  }
  async function transition(request,{from,to,evaluation,authorizationRef,relatedRefs=[]}){
    const ctx=await max(request,'mission.transition');
    if(journal.history(ctx.tenantId,ctx.missionId).some((e)=>e.kind==='max_transition'
      &&e.evaluationId===evaluation?.id))fail('evaluation_already_used');
    const current=journal.state(ctx.tenantId,ctx.missionId).missionState;
    if(current==='unknown'){
      if(from!=='unknown'||to!=='publication_qualified')fail('transition_invalid');
      const q=relatedRefs.find((r)=>r.artifactType==='atlas.publication_qualification');
      if(!q)fail('qualification_missing');
      await qualification(request,ctx,q);
      const event=journal.history(ctx.tenantId,ctx.missionId).find((e)=>
        e.kind==='evaluation_recorded'&&e.id===evaluation.id);
      if(!event?.relatedRefs.some((r)=>same(r,q)))fail('qualification_evaluation_mismatch');
    }else if(current!==from||!NEXT[from]?.includes(to))fail('transition_invalid');
    phase1.validateTransition({tenantId:ctx.tenantId,missionId:ctx.missionId,
      evaluationId:evaluation.id,authorizedBy:'max',authorizationRef,from,to,
      reasonCodes:[to]},evaluation,ctx);
    return audit(request,ctx,'max_transition',relatedRefs,
      {id:`transition:${evaluation.id}:${to}`,evaluationId:evaluation.id,
        state:to,from,authorizationRef,resultOrDecision:to});
  }
  async function recordContact(request,{qualificationRef,contact,input,delegation}){
    const ctx=await max(request,'earned.delegate');const v=await qualification(request,ctx,qualificationRef);
    requireDelegation(ctx,delegation,'scout','investigate_publication_contact',
      'scout.verified_contact',[v.qualification.ref]);target(input,delegation);
    if(!delegation.constraints.some((c)=>c.startsWith('source_restrictions:'))
      ||!delegation.constraints.some((c)=>c.startsWith('verification_standard:'))
      ||!delegation.constraints.some((c)=>c.startsWith('investigation_limit:')))
      fail('scout_investigation_bounds_missing');
    await specialist(request,'scout','earned.contact.write',ctx);
    validateContact(contact,v.qualification,ctx);
    const refs=contact.kind==='named_person'
      ?[...contact.identityEvidence,...contact.roleEvidence,...contact.affiliationEvidence,
        ...contact.routeEvidence,...contact.investigationCoverage.evidenceRefs]
      :[...contact.controlEvidence,...contact.purposeEvidence,...contact.routeEvidence,
        ...contact.investigationCoverage.evidenceRefs];
    const sourced=await evidence(refs,ctx);
    if(await checkFreshness(sourced,ctx,FRESHNESS_POLICY)!==true)fail('contact_evidence_stale');
    const saved=await store.write(request,{...input,artifactType:'scout.verified_contact',
      responsibleActor:'scout',dependencies:[v.qualification.ref],evidence:sourced,payload:contact});
    await audit(request,ctx,'contact_evidence_received',[saved.ref,v.qualification.ref],
      {delegationId:delegation.id});return saved;
  }
  async function contactGate(request,ctx,qualificationRef,contactRef,recipientRef,authorizationRef){
    const v=await qualification(request,ctx,qualificationRef);
    const contact=await exact(store,request,contactRef,ctx,'scout.verified_contact');
    validateContact(contact.payload,v.qualification,ctx);
    if(await checkFreshness(contact.content.evidence,ctx,FRESHNESS_POLICY)!==true)
      fail('contact_evidence_stale');
    const recipient=await exact(store,request,recipientRef,ctx,'max.recipient_identity');
    const authorization=await exact(store,request,authorizationRef,ctx,'max.contact_authorization');
    validateAuthorization(authorization,contact,ctx);
    if(recipient.payload.route!==contact.payload.recipient)fail('recipient_route_mismatch');
    return {...v,contact,recipient,authorization};
  }
  async function recordContribution(request,{qualificationRef,contribution,input,delegation}){
    const ctx=await max(request,'earned.delegate');const v=await qualification(request,ctx,qualificationRef);
    requireDelegation(ctx,delegation,'paige','draft_editorial_contribution',
      'paige.editorial_contribution',[v.qualification.ref]);target(input,delegation);
    await specialist(request,'paige','earned.contribution.write',ctx);
    validateContribution(contribution,v.qualification,ctx);
    const sourced=await evidence(contribution.claimEvidenceRefs,ctx);
    const saved=await store.write(request,{...input,artifactType:'paige.editorial_contribution',
      responsibleActor:'paige',dependencies:[v.qualification.ref],evidence:sourced,payload:contribution});
    await audit(request,ctx,'contribution_complete',[saved.ref],{delegationId:delegation.id});return saved;
  }
  async function recordPitch(request,{qualificationRef,contactRef,recipientRef,authorizationRef,
    contributionRef,pitch,input,delegation}){
    const ctx=await max(request,'earned.delegate');const v=await contactGate(request,ctx,
      qualificationRef,contactRef,recipientRef,authorizationRef);
    const contribution=contributionRef
      ?await exact(store,request,contributionRef,ctx,'paige.editorial_contribution'):null;
    if(contribution)validateContribution(contribution.payload,v.qualification,ctx);
    requireDelegation(ctx,delegation,'paige','draft_outreach_pitch','paige.outreach_pitch',
      [v.qualification.ref,v.contact.ref,v.recipient.ref,v.authorization.ref,
        ...(contribution?[contribution.ref]:[])]);target(input,delegation);
    if(!delegation.constraints.some((c)=>c.startsWith('client_voice:'))
      ||!delegation.constraints.some((c)=>c.startsWith('editorial_guidelines:'))
      ||!delegation.constraints.some((c)=>c.startsWith('contact_restrictions:')))
      fail('paige_draft_bounds_missing');
    await specialist(request,'paige','earned.pitch.write',ctx);
    validatePitch(pitch,v.qualification,v.contact,v.recipient,ctx);
    if(Boolean(pitch.contributionRef)!==Boolean(contribution)
      ||(contribution&&!same(pitch.contributionRef,contribution.ref)))fail('pitch_contribution_mismatch');
    const sourced=await evidence([...pitch.claimEvidenceRefs,...pitch.personalizationEvidenceRefs],ctx);
    const deps=[v.qualification.ref,v.contact.ref,v.recipient.ref,
      ...(contribution?[contribution.ref]:[])];
    const saved=await store.write(request,{...input,artifactType:'paige.outreach_pitch',
      responsibleActor:'paige',dependencies:deps,evidence:sourced,payload:pitch});
    await audit(request,ctx,'pitch_received',[saved.ref],{delegationId:delegation.id});return saved;
  }
  async function recordPreparation(request,{qualificationRef,contactRef,recipientRef,senderRef,
    authorizationRef,pitchRef,contributionRef,item,assessment,itemInput,assessmentInput,delegation}){
    const ctx=await max(request,'earned.delegate');const v=await contactGate(request,ctx,
      qualificationRef,contactRef,recipientRef,authorizationRef);
    const pitch=await exact(store,request,pitchRef,ctx,'paige.outreach_pitch');
    const sender=await exact(store,request,senderRef,ctx,'max.sender_identity');
    const contribution=contributionRef
      ?await exact(store,request,contributionRef,ctx,'paige.editorial_contribution'):null;
    validatePitch(pitch.payload,v.qualification,v.contact,v.recipient,ctx);
    requireDelegation(ctx,delegation,'emmett','prepare_outreach','emmett.safety_assessment',
      [v.qualification.ref,v.contact.ref,v.recipient.ref,v.authorization.ref,pitch.ref,sender.ref,
        ...(contribution?[contribution.ref]:[])]);target(assessmentInput,delegation);
    if(!delegation.constraints.includes('preparation_only:no_queue_no_send'))
      fail('emmett_preparation_scope_invalid');
    await specialist(request,'emmett','earned.prepare.write',ctx);
    const refs={...v,pitch,sender,contribution};
    validateEmmett(item,assessment,refs,ctx);
    const assessmentEvidence=await evidence(assessment.evidenceRefs,ctx);
    const deps=[v.qualification.ref,v.contact.ref,pitch.ref,v.recipient.ref,sender.ref,
      v.authorization.ref,...(contribution?[contribution.ref]:[])];
    const prepared=await store.write(request,{...itemInput,artifactType:'emmett.prepared_item',
      responsibleActor:'emmett',dependencies:deps,payload:item});
    const assessmentPayload={...assessment,preparationRef:prepared.ref,itemRef:prepared.ref};
    const saved=await store.write(request,{...assessmentInput,artifactType:'emmett.safety_assessment',
      responsibleActor:'emmett',dependencies:[prepared.ref],evidence:assessmentEvidence,
      payload:assessmentPayload});
    await audit(request,ctx,assessment.status==='clear'?'preparation_complete':'preparation_blocked',
      [prepared.ref,saved.ref],
      {delegationId:delegation.id});return {prepared,assessment:saved};
  }
  async function packageInputs(request,ctx,refs){
    const v=await contactGate(request,ctx,refs.qualificationRef,refs.contactRef,
      refs.recipientRef,refs.authorizationRef);
    const pitch=await exact(store,request,refs.pitchRef,ctx,'paige.outreach_pitch');
    const sender=await exact(store,request,refs.senderRef,ctx,'max.sender_identity');
    const contribution=refs.contributionRef
      ?await exact(store,request,refs.contributionRef,ctx,'paige.editorial_contribution'):null;
    validatePitch(pitch.payload,v.qualification,v.contact,v.recipient,ctx);
    if(Boolean(pitch.payload.contributionRef)!==Boolean(contribution)
      ||(contribution&&!same(pitch.payload.contributionRef,contribution.ref)))
      fail('contribution_binding_invalid');
    const prepared=await exact(store,request,refs.preparedItemRef,ctx,'emmett.prepared_item');
    const assessment=await exact(store,request,refs.assessmentRef,ctx,'emmett.safety_assessment');
    validateEmmett(prepared.payload,assessment.payload,{...v,pitch,sender,contribution},ctx,
      {requireReady:true});
    if(await checkSafetyCurrent(assessment.payload,ctx)!==true)fail('safety_assessment_stale');
    if(!same(assessment.payload.itemRef,prepared.ref)
      ||!same(assessment.payload.preparationRef,prepared.ref))fail('assessment_item_mismatch');
    if(await checkFreshness([...v.qualification.content.evidence,...v.contact.content.evidence,
      ...pitch.content.evidence],ctx,FRESHNESS_POLICY)!==true)fail('package_evidence_stale');
    return {...v,pitch,sender,contribution,prepared,assessment};
  }
  async function sealPackage(request,{refs,input}){
    const ctx=await max(request,'earned.package.seal');let v;
    try{v=await packageInputs(request,ctx,refs);}catch(error){
      await audit(request,ctx,'outreach_package_blocked',[],{
        id:`outreach_package_blocked:${ctx.missionId}:${input?.physicalId||'missing'}`,
        resultOrDecision:'blocked',reason:error.code||'validation_failed'});throw error;}
    const bindings=sortRefs([{...v.objective.ref,role:'objective'},
      {...v.qualification.ref,role:'qualification'},{...v.contact.ref,role:'scout_contact'},
      {...v.recipient.ref,role:'recipient'},{...v.sender.ref,role:'sender'},
      {...v.authorization.ref,role:'authorization'},{...v.pitch.ref,role:'paige_pitch'},
      {...v.prepared.ref,role:'emmett_item'},{...v.assessment.ref,role:'emmett_assessment'},
      ...(v.contribution?[{...v.contribution.ref,role:'contribution'}]:[])]);
    const payload={packageType:'atlas.outreach_package',objective:v.objective.payload.objective,
      bindings,publicationUrl:v.qualification.payload.publicationUrl,
      recipient:v.recipient.payload.route,sender:v.sender.payload.route,
      targetUrl:v.qualification.payload.targetUrl,
      contactRestrictions:v.authorization.payload.restrictions.map((r)=>r.code),
      contactAuthorization:'authorized_for_preparation',
      assessmentObservedAt:v.assessment.payload.observedAt,
      unresolvedBlockers:[],presentedAt:instant(now())};
    const saved=await store.write(request,{...input,artifactType:'atlas.outreach_package',
      responsibleActor:'max',dependencies:bindings,payload});
    await audit(request,ctx,'package_sealed',[saved.ref],{packageRef:saved.ref});return saved;
  }
  async function decide(request,{packageRef,decision,input}){
    const ctx=await resolveApprovalContext(request,'earned.approve');
    if(!ctx||ctx.runtimeOwner!=='amo'||!ctx.permissions?.includes('earned.approve')||!ctx.approvedBy)
      fail('approval_authority_required');
    const pkg=await exact(store,request,packageRef,ctx,'atlas.outreach_package');
    const bindings=Object.fromEntries(pkg.content.dependencies.map((r)=>[r.role,r]));
    await packageInputs(request,{...ctx,now:instant(now())},{qualificationRef:bindings.qualification,
      contactRef:bindings.scout_contact,recipientRef:bindings.recipient,
      senderRef:bindings.sender,authorizationRef:bindings.authorization,
      pitchRef:bindings.paige_pitch,contributionRef:bindings.contribution,
      preparedItemRef:bindings.emmett_item,assessmentRef:bindings.emmett_assessment});
    if(!(await store.packageApplicability(request,packageRef.physicalId)).applicable)
      fail('package_invalidated');
    if(!['approved_for_internal_handoff','declined'].includes(decision))fail('decision_invalid');
    const saved=await store.write(request,{...input,artifactType:'max.approval_decision',
      responsibleActor:'max',dependencies:[{...packageRef,role:'package'}],
      payload:{kind:'outreach',packageRef,expectedPackageDigest:packageRef.digest,
        decision,approverId:ctx.approvedBy,decidedAt:instant(now())}});
    await audit(request,{...ctx,principalId:'max'},'approval_decision_recorded',
      [saved.ref,packageRef],{id:`approval:${saved.ref.physicalId}`,packageRef,decision});return saved;
  }
  async function handoff(request,{packageRef,approvalRef}){
    const ctx=await max(request,'earned.handoff.record');
    const approved=await exact(store,request,approvalRef,ctx,'max.approval_decision');
    if(approved.payload.kind!=='outreach'||approved.payload.decision!=='approved_for_internal_handoff'
      ||!same(approved.payload.packageRef,packageRef))fail('handoff_approval_invalid');
    if(!(await store.packageApplicability(request,packageRef.physicalId)).applicable)
      fail('package_invalidated');
    return audit(request,ctx,'handoff_recorded',[packageRef,approvalRef],{packageRef,
      approvalEventId:`approval:${approvalRef.physicalId}`,resultOrDecision:'internal_handoff_only'});
  }
  async function reviewModel(request,{packageRef,includeContactDetail=false}){
    const ctx=await resolveReviewContext(request,'earned.review.read');
    if(!ctx||ctx.runtimeOwner!=='amo'||!ctx.permissions?.includes('earned.review.read')
      ||!ctx.permissions.includes('earned.qualification.read')
      ||!ctx.permissions.includes('earned.pitch.read')
      ||!ctx.permissions.includes('earned.assessment.read'))
      fail('review_authority_required');
    const pkg=await exact(store,request,packageRef,ctx,'atlas.outreach_package');
    const refs=Object.fromEntries(pkg.content.dependencies.map((r)=>[r.role,r]));
    if(refs.contribution&&!ctx.permissions.includes('earned.contribution.read'))
      fail('contribution_read_denied');
    const qualification=await exact(store,request,refs.qualification,ctx,'atlas.publication_qualification');
    const pitch=await exact(store,request,refs.paige_pitch,ctx,'paige.outreach_pitch');
    const assessment=await exact(store,request,refs.emmett_assessment,ctx,'emmett.safety_assessment');
    const contribution=refs.contribution
      ?await exact(store,request,refs.contribution,ctx,'paige.editorial_contribution'):null;
    const safeContact=await resolveContactSummary(request,refs.scout_contact,ctx);
    if(!safeContact||!['named_person','official_publication_route'].includes(safeContact.kind)
      ||!['verified','unverified','conflicted','stale'].includes(safeContact.verification)
      ||typeof safeContact.verifiedAt!=='string')fail('contact_summary_unavailable');
    let contactDetail=null;
    if(includeContactDetail){const protectedCtx=await resolveContactContext(request,'earned.contact.detail.read');
      if(!protectedCtx||protectedCtx.tenantId!==ctx.tenantId||protectedCtx.missionId!==ctx.missionId
        ||!protectedCtx.permissions?.includes('earned.contact.detail.read'))fail('contact_detail_denied');
      const contact=await exact(store,request,refs.scout_contact,protectedCtx,'scout.verified_contact');
      contactDetail={kind:contact.payload.kind,professionalRouteRef:contact.payload.professionalRouteRef,
        ...(contact.payload.kind==='named_person'?{name:contact.payload.name,role:contact.payload.role}:{}),
        evidenceRefs:contact.content.evidence};}
    return {missionId:ctx.missionId,packageRef,objective:pkg.content.payload.objective,
      qualification:{ref:qualification.ref,publicationUrl:qualification.payload.publicationUrl,
        sectionUrl:qualification.payload.sectionUrl,decision:qualification.payload.decision,
        reasonCodes:qualification.payload.reasonCodes,
        editorialControlEvidence:qualification.payload.editorialControlEvidence},
      contact:{kind:safeContact.kind,verification:safeContact.verification,
        verifiedAt:safeContact.verifiedAt,detailRestricted:!contactDetail},contactDetail,
      recipient:includeContactDetail?pkg.content.payload.recipient:'Protected contact route',
      sender:pkg.content.payload.sender,pitch:{ref:pitch.ref,subject:pitch.payload.subject,
        body:pitch.payload.body,cta:pitch.payload.cta,
        personalizationRationale:pitch.payload.personalizationRationale,
        claimEvidenceRefs:pitch.payload.claimEvidenceRefs,
        personalizationEvidenceRefs:pitch.payload.personalizationEvidenceRefs},
      contribution:contribution?{ref:contribution.ref,kind:contribution.payload.kind,
        fullContentOrResourceRef:contribution.payload.fullContentOrResourceRef,
        claimEvidenceRefs:contribution.payload.claimEvidenceRefs}:null,
      assessment:{ref:assessment.ref,observedAt:assessment.payload.observedAt,
        governorObservation:assessment.payload.governorObservation,
        infrastructure:assessment.payload.infrastructure,capacity:assessment.payload.capacity,
        pacing:assessment.payload.pacing,queueSuitability:assessment.payload.queueSuitability,
        deliverabilityStatus:assessment.payload.deliverabilityStatus,
        isFutureSendAuthorization:false},
      targetUrl:pkg.content.payload.targetUrl,restrictions:pkg.content.payload.contactRestrictions,
      contactAuthorization:pkg.content.payload.contactAuthorization,
      applicable:ctx.allowedContactKinds?.includes(safeContact.kind)===true
        &&(await store.packageApplicability(request,packageRef.physicalId)).applicable,
      consequence:'Approve outreach package for internal handoff. This does not send outreach.'};
  }
  return Object.freeze({recordDelegation,recordResult,evaluateResult,transition,
    recordContact,recordContribution,recordPitch,
    recordPreparation,sealPackage,decide,handoff,reviewModel});
}
module.exports={STATES,NEXT,OPERATIONS,same,validateQualification,validateContact,validateAuthorization,
  validatePitch,validateContribution,validateEmmett,createService};
