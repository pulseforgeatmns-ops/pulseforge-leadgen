'use strict';
const {test}=require('node:test');
const assert=require('node:assert/strict');
const {createAdapter}=require('../services/atlasWorkspaceAdapter');
const D=`sha256:${'a'.repeat(64)}`,AT='2026-12-11T00:00:00.000Z';let n=0;
const ref=(type,role)=>({tenantId:'t1',missionId:'m1',logicalId:`l${++n}`,
  physicalId:`p${n}`,artifactType:type,version:1,digest:D,inputRefs:[],...(role?{role}:{})});
const source=(id)=>({tenantId:'t1',missionId:'m1',evidenceId:id,claimId:id,sourceType:'fixture',
  sourceUrlOrAuthorizedRef:'fixture://public',observedAt:AT,recordedAt:AT,
  classification:'observed',checkProvenance:'independently_checked',limitations:[]});
function fixture(){const rows=new Map(),allow=new Map();let decisions=0;
  const put=(type,payload,actor='atlas',role,evidence=[])=>{const r=ref(type,role);rows.set(r.physicalId,
    {ref:r,content:{payload,createdAt:AT,responsibleActor:actor,evidence}});return r;};
  const objective=put('max.objective',{objective:'Grow organic demand'},'max');
  const ev=source('search');
  const organic=put('atlas.organic_qualification',{objectiveRef:objective,topic:'Guide',
    ownedSiteId:'site',proposedDestination:'/guide',decision:'qualified',priority:'high',
    evidenceReliability:'limited',commercialRationale:'Buyer fit',reasonCodes:['gap'],unknowns:[],
    audience:'Buyers',intent:'informational',overlap:'none',competitiveGap:'missing guide'},'atlas',null,[ev]);
  const rejected=put('atlas.organic_qualification',{objectiveRef:objective,topic:'Duplicate',
    ownedSiteId:'site',proposedDestination:'/duplicate',decision:'rejected',
    evidenceReliability:'high',commercialRationale:'Low',reasonCodes:['overlap'],unknowns:[],
    audience:'Buyers'},'atlas',null,[ev]);
  const needs=put('atlas.organic_qualification',{objectiveRef:objective,topic:'Unknown intent',
    ownedSiteId:'site',proposedDestination:'/unknown',decision:'needs_review',
    evidenceReliability:'unknown',commercialRationale:'Unclear',reasonCodes:['missing_intent'],
    unknowns:['Search intent evidence missing'],audience:'Buyers'},'atlas',null,[ev]);
  const brief=put('atlas.content_brief',{audience:'Buyers',topic:'Guide',primaryKeyword:'guide',
    supportingKeywords:{items:['service guide'],coverage:{status:'complete'}},intent:'informational',
    competitiveGaps:{items:[]},existingContentOverlap:'none',editorialAngle:'Useful',readerValue:'Helpful',
    internalLinks:{items:[]},proposedTitle:'Guide',proposedMetadata:{description:'Helpful'},
    intendedPath:'/guide',uncertainties:[],limitations:[]},'atlas',null,[ev]);
  const article=put('paige.article_draft',{title:'Guide',body:'Full Paige article body.',
    headings:[{level:1,text:'Guide'}],metadata:{title:'Guide',description:'Helpful'},
    internalLinks:[],editorialLimitations:[],completion:'complete',sourceRefs:[ev]},'paige');
  const review=put('atlas.seo_review',{draftRef:article,assessment:'advisory_only',findings:[{
    id:'f1',severity:'advisory',component:'title',explanation:'Could clarify title',
    recommendedRemedy:'Consider clearer wording',evidenceRefs:[ev]}],limitations:[]});
  const dispositions=put('paige.finding_dispositions',{reviewRef:review,items:[{
    findingId:'f1',decision:'declined',rationale:'Current wording is clear',actor:'paige'}]},'paige');
  const qualification=put('atlas.publication_qualification',{objectiveRef:objective,
    publicationUrl:'https://pub.test',sectionUrl:'https://pub.test/resources',publicationAudience:'Buyers',
    targetUrl:'https://site.test/guide',decision:'qualified',priority:'normal',evidenceReliability:'high',
    commercialRationale:'Referral fit',reasonCodes:['editorial'],unknowns:[],paymentTerms:'unpaid_observed',
    spamChecks:['no scheme'],editorialPolicies:[]},'atlas',null,[ev]);
  const contact=put('scout.verified_contact',{kind:'named_person',verification:'verified',verifiedAt:AT,
    investigationCoverage:{status:'complete'},name:'Editor',role:'Editor',affiliation:'Pub',
    professionalRouteRef:'editor@pub.test',limitations:[]},'scout',null,[source('contact@example.test')]);
  const pitch=put('paige.outreach_pitch',{subject:'Pitch to Editor',body:'Hello Editor, useful resource.',
    cta:'Consider this?',recipient:'editor@pub.test',personalizationRationale:'Editor section',
    targetUrl:'https://site.test/guide',limitations:[]},'paige');
  const assessment=put('emmett.safety_assessment',{assessedAt:AT,infrastructure:'clear',capacity:'clear',
    pacing:'clear',governorObservation:'proceed',restrictions:[],blockingReasons:[]},'emmett');
  const publication=put('atlas.publication_package',{siteId:'site',publicationPath:'/guide',
    canonicalUrl:'https://site.test/guide',title:'Guide',metadata:{title:'Guide',description:'Helpful'},
    internalLinkPlan:[],blockingFindingIds:[],bindings:[{...objective,role:'objective'},
      {...article,role:'article'},{...review,role:'atlas_review'},
      {...dispositions,role:'paige_dispositions'}]},'max');
  const outreach=put('atlas.outreach_package',{publicationUrl:'https://pub.test',recipient:'editor@pub.test',
    sender:'owner@site.test',targetUrl:'https://site.test/guide',assessmentObservedAt:AT,
    contactAuthorization:'authorized_for_preparation',contactRestrictions:[],unresolvedBlockers:[],
    bindings:[{...objective,role:'objective'},{...qualification,role:'qualification'},
      {...contact,role:'scout_contact'},{...pitch,role:'paige_pitch'},
      {...assessment,role:'emmett_assessment'}]},'max');
  const check={claimId:'indexing',checkProvenance:'not_checked',verdict:'unknown',method:'fixture',
    evidenceRefs:[],limitations:[]};
  const verification=put('atlas.organic_page_verification',{publicationClaimRef:objective,
    requestedUrl:'https://site.test/guide',observedAt:AT,accessibility:{...check,claimId:'accessibility',
      checkProvenance:'independently_checked',verdict:'confirmed',checkedAt:AT},
    crawlability:check,indexability:check,indexing:check,contradictions:[]},'atlas');
  const outcome=put('rex.outcome_observation',{kind:'organic',period:{end:AT},
    sessions:{state:'measured_zero',value:0,unit:'count',period:{end:AT}},
    qualifiedActivity:{state:'unknown',reason:'source missing',unit:'count'},
    conversions:[],commercialOutcomes:[],limitations:[]},'rex');
  const learning=put('atlas.learning_recommendation',{statement:'Investigate further',level:'hypothesis',
    confidence:'low',supportingRefs:[verification],contradictingRefs:[],
    alternativeExplanations:['seasonality']},'atlas');
  const selections={opportunities:[organic,rejected,needs,qualification],briefs:[brief],drafts:[article],
    reviews:[review],dispositions:[dispositions],qualifications:[qualification],contacts:[contact],
    pitches:[pitch],assessments:[assessment],publicationPackages:[publication],outreachPackages:[outreach],
    verifications:[verification],outcomes:[outcome],learnings:[learning]};
  const permissions=['atlas.mission.read','atlas.evidence.read','atlas.paige.read','atlas.contact.summary.read',
    'atlas.emmett.read','atlas.measurement.read','atlas.audit.read'];
  const roles={viewer:permissions,manager:[...permissions,'atlas.contact.detail.read',
    'atlas.approval.publication','atlas.approval.outreach']};
  const store={async read(_r,id){if(!rows.has(id))throw Error('missing');return rows.get(id);},
    async packageApplicability(_r,id){return {applicable:allow.get(id)!==false};}};
  const events=[{id:'evt1',kind:'delegation_created',at:AT,actor:'max',
    relatedRefs:[contact],reason:'editor@pub.test restricted',reasonCodes:['missing_evidence']}];
  const journal={history:()=>events,state:()=>({missionState:'awaiting_operator_approval',
    lastDurableEventId:'evt1'})};
  const adapter=createAdapter({store,journal,resolveContext:(request)=>{
    const role=roles[request.role];return role?{tenantId:request.tenantId||'t1',missionId:request.missionId||'m1',
      runtimeOwner:'amo',objectiveRef:objective,permissions:role}:null;},
    resolveContactSummary:async(_r,ref)=>{const row=rows.get(ref.physicalId);
      if(!row||row.ref.digest!==ref.digest||row.ref.artifactType!=='scout.verified_contact')return null;
      return {ref:row.ref,readbackVerified:true,kind:row.content.payload.kind,
        verification:row.content.payload.verification,verifiedAt:row.content.payload.verifiedAt,
        investigationCoverage:row.content.payload.investigationCoverage?.status};},
    decidePublication:async(_r,x)=>{decisions++;return {kind:'publication_decision',...x};},
    decideOutreach:async(_r,x)=>{decisions++;return {kind:'outreach_decision',...x};}});
  return {adapter,selections,refs:{article,publication,outreach,contact,assessment,objective},rows,allow,events,
    decisions:()=>decisions};}

test('opportunity collection keeps priority, reliability, rejection and missing evidence distinct',async()=>{
  const f=fixture(),m=await f.adapter.load({role:'viewer'},f.selections);
  assert.equal(m.opportunities.length,4);assert.equal(m.opportunities[0].priority,'high');
  assert.equal(m.opportunities[0].evidenceReliability,'limited');
  assert.equal(m.opportunities[1].decision,'rejected');
  assert.match(m.opportunities[2].blockingReason,/intent evidence missing/);
  assert.equal(m.mission.lastDurableEventId,'evt1');
});
test('organic and earned work products expose exact owner and reviewed draft',async()=>{
  const f=fixture(),m=await f.adapter.load({role:'manager'},f.selections);
  assert.equal(m.groups.drafts[0].owner,'Paige');assert.equal(m.groups.reviews[0].draftRef.physicalId,
    m.groups.drafts[0].ref.physicalId);
  assert.equal(m.groups.pitches[0].owner,'Paige');
  assert.equal(m.groups.assessments[0].isFutureSendAuthorization,false);
  assert.equal(m.packages.length,2);assert(m.packages.every(p=>p.approvalReady));
});
test('viewer gets safe contact and pitch summaries in every serialized surface',async()=>{
  const f=fixture();f.rows.get(f.refs.outreach.physicalId).content.payload.contactRestrictions
    .push('Do not contact editor@pub.test');
  f.rows.get(f.refs.assessment.physicalId).content.payload.restrictions.push('editor@pub.test blocked');
  const m=await f.adapter.load({role:'viewer'},f.selections),bytes=JSON.stringify(m);
  assert.equal(m.groups.contacts[0].detailRestricted,true);
  assert.equal(m.packages[1].approvalReady,false);
  assert.doesNotMatch(bytes,/editor@pub\.test|contact@example\.test|owner@site\.test|Hello Editor/);
  assert.equal(bytes.includes(f.refs.contact.physicalId),false);
  assert.equal(m.groups.pitches[0].body,'Contact details restricted');
  assert.equal(m.history[0].reason,'Required evidence is missing');
});
test('exact package decision is server authorized and approval only',async()=>{
  const f=fixture();const old=f.refs.publication;
  await assert.rejects(f.adapter.decide({role:'viewer'},{packageRef:old,expectedDigest:D,
    decision:'approved_for_internal_handoff'}),/denied/);
  await assert.rejects(f.adapter.decide({role:'manager'},{packageRef:old,expectedDigest:'wrong',
    decision:'approved_for_internal_handoff'}),/package_invalidated/);
  const result=await f.adapter.decide({role:'manager'},{packageRef:old,expectedDigest:D,
    decision:'approved_for_internal_handoff'});
  assert.equal(result.kind,'publication_decision');assert.equal(f.decisions(),1);
  f.allow.set(old.physicalId,false);
  await assert.rejects(f.adapter.decide({role:'manager'},{packageRef:old,expectedDigest:D,
    decision:'approved_for_internal_handoff'}),/package_invalidated/);
});
test('outreach approval binds protected recipient and separate permission',async()=>{
  const f=fixture(),p=f.refs.outreach;
  await assert.rejects(f.adapter.decide({role:'viewer'},{packageRef:p,expectedDigest:D,
    decision:'approved_for_internal_handoff'}),/denied/);
  const result=await f.adapter.decide({role:'manager'},{packageRef:p,expectedDigest:D,
    decision:'approved_for_internal_handoff'});
  assert.equal(result.kind,'outreach_decision');assert.equal(f.decisions(),1);
});
test('foreign scope and missing historical digest fail closed',async()=>{
  const f=fixture();await assert.rejects(f.adapter.load({role:'manager',tenantId:'foreign'},f.selections),/unavailable/);
  await assert.rejects(f.adapter.load({role:'manager',missionId:'foreign'},f.selections),/unavailable/);
  await assert.rejects(f.adapter.load({role:'manager'},{opportunities:[{...f.selections.opportunities[0],digest:'wrong'}]}),
    /unavailable/);
  assert.equal(f.decisions(),0);
});
test('production role names alone grant no Atlas read or decision permission',async()=>{
  const f=fixture();for(const role of ['admin','client','unknown']){
    await assert.rejects(f.adapter.load({role},f.selections),/denied/);
    await assert.rejects(f.adapter.decide({role},{packageRef:f.refs.publication,
      expectedDigest:D,decision:'approved_for_internal_handoff'}),/denied/);
  }
});
test('missing bound work product keeps package out of approval-ready state',async()=>{
  const f=fixture();const m=await f.adapter.load({role:'manager'},
    {publicationPackages:[f.refs.publication],outreachPackages:[f.refs.outreach]});
  assert(m.packages.every(p=>p.reviewContentPresent===false&&p.approvalReady===false));
});
test('safe Scout summary requires independently verified exact read-back',async()=>{
  const f=fixture();f.selections.contacts=[{...f.refs.contact,physicalId:'forged'}];
  await assert.rejects(f.adapter.load({role:'viewer'},f.selections),/unavailable/);
});
test('official publication route remains distinct from a named editor',async()=>{
  const f=fixture(),row=f.rows.get(f.refs.contact.physicalId);
  row.content.payload={kind:'official_publication_route',verification:'verified',verifiedAt:AT,
    investigationCoverage:{status:'complete'},professionalRouteRef:'https://pub.test/contact',limitations:[]};
  const m=await f.adapter.load({role:'viewer'},f.selections);
  assert.equal(m.groups.contacts[0].kind,'official_publication_route');
  assert.equal(m.groups.contacts[0].detailRestricted,true);
  assert.doesNotMatch(JSON.stringify(m),/editor@pub\.test/);
});
test('stale Scout result and Emmett Pause prevent outreach approval readiness',async()=>{
  const f=fixture();f.rows.get(f.refs.contact.physicalId).content.payload.verification='stale';
  let m=await f.adapter.load({role:'manager'},f.selections);
  assert.equal(m.packages.find(p=>p.packageType==='outreach').approvalReady,false);
  await assert.rejects(f.adapter.decide({role:'manager'},{packageRef:f.refs.outreach,
    expectedDigest:D,decision:'approved_for_internal_handoff'}),/package_blocked/);
  f.rows.get(f.refs.contact.physicalId).content.payload.verification='verified';
  f.rows.get(f.refs.assessment.physicalId).content.payload.governorObservation='pause';
  m=await f.adapter.load({role:'manager'},f.selections);
  assert.equal(m.packages.find(p=>p.packageType==='outreach').approvalReady,false);
  await assert.rejects(f.adapter.decide({role:'manager'},{packageRef:f.refs.outreach,
    expectedDigest:D,decision:'approved_for_internal_handoff'}),/package_blocked/);
  assert.equal(m.groups.assessments[0].isFutureSendAuthorization,false);
});
test('Rex measured zero remains distinct from unmeasured activity',async()=>{
  const f=fixture(),m=await f.adapter.load({role:'viewer'},f.selections);
  assert.equal(m.groups.outcomes[0].sessions.state,'measured_zero');
  assert.equal(m.groups.outcomes[0].qualifiedActivity.state,'unknown');
  assert.equal(m.groups.learnings[0].effect,'advisory_only');
});
test('approval, handoff and invalidation remain separate visible states',async()=>{
  const f=fixture(),p=f.refs.publication;
  f.events.push({id:'approval1',kind:'approval_decision_recorded',at:AT,actor:'max',packageRef:p,
    decision:'approved_for_internal_handoff',relatedRefs:[p]});
  let m=await f.adapter.load({role:'manager'},f.selections);
  assert.equal(m.packages[0].approvalStatus,'approved_for_handoff');
  assert.equal(m.packages[0].approvalReady,false);
  await assert.rejects(f.adapter.decide({role:'manager'},{packageRef:p,expectedDigest:D,
    decision:'approved_for_internal_handoff'}),/decision_already_recorded/);
  f.events.push({id:'handoff1',kind:'handoff_recorded',at:AT,actor:'max',packageRef:p,relatedRefs:[p]});
  m=await f.adapter.load({role:'manager'},f.selections);
  assert.equal(m.packages[0].approvalStatus,'internal_handoff_recorded');
  f.allow.set(p.physicalId,false);
  m=await f.adapter.load({role:'manager'},f.selections);
  assert.equal(m.packages[0].approvalStatus,'invalidated');
  assert.equal(m.packages[0].approvalEventId,'approval1');
});
module.exports={fixture};
