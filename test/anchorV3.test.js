'use strict';
const {test} = require('node:test');
const assert = require('node:assert/strict');
const v = require('../services/anchorV3');
const {policy} = require('../packages/acquisition-mission/DailyOutboundPolicy');
const {createStructuredMission,freezeStructuredMission,hashStructuredMission} =
  require('../packages/acquisition-mission/StructuredMission');
const spec = {objective:'Review CRM contacts',market:{segment:'Schools'},geography:{region:'NH'}};
const review = {candidateId:'c',prospectId:'p',companyId:'co',catalog:v.DIGEST};
const planFor = rows=>freezeStructuredMission(createStructuredMission({...spec,tenantId:'10',
  anchorV3:v.DIGEST,anchorV3Reviews:rows}));
const book = {series:{manual:{kind:'manual'},event:{kind:'event'},school:{kind:'relationship',steps:[
  {subject:'For [School]',body:'Hi [First name],\n\nWho handles cleaning at [School]?'}
]}}};
const enrollment = {tenantId:'10',programId:'a',missionId:'m',candidateId:'c',catalog:v.DIGEST,
  recipient:'owner@example.invalid',series:'school',decisionHash:'hash',clear:true,validUntil:'2027-01-31'};
const r = {...enrollment,step:1,status:'sent',sentAt:'2026-12-29T15:00:00Z',messageId:'<a@example.invalid>'};
const now = new Date('2027-01-05T15:00:00Z');
test('changed catalog and unknown selections stop',()=>{
  assert.throws(()=>v.parseCatalog(Buffer.from('{}')),/catalog_changed/);
  for (const i of [0,5,'1']) assert.throws(()=>v.preview(book,'school',i,{}));
  assert.throws(()=>v.preview(book,'constructor',1,{}));
});
test('unverified or injected fields stop, absent name uses neutral greeting',()=>{
  assert.match(v.preview(book,'school',1,{School:'Lakeview'}).body,/^Hi,/);
  for (const School of [undefined,' ','TBD','[Site]','X\nBcc: a','<b>','https://example.invalid'])
    assert.throws(()=>v.preview(book,'school',1,{School}));
});
test('only reviewed ready source, no alternate preparation or discovery',()=>{
  const p = {policy:{anchorV3:v.DIGEST,tenantId:'10'},source_mission_id:'m'};
  const mission={id:'m',tenantId:'10',stage:'ready',structuredMission:planFor([review])};
  assert.equal(v.sourceOnly(p,{mission}).mission,mission);
  for (const change of [{tenantId:'21'},{id:'other'},{stage:'discover'},{structuredMission:{}},{scoutQueueOnly:true},{planCancelled:true}])
    assert.throws(()=>v.sourceOnly(p,{mission:{...mission,...change}}));
  assert.throws(()=>v.sourceOnly(p,{mission},{}));
  assert.throws(()=>policy({tenantId:'21',anchorV3:v.DIGEST,expiresAt:'2027-01-08'},now));
  assert.throws(()=>policy({tenantId:'10',anchorV3:v.DIGEST,maxSequenceStep:4,expiresAt:'2027-01-08'},now));
});
test('grant ceiling and incident stop always prevail over active-day ramp',async()=>{
  assert.deepEqual([1,3,4,6,7,10,13,16,21].map(v.ramp),[5,5,8,8,12,18,25,35,50]);
  const p={id:'a',policy:{dailyCap:3,startsAt:now}};
  const db={query:async sql=>({rows:sql.includes('email_events')?[]:[{days:5}]})};
  assert.equal(await v.limit(db,p,'2027-01-05'),3);
  await assert.rejects(v.limit({query:async()=>({rows:[{days:1}]})},p,'2027-01-05'),/incident/);
});
test('calendar, receipt chain, no automatic procurement or followup dispatch',()=>{
  assert.deepEqual(v.schedule('2026-12-29'),['2026-12-29','2027-01-02','2027-01-06','2027-01-11']);
  assert.equal(v.planNext(book,{...enrollment,series:'manual'},[],now).status,'manual');
  assert.equal(v.planNext(book,enrollment,[r],now).status,'followup_held');
  const second = {...r,step:2,sentAt:'2027-01-04T16:00:00Z',messageId:'<b@example.invalid>',inReplyTo:r.messageId};
  const third = {...r,step:3,sentAt:'2027-01-06T16:00:00Z',messageId:'<c@example.invalid>',inReplyTo:second.messageId};
  const fourth = {...r,step:4,sentAt:'2027-01-11T16:00:00Z',messageId:'<d@example.invalid>',inReplyTo:third.messageId};
  assert.equal(v.planNext(book,enrollment,[r,second],now).status,'waiting');
  assert.equal(v.planNext(book,enrollment,[r,second,third,fourth],new Date('2027-01-12')).status,'complete');
  for (const change of [{step:2},{tenantId:'21'},{recipient:'x'},{messageId:''},{status:'uncertain'},{programId:'b'}])
    assert.throws(()=>v.planNext(book,enrollment,[{...r,...change}],now));
  assert.throws(()=>v.planNext(book,enrollment,[r,r],now));
  assert.throws(()=>v.planNext(book,{...enrollment,clear:false},[r],now));
  assert.throws(()=>v.planNext(book,{...enrollment,series:'event'},[],now));
});
test('review must be unique, scoped and immutable',()=>{
  const row = {catalog:v.DIGEST,candidateId:'c',companyId:'co',prospectId:'p'};
  const mission = {tenantId:'10',structuredMission:planFor([row])};
  assert.deepEqual(v.reviewFor(mission,'c','p','co'),row);
  assert.equal(v.reviewFor(mission,'c','p','other'),null);
  mission.structuredMission.anchorV3Reviews.push(row);
  assert.equal(v.reviewFor(mission,'c','p','co'),null);
});

test('standard builder and approval bind the reviewed cohort through JSON persistence',()=>{
  const first=planFor([review]);
  const restored=JSON.parse(JSON.stringify(first));
  restored.anchorV3Reviews[0]=Object.fromEntries(Object.entries(review).reverse());
  assert.equal(hashStructuredMission(restored),first.contractHash);
  assert.throws(()=>planFor([]));
  assert.throws(()=>planFor([review,review]));
  assert.throws(()=>createStructuredMission({...spec,tenantId:21,anchorV3:v.DIGEST,anchorV3Reviews:[review]}));
  assert.equal(Object.hasOwn(createStructuredMission(spec),'anchorV3'),false);
  restored.anchorV3Reviews[0].companyId='swapped';
  assert.notEqual(hashStructuredMission(restored),first.contractHash);
  assert.equal(v.reviewFor({tenantId:'10',structuredMission:restored},'c','p','swapped'),null);
});

// Exercise the real tick, selection, daily binding and pre-attempt checks.
// Qualification, private copy, storage and the transport are test doubles.
test('first touch continuity, immutable day approval, spacing and day-four capacity',async t=>{
  const {hash,missionScope,clock}=require('../packages/acquisition-mission/DailyOutboundPolicy');
  const approval=require('../packages/acquisition-mission/ExecutionApproval');
  const {service}=require('../services/governedOutbound');
  const tenantId='10', sender={senderEmail:'operator@anchor.invalid',senderName:'Sample'};
  let time=new Date('2027-01-04T14:00:00Z'), days=0, envelope=null, items=[], last=null;
  const contacts=Array.from({length:26},(_,i)=>({
    id:'p'+i,company_id:'co'+i,client_id:10,email:'facilities@school'+i+'.invalid',
    company_domain:'school'+i+'.invalid',email_verified:true,email_status:'valid',
    email_verification_method:'bouncer',verified_at:time,ao_outreach_review_required:false,
    enrichment_provenance:{email:{source:'scraped'}}
  }));
  const reviews=contacts.map(c=>({...review,candidateId:c.id,prospectId:c.id,companyId:c.company_id}));
  const mission={id:'m',tenantId,stage:'ready',structuredMission:planFor(reviews)};
  const candidates=contacts.map(c=>({candidateId:c.id,item:{id:c.id,email:c.email,sendable:true,
    prospectId:c.id,paige:{candidateId:c.id,attributableIntelligence:{source:'reviewed'}}},
    message:{candidateId:c.id,subject:'Building care',body:'Hi, who coordinates facilities at the school?'}}));
  const contributions=[
    ['scout','discovery',{qualifiedCount:26,discoveryStatus:'complete',summary:'Existing CRM records',
      evidence:[{source:'CRM',label:'Facilities directory'}],rankedProspects:contacts.map(c=>({id:c.id,
        name:c.company_id,readinessState:'unknown'}))}],
    ['max','prioritization',{rankedTargets:reviews}],
    ['paige','variants',{variants:candidates.map(c=>c.message)}],
    ['emmett','capacity',{queue:{items:candidates.map(c=>c.item)},governor:{outcome:'proceed'}}]
  ].map(([specialist,kind,payload])=>({id:specialist,specialist,kind,payload,missionId:'m',tenantId}));
  const snapshot={mission,contributions};
  const revision=approval.computePreparedArtifactRevision('m',contributions);
  const policy={tenantId,anchorV3:v.DIGEST,sourceMissionId:'m',senderEmail:sender.senderEmail,
    spacingMinutes:60,dailyCap:8,totalCap:100,maxSequenceStep:1,timeZone:'America/New_York',
    weekdays:[1,2,3,4,5],startHour:9,endHour:17,startsAt:time.toISOString(),expiresAt:'2027-01-20T20:00:00Z'};
  const program={id:'grant',tenant_id:tenantId,mode:'active',source_mission_id:'m',authorized_by:'admin',
    policy,scope_hash:hash(missionScope(mission)),policy_hash:hash(policy)};
  const attempts=new Set(), approvals=[];
  const qualification={record_hash:'q',record:{evidence:[]},disposition:'pursue'};
  t.mock.method(require('../services/acquisitionFacilityBuyerQualification'),'canonicalQualificationForCandidate',
    async()=>({ok:true,decision:qualification}));
  t.mock.method(require('../services/acquisitionCandidateDecision'),'latestDecision',async()=>qualification);
  t.mock.method(require('../services/outreachMessageEvaluation'),'evaluateOutreachMessage',()=>({ok:true}));
  t.mock.method(v,'recheck',async(_db,m,e)=>{
    assert.ok(v.reviewFor(m,e.candidateId,e.prospectId,e.companyId));
    return {context:{}};
  });
  const pool={query:async(sql,args)=>{
    if(sql.includes('anchor_email_recovery_control'))return {rows:[{control_table:null}]};
    if(sql.includes('to_regclass'))return {rows:[{}]};
    if(sql.includes('SELECT p.*, e.manifest AS frozen')){
      assert.equal(args[2],envelope.id);
      assert.equal(args[7],approvals.at(-1).id);
      assert.equal(args[8],approvals.at(-1).payload.dailyEnvelope.localDay);
      return {rows:[{...program,frozen:envelope.manifest,checked_at:time}]};
    }
    if(sql.includes('count(DISTINCT e.local_day)'))return {rows:[{days}]};
    if(sql.includes('FROM email_events'))return {rows:[]};
    if(sql.includes("SET status='complete'")){envelope.status='complete';return {rows:[]};}
    throw Error('unexpected query '+sql);
  }};
  const adapters={loadMission:async()=>snapshot,validateTenant:async()=>true,
    infrastructure:async()=>({assessed:{governor:{outcome:'proceed'}},operating:{planningDailyCapacity:8}}),
    contact:async id=>contacts.find(c=>c.id===id),liveGate:async()=>true,
    prepared:async()=>({sender,revision,capacity:8,candidates}),
    prepare:async()=>assert.fail('unexpected discovery'),
    approve:async(s,p,binding)=>{
      if(approvals.length){
        const prior=approvals.at(-1);
        await assert.rejects(v.assertNewDay(pool,s,prior,prior.payload.dailyEnvelope,'admin'));
        await assert.rejects(v.assertNewDay(pool,s,prior,{...binding,programId:'other'},'admin'));
        await assert.rejects(v.assertNewDay(pool,s,prior,binding,'other'));
        await v.assertNewDay(pool,s,prior,binding,p.authorized_by);
      }
      const row={missionId:'m',tenantId,id:'approval-'+binding.localDay,specialist:'operator',kind:'approval',
        payload:approval.buildExecutionApprovalPayload(mission,contributions,{dailyEnvelope:binding,operatorId:'admin'})};
      contributions.push(row);approvals.push(row);return row;
    },
    execute:async(e,i,p,transport)=>{
      const cmd={toEmail:i.email,subject:i.snapshot.message.subject,body:i.snapshot.message.body,
        sender:{email:sender.senderEmail}};
      await transport.beforeAttempt(cmd);
      const receipt=await transport(cmd);
      mission.stage='execute';
      return receipt;
    },
    send:async cmd=>{
      assert.equal(attempts.has(cmd.toEmail),false);
      attempts.add(cmd.toEmail);
      return {success:true,providerMessageId:'synthetic-'+attempts.size};
    }};
  const api=service({tenantId,pool,adapters,enabled:()=>true,now:()=>time});
  Object.assign(api.store,{lock:async f=>f(),program:async()=>program,expire:async()=>{},
    counts:async()=>({today:items.filter(i=>i.status==='sent').length,total:attempts.size,
      last_attempt:last,uncertain:0}),one:async()=>null,suppression:async e=>attempts.has(e.email)?'prior':null,
    event:async()=>{},health:async()=>{},items:async()=>items,envelope:async()=>envelope,
    freeze:async(p,day,mid,rev,manifest)=>{
      items=manifest.map((r,i)=>({id:day+'-'+i,status:'pending',snapshot:r,candidate_id:r.candidateId,
        company_id:r.companyId,prospect_id:r.prospectId,email:r.email}));
      envelope={id:day,tenant_id:tenantId,program_id:p.id,mission_id:mid,revision:rev,
        manifest,manifest_hash:hash(manifest),status:'frozen'};
      return envelope;
    },
    approve:async(e,id)=>{e.approval_id=id;e.status='authorized';},
    claim:async i=>{i.status='attempted';last=time;},finish:async(i,status)=>{i.status=status;}});
  for(days=0;days<4;days++){
    time=new Date(Date.UTC(2027,0,4+days,14));
    for(const c of contacts)c.verified_at=time;
    envelope=null;items=[];
    const n=days<3?5:8;
    for(let j=0;j<n;j++){
      const result=await api.tick();
      assert.equal(result.sent,1,'day '+(days+1)+' slot '+(j+1)+': '+JSON.stringify(result));
      assert.equal(items.length,n);
      assert.equal(approvals.length,days+1);
      assert.equal(approvals.at(-1).payload.dailyEnvelope.localDay,clock(time).day);
      if(j===0){
        assert.equal((await api.tick()).halted,'spacing');
        assert.throws(()=>v.sourceOnly(program,snapshot),/ready_crm/);
        assert.throws(()=>v.currentApproval(program,snapshot,{...envelope,approval_id:'other'},clock(time).day));
        assert.throws(()=>v.sourceOnly({...program,id:'other'},snapshot,null,true));
      }
      time=new Date(+time+3600000);
    }
    assert.equal((await api.tick()).halted,'anchor_v3_cap');
  }
  assert.equal(attempts.size,23);
  assert.equal(new Set(approvals.map(a=>a.id)).size,4);
});
