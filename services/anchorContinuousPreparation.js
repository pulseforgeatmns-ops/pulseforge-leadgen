'use strict';
const {hash,missionScope}=require('../packages/acquisition-mission/DailyOutboundPolicy');
const {need,DIGEST,catalog,preview,resolve}=require('./anchorV3');
const {transaction}=require('./scoutBoundedAcquisitionBudget');
const {GovernedOutboundStore,ownershipNameKey,ownershipDomain}=require('./governedOutboundStore');
const scope=require('./anchorScopedResume'),G=require('./anchorContinuousGrant'),R=require('./anchorRampGrant');
const {seriesFor}=require('./anchorInventory');
const {persistDecision}=require('./acquisitionCandidateDecision');
const batchEvent='anchor_continuous_batch',readyEvent='anchor_continuous_batch_ready';
const batchId=operation=>hash(['anchor_continuous_batch',operation]);
const childId=operation=>'mission_crm_'+operation.slice(0,32);
const sourceId=operation=>'mission_continuous_'+operation.slice(0,32);
const norm=x=>String(x||'').toLowerCase().replace(/[^a-z0-9]+/g,' ').trim();
// Only fields whose exact values occur in captured official evidence. Do not
// insert a guessed event, service area, room, schedule, or purchasing need.
function fieldsFor(book,row,proof,contact){
  const series=seriesFor(row.vertical),template=book.series?.[series];
  need(template?.kind==='relationship'&&template.steps?.length===4,'continuous_copy_series');
  const needed=[...new Set(template.steps.flatMap(t=>[...(t.subject+' '+t.body).matchAll(/\[([^\]]+)\]/g)].map(m=>m[1])))].filter(k=>k!=='First name');
  const facts=[...proof.facts,contact.evidence].filter(f=>f?.statement&&f.sourceUrl&&(f.observedAt||f.at));
  need(facts.length>0,'continuous_copy_evidence');
  const map=Object.create(null);
  const name=row.company,city=require('./anchorContinuousResearch').cityOf(row.location),street=row.location.split(',')[0];
  const values={
    company:name,business:name,'business name':name,'company name':name,organization:name,'organization name':name,
    center:name,campus:name,school:name,restaurant:name,dealership:name,practice:name,office:name,firm:name,facility:name,
    'property name':name,'facility name':name,'practice name':name,'school name':name,'campus name':name,
    city,town:city,location:city,address:street,'street address':street,role:contact.title,'job title':contact.title,
    'first name':contact.person.split(' ')[0]
  };
  const patterns={
    'client space':/\b(?:waiting room|reception area|conference room|client lounge|meeting room)\b/i,
    'shared area':/\b(?:shared lobby|common areas|shared hallway|shared entrance|common hallway)\b/i,
    'facility type':/\b(?:distribution center|fulfillment center|warehouse)\b/i,
    shift:/\b(?:first|second|third|night|evening|day) shift\b/i,
    'evening use':/\b(?:evening classes|evening programs|evening events|night classes|evening hours|evening appointments)\b/i,
    program:/\b(?:home basketball games|after-school program(?:s)?|after school program(?:s)?|evening classes|evening programs|athletic events|summer camp(?:s)?)\b/i,
    building:/\b(?:[A-Z][a-zA-Z]+ ){1,3}(?:Hall|Building|Mill|Center|Centre|Pavilion)\b/g,
    service:/\b(?:dental services|patient care|tax preparation|accounting services|warehousing|distribution services|property management|office leasing|dinner service)\b/i
  };
  // Match both times and their weekday in the same explicit office-hours row.
  // Never combine days or assume a closing time from an isolated clock value.
  const hours=[];
  for(const f of proof.facts){
    const re=/\b(Monday|Tuesday|Wednesday|Thursday|Friday|Saturday|Sunday)\s*:?\s+((?:1[0-2]|0?[1-9])(?::[0-5]\d)?\s*a\.?m\.?)\s*(?:-|–|—|to)\s*((?:1[0-2]|0?[1-9])(?::[0-5]\d)?\s*p\.?m\.?)\b/gi;
    for(const m of f.statement.matchAll(re)){
      if(/(?:holiday|closed|except|special|temporary|event|former|previous|until|from|[-–—]|\bto)\s*$/i.test(f.statement.slice(0,m.index)))continue;
      const minutes=t=>{const [,h,v]=t.match(/^(\d+)(?::(\d+))?/);return (+h%12)*60+Number(v||0);};
      hours.push({f,day:m[1],open:m[2],close:m[3],start:minutes(m[2]),end:minutes(m[3])+720});
    }
  }
  const timeFields=Object.create(null);
  if(hours.length){
    const byDay=new Map(hours.map(h=>[h.day.toLowerCase(),h]));
    if(hours.every(h=>{const a=byDay.get(h.day.toLowerCase());return a.start===h.start&&a.end===h.end;})){
      const latest=hours.filter(h=>h.end===Math.max(...hours.map(x=>x.end)));
      const h=latest[0],single=new Set(latest.map(x=>x.day.toLowerCase())).size===1;
      if(new Set(hours.map(x=>x.start)).size===1)timeFields['opening time']={value:h.open,f:h.f};
      if(single||new Set(hours.map(x=>x.end)).size===1)timeFields['closing time']={value:h.close,f:h.f};
      if(single){
        timeFields.day={value:h.day,f:h.f};
        if(h.end>=18*60)timeFields['late day']=timeFields.day;
      }
    }
  }
  for(const key of needed){
    const lookup=norm(key),wanted=values[lookup];
    let value,f;
    if(Object.hasOwn(timeFields,lookup))({value,f}=timeFields[lookup]);
    else if(wanted){
      f=facts.find(a=>a.statement.toLowerCase().includes(wanted.toLowerCase()));
      if(f){const index=f.statement.toLowerCase().indexOf(wanted.toLowerCase());value=f.statement.slice(index,index+wanted.length);}
    }else if(Object.hasOwn(patterns,lookup)){
      const matches=facts.flatMap(f=>[...f.statement.matchAll(new RegExp(patterns[lookup].source,patterns[lookup].flags.replace('g','')+'g'))].map(m=>({f,value:m[0]})));
      if(new Set(matches.map(m=>m.value.toLowerCase())).size===1&&matches.length)({f,value}=matches[0]);
    }
    need(value&&f,'continuous_copy_field_review');
    map[key]={value,fact:f};
  }
  const raw=Object.fromEntries(Object.entries(map).map(([k,v])=>[k,v.value]));
  raw['First name']=contact.person.split(' ')[0];
  for(let step=1;step<=4;step++)preview(book,series,step,raw);
  return {series,map,facts,raw};
}
async function record(db,operation){
  return (await db.query("SELECT payload FROM acquisition_outbound_events WHERE tenant_id='10' AND id=$1 AND event_type=$2",[batchId(operation),batchEvent])).rows[0]?.payload;
}
async function authorization(db,operation,mission){
  const b=await record(db,operation),g=await G.current(db);
  need(b?.operation===operation&&b.tenant==='10'&&b.ramp===g.scope.ramp&&b.release===g.scope.to&&b.actor==='33'&&
    b.source.id===sourceId(operation)&&b.child===childId(operation)&&b.scopeHash===hash(missionScope(b.source)),'continuous_batch_binding');
  if(mission){
    const receipt=(await db.query("SELECT payload FROM acquisition_outbound_events WHERE tenant_id='10' AND id=$1 AND event_type=$2",
      [hash([operation,'ready']),readyEvent])).rows[0]?.payload;
    need(mission.id===b.child&&mission.orchestrationMissionId===b.source.id&&mission.crmPreparation?.operationId===operation&&
      receipt?.missionHash===hash(missionScope(mission))&&receipt?.batchHash===hash(b),'continuous_ready_binding');
  }
  return {b,g};
}
function reviewCopy(book,row,research,contact){
  const copy=fieldsFor(book,row,research,contact);
  const statements=[...new Map(copy.facts.map(f=>[f.statement.toLowerCase(),f.statement])).values()];
  need(require('./acquisitionFacilityBuyerQualification').hasSubstantiveBuyerEvidence(
    statements.map(statement=>({statement,kind:'facility_operator',source:'public_company_website'}))),
    'continuous_facility_evidence');
  return copy;
}
async function eligible(db,id,now,book){
  const rows=(await db.query("SELECT id,event_type,payload FROM acquisition_outbound_events WHERE tenant_id='10' AND payload->>'candidate'=$1 AND event_type=ANY($2::text[]) ORDER BY created_at DESC,id DESC",
    [id,['anchor_continuous_research_result','anchor_continuous_contact_result','anchor_continuous_verification_result','anchor_continuous_prepared']])).rows;
  if(rows.some(r=>r.event_type==='anchor_continuous_prepared'))return null;
  const r=rows.find(r=>r.event_type==='anchor_continuous_research_result'),k=rows.find(r=>r.event_type==='anchor_continuous_contact_result'),v=rows.find(r=>r.event_type==='anchor_continuous_verification_result');
  const row=r?.payload.row,contact=k?.payload,proof=v?.payload;
  if(!row||r.payload.business!=='qualified'||contact?.researchId!==r.id||proof?.researchId!==r.id||
    proof?.contactId!==k.id||proof.status!=='verified'||proof.provider!=='bouncer'||proof.email!==contact.email||
    !(Date.parse(proof.verifiedAt)<=now&&now-Date.parse(proof.verifiedAt)<30*86400000)||
    !require('./anchorContinuousResearch').boundContact(r.payload,contact)||
    !r.payload.pages?.every(p=>Date.parse(p.capturedAt)<=now&&now-Date.parse(p.capturedAt)<30*86400000)||
    contact.person!==r.payload.contact?.person||contact.title!==r.payload.contact?.title)return null;
  const reservation=(await db.query("SELECT payload FROM acquisition_outbound_events WHERE tenant_id='10' AND id=$1 AND event_type='anchor_continuous_provider_reserved'",[proof.reservation])).rows[0]?.payload;
  need(reservation?.provider==='bouncer'&&reservation.grant===proof.grant&&reservation.task===hash([id,r.id,contact.email,'verify']),'continuous_verifier_binding');
  const check=require('./anchorContinuousWorker').clear;
  if(!await check(db,row,contact.email))return null;
  // Refuse cross-company identity conflicts. Existing CRM integration remains
  // available for explicit review; never overwrite an existing contact.
  const companies=(await db.query("SELECT name,domain,website FROM companies WHERE client_id=10")).rows;
  if(companies.some(c=>ownershipNameKey(c.name)===ownershipNameKey(row.company)||
    [c.domain,c.website].some(d=>[row.domain,contact.email.split('@')[1]].map(ownershipDomain).includes(ownershipDomain(d)))))return null;
  const copy=reviewCopy(book,row,r.payload,contact);
  return {candidate:id,row,r,k,v,copy};
}
async function materialize(db,item,operation,g){
  const {candidate,row,r,k,v,copy}=item,contact=k.payload,verified=v.payload;
  const [first,last]=contact.person.split(' '),email=contact.email,mail=email.split('@')[1];
  const source=contact.source==='provider_chain'?'provider_chain':'website_email';
  const provenance={source,provider:contact.source==='provider_chain'?'monid':'official_directory',runId:contact.runId||k.id,
    resolved_at:verified.verifiedAt,verification:'bouncer',resultId:v.id};
  const metadata={contactResolution:{finalState:'VERIFIED_ROLE_EMAIL',bestEmail:email},scoutSource:r.id,queueId:row.id};
  const companyId=(await db.query(`INSERT INTO companies(client_id,name,domain,website,location,industry)
    VALUES(10,$1,$2,$3,$4,$5) RETURNING id`,[row.company,mail,'https://'+row.domain+'/',row.location,row.vertical])).rows[0].id;
  const prospectId=(await db.query(`INSERT INTO prospects(client_id,company_id,first_name,last_name,job_title,email,vertical,
    email_verified,email_status,email_verification_method,verified_at,enrichment_provenance,acquisition_metadata,
    ao_outreach_review_required,do_not_contact,is_synthetic)
    VALUES(10,$1,$2,$3,$4,$5,$6,true,'valid','bouncer',$7,$8,$9,false,false,false) RETURNING id`,
    [companyId,first,last,contact.title,email,row.vertical,verified.verifiedAt,{email:provenance},metadata])).rows[0].id;
  const ids={tenantId:'10',candidateId:companyId,companyId,prospectId};
  const identity=await scope.readScopedIdentity(db,{...ids,recipientEmail:email});
  const admission={companyId,prospectId,recipientEmail:email,companyNameKey:identity.companyNameKey,
    companyDomain:identity.companyDomain,identityFingerprint:identity.identityFingerprint};
  await scope.assertScopedFirstTouch(db,admission,'__continuous__');
  const evidence=[],fields={};
  for(const fact of copy.facts){
    const id=hash([operation,candidate,fact.sourceUrl,fact.statement]);
    const prior=evidence.find(e=>e.statement.toLowerCase()===fact.statement.toLowerCase());
    if(prior){
      for(const [key,f] of Object.entries(copy.map))if(f.fact===fact){
        need(prior.statement.includes(f.value),'continuous_fact_binding');
        fields[key]={value:f.value,evidenceId:prior.id};
      }
      continue;
    }
    const observedAt=fact.observedAt||fact.at;
    need(r.payload.pages.some(p=>p.sourceUrl===fact.sourceUrl&&p.capturedAt===observedAt),'continuous_fact_binding');
    const body={...ids,id,statement:fact.statement,kind:'facility_operator',source:'public_company_website',
      sourceUrl:fact.sourceUrl,observedAt};
    const meta={...ids,paigeEvidenceStatus:'verified',verifiedAt:observedAt,verifiedBy:'33',sourceSystem:body.source,
      sourceRecordId:fact.sourceUrl,scoutSource:r.id,approval:g.id};
    await db.query("INSERT INTO knowledge_evidence(tenant_id,id,body,metadata,created_at,updated_at) VALUES('10',$1,$2,$3,now(),now())",[id,body,meta]);
    evidence.push(body);
    for(const [key,f] of Object.entries(copy.map))if(f.fact===fact)fields[key]={value:f.value,evidenceId:id};
  }
  const validUntil=new Date(Math.min(Date.parse(verified.verifiedAt)+30*86400000,
    ...r.payload.pages.map(p=>Date.parse(p.capturedAt)+30*86400000),Date.parse(g.scope.rampEnd))).toISOString();
  const review={candidateId:companyId,companyId,prospectId,catalog:DIGEST,series:copy.series,fields,
    firstNameConfirmed:true,email,offerConfirmed:true,channel:'direct',validUntil};
  const decision=await persistDecision(db,{...ids,missionId:childId(operation),programId:R.ROOT,disposition:'pursue',
    facilityContext:{vertical:row.vertical,facilityBuyer:true,anchorV3:review},targetingAlignment:{facilityBuyer:true},evidence,
    contactEvidence:{resultId:v.id,source:r.id,verifiedAt:verified.verifiedAt},
    targetingRationale:evidence.find(e=>e.statement.length>=8).statement.slice(0,160)+' — '+r.payload.reason+'. '+contact.title+' confirmed on the official site.',
    uncertainties:['No buying intent or contract timing established.'],decidedAt:new Date(g.now).toISOString()});
  need(decision.persisted,'continuous_decision');
  return {review,admission,candidate,draft:hash(preview(catalog(),copy.series,1,copy.raw))};
}
async function create(pool,list,max){
  return transaction(pool,async db=>{
    await db.query('SET TRANSACTION ISOLATION LEVEL SERIALIZABLE');
    await db.query("SELECT pg_advisory_xact_lock(hashtext('anchor_continuous_batch_create'))");
    const g=await G.current(db),book=catalog();
    const prior=(await db.query("SELECT payload FROM acquisition_outbound_events WHERE tenant_id='10' AND event_type=$1 ORDER BY created_at DESC LIMIT 1",[batchEvent])).rows[0]?.payload;
    if(prior&&!(await db.query("SELECT 1 FROM acquisition_outbound_events WHERE tenant_id='10' AND event_type=$1 AND id=$2",[readyEvent,hash([prior.operation,'ready'])])).rowCount)
      return prior; // resume the committed operation, never create a duplicate
    const chosen=[],names=new Set(),domains=new Set();
    for(const id of list){
      let item;try{item=await eligible(db,id,g.now,book);}catch(e){
        if(!e.code)throw e;
        await require('./anchorContinuousWorker').write(db,id,'hold',hash([id,e.code]),{reason:e.code,stage:'copy'});continue;
      }
      if(!item)continue;
      if(chosen.length&&item.row.vertical!==chosen[0].row.vertical)continue;
      const name=ownershipNameKey(item.row.company),domain=ownershipDomain(item.k.payload.email);
      if(names.has(name)||domains.has(domain))continue;
      names.add(name);domains.add(domain);chosen.push(item);
      if(chosen.length>=max)break;
    }
    if(!chosen.length)return null;
    const operation=hash(['anchor_continuous_batch_v1',chosen.map(c=>[c.candidate,c.v.id])]);
    const existing=await record(db,operation);
    if(existing)return existing;
    const entries=[];
    for(const i of chosen)entries.push(await materialize(db,i,operation,g));
    const amo=require('../packages/acquisition-mission'),segment=chosen[0].row.vertical;
    const cities=[...new Set(chosen.map(c=>require('./anchorContinuousResearch').cityOf(c.row.location)))];
    const objective='Prepare evidence-bound commercial cleaning outreach to verified Anchor facilities.';
    const structuredMission=amo.freezeStructuredMission(amo.createStructuredMission({objective,tenantId:'10',missionType:'acquisition',
      market:{segment},geography:{region:'Southern New Hampshire',cities},anchorV3:DIGEST,anchorV3Reviews:entries.map(e=>e.review)}),
    {approvedAt:new Date(g.now).toISOString(),approvedBy:'33'});
    const source=amo.createMission({tenantId:'10',clientId:10,id:sourceId(operation),createdBy:'33',objective,targetSegment:segment,
      structuredMission,title:'Scout continuously qualified facilities'});
    need((await require('./insertAnchorMission')(db,source)).rowCount===1,'continuous_source_conflict');
    const payload={operation,tenant:'10',actor:'33',ramp:g.scope.ramp,release:g.scope.to,grant:g.id,child:childId(operation),
      scopeHash:hash(missionScope(source)),source,admissions:entries.map(e=>e.admission),candidates:entries.map(e=>e.candidate),drafts:entries.map(e=>e.draft)};
    need((await db.query("INSERT INTO acquisition_outbound_events(id,tenant_id,event_type,payload) VALUES($1,'10',$2,$3) ON CONFLICT DO NOTHING",[batchId(operation),batchEvent,payload])).rowCount===1,'continuous_batch_conflict');
    return payload;
  });
}
async function binding(db,operation){
  const {b,g}=await authorization(db,operation);
  const store=new GovernedOutboundStore(db,'10'),program=await store.program();
  need(program?.mode==='active','continuous_program_unavailable');
  const live=await R.current(db,program);
  need(live.id===b.ramp&&live.scope.sender===g.scope.sender,'continuous_ramp_changed');
  const source=(await db.query("SELECT payload FROM acquisition_missions WHERE tenant_id='10' AND id=$1 FOR SHARE",[b.source.id])).rows[0]?.payload;
  need(source?.stage==='discover'&&hash(source)===hash(b.source),'continuous_source_changed');
  for(const [i,a] of b.admissions.entries()){
    const draft=await resolve(db,{...source,id:b.child,crmPreparation:{preparationOnly:true}},a.companyId,live.now);
    need(hash(draft.message)===b.drafts[i],'continuous_copy_changed');
  }
  const manifest={operatorId:'33',senderEmail:live.scope.sender,senderName:catalog().name,sendingDomain:live.scope.sender.split('@')[1],
    inboxIntegrationId:live.scope.inbox,admissions:b.admissions,release:g.scope.to,sourceMissionId:source.id,scopeHash:b.scopeHash,planHash:hash(b)};
  return {manifest,program:{...program,policy:R.childPolicy(live.scope,live.id,b.child)},source,admissions:b.admissions};
}
async function markReady(db,operation,result,payload){
  const {b}=await authorization(db,operation);
  for(const [i,a] of b.admissions.entries()){
    const item=payload.queue.items.find(x=>x.crmProspectId===a.prospectId);
    need(item&&hash({subject:item.paige.subject,body:item.paige.body})===b.drafts[i],'continuous_copy_changed');
  }
  need((await db.query("INSERT INTO acquisition_outbound_events(id,tenant_id,event_type,payload) VALUES($1,'10',$2,$3) ON CONFLICT DO NOTHING",
    [hash([operation,'ready']),readyEvent,{missionId:result.mission.id,missionHash:hash(missionScope(result.mission)),batchHash:hash(b)}])).rowCount===1,'continuous_ready_conflict');
  for(const candidate of b.candidates)await require('./anchorContinuousWorker').write(db,candidate,'prepared',operation,{missionId:result.mission.id,operation,grant:b.grant});
}
async function run(pool,events,max){
  const candidates=events.filter(e=>e.event_type==='anchor_continuous_verification_result'&&e.payload.status==='verified').map(e=>e.payload.candidate);
  const batch=await create(pool,[...new Set(candidates)],Math.max(1,Math.min(5,max)));
  if(!batch)return null;
  return require('./anchorScopedResumeCrmPreparation').prepareContinuousBatch(pool,batch.operation);
}
module.exports={reviewCopy,fieldsFor,batchId,sourceId,childId,record,authorization,binding,markReady,run,create};
