'use strict';

// An intake can only create an unattempted queue row. Admission, verification,
// promotion and activation retain their separate grants and receipts.
const {DomUtils}=require('htmlparser2');
const {createHash}=require('node:crypto');
const {hash,transaction}=require('./scoutBoundedAcquisitionBudget');
const {ownershipNameKey:nameKey}=require('./governedOutboundStore');
const {hostKey:host}=require('./scoutHostIdentity');
const {classifyInventoryOwnership,OWNERSHIP_KINDS}=require('./outboundInventory');
const P=require('./scoutQueueRecoveryPolicy');
const {classifyStatement}=require('./scoutQualificationPolarity');
const identity=require('./scoutIntakeIdentity');
const {requireGate:need}=P;
const W=require('./scoutQueueWindow');
const review=require('./scoutQueueReview');
const admission=require('./scoutQueueAdmission');
const B=require('./scoutFacilityBuyerEvidenceCompletion');
const {statementHash}=require('./paigeGovernancePolicy');
const {actor,targetingHash}=require('../config/scoutQueueSuccessor');
const {resolveOfficialEnrichmentDomain}=require('../utils/canonicalEmailEligibility');
const {resolveFacilityBuyerContacts}=require('../utils/contactRoleMatching');
const fresh=require('../utils/freshConfirmation');

const purpose='scout_queue_intake';
const event='scout_ordinary_intake';
const exact=(o,fields)=>o && Object.keys(o).sort().join(' ')===fields.split(' ').sort().join(' ');
const text=x=>typeof x==='string' && x.length && x===x.trim() && x.length<=1000 &&
  !/[\x00-\x1f|]|[a-z_]+_decision\s*:|pending_contact_resolution\s*:/i.test(x);
const hex=s=>typeof s==='string' && /^[a-f0-9]{64}$/.test(s);
const words=s=>s.toLowerCase().replace(/[^a-z0-9]+/g,' ').trim();
const includes=(s,t)=>!!words(t) && (' '+words(s)+' ').includes(' '+words(t)+' ');

function validatePacket(packet,now) {
  need(exact(packet,'tenantId previousAuthority company pages contact') && packet.tenantId==='10' &&
    hex(packet.previousAuthority),'intake_scope');
  const {company:c,pages,contact}=packet;
  need(exact(c,'name domain location description vertical') && Object.values(c).every(text) &&
    nameKey(c.name) && /^[a-z0-9-]+(?:\.[a-z0-9-]+)+$/.test(c.domain) &&
    resolveOfficialEnrichmentDomain({company:c.name,domain:c.domain,website_url:'https://'+c.domain+'/'})===c.domain,
  'intake_identity');
  need(Array.isArray(pages) && pages.length>0 && pages.length<=4,'captures');
  const ids=new Set(),quotes=new Set();
  for(const page of [...pages,...(contact?[contact]:[])]) {
    const base='sourceRecordId sourceUrl snapshotSha256 capturedAt';
    need(exact(page,base+(page===contact?' name email title':' statements')) &&
      text(page.sourceRecordId) && /^[a-z0-9_.:@-]{1,180}$/i.test(page.sourceRecordId) &&
      !ids.has(page.sourceRecordId) && hex(page.snapshotSha256) &&
      text(page.capturedAt) && /^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(\.\d{3})?Z$/.test(page.capturedAt) &&
      Date.parse(page.capturedAt)<=+now,'snapshot');
    ids.add(page.sourceRecordId);
    need(text(page.sourceUrl),'source_domain');
    let url;
    try {url=new URL(page.sourceUrl)} catch {need(false,'source_domain')}
    need(url.href===page.sourceUrl && url.protocol==='https:' && !url.username && !url.password &&
      !url.hash && !url.search && !url.port && [c.domain,'www.'+c.domain].includes(url.hostname),'source_domain');
    if(page===contact) {
      need([page.name,page.email,page.title].every(text) && page.email===page.email.toLowerCase() &&
        page.email.endsWith('@'+c.domain) && page.name.split(/\s+/).length>=2 &&
        resolveFacilityBuyerContacts([{value:page.email,position:page.title}],c)?.selected?.email===page.email,'contact');
    } else {
      need(Array.isArray(page.statements) && page.statements.length,'statement');
      for(const fact of page.statements) {
        need(text(fact) && words(fact) && !quotes.has(words(fact)),'statement');
        quotes.add(words(fact));
      }
    }
  }
  need(contact===null || !!contact,'contact');
  need(quotes.size>=2,'insufficient_verified');
}

const {visible}=identity;

// Derive review input from discovery observations and first-party captures.
// Confirmation still replays the original through the existing intake gate.
function prepareDiscoveredPacket({candidate, originals, previousAuthority, scope, now = new Date()}) {
  need(candidate && Array.isArray(originals) && originals.length>0 && originals.length<=4,'captures');
  const location=candidate.location || candidate.address;
  const name=identity.displayName(candidate.companyName || candidate.name,location);
  const domain=resolveOfficialEnrichmentDomain(candidate);
  need(text(name) && text(location) && domain,'intake_identity');
  need(!/^CLOSED_(?:PERMANENTLY|TEMPORARILY)$/i.test(candidate.businessStatus || ''),'premises');
  const pages=[], observed=[], evidence=[], seen=new Set(), urls=new Set();
  for (const original of originals) {
    need(original && typeof original==='object','captures');
    const {sourceUrl,html,capturedAt}=original;
    need(text(sourceUrl) && !urls.has(sourceUrl) && typeof html==='string' &&
      Buffer.byteLength(html)<=256*1024 && !html.includes('\uFFFD'),'snapshot');
    const url=require('./scoutCommercialEvidenceCollection').validatedUrl(sourceUrl,domain);
    need(url.href===sourceUrl && !url.search,'source_domain');
    urls.add(sourceUrl);
    const scoped=identity.qualificationPage(html,{name,location});
    const {body,association}=scoped;
    need(!association.conflict,'intake_identity');
    const {facts,quotes}=identity.statements(scoped,sourceUrl,domain);
    const statements=[];
    // A location directory can establish premises without making a buyer
    // claim. Keep its original capture; substantive qualification still needs
    // independent observed business evidence below.
    for (const {statement,kind} of [...facts,...quotes.map(x=>({statement:x.quote,kind:'website_observation'}))]) {
      if (!text(statement) || !includes(body,statement) || seen.has(words(statement))) continue;
      seen.add(words(statement));
      statements.push(statement);
      evidence.push({statement,kind,source:'company_website',source_url:sourceUrl,observed_at:capturedAt});
    }
    const identityObservation=association.quote;
    if(!statements.length && text(identityObservation) && !seen.has(words(identityObservation))) {
      statements.push(identityObservation);seen.add(words(identityObservation));
      evidence.push({statement:identityObservation,kind:'identity_observation',source:'company_website',source_url:sourceUrl,observed_at:capturedAt});
    }
    observed.push(association);
    if (!statements.length) continue;
    const snapshotSha256=createHash('sha256').update(html).digest('hex');
    pages.push({sourceUrl,capturedAt,snapshotSha256,sourceRecordId:'capture_'+hash([sourceUrl,capturedAt,snapshotSha256]),statements});
  }
  need(identity.bound(observed),'intake_identity');
  const own=identity.speaker({name,location});
  const substantive=admission.substantiveEvidence(evidence,{name,location});
  const segments=scope.eligibleSubsegments?.length ? scope.eligibleSubsegments : [scope.segment];
  const facility=require('../utils/anchorFacilityResearch');
  const website='https://'+domain+'/';
  const fits=substantive.filter(x=>classifyStatement(x.statement,own).current).map(({statement:description})=>{
    const company={name,domain,location,description};
    const fit=facility.evaluateFacilityResearch({...company,website},{missionCities:scope.cities,missionSegments:segments});
    return fit.admitted ? {...company,vertical:fit.vertical} : null;
  }).filter(Boolean);
  need(fits.length && fits.every(x=>x.vertical===fits[0].vertical),'premises');
  const packet={tenantId:'10',previousAuthority,company:fits[0],pages,contact:null};
  validatePacket(packet,now);
  return packet;
}

async function replay({company,pages,contact}, policyIntake = false, beforeRead) {
  // A replay is a sequence of independent reads. The scheduler supplies
  // a fresh fenced transaction per page, including any contact source.
  const read=async page=>{
    if(beforeRead) await beforeRead();
    return review.replayPage(page,company.domain);
  };
  const captures=[],evidence=[],sources=[],originals=[];
  for(const page of pages) {
    const html=await read(page);
    captures.push(html);
    const scoped=identity.qualificationPage(html,company);
    originals.push(scoped);
  }
  need(identity.bound(originals.map(x=>x.association)) && originals.some(x=>includes(x.body,company.description)),'intake_identity');
  for(const [index,page] of pages.entries()) {
    const {statements,...meta}=page;
    const {body,association}=originals[index];
    const {facts,quotes}=identity.statements(originals[index],page.sourceUrl,company.domain);
    for(const statement of statements) {
      need(statement===association.quote || includes(body,statement),'provenance');
      const fact=facts.find(x=>x.statement===statement);
      const isIdentity=statement===association.quote;
      need(fact || isIdentity || quotes.some(x=>x.quote===statement),'provenance');
      evidence.push({source:'company_website',source_url:page.sourceUrl,sourceRecordId:page.sourceRecordId,
        observed_at:page.capturedAt,statement,kind:fact?.kind||(isIdentity?'identity_observation':'website_observation')});
    }
    sources.push({...meta,sourceSystem:'company_website',statements:statements.map(statementHash)});
  }
  const own=identity.speaker(company);
  const substantive=admission.substantiveEvidence(evidence,company);
  if(policyIntake) need(substantive.some(x=>x.statement===company.description && classifyStatement(x.statement,own).current),'intake_identity');
  const prefix=policyIntake ? require('../utils/scoutEnrichmentEligibility').POLICY_INTAKE_PREFIX
    : 'Operator-reviewed ordinary Scout intake.';
  let notes=B.mergeBusinessEvidenceIntoNotes(prefix,evidence).notes;
  if(contact) {
    const {doc,content}=visible(await read(contact));
    // A rendered address or an explicit mail link must share one unambiguous
    // directory card with the printed name and role. Never derive an address.
    const emailPattern=/[a-z0-9._%+'-]+@[a-z0-9.-]+[.][a-z]{2,}/gi;
    const anchors=DomUtils.findAll(n=>n.name==='a' && /^mailto:/i.test(n.attribs.href),doc.children);
    const starts=DomUtils.findAll(n=>n.children?.some(child=>child.type==='text' &&
      child.data.toLowerCase().includes(contact.email)),doc.children);
    starts.push(...anchors.filter(link=>link.attribs.href.toLowerCase()==='mailto:'+contact.email));
    need(starts.some(start=>{
      for(let n=start;n && n!==doc;n=n.parent) {
        const card=content(n).replace(/\s+/g,' ').trim();
        if(card.length>500) break;
        if(!includes(card,contact.name) || !includes(card,contact.title)) continue;
        const links=DomUtils.findAll(a=>a.name==='a' && /^mailto:/i.test(a.attribs.href),n.children);
        if(n.name==='a' && /^mailto:/i.test(n.attribs.href)) links.push(n);
        const emails=new Set([...(card.toLowerCase().match(emailPattern)||[]),
          ...links.map(x=>x.attribs.href.slice(7).toLowerCase())]);
        if(emails.size===1 && emails.has(contact.email)) return true;
      }
      return false;
    }),'contact_provenance');
    notes=B.appendPendingContactResolution(notes,{contact:contact.name,email:contact.email,
      source:['website_email'],sourceUrl:contact.sourceUrl});
  }
  return {notes,captures,sources};
}

async function checkHistory(db,ctx,company,contact,unfinished=null) {
  const {name,location,website}=company;
  const domain=host(company.domain);
  need(domain,'intake_identity');
  const own=await classifyInventoryOwnership(ctx.store,{company:name,domain,website,location,email:contact?.email},
    {clientId:10,policy:ctx.program.policy});
  if(own.kind!==OWNERSHIP_KINDS.CLEAR) {
    const error=require('./scoutBoundedAcquisitionBudget').error('scout_queue_ownership');
    error.history={blockedBy:['ownership'],ownershipKind:own.kind,ownershipReason:own.reason || null};
    throw error;
  }
  if(unfinished) return require('./scoutUnfinishedIntake').check(db,ctx,company,unfinished);
  const key=nameKey(name);
  const {rows}=await db.query(
    "SELECT company,domain,website_url,location FROM scout_unenriched WHERE client_id=10 " +
    "UNION ALL SELECT company,domain,website_url,location FROM scout_research_candidates WHERE tenant_id='10' " +
    "UNION ALL SELECT coalesce(raw_candidate->>'name',raw_candidate->>'company',raw_candidate->>'companyName',raw_candidate#>>'{displayName,text}'),raw_candidate->>'domain'," +
    "coalesce(raw_candidate->>'website',raw_candidate->>'website_url',raw_candidate->>'websiteUri')," +
    "coalesce(raw_candidate->>'location',raw_candidate->>'address',raw_candidate->>'formattedAddress') " +
    "FROM scout_candidate_memberships WHERE tenant_id='10'");
  const sameDomain=v=>{
    const d=host(v);
    return d && (d===domain || d.endsWith('.'+domain) || domain.endsWith('.'+d));
  };
  // This operator-only path has no Place ID or authorized unfinished
  // stage. Apply the common collision check and retain its stricter vetoes.
  const {related}=require('./scoutHistoricalEligibility');
  need(!rows.some(x=>related(company,x) || nameKey(x.company)===key || sameDomain(x.domain) || sameDomain(x.website_url) ||
    (x.location && words(x.location)===words(location))),'intake_history');
  const hit=await db.query("SELECT 1 FROM ("+
    "SELECT record::text AS data FROM acquisition_candidate_decisions WHERE tenant_id='10' UNION ALL "+
    "SELECT raw_candidate::text FROM scout_candidate_memberships WHERE tenant_id='10' UNION ALL "+
    "SELECT concat_ws(' ',organization_key,evidence,provenance) FROM anchor_trigger_event_records WHERE tenant_id='10' UNION ALL "+
    "SELECT payload::text FROM acquisition_mission_outbound_executions WHERE tenant_id='10' UNION ALL "+
    "SELECT payload::text FROM acquisition_outbound_events WHERE tenant_id='10' AND event_type IN ('scout_queue_claim','scout_ordinary_intake')"+
    ") h WHERE strpos(lower(data),$1)>0 OR " +
    "strpos(' '||regexp_replace(lower(data),'[^a-z0-9]+',' ','g')||' ',' '||$2||' ')>0 LIMIT 1",[domain,words(name)]);
  need(!hit.rowCount,'intake_history');
}

async function scope(db,packet,manager,lock) {
  const env=process.env;
  need(manager?.id===actor && manager.role==='manager' && manager.sessionId,'operator');
  need(env.RENDER_SERVICE_ID==='srv-dbtgtp3bc2fs73f5ukr0' &&
    !Object.hasOwn(env,'SCOUT_P0_QUEUE_AUTHORITY') && [undefined,'false'].includes(env.SCOUT_P0_QUEUE_ENABLED) &&
    Object.entries(P.controls).every(([k,v])=>env[k]===v) && !/^(1|true|on|yes)$/i.test((env.EMMETT_AUTOSEND_ENABLED||'').trim()) &&
    /^[a-f0-9]{40}$/.test(env.RENDER_GIT_COMMIT),'controls');
  if(lock) {
    await db.query('SELECT pg_advisory_xact_lock(hashtextextended($1,0))',[W.lock]);
    await db.query("SELECT pg_advisory_xact_lock(hashtextextended('anchor-email-recovery:10',0))");
    await db.query("SELECT id FROM users WHERE id=$1 AND client_id=10 FOR SHARE",[actor]);
    await db.query("SELECT id FROM acquisition_outbound_programs WHERE tenant_id='10' AND mode IN ('shadow','paused') FOR UPDATE");
    await db.query("SELECT id FROM acquisition_missions WHERE tenant_id='10' AND id IN (SELECT source_mission_id FROM acquisition_outbound_programs WHERE tenant_id='10' AND mode IN ('shadow','paused')) FOR SHARE");
  }
  await admission.operator(db,actor,'manager');
  await require('./emmettExactCanary').containment(db);
  const {rows:[{instant}]}=await db.query('SELECT t AS instant FROM clock_timestamp() t');
  validatePacket(packet,instant);
  const ctx=await P.binding(db,packet.previousAuthority);
  need(ctx.predecessorCycle && ctx.mission.ok && ctx.mission.targetingHash===targetingHash &&
    ctx.source.payload.scoutQueueOnly && ctx.source.payload.outboundEligible===false,'mission');
  const closed=await W.closeProof(db,ctx.program,packet.previousAuthority);
  need(+instant>=Date.parse(closed.closedAt || closed.expiresAt),'window_overlap');
  const company={...packet.company,website:'https://'+packet.company.domain+'/'};
  const facility=require('../utils/anchorFacilityResearch').evaluateFacilityResearch(company,{
    missionCities:ctx.scope.cities,missionSegments:ctx.scope.eligibleSubsegments.length?
      ctx.scope.eligibleSubsegments:[ctx.scope.segment]});
  need(facility.admitted && facility.vertical===company.vertical &&
    ctx.verticals.includes(company.vertical),'premises');
  if(lock) {
    await require('./scoutDiscoveryProtection').lock(db);
    for (const key of ['10:domain:'+host(company.domain),'10:name:'+company.name.toLowerCase()].sort())
      await db.query('SELECT pg_advisory_xact_lock(261023,hashtext($1))',[key]);
  }
  await checkHistory(db,ctx,company,packet.contact);
  const plan={...ctx.keys,targetingHash,release:env.RENDER_GIT_COMMIT,previous:closed.digest,
    operator:actor,operation:purpose,packetHash:hash(packet)};
  return {plan:{...plan,planHash:hash(plan)},ctx,company,instant};
}

async function processIntake(pool,input,approval,manager,write) {
  const packet=structuredClone(input);
  const initial=await transaction(pool,async db=>{
    await db.query('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY');
    return (await scope(db,packet,manager,false)).plan;
  });
  if(!approval) return {...initial,packet,applied:false};
  need(exact(approval,'planHash') && approval.planHash===initial.planHash &&
    await fresh.consume(pool,{sessionId:manager.sessionId,userId:actor,purpose,planHash:initial.planHash}),'confirmation');
  // No network in the write transaction. A spent confirmation cannot be
  // replayed after a failed fetch, a lost response or a process restart.
  const verified=await replay(packet);
  return transaction(pool,async db=>{
    const {plan,ctx,company,instant}=await scope(db,packet,manager,true);
    need(plan.planHash===initial.planHash,'changed');
    const result=await write(db,ctx,company,verified);
    need(result.inserted===1 && verified.queueId,'intake_write');
    const row=(await P.candidates(db,ctx,verified.queueId))[0]?.row;
    need(row && row.company===company.name && row.vertical===company.vertical &&
      row.domain===company.domain && row.notes===verified.notes,'intake_identity');
    const spec={key:P.subjectKey(row.id),queueHash:hash(row),classification:row.vertical,
      verifiedAt:instant.toISOString(),pages:verified.sources};
    review.validateSpec(row,spec,instant);
    const {area}=P.preliminary(row,ctx);
    need(!require('./maxOutboundControlLoop').missionCandidateReason({...row,company_name:row.company,
      company_location:row.location,service_area_match:area},ctx.scope,'10'),'admission');
    const {evidence}=admission.materialize(row,{...spec,tenantId:'10'},verified.captures);
    const retained=B.readPendingContactResolution(row.notes);
    need((retained?.email||null)===(packet.contact?.email||null),'contact');
    await P.assertCleanIdentity(db,ctx,row,retained);
    const {facilityBuyerRationaleFromRecord,evaluateTargetingRationale}=require('../utils/targetingRationaleGate');
    const {rationale}=facilityBuyerRationaleFromRecord({evidence});
    const decision=require('./acquisitionFacilityBuyerQualification').evaluateFacilityBuyerCandidate({
      candidateId:row.id,name:row.company,location:row.location,vertical:row.vertical,targetingAlignment:{facilityBuyer:true},rationale,evidence});
    need(decision.eligible && evaluateTargetingRationale(decision,row).allowed,'qualification');
    const receipt={...plan,queueId:row.id,company:company.name,domain:row.domain,review:spec,
      retained:!!retained,contactProof:packet.contact?{
        sourceUrl:packet.contact.sourceUrl,sourceRecordId:packet.contact.sourceRecordId,
        snapshotSha256:packet.contact.snapshotSha256,capturedAt:packet.contact.capturedAt,
        identityHash:hash(packet.contact)}:null};
    await ctx.store.event(event,plan.planHash,receipt);
    await requireReceipt(db,ctx,row,spec,plan.previous);
    return {applied:true,review:spec,planHash:plan.planHash,admitted:false,executionAuthorized:false};
  });
}

// Older ordinary rows have neither the intake marker nor this event.
// A fresh manifest must not relabel a reviewed identity or swap a capture.
async function requireReceipt(db,ctx,row,item,previous,originalIntakeRelease=null) {
  const {rows}=await db.query(`SELECT id,program_id,payload FROM acquisition_outbound_events
    WHERE tenant_id='10' AND event_type=$1 AND payload->>'queueId'=$2`,[event,row.id]);
  const marked=row.notes?.startsWith('Operator-reviewed ordinary Scout intake.');
  if(!marked && !rows.length)return;
  need(marked && rows.length===1,'intake_receipt');
  const {id,program_id,payload}=rows[0];
  const {planHash,queueId,company,domain,review:spec,retained,contactProof,...plan}=payload;
  need(id===require('../packages/acquisition-mission/DailyOutboundPolicy').hash([event,planHash]) &&
    program_id===ctx.program.id && Object.entries(ctx.keys).every(([k,v])=>plan[k]===v) &&
    plan.operator===actor && plan.operation===purpose && plan.previous===previous &&
    plan.targetingHash===targetingHash &&
    (plan.release===process.env.RENDER_GIT_COMMIT ||
      (ctx.program.mode==='paused' && hex(previous) && /^[a-f0-9]{40}$/.test(originalIntakeRelease||'') &&
        plan.release===originalIntakeRelease)) &&
    planHash===hash(plan) && queueId===row.id && company===row.company && domain===row.domain &&
    retained===!!B.readPendingContactResolution(row.notes) && retained===!!contactProof &&
    spec && hash(spec)===hash(item),'intake_receipt');
}

module.exports={processIntake,requireReceipt,prepareDiscoveredPacket,replay,checkHistory,visible};
