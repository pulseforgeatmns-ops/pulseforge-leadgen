'use strict';

// These references are vetoes. Neither a digest nor a queue reference
// establishes ownership of a candidate ticket or permission to retry it.
const {candidateKey}=require('./scoutCandidateTickets');
const {hash}=require('./scoutBoundedAcquisitionBudget');
const digest=/^[a-f0-9]{64}$/;
const object=x=>x && typeof x==='object' && !Array.isArray(x);

function unconfirmed() {
  return Object.assign(Error('Pending Scout review could not be confirmed'),{code:'scout_operator_review_unconfirmed'});
}

// Read only documented fields on the observation and its candidate/company.
// Do not recursively scan provider payloads. Old receipts retain their literal
// keys. New writes also have to prove that all supplied forms agree.
function collect(sources,strict) {
  const refs=new Set(),tickets=new Set(),places=new Set(),ids=new Set();
  const add=(value,set,format)=>{
    if(value==null) return;
    const valid=typeof value==='string' && value.trim() && value===value.trim();
    if(strict && !(valid && (!format || format.test(value))) &&
       !(set===refs && !format && Number.isSafeInteger(value))) throw unconfirmed();
    if(typeof value==='string' || typeof value==='number') set.add(String(value));
  };
  for(const raw of sources) {
    if(!object(raw)) {
      if(strict) throw unconfirmed();
      continue;
    }
    if(strict && raw.candidate!=null && !object(raw.candidate)) throw unconfirmed();
    for(const part of [raw,raw.candidate,raw.company].filter(object)) {
      if(strict && part.identity!=null && !object(part.identity)) throw unconfirmed();
      const receipt=part.identity || {};
      for(const ticket of [part.candidateKey,part.reviewTicketKey,receipt.candidateKey]) add(ticket,tickets,digest);
      for(const id of [part.placeId,part.place_id]) add(id,ids);
      add(receipt.place,places,digest);
      add(receipt.business,refs,digest);
      const triple=[receipt.name,receipt.domain,receipt.premises];
      if(triple.every(Boolean)) {
        if(strict && !triple.every(v=>typeof v==='string' && digest.test(v))) throw unconfirmed();
        refs.add(JSON.stringify(triple));
      } else if(strict && receipt.premises!=null) throw unconfirmed();
      for(const id of [part.candidateId,part.candidate_id,part.queueId,part.slot]) add(id,refs);
    }
    // Exclusions already carried by an earlier observation stay opaque.
    // Never promote them to a primary ticket, even for a matching digest.
    if(strict && raw.reviewReferences!=null && !Array.isArray(raw.reviewReferences)) throw unconfirmed();
    if(Array.isArray(raw.reviewReferences)) for(const ref of raw.reviewReferences) {
      if(strict && (typeof ref!=='string' || !ref || ref.trim()!==ref)) throw unconfirmed();
      if(typeof ref==='string' && ref) refs.add(ref);
    }
    if(strict) {
      add(raw._scoutWorkMeta?.candidateKey,tickets,digest);
      add(raw._operatorReviewCandidateKey,tickets,digest);
    }
  }
  for(const id of ids) {
    if(!id) continue;
    places.add(hash(id));
    // A raw ID can be verified against a ticket. An opaque Place digest
    // cannot be inverted or reinterpreted as that ticket's candidate key.
    if(strict) tickets.add(candidateKey({placeId:id}));
  }
  if(strict && (places.size>1 || tickets.size>1 || ids.size>1)) throw unconfirmed();
  return {tickets,places,refs};
}

function references(raw) {
  const {tickets,places,refs}=collect([raw],false);
  return [...tickets,...places,...refs];
}

function reviewIdentity(tenant,...sources) {
  for(const raw of sources) {
    if(!object(raw)) throw unconfirmed();
    for(const item of [raw,raw.candidate,raw.company].filter(object)) {
      for(const part of [item,item.identity].filter(object)) {
        if([part.tenantId,part.client_id,part.tenant_id].some(v=>v!=null && String(v)!==String(tenant))) throw unconfirmed();
      }
    }
  }
  const {tickets,places,refs}=collect(sources,true);
  const [key]=tickets,[place]=places;
  return {candidateKey:key || null,...(place ? {identity:{place}} : {}),
    ...(refs.size ? {reviewReferences:[...refs]} : {})};
}

function placeReference(raw) {
  const {places}=collect([raw],false);
  if(places.size>1) throw unconfirmed();
  return [...places][0];
}

module.exports={references,reviewIdentity,placeReference,unconfirmed};
