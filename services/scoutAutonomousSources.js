'use strict';

const {classifyCompanyUrl,resolveOfficialEnrichmentDomain}=require('../utils/canonicalEmailEligibility');
const {withinSource}=require('./scoutCommercialSourceProvenance');

const intake=require('./scoutQueueIntake');
const intakeIdentity=require('./scoutIntakeIdentity');
const {requireGate}=require('./scoutQueueRecoveryPolicy');
const {read,details}=require('./scoutSourceFailure');
const {error}=require('./scoutBoundedAcquisitionBudget');
const web=require('./scoutCommercialEvidenceCollection');

// A redirect supplies routing only. No part of its body becomes evidence.
function destination(source,location,domain) {
  // Parse a single unambiguous absolute HTTPS URL or local path. Reject
  // network-path references, encoded delimiters, credentials, query and fragment
  // markers (including empty ones) before the URL parser can normalize them.
  if(typeof location!=='string' || !location || location.length>512 ||
    !/^(?:https:\/\/[a-z0-9.-]+(?::443)?(?=\/|$))?[a-z0-9._~/-]*$/i.test(location) ||
    location.startsWith('//') || /(?:^|\/)\.{1,2}(?:\/|$)/.test(location)) return null;
  let target;
  try {
    target=web.validatedUrl(new URL(location,source).href,domain);
  } catch {return null}
  if(target.href===source.href || target.href.length>512 || target.search ||
    target.pathname.startsWith('//') || /\/(?:logout|delete|unsubscribe|admin|login|cart|checkout)(?:\/|$)/i.test(target.pathname) ||
    !withinSource(target.href,{sourceUrl:source.href})) return null;
  for(const url of [source,target]) {
    if(classifyCompanyUrl(url.href)!=='official' || resolveOfficialEnrichmentDomain({website:url.href})!==domain) return null;
  }
  return target;
}

const sourceLimits=Object.freeze({timeoutMs:8000,responseBytes:256*1024});
const maxSourceReads=4;

async function capture(candidate,scope,beforeRead,previousAuthority) {
  const url=web.validatedUrl(candidate.website,candidate.domain);
  requireGate(!url.search,'autonomous_candidate_url');
  const urls=[url.href], visited=new Set(), originals=[];
  const root=new URL('/',url).href;
  let redirect=null;
  for(const href of urls){
    if(visited.size===maxSourceReads) break;
    if(visited.has(href)) continue;
    visited.add(href);
    let {now}=await beforeRead();
    let source=new URL(href);
    // One permanent hop per candidate, charged to the existing read limit.
    // The destination gets its own eligibility check, DNS pin and TLS request.
    const allow=!redirect && visited.size<maxSourceReads ? location=>{
      const target=destination(source,location,candidate.domain);
      return target && !visited.has(target.href) ? target : null;
    } : null;
    let response=await read(web,source,sourceLimits,'source_http',allow);
    if(response.status!==200) {
      redirect={source,status:response.status,target:response.target.href};
      source=response.target;
      visited.add(source.href);
      ({now}=await beforeRead());
      response=await read(web,source,sourceLimits);
    }
    originals.push({sourceUrl:source.href,html:response.body,capturedAt:now.toISOString()});
    // Only the final 200 supplies evidence or a base for observed links.
    try {
      intake.prepareDiscoveredPacket({candidate,originals,previousAuthority,scope,now});
      break;
    } catch(error) {
      if(!['scout_queue_intake_identity','scout_queue_insufficient_verified'].includes(error.code)) throw error;
    }
    if(urls.length<maxSourceReads) {
      const {parseDocument,DomUtils}=require('htmlparser2');
      const links=DomUtils.findAll(n=>n.name==='a' && n.attribs?.href,parseDocument(response.body).children);
      for(const link of links) {
        let target;
        try {target=web.validatedUrl(new URL(link.attribs.href,source).href,candidate.domain)} catch {continue}
        const city=intakeIdentity.city(candidate.address);
        const locationPath=/(?:locations?|contact|facilit(?:y|ies))/i.test(target.pathname) ||
          (city && intakeIdentity.words(target.pathname).includes(city));
        if(target.search || visited.has(target.href) || urls.includes(target.href) || !locationPath) continue;
        urls.push(target.href);
        if(urls.length===maxSourceReads) break;
      }
      // A move does not authorize guessing the new host's homepage.
      if(!redirect && urls.length<maxSourceReads && !urls.includes(root)) urls.push(root);
    }
  }
  return {originals,redirect};
}

async function verify({candidate,scope,beforeRead,previousAuthority,vertical}) {
  const {originals,redirect}=await capture(candidate,scope,beforeRead,previousAuthority);
  const packet=intake.prepareDiscoveredPacket({candidate,originals,previousAuthority,scope,
    now:new Date(originals.at(-1).capturedAt)});
  requireGate(packet.company.vertical===vertical,'premises');
  // Confirm the original route, never follow a changed Location. The standard
  // replay then checks the exact final URL and complete snapshot independently.
  if(redirect) {
    await beforeRead();
    const res=await read(web,redirect.source,sourceLimits,'source_replay',
      location=>destination(redirect.source,location,candidate.domain));
    if(res.status!==redirect.status || res.target?.href!==redirect.target) {
      const changed=error('scout_queue_source_changed');
      changed.sourceFailure=details('source_replay',null,res.status);
      throw changed;
    }
  }
  return {packet,verified:await intake.replay(packet,true,beforeRead)};
}

module.exports={verify};
