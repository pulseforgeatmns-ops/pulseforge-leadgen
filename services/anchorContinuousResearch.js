'use strict';
// General research and official directory extraction. No providers, CRM writes,
// or sending inside the qualification and identity functions.
const {createHash}=require('node:crypto');
const {hash}=require('../packages/acquisition-mission/DailyOutboundPolicy');
const net=require('./anchorSearchHttp');
const role=require('./anchorBuyerRole');
const contactPolicy=require('./anchorContactPolicy');
const TOWNS=Object.freeze(['Manchester','Bedford','Londonderry','Hooksett','Auburn','Goffstown','Nashua','Merrimack']);
const routes=Object.freeze({professional_office:'commercial_office',executive_office:'commercial_office',cpa:'cpa',
  medical:'medical',dental:'dental',early_learning:'school',daycare:'school',childcare:'school',
  str_manager:'property_manager',multi_site:'commercial_office'});
const scopes=['restaurant','school','campus','dealership','warehouse','manufacturer','property_manager','law_firm','commercial_office','cpa','medical','dental'];
const normalized=v=>String(v||'').trim().toLowerCase().replace(/[^a-z0-9]+/g,' ').trim();
const canonical=v=>String(v||'').trim().toLowerCase().replace(/^www\./,'');
const stableCandidate=row=>hash(['anchor_continuous_candidate','10',canonical(row.domain),normalized(row.company),normalized(row.location)]);
function cityOf(location){return TOWNS.find(t=>new RegExp('(?:^|,\\s*)'+t+',?\\s+(?:NH|New Hampshire)\\b','i').test(location));}
function rowFor(row,domain){
  if(!row?.id||Number(row.client_id)!==10||!cityOf(row.location)||!scopes.includes(routes[row.vertical]||row.vertical)||
    !/^[a-z0-9.-]+\.[a-z]{2,}$/.test(domain)||typeof row.company!=='string'||row.company.length>120)return null;
  return {id:row.id,client_id:10,company:row.company,location:row.location,vertical:row.vertical,domain,website_url:row.website_url||'https://'+domain+'/'};
}
function pageProof(page){
  return {sourceUrl:page.sourceUrl,capturedAt:page.capturedAt,digest:createHash('sha256').update(page.html).digest('hex')};
}
function pageText(page){
  return require('./scoutIntakeIdentity').visible(page.html).body;
}
function officialLinks(page,domain){
  const {doc,content}=require('./scoutIntakeIdentity').visible(page.html);
  const {DomUtils}=require('htmlparser2');
  const found=[];
  for(const a of DomUtils.findAll(n=>n.name==='a'&&n.attribs?.href,doc.children)){
    const label=content(a).trim();
    let url;try{url=new URL(a.attribs.href,page.sourceUrl);}catch{continue;}
    if(url.protocol!=='https:'||canonical(url.hostname)!==canonical(domain)||url.username||url.password||url.port||url.search||url.hash||
      !/^\/[a-zA-Z0-9._~/-]*$/.test(url.pathname)||/\/(?:logout|delete|unsubscribe|admin|login|cart|checkout)(?:\/|$)/i.test(url.pathname))continue;
    if(/\b(?:staff|team|directory|facilities|operations|leadership|management|about|contact|location|hours|procurement|purchasing)\b/i.test(label+' '+url.pathname))
      found.push({url:url.href,rank:/\b(?:staff|directory|team|facilities|management|leadership)\b/i.test(label+' '+url.pathname)?0:1});
  }
  return [...new Set(found.sort((a,b)=>a.rank-b.rank).map(x=>x.url))];
}
const namePattern=/^[\p{L}][\p{L}'’.-]{0,49} [\p{L}][\p{L}'’.-]{0,49}$/u;
const shared=/^(?:info|sales|hello|director|facilities|office|admin|team|manager|service|contact|operations|hr|staff|general|help|support|reception|billing|admissions|jobs|events|mail|enquiries|marketing|noreply)(?:[._-]|$)/i;
function official(row,page){
  try{
    const url=new URL(page.sourceUrl);
    return url.protocol==='https:'&&!url.username&&!url.password&&!url.port&&canonical(url.hostname)===row.domain;
  }catch{return false;}
}
function boundContact(r,k){
  const c=r?.contact,e=c?.evidence;
  if(!e||!k?.email||!k.evidence||!r.row||stableCandidate(r.row)!==r.candidate||
    !official(r.row,e)||hash(k.evidence)!==hash(e)||e.name!==c.person||e.title!==c.title||
    e.company!==r.row.company||e.location!==cityOf(r.row.location)+', NH'||c.person!==k.person||c.title!==k.title||
    !/^[a-f0-9]{64}$/.test(e.sourceDigest)||!r.pages?.some(p=>p.sourceUrl===e.sourceUrl&&
      p.capturedAt===e.observedAt&&p.digest===e.sourceDigest))return false;
  return k.source==='official_directory'?c.email===k.email&&e.email===k.email:
    k.source==='provider_chain'&&!c.email&&!e.email&&!!k.runId;
}
function directoryContacts(row,pages){
  const domain=row.domain,employer=contactPolicy.employerFor(domain),city=cityOf(row.location);
  const people=[];
  for(const page of pages){
    if(!official(row,page))continue;
    const {doc,content,body}=require('./scoutIntakeIdentity').visible(page.html);
    const {DomUtils}=require('htmlparser2');
    if(!normalized(body).includes(normalized(row.company))||
      !new RegExp('\\b'+city+',?\\s+(?:NH|New Hampshire)\\b','i').test(body))continue;
    // Branch-local role evidence cannot come from an unrelated campus.
    const locations=[...body.matchAll(/\b([A-Za-z]+(?: [A-Za-z]+)?)\s*,?\s+(?:NH|New Hampshire)\s+03\d{3}\b/g)];
    if(locations.some(m=>TOWNS.some(t=>m[1].toLowerCase().endsWith(t.toLowerCase())&&t!==city)))continue;
    // A small visible card or table row, not proximity across an entire
    // directory. Require exact standalone name/title nodes and explicit mail.
    for(const node of DomUtils.findAll(n=>['tr','article','li','div','section'].includes(n.name),doc.children)){
      const t=content(node).replace(/\s+/g,' ').trim();
      if(t.length>350||!t||/\b(?:former|retired|previous|vacant|interim|acting)\b/i.test(t))continue;
      const leaves=DomUtils.findAll(n=>['td','th','p','span','h2','h3','h4','strong','a'].includes(n.name),[node])
        .map(n=>content(n).replace(/\s+/g,' ').trim()).filter(Boolean);
      const names=[...new Set(leaves.filter(v=>namePattern.test(v)&&!role.classify(v).score&&!/\b(?:manager|director|school|office|contact|operations|facilities|staff|team)\b/i.test(v)))];
      const titles=[...new Set(leaves.filter(v=>v.length<=100&&role.classify(v).score>0&&/^[\p{L} /&.,’'()-]+$/u.test(v)))];
      const emails=[...new Set([...t.matchAll(/[A-Z0-9._%+-]+@[A-Z0-9.-]+\.[A-Z]{2,}/ig)].map(m=>m[0].toLowerCase()))];
      // Some directories publish a name and role but no mailbox; the free
      // Monid endpoint may resolve this exact identity later.
      if(names.length!==1||titles.length!==1||emails.length>1)continue;
      const person={name:names[0],title:titles[0]},mail=emails[0]||null;
      if(mail&&(mail.split('@')[1]!==employer||shared.test(mail)||!contactPolicy.address({employer,domain,company:row.company},person,{email:mail,verified:false})))continue;
      people.push({...person,email:mail,sourceUrl:page.sourceUrl,statement:t,observedAt:page.capturedAt,sourceDigest:pageProof(page).digest,
        company:row.company,location:city+', NH'});
    }
  }
  const byIdentity=new Map();
  for(const p of people){
    const key=normalized(p.name)+'|'+normalized(p.title);
    const old=byIdentity.get(key);
    if(old?.email&&p.email&&old.email!==p.email)return {reason:'conflicting_identities'};
    if(!old||(!old.email&&p.email))byIdentity.set(key,p);
  }
  const candidates=[...byIdentity.values()],a=role.evaluate({domain,city,company:row.company},candidates);
  if(!a.person)return {reason:a.conflict?'conflicting_identities':'official_decision_maker_missing'};
  const x=candidates.find(p=>p.name===a.person.name&&p.title===a.person.title);
  return {person:x.name,title:x.title,email:x.email,evidence:{...x},reason:x.email?null:'direct_address_missing'};
}
function qualify(row,pages,now){
  pages=pages.filter(page=>official(row,page));
  const category=routes[row.vertical]||row.vertical;
  const result=require('./anchorCommercialQualification').fromPages({...row,vertical:category},row.domain,pages,now);
  const proofs=pages.map(pageProof);
  if(result.business!=='qualified')return {...result,pages:proofs};
  const contact=directoryContacts(row,pages);
  // Capture only the actual visible evidence excerpts needed for proof.
  const signal=String(result.reason).split(' and ').at(-1);
  const facts=pages.filter(p=>result.sources.includes(p.sourceUrl)).flatMap(p=>{
    const t=pageText(p),location=row.location.split(',')[0],index=t.toLowerCase().indexOf(location.toLowerCase());
    const text=index>=0?t.slice(Math.max(0,index-160),index+location.length+160):t.slice(0,320);
    const {doc,content}=require('./scoutIntakeIdentity').visible(p.html);
    const {DomUtils}=require('htmlparser2');
    // Preserve distinct visible address and hours blocks without concatenating
    // unrelated staff or footer text into the statement.
    const blocks=DomUtils.findAll(n=>['p','address','tr'].includes(n.name),doc.children)
      .map(n=>content(n).replace(/\s+/g,' ').trim()).filter(v=>v.length>=8&&v.length<=350&&
        (v.toLowerCase().includes(location.toLowerCase())||v.toLowerCase().includes(row.company.toLowerCase())||
         /\b(?:Monday|Tuesday|Wednesday|Thursday|Friday|Saturday|Sunday)\b/i.test(v))).slice(0,12);
    const excerpts=[text,...blocks];
    for(const term of [row.company,signal]){const at=t.toLowerCase().indexOf(term.toLowerCase());if(at>=0)excerpts.push(t.slice(Math.max(0,at-100),at+term.length+100));}
    return [...new Set(excerpts)].map(statement=>({statement:statement.trim(),sourceUrl:p.sourceUrl,observedAt:p.capturedAt}));
  }).filter(x=>x.statement.trim());
  return {...result,scope:row.vertical==='restaurant'?'front of house only':row.vertical,contact,pages:proofs,facts};
}
async function research(row,check,hints=[]){
  const web=require('./scoutCommercialEvidenceCollection'),pages=[],seen=new Set();
  const root='https://'+row.domain+'/',todo=[root,...hints];
  if(row.website_url&&official(row,{sourceUrl:row.website_url})&&!todo.includes(row.website_url))todo.push(row.website_url);
  const failures=[];
  while(todo.length&&seen.size<12&&pages.length<6){
    await check();
    const url=todo.shift();
    if(seen.has(url))continue;seen.add(url);
    try{
      const page=await net.capture(web,url,row.domain,check);
      if(pages.some(p=>p.sourceUrl===page.sourceUrl))continue;
      pages.push(page);
      for(const link of officialLinks(page,row.domain))if(!seen.has(link)&&!todo.includes(link))todo.push(link);
    }catch(e){await check();failures.push({url,reason:net.failure(e)});}
  }
  return {...qualify(row,pages,Date.now()),failures};
}
// Discovery results are only a URL/branch hint. A new record requires a
// named facility with a full NH address in the selected official site's
// visible content and an independent branch qualification.
function discoveredRows(page,expectedTown,expectedVertical){
  const {parseDocument,DomUtils}=require('htmlparser2'),body=pageText(page),domain=canonical(new URL(page.sourceUrl).hostname);
  const doc=parseDocument(page.html),out=[];
  const types={Restaurant:'restaurant',CafeOrCoffeeShop:'restaurant',School:'school',Preschool:'early_learning',
    HighSchool:'school',MiddleSchool:'school',CollegeOrUniversity:'campus',AutoDealer:'dealership',LegalService:'law_firm',
    Dentist:'dental',MedicalClinic:'medical',Physician:'medical',AccountingService:'cpa'};
  for(const script of DomUtils.findAll(n=>n.name==='script'&&n.attribs?.type==='application/ld+json',doc.children).slice(0,20)){
    let data;try{const raw=DomUtils.textContent(script);if(raw.length>200000)continue;data=JSON.parse(raw);}catch{continue;}
    const entities=[data?.['@graph']??data].flat().slice(0,100);
    for(const e of entities){
      const a=e?.address,vertical=types[e?.['@type']];
      const generic=['Organization','LocalBusiness','ProfessionalService','Corporation'].includes(e?.['@type']);
      if(!a||(!generic&&vertical!==expectedVertical)||a.addressLocality!==expectedTown||!['NH','New Hampshire'].includes(a.addressRegion)||
        !/^03\d{3}(?:-\d{4})?$/.test(a.postalCode)||typeof e.name!=='string'||typeof a.streetAddress!=='string'||
        !normalized(body).includes(normalized(e.name))||!normalized(body).includes(normalized(a.streetAddress)))continue;
      const row={id:hash([domain,e.name,a.streetAddress,expectedTown]),client_id:10,company:e.name,location:a.streetAddress+', '+expectedTown+', NH '+a.postalCode,vertical:expectedVertical,domain,website_url:page.sourceUrl};
      if(rowFor(row,domain))out.push(row);
    }
  }
  // Many genuine local operators do not publish LocalBusiness JSON-LD.
  // Accept a single explicitly visible address and branded heading/title as a
  // discovery hint, then require the same independent operating fit checks.
  if(!out.length){
    const addressPattern=new RegExp('\\b(\\d+[A-Za-z]? (?:[A-Za-z0-9.\\-]+ ){1,6}(?:Street|St\\.?|Road|Rd\\.?|Avenue|Ave\\.?|Drive|Dr\\.?|Lane|Ln\\.?|Boulevard|Blvd\\.?|Court|Ct\\.?|Way|Highway|Hwy\\.?)(?: (?:Suite|Ste\\.?|Unit) [A-Za-z0-9-]+)?),?\\s+'+expectedTown+',?\\s+(?:NH|New Hampshire)\\s+(03\\d{3}(?:-\\d{4})?)\\b','gi');
    const matches=[...body.matchAll(addressPattern)],addresses=[...new Set(matches.map(m=>normalized(m[1]+' '+m[2])))];
    if(addresses.length===1){
      const heading=DomUtils.findAll(n=>n.name==='h1'||n.name==='title',doc.children)
        .map(n=>DomUtils.textContent(n).trim().split(/\s+[|–—-]\s+/)[0].trim()).filter(n=>n.length>=4&&n.length<=100);
      const branded=heading.find(n=>!/^\b(?:home|welcome|contact|about|services|locations|our team)\b/i.test(n)&&
        normalized(body).includes(normalized(n))&&normalized(n).split(' ').some(t=>t.length>=4&&domain.replace(/[^a-z0-9]/g,'').includes(t)));
      if(branded){
        const [_,street,zip]=matches[0],row={id:hash([domain,branded,street,expectedTown]),client_id:10,company:branded,
          location:street+', '+expectedTown+', NH '+zip,vertical:expectedVertical,domain,website_url:page.sourceUrl};
        const check=qualify(row,[page],Date.now());
        if(rowFor(row,domain)&&check.business==='qualified')out.push(row);
      }
    }
  }
  return [...new Map(out.map(r=>[stableCandidate(r),r])).values()];
}
module.exports={boundContact,pageProof,rowFor,stableCandidate,cityOf,officialLinks,directoryContacts,qualify,research,discoveredRows,scopes,TOWNS,routes};
