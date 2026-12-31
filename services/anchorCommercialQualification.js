'use strict';
// Internal research only. Neither a role nor a published email is deliverability proof.
const towns=new Set('manchester bedford londonderry hooksett auburn goffstown nashua merrimack'.split(' '));
const categories=new Set(['restaurant','school','campus','manufacturer','warehouse','dealership','property_manager','commercial_office','law_firm']);
const words=s=>String(s||'').toLowerCase().replace(/[.,]/g,' ').replace(/\s+/g,' ').trim();
const street=s=>words(s).replace(/\b(?:state rte|rte)\b/g,'route').replace(/\b(south|north|east|west)\b/g,x=>x[0])
  .replace(/\b(street|road|court|highway|drive|avenue|suite|way)\b/g,x=>({
    street:'st',road:'rd',court:'ct',highway:'hwy',drive:'dr',avenue:'ave',suite:'ste',way:'wy'
  })[x]);
const roles=new Set(['owner','general manager','facilities maintenance manager','facilities director','president',
  'managing director','founding director','principal','director','maintenance director','property manager','operations manager']);
function assess(row,domain,record,reviewedOn,now,blocked=false){
  const held=reason=>({business:'hold',reason,contact:'hold',outreach:'blocked'});
  if(!row || row.client_id!==10 || !row.id || !record || blocked)return held('scope or inventory hold');
  if(!domain || domain!==record.domain || words(row.company)!==words(record.name))return held('entity changed');
  if(record.hold)return held(record.hold);
  if(!categories.has(row.vertical)||row.vertical!==record.vertical)return held('category review');
  const age=Number(now)-Date.parse(reviewedOn);
  if(!Number.isFinite(age)||age<0||age>30*86400000)return held('refresh sources');
  if(!record.activity?.trim()||!record.urls?.length||!record.urls.some(raw=>{
    try{
      const u=new URL(raw);
      return u.protocol==='https:' && !u.username && !u.password && !u.port &&
        ([domain,'www.'+domain].includes(u.hostname) ||
        (row.vertical==='school' && u.hostname==='new-hampshire.my.site.com' && u.pathname==='/nhccis/NH_childcaresearchaccountdetail'));
    }catch{return false;}
  }))return held('missing operating source');
  const site=/^([^,]+),\s*([a-z ]+),\s*NH\s+(03\d{3})(?:-\d{4})?(?:,\s*USA)?$/i.exec(row.location||'');
  if(!site||!towns.has(words(site[2]))||words(site[2])!==words(record.city)||record.state!=='NH'||
     !/^\d/.test(site[1])||street(site[1])!==street(record.street)||record.zip && site[3]!==record.zip)
    return held('branch or unit mismatch');
  const c=record.contact;
  const relevant=!!c && !c.confirmRole && roles.has(c.role) && /^[\p{L}'-]{2,}(?: [\p{L}'-]{2,})+$/u.test(c.name);
  const next=c?.confirmRole?'confirm current role':!relevant?'research decision maker':!c.email?'find named address':
    c.email.split('@')[1]!==domain?'review alternate email domain':'verify published email';
  return {business:'qualified',scope:row.vertical==='restaurant'?'front of house only':row.vertical,
    contact:next,person:c?.name,role:c?.role,published:relevant?c.email:undefined,
    sources:record.urls,reason:record.activity,outreach:'blocked'};
}
// A branch must independently carry its own name, type, address and
// operating evidence. Never borrow a person, hours or address from siblings.
const types={Restaurant:'restaurant',CafeOrCoffeeShop:'restaurant',School:'school',Preschool:'school',
  MiddleSchool:'school',HighSchool:'school',CollegeOrUniversity:'campus',AutoDealer:'dealership',LegalService:'law_firm'};
function fromBranches(row,domain,branches,now){
  const matches=[];
  for(const {entity:e,sourceUrl,body,capturedAt} of branches){
    if(!e || !Object.hasOwn(types,e['@type']) || words(e.name)!==words(row.company))continue;
    const a=e.address;
    if(!a || Array.isArray(a) || !/^03\d{3}$/.test(a.postalCode) ||
      !['NH','New Hampshire'].includes(a.addressRegion) ||
      (a.addressCountry && !['US','USA','United States'].includes(a.addressCountry)))continue;
    if(/\b(?:permanently closed|temporarily closed|relocated|no longer operating|former location|moving to)\b/i.test(body))
      return {business:'hold',reason:'operating status review',contact:'hold',outreach:'blocked'};
    const visible=' '+street(body)+' ';
    if(!visible.includes(' '+street(e.name)+' ') || !visible.includes(' '+street(a.streetAddress+' '+a.addressLocality+' '+a.addressRegion+' '+a.postalCode)+' '))continue;
    const hours=[e.openingHours].flat().some(h=>typeof h==='string' && /\d\d?:\d\d\s*-\s*\d\d?:\d\d/.test(h)) ||
      [e.openingHoursSpecification].flat().some(h=>h?.dayOfWeek && h.opens && h.closes && h.opens!==h.closes);
    if(!hours || !/\b(?:hours|open|monday|mon)\b/i.test(body))continue;
    const record={name:e.name,vertical:types[e['@type']],domain,street:a.streetAddress,city:a.addressLocality,
      state:'NH',zip:a.postalCode,activity:'official branch and hours',urls:[sourceUrl]};
    const result=assess(row,domain,record,capturedAt,now);
    if(result.business==='qualified')matches.push(result);
  }
  return matches[0]||null;
}
function fromPages(row,domain,pages,now){
  const {visible}=require('./scoutIntakeIdentity');
  const {DomUtils,parseDocument}=require('htmlparser2');
  const branches=[];
  for(const {html,sourceUrl,capturedAt} of pages){
    const {body}=visible(html);
    const scripts=DomUtils.findAll(n=>n.name==='script' && n.attribs.type==='application/ld+json',parseDocument(html).children);
    for(const script of scripts.slice(0,20)){
      const raw=DomUtils.textContent(script);
      if(raw.length>200000)continue;
      let json;
      try{json=JSON.parse(raw);}catch{continue;}
      for(const entity of [json?.['@graph']??json].flat().slice(0,100))
        branches.push({entity,body,sourceUrl,capturedAt});
    }
  }
  return fromBranches(row,domain,branches,now);
}
// A separate worklist for the manager. It cannot supply a send or provider grant.
function worklist(results){
  const rank=['verify published email','review alternate email domain','find named address','confirm current role','research decision maker'];
  const counts=new Map();
  for(const {domain} of results)counts.set(domain,(counts.get(domain)||0)+1);
  return results.filter(({index,domain,qualification:q})=>Number.isInteger(index) && index>=0 && index<30 &&
    counts.get(domain)===1 && q?.business==='qualified' && q.outreach==='blocked' && rank.includes(q.contact))
    .map(({id,domain,qualification:q})=>({id,domain,task:q.contact}))
    .sort((a,b)=>rank.indexOf(a.task)-rank.indexOf(b.task)||a.domain.localeCompare(b.domain));
}
module.exports={assess,fromBranches,fromPages,worklist};
