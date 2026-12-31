'use strict';
// Business fit only. No provider, contact, admission or sending authority.
const towns=new Set('manchester bedford londonderry hooksett auburn goffstown nashua merrimack'.split(' '));
const evidence={
  restaurant:/\b(?:order online|online ordering|order now|dine in|takeout|dinner menu|lunch menu|our menu|kitchen hours|online order|dinner specials|reservations|view menu)\b/,
  school:/\b(?:admissions|enrollment|apply now|camp registration|register a student|school calendar|staff directory|parent handbook|tuition|preschool programs)\b/,
  campus:/\b(?:admissions|apply now|faculty|campus safety|student services|tuition|facilities services)\b/,
  dealership:/\b(?:used cars|used vehicles|view inventory|view all inventory|inventory all cars|our inventory|test drive|cars for sale|vehicle inventory)\b/,
  warehouse:/\b(?:warehousing|distribution services|fulfillment services|logistics services|pallet storage)\b/,
  manufacturer:/\b(?:cnc machining|our capabilities|assembly services|production capabilities)\b/,
  property_manager:/\b(?:property management|managed properties|tenant services|building management)\b/,
  cpa:/\b(?:accounting services|tax preparation|audit services|bookkeeping|certified public accountants)\b/,
  medical:/\b(?:patient appointments|schedule an appointment|patient care|medical services|new patients|primary care)\b/,
  dental:/\b(?:dental services|new patients|dental appointments|family dentistry|dentist|dental care)\b/,
  law_firm:/\b(?:attorneys|practice areas|our lawyers)\b/,
  commercial_office:/\b(?:office leasing|onsite management|tenant services|available suites|office hours|visit our office|in person appointments|in office consultations|professional services)\b/
};
const clean=s=>String(s||'').toLowerCase().replace(/[’']/g,'').replace(/&/g,' and ')
  .replace(/[^a-z0-9]+/g,' ').trim();
const name=s=>clean(s).replace(/ (?:inc|llc|corporation|incorporated|pc)$/,'');
function identifies(row,title,body,domain,town){
  const full=name(row.company);
  const found=k=>contains(name(title),k)||contains(body,k);
  if(found(full))return true;
  // Campus acronym must be the actual university domain and include its city.
  const campus=/^(.+) at (.+)$/.exec(full);
  if(row.vertical==='campus' && campus && campus[2]===town){
    const acronym=campus[1].split(' ').filter(x=>!['of','the','and'].includes(x)).map(x=>x[0]).join('');
    if(acronym.length>=3 && domain===town+'.'+acronym+'.edu' && found(acronym+' '+town))return true;
  }
  if(row.vertical==='school' && /\b(?:jr|sr) (?:middle|high) school$/.test(full)){
    const short=full.split(' ').slice(-4).filter(x=>!['jr','sr'].includes(x)).join(' ');
    if(domain.split('.')[0]===short.split(' ')[0] && contains(name(title),short))return true;
  }
  if(row.vertical==='dealership' && full.endsWith(' auto sales') &&
     full.replaceAll(' ','')===domain.split('.')[0] && found(full.slice(0,-6)) && /\b(?:used cars|car dealer|inventory)\b/.test(body))return true;
  return false;
}
const norm=s=>clean(String(s).replace(/#\s*(?=\d)/g,' ste ')).replace(/\bnew hampshire\b/g,'nh').replace(/\bnh nh\b/g,'nh')
  .replace(/\b(?:state rte|rte|state route)\b/g,'route')
  .replace(/\b(?:street|road|avenue|drive|court|highway|suite|north|south|east|west|way)\b/g,
    x=>({street:'st',road:'rd',avenue:'ave',drive:'dr',court:'ct',highway:'hwy',suite:'ste',north:'n',south:'s',east:'e',west:'w',way:'wy'})[x]);
const hold=reason=>({business:'hold',contact:'hold',outreach:'blocked',reason});
const contains=(body,key)=>(' '+body+' ').includes(' '+key+' ');
const stale=(at,now)=>!(Number.isFinite(now)&&Date.parse(at)<=now&&now-Date.parse(at)<=30*86400000);
function trusted(url,domain){
  if(!/^[a-z0-9.-]+\.[a-z]{2,}$/.test(domain))return false;
  const hit=/^https:\/\/([a-z0-9.-]+)(\/[a-zA-Z0-9._~/-]*)?$/.exec(url);
  return !!hit && [domain,'www.'+domain].includes(hit[1]) && !/\/(?:logout|delete|unsubscribe|admin|login|cart|checkout)(?:\/|$)/i.test(url);
}
function reason(row,domain,pages,now){
  if(!row?.id||row.client_id!==10||!Object.hasOwn(evidence,row.vertical)||!Array.isArray(pages)||pages.length>4)
    return hold('scope or category');
  const location=/^([^,]+),\s*([a-z ]+),\s*(?:NH|New Hampshire)\s+(03\d{3})(?:-(\d{4}))?(?:,\s*USA)?$/i.exec(row.location||'');
  if(!location||!towns.has(clean(location[2]))||!/^\d/.test(location[1]))return hold('incomplete branch');
  const [,line,city,zip,plus]=location;
  const target=norm(line),town=norm(city),business=name(row.company);
  if(business.length<4)return hold('ambiguous name');
  if(!/^\d+[a-z]? [a-z0-9 ]+$/.test(target))return hold('street review');
  const extensions=new Set(plus?[plus]:[]);
  const valid=pages.filter(p=>trusted(p.sourceUrl,domain)&&!stale(p.capturedAt,now)&&p.body?.trim());
  if(!valid.length)return hold('no current official source');
  const places=[],signals=[],partial=[];
  let named=false;
  for(const page of valid){
    const body=clean(page.body),address=norm(page.body);
    const identified=identifies(row,page.title,body,domain,town);
    if(/\b(?:permanently closed|temporarily closed|no longer operating|former location|moving to|has relocated|moved to|closed for good|ceased operations)\b/.test(body))
      return hold('closure or relocation');
    if(!identified)continue;
    if(/\b(?:not located at|no longer at|old address|former address|tenant directory|our previous address)\b/.test(body))return hold('ambiguous address attribution');
    if(/\b(?:property listing|former tenant|vacant premises|example address|our client is|virtual office only|mailing address only|remote only)\b/.test(body))continue;
    named=true;
    const base=target.replace(/ (?:ste|unit|floor|building) [a-z0-9]+$/,'');
    const pair=new RegExp('(?:^| )we are located at ('+target+') and \\d+[a-z]? (?:[a-z0-9]+ ){1,4}(?:rd|ln|st|dr|ave) '+town+' nh '+zip+'(?= |$)');
    const joint=pair.test(address);
    const sites=new RegExp('(?:^| )('+base+'(?: (?:ste|unit|floor|building) [a-z0-9]+)?) '+town+' nh(?: (\\d{5})(?: (\\d{4}))?)?(?= |$)','g');
    const otherTown=new RegExp('(?:^| )'+target+' (?!'+town+' nh\\b)[a-z]+(?: [a-z]+)? nh 03\\d{3}\\b');
    if(otherTown.test(address))return hold('municipality conflict');
    let exact=joint,headquarters=false;
    for(const m of address.matchAll(sites)){
      if(m[1]!==target || (m[2] && m[2]!==zip))return hold('unit or ZIP conflict');
      if(m[3])extensions.add(m[3]);
      if(extensions.size>1)return hold('ZIP extension conflict');

      if(/(?:former|previous|mailing only|not at|directions from|across from|near|next to|client|customer|neighbor|vendor) $/.test(address.slice(0,m.index).trim()+' '))return hold('ambiguous address attribution');
      if(/^(?:ste|unit|floor|building) [a-z0-9]+\b/.test(address.slice(m.index+m[0].length).trim()))return hold('trailing unit');
      const prefix=address.slice(0,m.index).trim();
      if(/\b(?:cafe|restaurant|hotel|school|academy|warehouse|dealership|inc|llc|grill|kitchen|motors|auto sales|taproom)$/.test(prefix)
        && !prefix.endsWith(norm(row.company)) && !prefix.endsWith(norm(business)))
        return hold('other business at address');
      if(!m[2]){
        if(contains(address,business+' '+target+' '+town+' nh'))partial.push(page);
        continue;
      }
      headquarters||=/\bheadquarters(?: address)?$/.test(address.slice(0,m.index).trim());
      exact=true;
    }
    const addresses=[...address.matchAll(/\b\d+[a-z]? (?:[a-z0-9]+ ){1,5}?(?:st|rd|ave|dr|ct|hwy|wy|blvd|ln|route \d+)\b/g)];
    const other=addresses.some(m=>!target.startsWith(m[0]+' ') && target!==m[0]);
    if(other && !exact)continue;
    // A directory needs explicit branch-local context. A generic site menu
    // cannot donate evidence from a different location.
    if(other && !joint && !headquarters)continue;
    const activity=clean(page.title)+' '+body;
    const signal=activity.match(evidence[row.vertical]) ||
      (page.hours && body.match(/\b(?:opening hours|business hours|hours monday)\b/)) ||
      (row.vertical==='restaurant' && /\b(?:dinner|takeout|menu|lunch)\b/.test(body) &&
       body.match(/\bhours of operation\b.{0,65}\b(?:monday|tuesday|wednesday|thursday|friday|saturday|sunday)\b/));
    const active=signal && !/\b(?:no|not|not accepting|no longer accepting|not taking|not offering|no longer offering|without|discontinued|formerly|suspended) $/.test(signal.input.slice(0,signal.index)) &&
      !/^(?: suspended| unavailable| disabled| discontinued| closed| not available)/.test(signal.input.slice(signal.index+signal[0].length));
    if(exact)places.push({page,other:other&&!headquarters});
    if(active)signals.push({page,signal:signal[0],other});
  }
  if(new Set(partial.map(p=>p.sourceUrl)).size>=2 && !places.length)
    for(const page of partial)if(signals.some(s=>s.page===page&&!s.other))places.push({page,other:false,noZip:true});
  if(!named)return hold('business name not corroborated');
  if(!places.length)return hold('branch not corroborated');
  for(const p of places){
    const s=signals.find(x=>x.page===p.page)||signals.find(x=>!x.other&&!p.other);
    if(!s)continue;
    return {business:'qualified',scope:row.vertical==='restaurant'?'front of house only':row.vertical,
      reason:'Official site confirms '+line+', '+city+' NH '+(p.noZip?'(ZIP absent)':zip)+' and '+s.signal,
      sources:[...new Set([p.page.sourceUrl,s.page.sourceUrl,...(p.noZip?partial.map(x=>x.sourceUrl):[])])],contact:'research decision maker',outreach:'blocked'};
  }
  return hold('missing operating evidence for this branch');
}
// DOM filtering is shared with admission. Script text and hidden elements
// never serve as visible evidence. Keep document title and body separate.
function fromPages(row,domain,pages,now){
  const {visible}=require('./scoutIntakeIdentity');
  const {DomUtils,parseDocument}=require('htmlparser2');
  const input=pages.map(({html,sourceUrl,capturedAt})=>{
    const {doc,content}=visible(html);
    const title=DomUtils.findOne(n=>n.name==='title',doc.children);
    const body=DomUtils.findOne(n=>n.name==='body',doc.children);
    const heading=title?content(title):'';
    if(title)DomUtils.removeElement(title);
    const text=content(body||doc);
    // Structured hours may support an exact visible branch but cannot
    // establish its address or business identity in isolation.
    const types={Restaurant:'restaurant',CafeOrCoffeeShop:'restaurant',School:'school',Preschool:'school',
      MiddleSchool:'school',HighSchool:'school',CollegeOrUniversity:'campus',AutoDealer:'dealership',LegalService:'law_firm'};
    const hours=DomUtils.findAll(n=>n.name==='script'&&n.attribs.type==='application/ld+json',
      parseDocument(html).children).slice(0,20).some(script=>{
        const raw=DomUtils.textContent(script);
        if(raw.length>200000)return false;
        let data;
        try{data=JSON.parse(raw);}catch{return false;}
        return [data?.['@graph']??data].flat().slice(0,100).some(e=>{
          const site=e?.address;
          if(!site||name(e.name)!==name(row.company)||types[e['@type']]!==row.vertical)return false;
          const postal=String(site.postalCode||'').match(/^(03\d{3})(?:-\d{4})?$/);
          if(!postal||!['NH','New Hampshire'].includes(site.addressRegion))return false;
          const key=norm(site.streetAddress+' '+site.addressLocality+' NH '+postal[1]);
          return contains(norm(row.location),key)&&contains(norm(text),key)&&
            ([e.openingHours].flat().some(h=>typeof h==='string'&&/\d\d?:\d\d\s*-\s*\d\d?:\d\d/.test(h))||
             [e.openingHoursSpecification].flat().some(h=>h?.dayOfWeek&&h.opens&&h.closes&&h.opens!==h.closes));
        });
      });
    return {title:heading,body:text,sourceUrl,capturedAt,hours};
  });
  return reason(row,domain,input,now);
}

// Validate again when reading a saved result. Never import the benchmark
// labels or credit an old manager decision as a machine prediction.
function readDecision(p,row,domain,now,blocked){
  if(blocked || !row || p.queueId!==row.id || domain!==p.domain ||
     !['premises_unverified','insufficient_verified_evidence','manager_admission_required'].includes(p.reason))
    return hold(p.reason==='prior_review_hold'||p.reason==='research_exhausted'?p.reason:'scope or inventory hold');
  const q=p.branchReview;
  if(q?.version!==2)return hold('awaiting independent evaluation');
  if(q.business!=='qualified')return hold(q.reason||'insufficient evidence');
  if(q.outreach!=='blocked'||q.contact!=='research decision maker'||!Array.isArray(q.sources)||
     !q.sources.length||q.sources.length>4||!q.sources.every(url=>trusted(url,domain)&&
       p.sources?.some(x=>!x.failure&&x.final===url&&/^[a-f0-9]{64}$/.test(x.digest)&&!stale(x.at,now))))
    return hold('missing or stale capture');
  return {business:q.business,scope:q.scope,reason:q.reason,sources:q.sources,contact:q.contact,outreach:'blocked'};
}
function worklist(results){
  const counts=new Map();
  for(const {domain} of results)counts.set(domain,(counts.get(domain)||0)+1);
  return results.filter(({index,domain,qualification:q})=>Number.isInteger(index)&&index>=0&&index<30&&
    counts.get(domain)===1&&q?.business==='qualified'&&q.outreach==='blocked'&&q.contact==='research decision maker')
    .map(({id,domain,qualification:q})=>({id,domain,task:q.contact}));
}
module.exports={reason,fromPages,readDecision,worklist};
