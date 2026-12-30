'use strict';

// Match the locality at the state/postal end. Commas before the city
// can separate any number of building, floor and suite designators.
function city(location) {
  const tail=/,\s*([a-z][a-z .'-]*?)(?:,\s*|\s+)(?:nh|new hampshire)\s+\d{5}(?:-\d{4})?(?:,\s*(?:us|usa|united states(?: of america)?))?\s*$/i;
  return tail.exec(String(location || ''))?.[1].toLowerCase().replace(/[^a-z0-9]+/g,' ').trim() || '';
}

const ordinals='ground first second third fourth fifth sixth seventh eighth ninth tenth eleventh twelfth thirteenth fourteenth fifteenth sixteenth seventeenth eighteenth nineteenth twentieth'.split(' ');
const floorNumbers=new Map(ordinals.map((word,n)=>[word,n]));
for(const [i,tens] of 'twenty thirty forty fifty sixty seventy eighty ninety'.split(' ').entries()) {
  const base=(i+2)*10;
  floorNumbers.set(tens.replace(/y$/,'ieth'),base);
  for(let digit=1;digit<=9;digit++) floorNumbers.set(tens+' '+ordinals[digit],base+digit);
}
const ordinalFloor=new RegExp('\\b(\\d+(?:st|nd|rd|th)|'+
  [...floorNumbers.keys()].join('|').replaceAll(' ','[ -]')+') (?:floor|fl)\\b','g');
// Normalize only a suffix on a numbered street. In particular a business
// label, a unit identifier or a locality is not a street abbreviation.
const suffixes={
  street:'st',road:'rd',avenue:'ave',boulevard:'blvd',drive:'dr',lane:'ln',highway:'hwy',
  parkway:'pkwy',court:'ct',circle:'cir',terrace:'ter',trail:'trl',place:'pl',
  turnpike:'tpke',plaza:'plz',expressway:'expy',freeway:'fwy',square:'sq',way:'way',
};
const longForms=new Map(Object.entries(suffixes).map(([long,short])=>[short,long]));
const endings=[...new Set([...Object.keys(suffixes),...longForms.keys()])].join('|');
const street=new RegExp('\\b(\\d+[a-z]? (?:[a-z0-9-]+ ){1,7}?)('+endings+')\\b(?! (?:ft|foot|feet|meters?|metres?|'+endings+')\\b)','g');
const addressEnd=new RegExp('\\b(?:[a-z]{2} \\d{5}(?: \\d{4})?|'+endings+')$');
// Resolve punctuated compounds before stripping punctuation. Neither a
// building code nor a street named "N.E." is a directional component.
const dotted='([ns])\\.\\s*([ew])\\b\\.?';
const beforeName=new RegExp('\\b(\\d+[a-z]?\\s+)'+dotted+'(?=\\s+(?:[a-z0-9-]+\\s+){1,6}(?:'+endings+')\\b)','g');
const afterType=new RegExp('\\b(\\d+[a-z]?\\s+(?:[a-z0-9-]+\\s+){1,7}(?:'+endings+')\\.?\\s+)'+dotted,'g');
function normalize(value) {
  // Preserve internal hyphens. In particular 7-A and 7-B must never both
  // be tokenized as a bare 7. Normalize the floor before checking units.
  return String(value || '').toLowerCase().replace(/&/g,' and ')
    .replace(beforeName,'$1$2$3').replace(afterType,'$1$2$3')
    .replace(/\b(suite|ste|unit|apt|room|rm|building|bldg|floor|fl)\.?\s*#\s*/g,'$1 ')
    .replace(/#\s*([a-z0-9]+)/g,' ste $1')
    .replace(/[‐‑‒–—]/g,'-').replace(/\b(\d{5})-(\d{4})\b/g,'$1 $2')
    .replace(/[^a-z0-9-]+/g,' ').trim()
    .replace(ordinalFloor,(_,ordinal)=>'floor '+(/^\d/.test(ordinal)?parseInt(ordinal,10):floorNumbers.get(ordinal.replace('-',' '))))
    .replace(/\bnew hampshire\b/g,'nh')
    .replace(/\bbldg\b/g,'building').replace(/\brm\b/g,'room').replace(/\bfl\b/g,'floor')
    .replace(/\bunited states(?: of america)?\b|\busa\b|\bus$/g,'')
    .replace(/\bsuite\b/g,'ste')
    .replace(/\s+/g,' ').trim()
    .replace(street,(_,prefix,ending)=>prefix+(suffixes[ending] || ending));
}

// Only a direction between the house number and a nonempty street name,
// or directly after the type, has directional meaning. "North Street"
// and "N Street" are names. An identifier such as Building N stays literal.
const directions={north:'n',south:'s',east:'e',west:'w',northeast:'ne',northwest:'nw',southeast:'se',southwest:'sw'};
const expanded=new Map(Object.entries(directions).flatMap(([full,short])=>[[short,full],[full,full]]));
const qualifiers=['building','floor','ste','unit','apt','room'];
const direction=[...expanded.keys()].join('|');
const unit='(?:'+qualifiers.join('|')+') [a-z0-9]+(?:-[a-z0-9]+)*';
const numbered=new RegExp(street.source+'(?: ('+direction+')\\b)?((?: '+unit+'\\b)*)','g');
const join=(...pieces)=>pieces.filter(Boolean).join(' ');

function components(start,type,post,tail) {
  const [number,...names]=start.trim().split(' ');
  const pre=names.length>1 ? expanded.get(names[0]) : undefined;
  if(pre) names.shift();
  const parts=new Map();
  for(const field of tail.matchAll(new RegExp(unit,'g'))) {
    const [kind,id]=field[0].split(' ');
    const category=kind==='building'||kind==='floor'?kind:'occupancy';
    // Duplicate or competing labels are unresolved, even if one agrees.
    if(parts.has(category) || qualifiers.includes(id)) return null;
    parts.set(category,field[0]);
  }
  const subaddress=['building','floor','occupancy'].map(k=>parts.get(k)).filter(Boolean);
  const streetName=names.join(' '), suffix=expanded.get(post);
  const base=join(number,pre,streetName,type,suffix);
  const line=join(base,...subaddress);
  return {number,pre,streetName,type,suffix,subaddress,line,base,parts:Object.fromEntries(parts)};
}

// In visible text only normalize the street portion. A card or candidate
// must separately pass the full address parser before it can establish a site.
function address(value) {
  return normalize(value).replace(numbered,(raw,start,type,post,tail)=>components(start,type,post,tail)?.line || raw);
}

function parse(location) {
  const municipality=city(location);
  const raw=normalize(location);
  if(!municipality) return null;
  const end=new RegExp(' '+municipality+' nh (\\d{5})(?: (\\d{4}))?$').exec(raw);
  if(!end) return null;
  const line=raw.slice(0,end.index);
  const match=line.matchAll(numbered).next().value;
  if(!match || match[0]!==line) return null;
  const site=components(...match.slice(1));
  if(!site) return null;
  const state='nh',zip=end[1],extension=end[2] || null;
  return {...site,municipality,state,zip,extension,key:join(site.line,municipality,state,zip)};
}
function complete(location) {
  return !!parse(location);
}
// ZIP5 is a collision key. Agreement with ZIP5 alone never reconciles
// two different known ZIP+4 extensions.
function postal(location) {
  const site=parse(location);
  return site ? {key:site.key,extension:site.extension,ambiguous:false} :
    {key:null,extension:null,ambiguous:true};
}
// Equality is a stricter condition than a collision. Never let a missing
// suite, floor or building act as a wildcard for qualification or reuse.
// A pair of explicit, different identifiers separates two physical sites.
function compareSites(left,right) {
  if(!left || !right) return 'unresolved_premises';
  if(left.base!==right.base || left.municipality!==right.municipality ||
     left.state!==right.state || left.zip!==right.zip) return 'distinct';
  let partial=false;
  for(const kind of ['building','floor','occupancy']) {
    const a=left.parts[kind],b=right.parts[kind];
    if(a===b) continue;
    if(a && b && a.split(' ')[1]!==b.split(' ')[1]) return 'distinct';
    partial=true;
  }
  if(partial) return 'unresolved_premises_precision';
  if(left.extension && right.extension && left.extension!==right.extension) return 'unresolved_postal_extension';
  return 'same';
}
function compatible(a,b) {
  return compareSites(parse(a),parse(b))==='same';
}

function orders(fields) {
  if(fields.length<2) return [fields];
  return fields.flatMap((field,i)=>orders(fields.filter((_,j)=>i!==j)).map(rest=>[field,...rest]));
}

// Read-only exclusion keys for receipts written before directions and
// component order were canonical. At most three typed subaddress fields
// are accepted, bounding the permutation count at six. Never use these
// renderings to authorize a merge or to rewrite a receipt.
function historicalPremises(location,{includePartial=false}={}) {
  const site=parse(location);
  if(!site) return [];
  const {number,pre,streetName,type,suffix,subaddress,municipality,state,zip,extension}=site;
  const variants=new Set();
  function spellings(value) {
    if(!value) return [null];
    const short=directions[value];
    if(short.length===1) return [value,short];
    // Earlier writers split N.E. into two tokens, then expanded only
    // the first one. Older still, neither token was expanded.
    return [value,short,expanded.get(short[0])+' '+short[1],short[0]+' '+short[1]];
  }
  // An exclusion lookup can test a known address against less precise
  // digests. Never emit partial keys for the candidate itself, or two
  // explicitly distinct suites would collide through the shared building.
  const sets=includePartial ? subaddress.reduce((all,part)=>
    [...all,...all.map(subset=>[...subset,part])],[[]]) : [subaddress];
  for(const fields of sets.flatMap(orders)) {
    for(const first of spellings(pre)) for(const last of spellings(suffix)) {
      for(const ending of new Set([type,longForms.get(type)])) {
        const key=join(number,first,streetName,ending,last,...fields,municipality,state,zip);
        variants.add(key);
        if(extension) variants.add(join(key,extension));
      }
    }
  }
  return [...variants];
}
// The commercial_office classifier already recognizes both of these forms.
// Use the full noun for site evidence, without making "building" a generic
// premises label or changing what can identify a purchasing beneficiary.
const officeBuilding='(?:commercial|professional) office building';

// Location is a constraint on a physical predicate. A coordinated
// shipping/service predicate may have its own destination. Analyze each
// operating reference, including later predicates, before accepting it.
const places='(?:branches|branch|campus|plant|facility|factory|warehouse|worksite|site|office|location|headquarters|premises|address)';
const qualifier='([a-z0-9-]+(?: [a-z0-9-]+){0,7}?)';
// Keep any geographic qualifier outside the compound noun.
const namedPlace='(?:'+officeBuilding+'|'+qualifier+' (?:'+officeBuilding+'|'+places+'))\\b';
const namedSite=new RegExp('\\b(?:at|on|in|inside|from|within) (?:our |the |this )?'+namedPlace,'g');
const namedObject=new RegExp('\\b(?:operates?|runs?) (?:our|the) '+namedPlace,'g');
const officeLabel=new RegExp('(?:^(?:our|the|this)|\\b(?:operates?|runs?) an?) '+qualifier+' '+officeBuilding+'\\b','g');
const siteObject=new RegExp('^(?:our |the |this )?(.*?) ?'+places+'$');
const update='(?:(?:now|currently|presently|today|exclusively|only|solely|strictly) )*';
const cityStatement=new RegExp('\\b(?:(?:office building|'+places+'|facilities|operations) (?:is |are )?'+update+
  '(?:located |based |operational |active )?|(?:located|based|operates?|operating|runs?) )'+update+
  '(?:in|from|within|at|outside) '+update,'g');
const addressDeclaration=new RegExp('\\b(?:address|location) (?:is )?'+update+'(?=\\d)','g');
const descriptors=/ (?:industrial|commercial|production|manufacturing|distribution|main|corporate|new|office|processing|assembly|large|small|regional|primary|only|current|modern|local|existing|first)$/;
const nextClause=/^(?:that|which|where|who|with|since|for|serving|near|at|on|our|we|the|it|this|is|are|was|has|provides|employs|produces|manufactures|and (?:has|we|our|employs?|assembles?|manufactures?|produces?|serves?|operates?|runs?|ships?|delivers?|offers?|suppl(?:y|ies)|sells?|distributes?|provides?))\b/;

// Ignore only a postal destination explicitly governed by delivery
// or service coverage. Never mask a numbered street or another site.
const destination=/\b(?:ships?|delivers?|suppl(?:y|ies)|sends?|serves?) (?:[a-z-]+ ){0,4}?(?:to|in|throughout) (?:[a-z-]+ ){1,4}[a-z]{2} \d{5}(?: \d{4})?\b/g;
function withoutDeliveryPostcodes(text) {
  return text.replace(destination,phrase=>
    /\b(?:branches|branch|plant|site|office|facility|factory|warehouse|location|headquarters|operate|run|located|and)\b/.test(phrase)
      ? phrase : phrase.replace(/ [a-z]{2} \d{5}(?: \d{4})?$/,''));
}
// A local reference can corroborate an already bound address. Its town
// must be complete, and every state or postal component present must agree.
// normalize() maps the supported full state name to the postal abbreviation.
function localReference(text,site,allowClause=false) {
  if(!site || (text!==site.municipality && !text.startsWith(site.municipality+' '))) return false;
  const tail=text.slice(site.municipality.length).trim();
  if(allowClause && nextClause.test(tail)) return true;
  const postal=/^(?:([a-z]{2})(?: |$))?(?:(\d{5})(?: (\d{4}))?(?: |$))?/.exec(tail);
  const [,state,zip,extension]=postal;
  if((state && state!==site.state) || (zip && zip!==site.zip) ||
     (extension && site.extension && extension!==site.extension)) return false;
  // Only an independent continuation may follow a location. Never accept
  // a longer town, foreign state or contradictory postal code by prefix.
  const rest=tail.slice(postal[0].length);
  return !rest || (allowClause && (/^(?:only|exclusively|solely)$/.test(rest) || nextClause.test(rest)));
}
function localQualifier(value,site) {
  let place=' '+value;
  while(descriptors.test(place)) place=place.replace(descriptors,'');
  place=place.trim();
  return !place || /^(?:our|the|this|a|an|that)$/.test(place) || (!!site && localReference(place,site));
}
// A generic site description can survive indexing, but cannot attest
// identity. Geographic qualifiers require a resolved site to compare.
function genericSite(value) {
  const match=siteObject.exec(normalize(value));
  return !!match && localQualifier(match[1],null);
}
// Names and geographic complements are separately constrained. A matching
// town never establishes the identity of a business or a physical address.
function localBeneficiary(value,site,own) {
  const text=String(value).trim();
  if(own(text)) return true;
  if(!site) return false;
  const [subject,where,extra]=text.split(/\s+(?:in|at)\s+/i);
  if(extra || (where && !localReference(normalize(where),site))) return false;
  if((where && own(subject)) || /^our (?:own )?offices$/i.test(subject)) return true;
  const match=siteObject.exec(normalize(subject).replace(/^our own /,'our '));
  return !!match && localQualifier(match[1],site);
}

function numberedConflict(tail,site) {
  const match=tail.matchAll(numbered).next().value;
  if(!match || match.index!==0) return true;
  const reference=components(...match.slice(1));
  if(!reference || reference.base!==site.base ||
     reference.subaddress.some(part=>!site.subaddress.includes(part))) return true;
  const rest=tail.slice(match[0].length).trim();
  return !!rest && !nextClause.test(rest) && !localReference(rest,site,true);
}

// An office building can carry a location before or after the noun.
// Require a local reference on either side. Do not take a longer object
// (e.g. office building software) or a third-party destination as a site.
function localOfficeBuilding(description,tail,site) {
  const prefix=normalize(description).replace(/^(?:an?|our|the|this) /,'');
  if(!localQualifier(prefix,site)) return false;
  if(/^[.!?]?$/.test(tail)) return true;
  const where=/^(?:(?:located|based) )?(?:at|in|from|within) (.+)$/.exec(address(tail))?.[1];
  if(!site || !where) return false;
  return /^\d/.test(where) ? !numberedConflict(where,site) : localReference(where,site);
}

function operatingConflict(text,site) {
  if(!site) return false;
  const normalized=address(text);
  // A contrary branch also vetoes an otherwise valid statement on the
  // page. In "a facility in this ...", namedSite checks the second site.
  for(const [,part] of normalized.matchAll(officeLabel)) {
    if(!/\b(?:at|on|in|inside|from|within)\b/.test(part) && !localQualifier(part,site)) return true;
  }
  for(const [reference,part] of [...normalized.matchAll(namedSite),...normalized.matchAll(namedObject)]) {
    if(!part) continue;
    // A supplier can precede a destination. Check the destination itself,
    // retaining any actual geographic qualifier on the facility.
    const place=reference.startsWith('from ') ?
      part.replace(/^(?:an? |our |the )?(?:supplier|vendor|contractor|provider) for (?:our |the |this )?/,'') : part;
    if(!localQualifier(place,site)) return true;
  }
  for(const match of [...normalized.matchAll(cityStatement),...normalized.matchAll(addressDeclaration)]) {
    const tail=normalized.slice(match.index+match[0].length);
    if(/ outside /.test(match[0])) return true;
    if(/^(?:ste|unit|apt|room|floor|building)(?: |$)/.test(tail)) continue;
    if(/^\d+ (?:sq|square|sf|ft|feet|acres)\b/.test(tail)) continue;
    if(/^\d/.test(tail)) {
      if(numberedConflict(tail,site)) return true;
      continue;
    }
    // A named site is checked above. Locality alone cannot substitute
    // for a complete independent business/address binding.
    if(/^(?:our|this|the|an?) /.test(tail)) continue;
    if(!localReference(tail,site,true)) return true;
  }
  return false;
}
module.exports={officeBuilding,localOfficeBuilding,genericSite,localBeneficiary,compareSites,withoutDeliveryPostcodes,operatingConflict,parse,postal,address,complete,compatible,historicalPremises,city,street,addressEnd};
