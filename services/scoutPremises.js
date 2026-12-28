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
function normalize(value) {
  // Preserve internal hyphens. In particular 7-A and 7-B must never both
  // be tokenized as a bare 7. Normalize the floor before checking units.
  return String(value || '').toLowerCase().replace(/&/g,' and ')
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
  const line=join(number,pre,streetName,type,suffix,...subaddress);
  return {number,pre,streetName,type,suffix,subaddress,line};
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
function compatible(a,b) {
  const left=parse(a),right=parse(b);
  return !!(left && right && left.key===right.key &&
    (!left.extension || !right.extension || left.extension===right.extension));
}

function orders(fields) {
  if(fields.length<2) return [fields];
  return fields.flatMap((field,i)=>orders(fields.filter((_,j)=>i!==j)).map(rest=>[field,...rest]));
}

// Read-only exclusion keys for receipts written before directions and
// component order were canonical. At most three typed subaddress fields
// are accepted, bounding the permutation count at six. Never use these
// renderings to authorize a merge or to rewrite a receipt.
function historicalPremises(location) {
  const site=parse(location);
  if(!site) return [];
  const {number,pre,streetName,type,suffix,subaddress,municipality,state,zip,extension}=site;
  const variants=new Set();
  const spellings=value=>value?[value,directions[value]]:[null];
  for(const fields of orders(subaddress)) {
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
module.exports={parse,postal,address,complete,compatible,historicalPremises,city,street,addressEnd};
