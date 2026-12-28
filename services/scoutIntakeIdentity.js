'use strict';

const {parseDocument,DomUtils}=require('htmlparser2');

function visible(html) {
  const doc=parseDocument(html);
  for (const element of DomUtils.findAll(n=>['script','style','template','noscript','svg'].includes(n.name) ||
    n.attribs?.hidden!==undefined || n.attribs?.['aria-hidden']==='true' ||
    /(?:display\s*:\s*none|visibility\s*:\s*hidden)/i.test(n.attribs?.style || ''),doc.children)) DomUtils.removeElement(element);
  const content=node=>node.type==='text'?node.data:(node.children||[]).map(content).join(' ');
  return {doc,content,body:content(doc).replace(/\s+/g,' ').trim()};
}

// Conservative spelling equivalence, never fuzzy company or premises matching.
const words = value => String(value || '').toLowerCase().replace(/&/g,' and ')
  .replace(/[^a-z0-9]+/g,' ').trim();
// Match the locality at the state/postal end. Commas before the city
// can separate any number of building, floor and suite designators.
function city(location) {
  const tail=/,\s*([a-z][a-z .'-]*?)(?:,\s*|\s+)(?:nh|new hampshire)\s+\d{5}(?:-\d{4})?(?:,\s*(?:us|usa|united states(?: of america)?))?\s*$/i;
  return words(tail.exec(String(location || ''))?.[1]);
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
function address(value) {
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

// Pre-existing receipts can contain just a digest of the old spelling.
// Expand for exclusion lookups only. Never write aliases back to history,
// match partial fields or use a historical spelling to authorize reuse.
function historicalPremises(location) {
  const full=address(location);
  const long=full.replace(street,(_,prefix,ending)=>prefix+(longForms.get(ending) || ending));
  const legacy=text=>text.replace(/\b(street|road|avenue|boulevard|drive|lane|highway)\b/g,word=>suffixes[word]);
  const variants=new Set([full,long,legacy(full),legacy(long)]);
  for(const value of [...variants]) variants.add(value.replace(/( nh \d{5}) \d{4}$/,'$1'));
  return [...variants];
}
function name(value,location) {
  let result=words(value);
  const locality=city(location);
  if(locality) result=result.replace(new RegExp(' '+locality+'(?: nh| new hampshire)?$'),'');
  return result.replace(/(?:\s+(?:llc|incorporated|inc|corporation|corp|ltd))+$/,'').replace(/\s+/g,' ').trim();
}
function displayName(value,location) {
  if(typeof value!=='string') return value;
  const parts=value.split('|');
  const locality=city(location);
  if(parts.length===2 && locality && ['nh','new hampshire'].some(state=>words(parts[1])===locality+' '+state))
    return parts[0].trim();
  return value;
}

function units(value, addressLine=false) {
  const normalized=address(value);
  const result=[];
  for(const match of normalized.matchAll(/\b(ste|unit|apt|floor|room|building) ([a-z0-9]+(?:-[a-z0-9]+)*)\b/g)) {
    const [,kind,id]=match;
    const preceding=normalized.slice(0,match.index).trim();
    const followsAddress=addressEnd.test(preceding);
    const unitContext=/^(?:ste|unit|apt|room)$/.test(kind) ||
      /(?:^| )(?:at|in|on|to|inside|enter|visit|office|located|entrance)$/.test(preceding) ||
      (!preceding && id!=='a') || /\d/.test(id);
    if(!addressLine && !followsAddress && normalized!==match[0] && !unitContext) continue;
    if(/\d/.test(id) || id.length===1 || /^(?:ii|iii|iv|vi|vii|viii|ix)$/.test(id) ||
      ((addressLine || followsAddress || normalized===match[0]) && !/^(?:care|maintenance|cleaning|services|management|operations|team|staff)$/.test(id)))
      result.push(kind+' '+id);
  }
  return result;
}

// Keep the full normalized and raw address for evidence. The ZIP5 form
// is a collision key, never permission to merge records. Compare every
// observed extension together, since compatibility is not transitive.
function postal(location) {
  const full=address(location);
  const match=/^(.* nh \d{5})(?:-(.*)| (\d[\d -]*))?$/.exec(full);
  if(!match) return {key:full,extension:null,ambiguous:false};
  const extension=match[2] || match[3] || null;
  return {key:match[1],extension,ambiguous:match[2]!==undefined || (!!extension && !/^\d{4}$/.test(extension))};
}
function compatible(a,b) {
  const x=postal(a), y=postal(b);
  return x.key===y.key && !x.ambiguous && !y.ambiguous &&
    (!x.extension || !y.extension || x.extension===y.extension);
}
function complete(location) {
  return /^\d+[a-z]? .+ [a-z]+ nh \d{5}(?: \d{4})?$/.test(address(location));
}
// Identity is a relation within one visible location block. Flattened page
// text is only useful for detecting contradictions, never for joining fields.
function topicHeading(line) {
  const topic=/^(?:our )?(?:(?:production|industrial|technical|manufacturing|engineering|company) )?(?:[a-z]+ities|services|processes|operations|products|equipment|overview|expertise|resources)$/;
  return topic.test(words(line));
}
function inspect(page,company) {
  const {doc,content,body}=typeof page==='string' ? visible('<div>'+page+'</div>') : page;
  const location=address(company.location);
  const business=name(company.name,company.location);
  const none={quote:null,conflict:false};
  const conflict={quote:null,conflict:true};
  if(!business || !complete(location)) return none;
  const label=value=>{
    const exact=words(value).replace(/(?:\s+(?:llc|incorporated|inc|corporation|corp|ltd))+$/,'');
    return exact===business || name(value,company.location)===business;
  };
  const clean=n=>content(n).replace(/\s+/g,' ').trim();
  const atoms=[];
  const blocks=new Set(['p','div','section','article','address','li','ul','ol','dl','dt','dd','table','tr','td',
    'header','footer','nav','aside','main','h1','h2','h3','h4','h5','h6','figure','blockquote','hr']);
  // Only a leaf block may establish an identity. Unwrapped text on
  // either side of that block can still contradict the premises.
  const inlineUnits=[];
  function walk(node) {
    let nested=false,run=[];
    const flush=()=>{
      if(run.length) inlineUnits.push(...units(run.map(content).join(' ')));
      run=[];
    };
    for(const child of node.children||[]) {
      if(walk(child)) {nested=true;flush()}
      else run.push(child);
    }
    if(nested) flush();
    if(!blocks.has(node.name)) return nested;
    if(!nested) atoms.push(node);
    return true;
  }
  walk(doc);
  const quotes=[];
  const expectedUnits=units(location,true);
  const observedUnits=inlineUnits.concat(atoms.flatMap(node=>units(clean(node),node.name==='address')));
  if(observedUnits.some(u=>!expectedUnits.includes(u))) return conflict;
  // Compare full sites before examining other references. A repeated
  // ZIP5 can never reconcile two different four-digit extensions.
  const expected=postal(location);
  const extensions=new Set(expected.extension?[expected.extension]:[]);
  const physical=address(body);
  const site=new RegExp('(?:^| )'+expected.key+'(?: (\\d{4}))?(?= |$)','g');
  const residual=physical.replace(site,(_,extension)=>{
    if(extension) extensions.add(extension);
    return ' ';
  });
  if(extensions.size>1) return conflict;
  const mentionsSite=residual!==physical;
  // A five-digit measurement is not a postal address. Check actual
  // postal abbreviations and exclude quantities with measurement units.
  const postcode=/\b(?:ak|al|ar|as|az|ca|co|ct|dc|de|fl|ga|gu|hi|ia|id|il|in|ks|ky|la|ma|md|me|mi|mn|mo|mp|ms|mt|nc|nd|ne|nh|nj|nm|nv|ny|oh|ok|or|pa|pr|ri|sc|sd|tn|tx|ut|va|vi|vt|wa|wi|wv|wy) \d{5}\b(?! (?:sq|square|sf|ft|feet|acres|tons|pounds|kilograms|meters|parts|pieces)\b)/;
  if(postcode.test(residual)) return conflict;
  // A short reference may corroborate an independently bound site.
  // Never let it establish identity or hide a different street.
  const locality=city(company.location);
  const atLocality=text=>!!locality && (text===locality || text.startsWith(locality+' '));
  // Keep the house number after an area measurement. Otherwise
  // "75000 square feet at 61 ... St" can become one fictitious street.
  const streets=residual.replace(/\b\d+(?: \d{3})*[ -](?:(?:sq|square)[ -](?:feet|foot|ft|met(?:er|re)s?)|sf|acres)\b/g,' ');
  for(const match of streets.matchAll(street)) {
    if(!expected.key.startsWith(match[0]+' ')) return conflict;
    const following=streets.slice(match.index+match[0].length).trim();
    if(following && !atLocality(following) &&
      !/^(?:ste|unit|apt|room|floor|building|our|we|the|it|its|where|which|that|and|with|since|in|for|at|open)\b/.test(following))
      return conflict;
    if(following.startsWith('in ') && !atLocality(following.slice(3))) return conflict;
  }
  // Resolve the location against the expected city before permitting
  // trailing prose. This works for mixed case and multiword place names.
  const cityStatement=/\b(?:(?:facility|facilities|plant|factory|warehouse|operations|worksite|premises|office|site)(?: is| are)?(?: located| based| operational| active)?|located|based|operates?|operating|runs?)(?: (?:exclusively|only|solely|strictly))? (?:in|from) (?:(?:exclusively|only|solely) )?/g;
  for(const sentence of body.split(/[.!?;]+/)) {
    const normalized=address(sentence);
    if(/\b(?:facility|facilities|plant|factory|warehouse|operations|worksite|premises|office|site|located|based|operates?)(?: is| are)?(?: located| based)?(?: exclusively| only| solely)? outside\b/.test(normalized))
      return conflict;
    for(const match of normalized.matchAll(cityStatement)) {
      const tail=normalized.slice(match.index+match[0].length);
      if(/^(?:ste|unit|apt|room|floor|building)(?: |$)/.test(tail)) continue; // units checked above
      if(/^\d+ (?:sq|square|sf|ft|feet|acres)\b/.test(tail)) continue;
      if(!atLocality(tail)) return conflict;
      const suffix=tail.slice(locality.length).trim().replace(/^nh(?: |$)/,'').replace(/^(?:only|exclusively|solely)(?: |$)/,'');
      // A matching first word does not establish a longer locality. Accept
      // a clause or the next sentence only after an exact town name.
      if(suffix && !/^(?:that|which|where|who|with|since|for|serving|near|at|on|our|we|the|it|this|is|was|has|provides|employs|produces|manufactures|and (?:has|we|our|employs|produces|serves|operates))\b/.test(suffix))
        return conflict;
    }
  }
  for(const node of atoms) {
    const line=clean(node);
    if(!line || line.length>1000) continue;
    // A business can identify itself in a single address or in an
    // explicit operating statement. Disallow intervening names or clauses.
    const first=line.split(/\.\s+(?=(?:our|we|the)\s)/i)[0];
    const normalized=address(first);
    const base=normalized.replace(/( nh \d{5}) \d{4}$/,'$1');
    if(base.endsWith(' '+expected.key)) {
      const prefix=base.slice(0,-expected.key.length).trim();
      const subject=prefix.replace(/ (?:is located at|operates (?:an? |the )?(?:(?:manufacturing|distribution|commercial|industrial|production|office|warehouse) )?(?:facility|plant|warehouse|office|center) at|located at)$/,'');
      if(label(subject)) quotes.push(first);
      else if(mentionsSite && !/^(?:we|our (?:company|facility|office|plant)) (?:operate\b.* at|is located at|are located at)$/.test(prefix))
        return conflict;
    }
    if(node.name!=='address') continue;
    const siblings=node.parent.children.filter(n=>n.type!=='comment' && (n.type!=='text'||n.data.trim()));
    const previous=siblings[siblings.indexOf(node)-1];
    const headings=siblings.filter(n=>/^h[1-6]$/.test(n.name));
    if(mentionsSite && headings.some(h=>!label(clean(h)) && !topicHeading(clean(h)))) return conflict;
    if(!previous || !/^(?:h[1-6]|p|strong)$/.test(previous.name) || !label(clean(previous))) continue;
    if(!compatible(normalized,location)) return conflict;
    quotes.push(clean(previous)+' '+line);
  }
  // Each accepted quote has independently matched both the canonical
  // business and the complete location, including any unit designators.
  return {quote:quotes[0] || null,conflict:false,extension:[...extensions][0] || null};
}

function bound(observations) {
  return observations.some(x=>x.quote) && !observations.some(x=>x.conflict) &&
    new Set(observations.map(x=>x.extension).filter(Boolean)).size<=1;
}
function observation(page,company) {
  return inspect(page,company).quote;
}
function matches(page,company) {
  return !!observation(page,company);
}
function same(a,b) {
  return a.domain===b.domain && name(a.name,a.location)===name(b.name,b.location) &&
    compatible(a.location,b.location);
}

// Only use paragraphs with an attributable subject. Never feed a flattened
// directory to the loose first-person extractor. Keep the original document
// for the premises check and the original bytes for snapshot verification.
function qualificationPage(html,company) {
  const page=visible(html);
  const association=inspect(page,company);
  const {doc,content}=page;
  const target=name(company.name,company.location);
  const own=value=>name(value,company.location)===target;
  const ambiguous={association:{quote:null,conflict:true},body:'',fragments:[]};
  if(association.conflict || !target) return ambiguous;

  const section=/^(?:about(?: us)?|(?:business |office |visiting )?hours|contact(?: us)?|locations?|our (?:company|team|services|facilities|locations)|services|what we do)$/;
  // Footer identity was checked above, before removing boilerplate. It
  // cannot donate operational or buyer statements to the main content.
  for(const node of DomUtils.findAll(n=>/^(?:nav|footer|aside|blockquote|q|cite|form|template)$/.test(n.name),doc.children))
    DomUtils.removeElement(node);

  // Preserve inline emphasis within a sentence. A break or a block boundary
  // ends the current fragment, even when the previous label lacks punctuation.
  const lines=[];
  let parts=[];
  function flush() {
    const line=parts.join(' ').replace(/\s+/g,' ').trim();
    if(line) lines.push({line});
    parts=[];
  }
  // Inherit a speaker across a list of first-person statements only.
  // Cards, nested directories and labels still start separate scopes.
  const simpleLists=new WeakMap();
  function statementList(parent) {
    if(!simpleLists.has(parent)) {
      const items=parent.children.filter(n=>n.name==='li');
      simpleLists.set(parent,items.every(item=>/^(?:we|our)\b/i.test(content(item).trim()) &&
        !DomUtils.findOne(n=>/^(?:address|article|h[1-6]|ol|ul|table|section|dl)$/.test(n.name),item.children)));
    }
    return simpleLists.get(parent);
  }
  function walk(node) {
    if(node.type==='text') {parts.push(node.data);return}
    // A separate directory row or article must establish its own speaker.
    if(/^(?:article|li|tr)$/.test(node.name) && !(node.name==='li' && statementList(node.parent)) &&
       node.parent.children.some(s=>s!==node && s.name===node.name)) {
      flush();
      lines.push({boundary:true});
    }
    const boundary=/^(?:br|hr|p|li|div|td|th|tr|dd|dt|article|section|body|main|address|header|h[1-6])$/.test(node.name);
    if(boundary) flush();
    if(/^(?:h[1-6]|dt)$/.test(node.name)) lines.push({line:content(node).trim(),heading:true});
    else if(!/^(?:address|head)$/.test(node.name))
      for(const child of node.children||[]) walk(child);
    if(boundary) flush();
  }
  walk(doc);
  flush();

  const fragments=[];
  const actor=/^(.{1,160}?)\s+(?:operates?|owns?|runs?|manages?|awards?|purchases?|procures?|contracts? for|outsources?|issues?|seeks?|oversees?|provides?|offers?|is responsible for)\b/i;
  const role=/^(?:we|(?:our|the)(?: (?:facilities|maintenance|operations|purchasing|procurement))? (?:company|team|organization|manager|director|department|office))$/i;
  const claim=/\b(?:manufactur\w*|distribution|warehouse|facilit(?:y|ies)|plant|janitorial|cleaning|procurement|purchas\w*|vendors?|contracts?|rfps?|bids?|outsourc\w*)\b/i;
  // A short standalone name can introduce another speaker even if it ends
  // in punctuation ("Birch Machines, Inc.") or has no semantic heading tag.
  const title=/^(?:[A-Z][\w&'’-]*[.,]?\s+){1,8}[A-Z][\w&'’-]*[.:]?$/;
  const serviceTopic=value=>/^(?:floor care|building maintenance|floor cleaning)$/.test(words(value));
  const shortLabel=/^[a-z][\w&'’-]* [a-z][\w&'’-]*[.:]$/i;
  // Bind first-person statements to the current speaker. An explicit
  // name can establish its own scope, but a topic cannot restore a lost
  // one. Treat descriptive introductions as labels before extracting facts.
  const intro=/\b(?:we are|we['’]re|this is|welcome to|meet|introducing|here at)\s+(.+)/i;
  const clause=/\s*(?:[,;:|–—()]|\s+-\s+|\s+(?:who|which|and|based in|located in|specializing in)\b)/i;
  const proper=value=>title.test(value) || /^[A-Z][\w&'’-]+\.?$/.test(value);
  const declaration=/\b(?:our|the) (?:registered |legal |trading )?(?:(?:business|company|organization|corporate|trade)(?:'s|’s)? )?name\s*(?:is\b|[:–—-])\s*(.+)/i;
  const {classifyStatement,statementClauses}=require('./scoutQualificationPolarity');
  let possibleLabel=false;
  for(const {line,heading,boundary} of lines) {
    if(boundary) {possibleLabel=true;continue}
    if(!line) continue;
    if(own(line)) {possibleLabel=false;continue}
    const lineAssessment=classifyStatement(line);
    if(lineAssessment.contradiction) return ambiguous;
    if(lineAssessment.accessOnly && !declaration.test(line)) continue;
    if(section.test(words(line)) || serviceTopic(line)) continue;
    if(heading) {
      // A section title is never evidence. An unrecognized heading
      // suspends inheritance until a named operator takes responsibility.
      if(!topicHeading(line)) possibleLabel=true;
      continue;
    }
    const clauses=line.split(/(?<=[.!?])\s+/).flatMap(statementClauses);
    for(const sentence of clauses) {
      if(own(sentence)) {possibleLabel=false;continue}
      const declared=declaration.exec(sentence)?.[1];
      if(declared && !own(declared) && !own(declared.split(clause)[0])) return ambiguous;
      const assessment=classifyStatement(sentence);
      if(assessment.accessOnly) continue;
      const subject=actor.exec(sentence)?.[1];
      const self=/^(?:we|our)\b/i.test(sentence);
      const introduction=intro.exec(sentence)?.[1];
      if(introduction) {
        const speaker=introduction.replace(/^(?:the |a |an )?(?:team|people|staff|employees|division|operators|crew) (?:at|of|from|for)\s+/i,'');
        const who=speaker.split(clause)[0].trim();
        if(own(who) || own(speaker)) possibleLabel=false;
        else if(speaker!==introduction || proper(who) || !/^(?:a|an|the|your|our|proud|committed|based|located|dedicated|here|ready|open)\b/i.test(who))
          return ambiguous;
      }
      const affiliation=/\b(?:on behalf of|the team at|our company is|we represent|we work for)\s+(.+)/i.exec(sentence);
      if(affiliation && !own(affiliation[1].split(clause)[0])) return ambiguous;
      const lead=sentence.split(clause)[0].trim();
      if(lead!==sentence && proper(lead) && !own(lead) && !role.test(lead) && !self) possibleLabel=true;
      const named=/^(.{1,100}?)\s+(?:is|was|has|specializes in|manufactures)\b/i.exec(sentence)?.[1];
      if(named && !own(named) && !serviceTopic(named) && !/^(?:our|the|this|it)\b/i.test(named) &&
        (title.test(named) || claim.test(sentence) || /\blocated at\b/i.test(sentence))) return ambiguous;
      const marked=/^([^:]{1,100}):\s*(.+)$/.exec(sentence);
      if(marked && !own(marked[1]) && (claim.test(marked[2]) || /\b(?:we|our)\b/i.test(marked[2])))
        return ambiguous;
      if(subject && !role.test(subject) && !own(subject) && claim.test(sentence)) return ambiguous;
      if(possibleLabel && (self || role.test(subject || ''))) return ambiguous;
      // Do not extract "we" from the middle of an unbound label or quote.
      if(!self && /\bwe\b/i.test(sentence) && claim.test(sentence) && !own(marked?.[1])) return ambiguous;
      if(assessment.usable && (self || (subject && (role.test(subject) || own(subject))))) fragments.push(sentence);
      if(subject && own(subject)) possibleLabel=false;
      else if(!self && !subject && (title.test(sentence) || shortLabel.test(sentence) ||
        (clauses.length>1 && !/[.!?]$/.test(sentence) && !section.test(words(sentence))))) possibleLabel=true;
    }
    possibleLabel ||= line.length<=100 && !/[.!?]$/.test(line) && !/^\d/.test(line) &&
      !/^(?:we|our)\b/i.test(line) && !section.test(words(line));
  }
  const body=content(doc).replace(/\s+/g,' ').trim();
  return {association,body,fragments};
}

// Use the same statement boundaries for discovery, replay and admission.
// Neither extractor can join a heading or address to the next business.
function statements(page,url,domain) {
  const {extractFacilityBuyerStatements}=require('./scoutFacilityBuyerEvidenceCompletion');
  const {extractFirstPartyBusinessObservations}=require('../utils/websiteFirstPartyBusinessEvidence');
  const sources=page.fragments.map(line=>({url,text:'<p>'+line.replace(/&/g,'&amp;')
    .replace(/</g,'&lt;').replace(/>/g,'&gt;')+'</p>'}));
  const facts=extractFacilityBuyerStatements(sources,domain);
  const quotes=sources.flatMap(source=>extractFirstPartyBusinessObservations([source],domain)||[]);
  return {facts,quotes};
}
module.exports={historicalPremises,postal,compatible,visible,words,city,address,name,displayName,inspect,bound,matches,observation,same,complete,qualificationPage,statements};
