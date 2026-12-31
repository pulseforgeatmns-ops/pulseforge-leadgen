'use strict';

const {continuesScope,purchasingAuthority,internalRole,classifyStatement,relation,sentences,statementClauses}=require('./scoutQualificationPolarity');
const {hostKey:host}=require('./scoutHostIdentity');
const {parseDocument,DomUtils}=require('htmlparser2');

function visible(html) {
  const doc=parseDocument(html);
  for (const element of DomUtils.findAll(n=>['script','style','template','noscript','svg'].includes(n.name) ||
    n.attribs?.hidden!==undefined || n.attribs?.['aria-hidden']==='true' ||
    /(?:display\s*:\s*none|visibility\s*:\s*hidden)/i.test(n.attribs?.style || ''),doc.children)) DomUtils.removeElement(element);
  const content=node=>node.type==='text'?node.data:(node.children||[]).map(child=>{
    const value=content(child);
    return /^(?:div|p|h[1-6]|address|li|td|tr|br|section|article|aside|footer|nav|header)$/.test(child.name)?' '+value+' ':value;
  }).join('');
  return {doc,content,body:content(doc).replace(/\s+/g,' ').trim()};
}

// Conservative spelling equivalence, never fuzzy company or premises matching.
const words = value => String(value || '').toLowerCase().replace(/&/g,' and ')
  .replace(/[^a-z0-9]+/g,' ').trim();
const {officeBuilding,parse,withoutDeliveryPostcodes,operatingConflict,address,city,postal,complete,compatible,historicalPremises,street,addressEnd}=require('./scoutPremises');

// Keep legal designators at the end of a name separate from initials in
// the business itself. The underlying listing and snapshot stay verbatim.
const designators=['llc','inc','incorporated','corp','corporation','ltd'];
const initials=designators.filter(x=>x.length<=4).map(x=>x.split('').join(' '));
const expandedForms=['limited liability company','limited'];
const terminalDesignator=new RegExp(' (?:'+[...designators,...initials,...expandedForms].join('|')+')$');
function name(value,location) {
  let result=words(value);
  const locality=city(location);
  if(locality) result=result.replace(new RegExp(' '+locality+'(?: nh| new hampshire)?$'),'');
  while(terminalDesignator.test(result)) result=result.replace(terminalDesignator,'');
  return result;
}
// Exclusion-only forms for stored digests created before legal initials
// were recognized. Never use a digest as permission to complete work.
function historicalNames(value,location) {
  const canonical=name(value,location);
  return canonical?[canonical,...[...initials,...expandedForms].map(suffix=>canonical+' '+suffix)]:[];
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

// Identity is a relation within one visible location block. Flattened page
// text is only useful for detecting contradictions, never for joining fields.
function topicHeading(line) {
  const topic=/^(?:our )?(?:(?:production|industrial|technical|manufacturing|engineering|company) )?(?:[a-z]+ities|services|processes|operations|products|equipment|overview|expertise|resources)$/;
  return topic.test(words(line));
}
const operatingSite='(?:(?:manufacturing|distribution|commercial|industrial|production|office|warehouse) )?(?:facility|plant|warehouse|office|center)';
const addressPredicate=new RegExp(' (?:is located at|operates (?:an? |the )?(?:'+officeBuilding+'|'+operatingSite+') at|located at)$');
function inspect(page,company) {
  const {doc,content,body}=typeof page==='string' ? visible('<div>'+page+'</div>') : page;
  const location=address(company.location);
  const business=name(company.name,company.location);
  const none={quote:null,conflict:false};
  const conflict={quote:null,conflict:true};
  if(!business || !complete(company.location)) return none;
  const label=value=>name(value,company.location)===business;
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
  const expected=postal(company.location);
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
  // Only corroborate a locality tied to this site. Never use a town
  // and postal code as the business/address binding. Record extensions
  // here too, so two captures cannot rely on different ZIP+4s.
  const premises=parse(company.location);
  const repeated=new RegExp('\\b(?:in|at|from|within) '+premises.municipality+
    ' nh '+premises.zip+'(?: (\\d{4}))?(?= |$)','g');
  const remaining=residual.replace(repeated,(_,ext)=>{
    if(ext) extensions.add(ext);
    return ' ';
  });
  if(extensions.size>1 || postcode.test(withoutDeliveryPostcodes(remaining))) return conflict;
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
  // Check all visible operating references, even outside the section
  // selected for affirmative evidence. The same check runs on stored claims.
  if(sentences(body).flatMap(statementClauses).some(line=>operatingConflict(line,premises))) return conflict;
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
      const subject=prefix.replace(addressPredicate,'');
      if(label(subject)) quotes.push(first);
      // A matching address restatement corroborates the card but cannot
      // independently bind a first-person pronoun to the business.
      else if(/^our (?:current |operating |physical )?address is (?:(?:now|currently|presently) )?(?:at )?$/.test(prefix+' ')) continue;
      else if(mentionsSite && !/^(?:we|our (?:company|facility|office|plant)) (?:operate\b.* at|is located at|are located at)$/.test(prefix))
        return conflict;
    }
    if(node.name!=='address') continue;
    const siblings=node.parent.children.filter(n=>n.type!=='comment' && (n.type!=='text'||n.data.trim()));
    const previous=siblings[siblings.indexOf(node)-1];
    const headings=siblings.filter(n=>/^h[1-6]$/.test(n.name));
    if(mentionsSite && headings.some(h=>!label(clean(h)) && !topicHeading(clean(h)))) return conflict;
    if(!previous || !/^(?:h[1-6]|p|strong)$/.test(previous.name) || !label(clean(previous))) continue;
    if(!compatible(line,company.location)) return conflict;
    quotes.push(clean(previous)+' '+line);
  }
  // Some official contact cards put the name, street and city in
  // separate child blocks. Never assemble fields across listing boundaries.
  for(const card of DomUtils.findAll(n=>n.name==='address' ||
    /^(?:div|section|footer)$/.test(n.name) &&
    (n.attribs.class||'').split(/\s+/).some(x=>/^(?:contact-info|location-card|company-address|postal-address|business-address|footer-address)$/.test(x)),doc.children)){
    if(DomUtils.findOne(n=>/^(?:address|section|article|li|table|nav|aside|header|footer|blockquote)$/.test(n.name) ||
      Object.hasOwn(n.attribs,'itemscope'),card.children))continue;
    const lines=card.children.filter(n=>clean(n));
    if(lines.length<2 || lines.length>6 || !label(clean(lines[0])))continue;
    const parts=lines.slice(1).map(clean);
    if(/^(?:(?:phone|tel|fax)\s*:?\s*)?(?:\+?1[ .-]?)?\(?\d{3}\)?[ .-]\d{3}[ .-]\d{4}$/i.test(parts.at(-1)))parts.pop();
    const full=parts.join(' ');
    const quote=clean(lines[0])+' '+full;
    if(quote.length<=400 && address(full).replace(/( nh \d{5}) \d{4}$/,'$1')===expected.key &&
      body.includes(quote))quotes.push(quote);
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
  const domain=host(a.domain);
  const business=name(a.name,a.location);
  return !!business && !!domain && domain===host(b.domain) && business===name(b.name,b.location) &&
    compatible(a.location,b.location);
}

// Only use paragraphs with an attributable subject. Never feed a flattened
// directory to the loose first-person extractor. Keep the original document
// for the premises check and the original bytes for snapshot verification.
function speaker(company) {
  const target=company && name(company.name || company.company,company.location);
  const matches=value=>!!target && name(value,company.location)===target;
  matches.business=target;
  matches.premises=parse(company?.location);
  return matches;
}

const clause=/\s*(?:[,;:|–—()]|\s+-\s+|\s+(?:who|which|and|based in|located in|specializing in)\b)/i;
const claim=new RegExp('\\b(?:'+officeBuilding+'|manufactur\\w*|distribution|warehouse|facilit(?:y|ies)|plant|'+
  'janitorial|cleaning|procurement|purchas\\w*|vendors?|contracts?|rfps?|bids?|outsourc\\w*)\\b','i');
const declaration=/\b(?:our|the) (?:registered |legal |trading )?(?:(?:business|company|organization|corporate|trade)(?:'s|’s)? )?name\s*(?:is\b|[:–—-])\s*(.+)/i;
const affiliation=/\b(?:on behalf of|the team at|our company is|we represent|we work for)\s+(.+)/i;
function conflictingDeclaration(sentence,own) {
  for(const part of statementClauses(sentence)) {
    const declared=declaration.exec(part)?.[1] || affiliation.exec(part)?.[1];
    if(declared && (!own || (!own(declared) && !own(declared.split(clause)[0])))) return true;
    // "We are operating ..." is an activity, not a declaration of name.
    const introduction=/\b(?:we are|we['’]re|this is|welcome to|here at)\s+(.+)/i.exec(part)?.[1];
    if(!introduction) continue;
    const label=introduction.split(clause)[0].trim();
    if(/^(?:the |an? |our |your |open\b|closed\b|currently\b|operating\b|based\b|located\b)/i.test(label)) continue;
    if(/^[A-Z][\w&'’-]*(?: [A-Z][\w&'’.-]*){1,8}[.!]?$/.test(label) && !own?.(label)) return true;
  }
  return false;
}

// Visible first-party notices are negative evidence even when they are
// outside the main content. Quoted third-party speech cannot testify for
// the business. Never feed the removed regions to the positive extractor.
function contradictoryNotice({doc,content},own) {
  for(const quoted of DomUtils.findAll(n=>/^(?:blockquote|q|cite)$/.test(n.name),doc.children))
    DomUtils.removeElement(quoted);
  for(const region of DomUtils.findAll(n=>/^(?:footer|aside|nav|form)$/.test(n.name),doc.children)) {
    for(const sentence of sentences(content(region).replace(/\s+/g,' '))) {
      if(conflictingDeclaration(sentence,own)) return true;
      if(!classifyStatement(sentence,own).contradiction) continue;
      const introduction=sentence.match(/^(.+?)\s+(?:has|have|is|are|was|closed|ceased|permanently)\b/i);
      const owner=introduction?.[1].split(/['’]s\b/)[0];
      if(!introduction || /\b(?:our|we|this|the|all|no|closed|permanently)\b/i.test(introduction[1]) ||
        !own || own(owner)) return true;
    }
  }
  return false;
}

function removeBoilerplate(doc) {
  for(const node of DomUtils.findAll(n=>/^(?:nav|footer|aside|blockquote|q|cite|form|template)$/.test(n.name),doc.children))
    DomUtils.removeElement(node);
}

function qualificationPage(html,company) {
  const page=visible(html);
  const association=inspect(page,company);
  const {doc,content}=page;
  const target=name(company.name,company.location);
  const own=speaker(company);
  const ambiguous={association:{quote:null,conflict:true},body:'',fragments:[]};
  if(association.conflict || !target || contradictoryNotice(page,own)) return ambiguous;

  const section=/^(?:about(?: us)?|(?:business |office |visiting )?hours|contact(?: us)?|locations?|our (?:company|team|services|facilities|locations)|services|what we do)$/;
  // Footer identity was checked above, before removing boilerplate. It
  // cannot donate operational or buyer statements to the main content.
  removeBoilerplate(doc);

  // Preserve inline emphasis within a sentence. A break or a block boundary
  // ends the current fragment, even when the previous label lacks punctuation.
  const lines=[];
  let parts=[];
  function flush() {
    const line=parts.join('').replace(/\s+/g,' ').trim();
    const prior=lines.at(-1);
    if(line && prior?.line && !prior.heading && continuesScope(prior.line,line)) prior.line+=' '+line;
    else if(line) lines.push({line});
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
  const role=internalRole;
  // A short standalone name can introduce another speaker even if it ends
  // in punctuation ("Birch Machines, Inc.") or has no semantic heading tag.
  const title=/^(?:[A-Z][\w&'’-]*[.,]?\s+){1,8}[A-Z][\w&'’-]*[.:]?$/;
  const serviceTopic=value=>/^(?:floor care|building maintenance|floor cleaning)$/.test(words(value));
  const shortLabel=/^[a-z][\w&'’-]* [a-z][\w&'’-]*[.:]$/i;
  // Bind first-person statements to the current speaker. An explicit
  // name can establish its own scope, but a topic cannot restore a lost
  // one. Treat descriptive introductions as labels before extracting facts.
  const intro=/\b(?:we are|we['’]re|this is|welcome to|meet|introducing|here at)\s+(.+)/i;
  const proper=value=>title.test(value) || /^[A-Z][\w&'’-]+\.?$/.test(value);
  let possibleLabel=false;
  for(const {line,heading,boundary} of lines) {
    if(boundary) {possibleLabel=true;continue}
    if(!line) continue;
    if(own(line)) {possibleLabel=false;continue}
    const lineAssessment=classifyStatement(line,own);
    if(lineAssessment.contradiction || sentences(line).some(value=>conflictingDeclaration(value,own))) return ambiguous;
    if(lineAssessment.accessOnly && !declaration.test(line)) continue;
    if(section.test(words(line)) || serviceTopic(line)) continue;
    if(heading) {
      // A section title is never evidence. An unrecognized heading
      // suspends inheritance until a named operator takes responsibility.
      if(!topicHeading(line)) possibleLabel=true;
      continue;
    }
    const clauses=sentences(line).flatMap(statementClauses);
    for(const sentence of clauses) {
      if(own(sentence)) {possibleLabel=false;continue}
      const assessment=classifyStatement(sentence,own);
      if(assessment.accessOnly) continue;
      const authority=purchasingAuthority(sentence,own);
      const subject=authority?.actor || relation(sentence)?.subject;
      const self=/^(?:we|our)\b/i.test(sentence);
      // A parsed first-person predicate can describe a current site or
      // purchasing responsibility. Keep identity checks for other introductions.
      const firstPerson=(assessment.current || assessment.purchaser) && /^we$/i.test(subject || '');
      const introduction=firstPerson ? null : intro.exec(sentence)?.[1];
      if(introduction) {
        const speaker=introduction.replace(/^(?:the |a |an )?(?:team|people|staff|employees|division|operators|crew) (?:at|of|from|for)\s+/i,'');
        const who=speaker.split(clause)[0].trim();
        if(own(who) || own(speaker)) possibleLabel=false;
        else if(speaker!==introduction || proper(who) || !/^(?:a|an|the|your|our|proud|committed|based|located|dedicated|here|ready|open)\b/i.test(who))
          return ambiguous;
      }
      const lead=sentence.split(clause)[0].trim();
      if(lead!==sentence && proper(lead) && !own(lead) && !role.test(lead) && !self) possibleLabel=true;
      // A dependent restriction can have its own copula. Resolve the
      // speaker on the scoped predicate, retaining the source for all
      // visible declarations, contradicting evidence and stored quotes.
      const named=/^(.{1,100}?)\s+(?:is|was|has|specializes in|manufactures)\b/i.exec(authority?.predicate || sentence)?.[1];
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
  return {association,body,fragments,own};
}

// Use the same statement boundaries for discovery, replay and admission.
// Neither extractor can join a heading or address to the next business.
function statements(page,url,domain) {
  const {extractFacilityBuyerStatements}=require('./scoutFacilityBuyerEvidenceCompletion');
  const {extractFirstPartyBusinessObservations}=require('../utils/websiteFirstPartyBusinessEvidence');
  const sources=page.fragments.map(line=>({url,text:'<p>'+line.replace(/&/g,'&amp;')
    .replace(/</g,'&lt;').replace(/>/g,'&gt;')+'</p>'}));
  const facts=extractFacilityBuyerStatements(sources,domain,page.own);
  const quotes=sources.flatMap(source=>extractFirstPartyBusinessObservations([source],domain)||[])
    .filter(observation=>page.fragments.includes(observation.quote));
  return {facts,quotes};
}
module.exports={historicalNames,speaker,contradictoryNotice,removeBoilerplate,historicalPremises,postal,compatible,visible,words,city,address,name,displayName,inspect,bound,matches,observation,same,complete,qualificationPage,statements};
