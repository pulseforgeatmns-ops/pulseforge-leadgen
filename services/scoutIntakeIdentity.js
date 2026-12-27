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
function address(value) {
  return words(String(value || '').replace(/\b(suite|ste|unit|apt|room|rm|building|bldg|floor|fl)\.?\s*#\s*/gi,'$1 ')
    .replace(/#\s*([a-z0-9]+)/gi,' ste $1')).replace(/\bnew hampshire\b/g,'nh')
    .replace(/\bbldg\b/g,'building').replace(/\brm\b/g,'room').replace(/\bfl\b/g,'floor')
    .replace(/\bunited states(?: of america)?\b|\busa\b/g,'')
    .replace(/\b(street|road|avenue|boulevard|drive|lane|highway|suite)\b/g,
      word=>({street:'st',road:'rd',avenue:'ave',boulevard:'blvd',drive:'dr',lane:'ln',highway:'hwy',suite:'ste'})[word])
    .replace(/\s+/g,' ').trim();
}
function name(value,location) {
  let result=words(value);
  // A listing's explicit city/state qualifier is not part of its trade name.
  const city=words(String(location || '').split(',')[1]);
  if(city) result=result.replace(new RegExp(' (?:'+city+' )(?:nh|new hampshire)$'),'');
  if(city) result=result.replace(new RegExp(' '+city+'$'),'');
  return result.replace(/(?:\s+(?:llc|incorporated|inc|corporation|corp|ltd))+$/,'').replace(/\s+/g,' ').trim();
}
function displayName(value,location) {
  if(typeof value!=='string') return value;
  const parts=value.split('|');
  const city=words(String(location || '').split(',')[1]);
  if(parts.length===2 && city && ['nh','new hampshire'].some(state=>words(parts[1])===city+' '+state))
    return parts[0].trim();
  return value;
}

// A word following "floor" or "building" is often a service, not a unit.
// Keep identifiers (including single letters) and ordinal floors. Only
// interpret a named unit on its own address line or in an address element.
function units(value, addressLine=false) {
  const normalized=address(value);
  const result=[];
  for(const match of normalized.matchAll(/\b(ste|unit|apt|floor|fl|room|rm|building|bldg) ([a-z0-9]+)\b/g)) {
    const [,kind,id]=match;
    const preceding=normalized.slice(0,match.index).trim();
    const followsAddress=/\b(?:[a-z]{2} \d{5}(?: \d{4})?|st|rd|ave|blvd|ln|way|dr|hwy)$/.test(preceding);
    const unitContext=/^(?:ste|unit|apt|room)$/.test(kind) ||
      /(?:^| )(?:at|in|on|to|inside|enter|visit|office|located|entrance)$/.test(preceding) ||
      (!preceding && id!=='a') || /\d/.test(id);
    if(!addressLine && !followsAddress && normalized!==match[0] && !unitContext) continue;
    if(/\d/.test(id) || id.length===1 || /^(?:ii|iii|iv|vi|vii|viii|ix)$/.test(id) ||
      ((addressLine || followsAddress || normalized===match[0]) && !/^(?:care|maintenance|cleaning|services|management|operations|team|staff)$/.test(id)))
      result.push(kind+' '+id);
  }
  for(const match of normalized.matchAll(/\b(\d+)(?:st|nd|rd|th) (?:floor|fl)\b/g)) result.push('floor '+match[1]);
  if(/^(?:ground|first|second|third|fourth|fifth|sixth|seventh|eighth|ninth|tenth) floor$/.test(normalized))
    result.push(normalized);
  return result;
}

function complete(location) {
  return /^\d+[a-z]? .+ [a-z]+ nh \d{5}(?: \d{4})?$/.test(address(location));
}
// Identity is a relation within one visible location block. Flattened page
// text is only useful for detecting contradictions, never for joining fields.
function inspect(page,company) {
  const {doc,content,body}=typeof page==='string' ? visible('<div>'+page+'</div>') : page;
  const location=address(company.location);
  const business=name(company.name,company.location);
  const none={quote:null,conflict:false};
  const conflict={quote:null,conflict:true};
  if(!business || !complete(location)) return none;
  const label=value=>{
    const exact=words(value).replace(/(?:\s+(?:llc|incorporated|inc|corporation|corp|ltd))+$/,'');
    return exact===business || words(value)===words(company.name);
  };
  const clean=n=>content(n).replace(/\s+/g,' ').trim();
  const atoms=[];
  const blocks=new Set(['p','div','section','article','address','li','ul','ol','dl','dt','dd','table','tr','td',
    'header','footer','nav','aside','main','h1','h2','h3','h4','h5','h6','figure','blockquote','hr']);
  function walk(node) {
    let nested=false;
    for(const child of node.children||[]) if(walk(child)) nested=true;
    if(!blocks.has(node.name)) return nested;
    if(!nested) atoms.push(node);
    return true;
  }
  walk(doc);
  const quotes=[];
  const expectedUnits=units(location,true);
  const observedUnits=atoms.flatMap(node=>units(clean(node),node.name==='address'));
  const physical=address(body);
  const addresses=atoms.filter(n=>n.name==='address');
  const street=location.split(' ').slice(0,2).join(' ');
  const mentionsSite=(' '+physical+' ').includes(' '+street+' ');
  if(mentionsSite && (addresses.length>1 || observedUnits.some(u=>!expectedUnits.includes(u)) ||
     (physical.match(/\b[a-z]{2} \d{5}\b/g)||[]).length>1)) return conflict;
  for(const node of atoms) {
    const line=clean(node);
    if(!line || line.length>1000) continue;
    // A business can identify itself in a single address or in an
    // explicit operating statement. Disallow intervening names or clauses.
    const first=line.split(/\.\s+(?=(?:our|we|the)\s)/i)[0];
    const normalized=address(first);
    if(normalized.endsWith(' '+location)) {
      const prefix=normalized.slice(0,-location.length).trim();
      const subject=prefix.replace(/ (?:is located at|operates (?:an? |the )?(?:(?:manufacturing|distribution|commercial|industrial|production|office|warehouse) )?(?:facility|plant|warehouse|office|center) at|located at)$/,'');
      if(label(subject)) quotes.push(first);
      else if(mentionsSite) return conflict;
    }
    if(node.name!=='address') continue;
    const siblings=node.parent.children.filter(n=>n.type!=='comment' && (n.type!=='text'||n.data.trim()));
    const previous=siblings[siblings.indexOf(node)-1];
    const headings=siblings.filter(n=>/^h[1-6]$/.test(n.name));
    if(mentionsSite && (headings.length>1 || headings.some(h=>!label(clean(h))))) return conflict;
    if(!previous || !/^(?:h[1-6]|p|strong)$/.test(previous.name) || !label(clean(previous))) continue;
    if(normalized!==location) return conflict;
    quotes.push(clean(previous)+' '+line);
  }
  if(quotes.length!==1) return quotes.length ? conflict : none;
  // The retained excerpt must itself contain the complete association.
  return {quote:quotes[0],conflict:false};
}

function bound(observations) {
  return observations.some(x=>x.quote) && !observations.some(x=>x.conflict);
}
function observation(page,company) {
  return inspect(page,company).quote;
}
function matches(page,company) {
  return !!observation(page,company);
}
function same(a,b) {
  return a.domain===b.domain && name(a.name,a.location)===name(b.name,b.location) &&
    address(a.location)===address(b.location);
}

// Select evidence before sentence extraction. Otherwise the last line of
// one directory entry gets concatenated with the first sentence of the next.
// The full visible page remains authoritative for premises contradictions.
function qualificationPage(html,company) {
  const page=visible(html);
  const association=inspect(page,company);
  const {doc,content}=page;
  const target=name(company.name,company.location);
  const label=node=>name(content(node),company.location)===target;
  const section=/^(?:about(?: us)?|contact(?: us)?|locations?|our (?:company|team|services|facilities|locations)|services|what we do)$/;
  const heading=node=>/^(?:h[1-6]|strong|dt)$/.test(node.name) &&
    (label(node) || !section.test(words(content(node))));
  const container=node=>/^(?:article|section|li|tr|div|aside)$/.test(node.name);
  const cards=DomUtils.findAll(container,doc.children);
  for(const node of cards) {
    const headings=node.children.filter(heading);
    const own=headings.some(label);
    const other=headings.some(h=>!label(h));
    const siblings=node.parent?.children?.filter(container) || [];
    const grouped=siblings.length>1 && siblings.some(s=>s.children.some(heading) ||
      s.children.some(child=>child.name==='address'));
    const includesPremises=association.quote && content(node).replace(/\s+/g,' ').includes(association.quote);
    // A statement like "we operate" inherits only its own entry's subject.
    if((other && !own) || (grouped && !own && !includesPremises)) {
      DomUtils.removeElement(node);
    } else if(own && other) return {association:{conflict:true,quote:null},body:'',html:''};
  }
  // Standalone headings have no card boundary. Do not inherit an unrelated
  // heading's first-person statements, even on an otherwise official page.
  const ambiguous={association:{quote:null,conflict:true},body:'',html:''};
  if(DomUtils.findAll(heading,doc.children).some(h=>!label(h))) return ambiguous;
  // A neighboring operator or purchaser may be named in a later sentence
  // without any heading. Check subjects before flattening the DOM.
  const action=/^([^.!?]{1,100}?)\s+(?:operates|owns|runs|manages|awards|purchases|procures|contracts for|outsources|issues|seeks)\s+(?:an? |the )?(?:manufacturing|distribution|commercial|industrial|production|warehouse|facilit(?:y|ies)|plant|janitorial|cleaning|maintenance|vendors?|contracts?|rfps?|bids?)\b/i;
  const role=/^(?:our|the)(?: (?:facilities|maintenance|operations|purchasing|procurement))? (?:company|team|organization|manager|director|department|office)$/i;
  const block=node=>/^(?:p|li|div|td|dd|article|section|body|main|address|header|aside|footer|h[1-6])$/.test(node.name);
  for(const node of [doc,...DomUtils.findAll(block,doc.children)]) {
    const prose=node.children.map(child=>block(child)?'\n':content(child)).join(' ');
    for(const sentence of prose.split(/\n|[.!?]\s+/)) {
      const subject=action.exec(sentence.trim().replace(/\s+/g,' '));
      if(subject && !role.test(subject[1]) && name(subject[1],company.location)!==target) return ambiguous;
    }
  }
  const body=content(doc).replace(/\s+/g,' ').trim();
  if(association.quote && !body.includes(association.quote)) return {association:{quote:null,conflict:true},body:'',html:''};
  return {association,body,html:doc.children.map(n=>DomUtils.getOuterHTML(n,{encodeEntities:false})).join(' ')};
}
module.exports={visible,words,address,name,displayName,inspect,bound,matches,observation,same,complete,qualificationPage};
