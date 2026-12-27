'use strict';

// Conservative spelling equivalence, never fuzzy company or premises matching.
const words = value => String(value || '').toLowerCase().replace(/&/g,' and ')
  .replace(/[^a-z0-9]+/g,' ').trim();
function address(value) {
  return words(String(value || '').replace(/#\s*([a-z0-9]+)/gi,' ste $1')).replace(/\bnew hampshire\b/g,'nh')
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
// Identity is a relation within one visible location block. Flattened page
// text is only useful for detecting contradictions, never for joining fields.
function inspect(page,company) {
  const {doc,content,body}=page;
  const location=address(company.location);
  const business=name(company.name,company.location);
  const none={quote:null,conflict:false};
  const conflict={quote:null,conflict:true};
  if(!business || !/^\d+[a-z]? .+ [a-z]+ nh \d{5}(?: \d{4})?$/.test(location)) return none;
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
  const units=value=>address(value).match(/\b(?:ste|unit|apt|floor|fl|room|rm|building|bldg) [a-z0-9-]+\b/g)||[];
  const expectedUnits=units(location);
  const physical=address(body);
  const street=location.split(' ').slice(0,2).join(' ');
  const mentionsSite=(' '+physical+' ').includes(' '+street+' ');
  if(mentionsSite && (units(body).some(u=>!expectedUnits.includes(u)) ||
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
  return typeof page==='string' ? null : inspect(page,company).quote;
}
function matches(page,company) {
  return !!observation(page,company);
}
function same(a,b) {
  return a.domain===b.domain && name(a.name,a.location)===name(b.name,b.location) &&
    address(a.location)===address(b.location);
}
module.exports={words,address,name,displayName,inspect,bound,matches,observation,same};
