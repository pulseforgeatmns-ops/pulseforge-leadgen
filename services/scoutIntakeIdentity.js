'use strict';

// Conservative spelling equivalence, never fuzzy company or premises matching.
const words = value => String(value || '').toLowerCase().replace(/&/g,' and ')
  .replace(/[^a-z0-9]+/g,' ').trim();
const contains = (body,value) => !!value && (' '+body+' ').includes(' '+value+' ');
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
function matches(body,company) {
  // Both observations must occur on the same official page. Do not assemble a
  // company's identity and an unrelated location from separate captures.
  return contains(words(body),name(company.name,company.location)) &&
    contains(address(body),address(company.location));
}
function observation(body,company) {
  if(!matches(body,company)) return null;
  if(body.length<=1000) return body;
  const number=/^\d+/.exec(company.location || '')?.[0];
  if(!number) return null;
  for(const hit of body.matchAll(new RegExp('\\b'+number+'\\b','g'))) {
    const quote=body.slice(Math.max(0,hit.index-80),hit.index+700).trim();
    if(contains(address(quote),address(company.location))) return quote;
  }
  return null;
}
function same(a,b) {
  return a.domain===b.domain && name(a.name,a.location)===name(b.name,b.location) &&
    address(a.location)===address(b.location);
}
module.exports={words,address,name,displayName,matches,observation,same};
