'use strict';
// Providers discover URLs only. Never send notes, contacts or customer identifiers.
const endpoints={exa:'https://api.exa.ai/search',parallel:'https://api.parallel.ai/v1/search'};
const pageLimits=Object.freeze({timeoutMs:15000,responseBytes:2*1024*1024});
function safe(web,raw,domain) {
  const url=web.validatedUrl(raw,domain);
  if(url.search || url.href.length>512 || !/^\/[a-zA-Z0-9._~/-]*$/.test(url.pathname) ||
    /\/(?:logout|delete|unsubscribe|admin|login|cart|checkout)(?:\/|$)/i.test(url.pathname))throw Error('unsafe_path');
  return url;
}
async function search(provider,domain,company,city,web,request=fetch,person=null) {
  if(!Object.hasOwn(endpoints,provider))throw Error('provider');
  const key=process.env[provider.toUpperCase()+'_API_KEY'];
  if(!key?.trim())throw Error('missing_key');
  const identity=typeof person==='string'&&/^[\p{L}][\p{L}'’.-]{0,49} [\p{L}][\p{L}'’.-]{0,49}$/u.test(person)?' '+person:'';
  const query=('site:'+domain+' '+company+' '+city+' NH facilities operations management purchasing custodial vendors contact'+identity+(identity?' direct professional email':'')).slice(0,350);
  const body=provider==='exa'?{query,type:'auto',numResults:5,includeDomains:[domain]}:
    {objective:('Find official pages for '+company+' in '+city+', NH confirming current operations and who manages facilities or selects cleaning vendors.'+(identity?' Confirm the current public business role and published direct work email of'+identity+'.':'')).slice(0,400),
      search_queries:['site:'+domain+' '+city+' NH facilities operations management'+identity+(identity?' email':'')],
      advanced_settings:{max_results:5}};
  const res=await request(endpoints[provider],{method:'POST',redirect:'error',signal:AbortSignal.timeout(15000),
    headers:{'content-type':'application/json','x-api-key':key},body:JSON.stringify(body)});
  if(!res.ok){await res.body?.cancel();throw Error('provider_'+res.status);}
  const chunks=[];
  let size=0;
  for await(const chunk of res.body){
    if((size+=chunk.length)>512*1024)throw Error('provider_size');
    chunks.push(chunk);
  }
  const {results}=JSON.parse(Buffer.concat(chunks).toString('utf8'));
  if(!Array.isArray(results))throw Error('provider_schema');
  const urls=new Set();
  for(const item of results.slice(0,5)){
    try {urls.add(safe(web,item.url,domain).href);}catch { /* discard external or unsafe paths */ }
  }
  return [...urls];
}
async function capture(web,raw,domain,check) {
  const seen=new Set();
  let url=safe(web,raw,domain);
  for(let hop=0;hop<=3;hop++){
    if(seen.has(url.href))throw Error('redirect_loop');
    seen.add(url.href);
    await check();
    const ip=await web.resolvePublicHost(url.hostname);
    const res=await web.httpsTransport(url,ip,pageLimits);
    if([301,302,303,307,308].includes(res.status)&&res.headers.location) {
      url=safe(web,new URL(res.headers.location,url),domain);
      continue;
    }
    if(res.status!==200)throw Error('http_'+res.status);
    if(!/^text\/(?:html|plain)\b/i.test(res.headers['content-type']||'') ||
      !res.body?.trim() || res.body.includes('\uFFFD') || Buffer.byteLength(res.body)>pageLimits.responseBytes)throw Error('invalid_page');
    return {sourceUrl:url.href,html:res.body,capturedAt:new Date().toISOString()};
  }
  throw Error('redirect_limit');
}
function failure(e) {
  return /^(?:(?:http|provider)_\d{3}|redirect_loop|redirect_limit|invalid_page|request_timeout|response_too_large|unsafe_path)$/.test(e?.message)
    ? e.message : 'fetch_failed';
}
// A discovery URL is a hint only. The worker must capture and independently
// qualify the official premises before it can become a candidate.
async function discover(provider,town,vertical,web,request=fetch,lane='relationship'){
  if(!Object.hasOwn(endpoints,provider)||!/^[a-z ]{3,24}$/i.test(town)||!/^[a-z_]{3,30}$/.test(vertical))throw Error('provider');
  const key=process.env[provider.toUpperCase()+'_API_KEY'];
  if(!key?.trim())throw Error('missing_key');
  const lanes={relationship:'official company location and contact website',renewal:'current cleaning or facilities purchasing or bid opportunities',opening:'announced new facility opening or expansion',records:'current public facility inspection or regulatory records',turnover:'construction or commercial premises turnover',hiring:'current facilities or custodial hiring notices'};
  if(!Object.hasOwn(lanes,lane))throw Error('provider');
  const query=vertical.replaceAll('_',' ')+' businesses in '+town+', New Hampshire '+lanes[lane]+' official organization website';
  const body=provider==='exa'?{query,type:'auto',numResults:5}:
    {objective:query,search_queries:[query],advanced_settings:{max_results:5}};
  const res=await request(endpoints[provider],{method:'POST',redirect:'error',signal:AbortSignal.timeout(15000),
    headers:{'content-type':'application/json','x-api-key':key},body:JSON.stringify(body)});
  if(!res.ok){await res.body?.cancel();throw Error('provider_'+res.status);}
  let size=0;const chunks=[];
  for await(const chunk of res.body){if((size+=chunk.length)>512*1024)throw Error('provider_size');chunks.push(chunk);}
  const {results}=JSON.parse(Buffer.concat(chunks).toString('utf8'));
  if(!Array.isArray(results))throw Error('provider_schema');
  const domains=new Map();
  for(const item of results.slice(0,5)){
    try{
      const url=new URL(item.url),domain=url.hostname.replace(/^www\./,'');
      const {isPersonalEmailProviderDomain,isHostedBuilderDomain}=require('../utils/canonicalEmailEligibility');
      if(isPersonalEmailProviderDomain(domain)||isHostedBuilderDomain(domain))continue;
      const verified=safe(web,url.href,domain);
      if(!domains.has(domain))domains.set(domain,verified.href);
    }catch{/* discard invalid paths */}
  }
  return [...domains].map(([domain,url])=>({domain,url}));
}
module.exports={capture,search,discover,failure,pageLimits};
