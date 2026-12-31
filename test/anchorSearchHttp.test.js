'use strict';
const test=require('node:test');
const assert=require('node:assert/strict');
const {search,capture}=require('../services/anchorSearchHttp');
const domain='company.org';
const url='https://company.org/team';
function fixture(){
  const calls=[];
  return {calls,validatedUrl(value){
    const u=new URL(value);
    assert.ok([domain,'www.'+domain].includes(u.hostname)&&u.protocol==='https:');
    return u;
  },async resolvePublicHost(host){calls.push(host);return {address:'1.2.3.4'};},
  async httpsTransport(u,ip){
    assert.equal(ip.address,'1.2.3.4');
    return u.hostname===domain?{status:301,headers:{location:'https://www.company.org/team/'}}:
      {status:200,headers:{'content-type':'text/html'},body:'Official page'};
  }};
}
test('revalidate and pin www before reading the final page',async()=>{
  const web=fixture();
  let checked=0;
  const p=await capture(web,url,domain,()=>checked++);
  assert.equal(checked,2);
  assert.deepEqual(web.calls,[domain,'www.'+domain]);
  assert.equal(p.sourceUrl,'https://www.company.org/team/');
});
test('reject loops, external redirects, query strings, incomplete and denied responses',async()=>{
  for(const [status,location] of [[301,url],[302,'https://third.party/'],[307,'/team?key=x'],[202],[403],[404]]){
    const web=fixture();
    web.httpsTransport=async()=>({status,headers:{location}});
    await assert.rejects(capture(web,url,domain,()=>{}));
    assert.deepEqual(web.calls,[domain]);
  }
});
for(const provider of ['exa','parallel'])test(provider+' returns only same-site URLs',async()=>{
  const key=provider.toUpperCase()+'_API_KEY',prev=process.env[key];
  process.env[key]='fixture';
  try{
    const result=await search(provider,domain,'Company','Bedford',fixture(),async(endpoint,opts)=>{
      assert.equal(endpoint,provider==='exa'?'https://api.exa.ai/search':'https://api.parallel.ai/v1/search');
      assert.equal(opts.redirect,'error');
      assert.equal(opts.headers['x-api-key'],'fixture');
      const body=JSON.parse(opts.body);
      if(provider==='parallel'){
        assert.deepEqual(Object.keys(body).sort(),['advanced_settings','objective','search_queries']);
        assert.deepEqual(body.advanced_settings,{max_results:5});
        assert.equal(body.search_queries.length,1);
        assert.match(body.search_queries[0],/^site:company\.org Bedford NH/);
        assert.notEqual(body.objective,body.search_queries[0]);
      }else assert.equal(body.numResults,5);
      return Response.json({results:[{url,text:'do not trust'},{url},{url:'https://unrelated.org/'}]});
    });
    assert.deepEqual(result,[url]);
    await assert.rejects(search(provider,domain,'Company','Bedford',fixture(),async()=>new Response('',{status:402})),/provider_402/);
  }finally{if(prev===undefined)delete process.env[key];else process.env[key]=prev;}
});

test('accept complete larger HTML and reject oversize even without a length header',async()=>{
  const web=fixture();
  let body='a'.repeat(300000);
  web.httpsTransport=async(u,ip,limits)=>{
    assert.equal(limits.responseBytes,2097152);
    return {status:200,headers:{'content-type':'text/html'},body};
  };
  assert.equal((await capture(web,url,domain,()=>{})).html.length,300000);
  body='a'.repeat(2097153);
  await assert.rejects(capture(web,url,domain,()=>{}),/invalid_page/);
});
