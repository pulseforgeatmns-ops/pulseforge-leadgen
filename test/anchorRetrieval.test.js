'use strict';
const test=require('node:test');
const assert=require('node:assert/strict');
const I=require('../services/scoutIntakeIdentity');
const {targets,research}=require('../services/anchorSearchWorker');
const T=require('../services/anchorRetrievalTransfer');
const previous=require('../services/anchorSearchResumeTransfer');
const {hash}=require('../packages/acquisition-mission/DailyOutboundPolicy');
const company={name:'American Warehouse, Inc.',location:'23 Dumaine Ave, Nashua, NH 03063, USA'};
const card='<address><div>American Warehouse</div><div>23 Dumaine Avenue</div><div>Nashua, NH 03063</div></address>';
test('exact visible split address and no cross-listing or contradictory bindings',()=>{
  assert.equal(I.inspect(card,company).quote,'American Warehouse 23 Dumaine Avenue Nashua, NH 03063');
  for(const html of [card.replace('23 ','24 '),card.replace('03063','03062'),
    card.replace('Avenue','Avenue Suite 2'),card.replace('American','Other'),
    card.replace('</div>','</div></address><address>'),card.replace('<div>23','<div hidden>23'),
    card+'<p>88 Main Street, Bedford, NH 03110</p>'])
    assert.equal(I.bound([I.inspect(html,company)]),false,html);
});
test('reuse final paths, skip duplicates and dead links and cap requests',()=>{
  const url='https://site.org/contact';
  assert.deepEqual(targets('site.org',[{url,final:url+'/'},{url},{url:url+'2',failure:'http_404'}]),[url+'/','https://site.org/']);
  assert.equal(targets('site.org',Array.from({length:6},(_,i)=>({url:url+i}))).length,4);
});
test('saved hints never invoke discovery even with provider credentials absent',async()=>{
  const result=await research(company,'site.org',async()=>{},()=>assert.fail(),{sources:[{url:'https://site.org/',failure:'http_403'}]});
  assert.deepEqual(result.hits,[]);
  assert.equal(result.reason,'source_unavailable');
});
test('require all thirty unique original results with matching indexes and domains',async()=>{
  const rows=T.domains.map((domain,index)=>({id:hash([hash([previous.key,'benchmark',index]),'anchor_search_result']),
    payload:{transfer:previous.key,index,domain,reason:'premises_unverified'}}));
  const db={query:async()=>({rows})};
  assert.equal((await T.originals(db)).length,30);
  rows[1]=rows[0];
  await assert.rejects(T.originals(db));
});
