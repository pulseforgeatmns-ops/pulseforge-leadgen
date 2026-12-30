'use strict';
const {test}=require('node:test');
const assert=require('node:assert/strict');
const T=require('../services/anchorReleaseTransfer');
const review=require('../services/anchorThirtyReview');
const {hash}=require('../packages/acquisition-mission/DailyOutboundPolicy');
const paths=require('../config/anchorReviewedSourcePaths.json');
const from='49e502eed1de4f2d10309d071d47151220b4e75e',to='a'.repeat(40);
const payload={scope:{revision:from,expiresAt:'2027-01-29T17:34:36.764Z'}};
const row={payload,id:hash(payload)};
const p={purpose:'anchor_transfer_30_v1',from,to,tenant:'10',actor:'33',cohort:hash([T.domains,paths]),ramp:row.id};
test('transfer preserves the signed grant and rejects wrong release, switched scope or changed grant',async()=>{
  const db={query:async()=>({rows:[{payload:p}]})};
  assert.equal(await T.bound(db,row,to,'ramp'),from);
  assert.equal(await T.bound(null,row,from,'ramp'),from);
  await assert.rejects(T.bound(db,row,to,'inventory'));
  await assert.rejects(T.bound(db,row,'b'.repeat(40),'ramp'));
  await assert.rejects(T.bound(db,{...row,payload:{scope:{revision:from}}},to,'ramp'));
  for(const key of ['tenant','actor','cohort','from','purpose','ramp'])
    assert.equal(T.matches({...p,[key]:'other'},to,row,'ramp'),false);
});
test('fixed cohort excludes duplicates, cross-tenant and unlisted businesses',()=>{
  assert.equal(new Set(T.domains).size,30);
  const item={client_id:10,id:'1',website_url:T.domains[0]};
  assert.equal(review.select([item])[0],item);
  assert.equal(review.select([item,item])[0],null);
  assert.ok(review.select([{...item,client_id:21},{...item,website_url:'example.org'}]).every(x=>!x));
  assert.notEqual(review.fingerprint(item),review.fingerprint({...item,notes:'changed'}));
  assert.equal(Object.values(paths).flat().length,38);
});
test('contact and location conflicts remain held without requests',async()=>{
  for(const index of [10,11,27]){
    const result=await review.review({},index,()=>assert.fail());
    assert.match(result.reason,/conflict/);
  }
});
test('review stops when an existing claim is found',async()=>{
  const old=process.env.RENDER_GIT_COMMIT;
  try {
    process.env.RENDER_GIT_COMMIT=to;
    let calls=0;
    await review.run({query:async sql=>{assert.match(sql,/^SELECT/);calls++;return {rows:[{payload:p}],rowCount:1}}});
    assert.equal(calls,2);
  } finally {if(old===undefined)delete process.env.RENDER_GIT_COMMIT;else process.env.RENDER_GIT_COMMIT=old;}
});
