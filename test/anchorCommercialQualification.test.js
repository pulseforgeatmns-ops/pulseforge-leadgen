'use strict';
const test=require('node:test');
const assert=require('node:assert/strict');
const {reason,worklist,readDecision}=require('../services/anchorCommercialQualification');
const now=Date.parse('2026-12-31'),domain='example.org';
const row={company:'Juniper Kitchen',location:'7 Colby Ct, Bedford, NH 03110, USA',vertical:'restaurant',id:'q',client_id:10};
const page=(body,path='/')=>({body,title:'Juniper Kitchen',sourceUrl:'https://example.org'+path,capturedAt:new Date(now).toISOString()});
const place='7 Colby Court Bedford New Hampshire 03110';
const check=(pages,patch={})=>reason({...row,...patch},domain,pages,now);
test('independent contact and menu pages, ZIP+4, no buyer or purchasing event required',()=>{
  const q=check([page(place+'-1234'),page('View menu','/food')]);
  assert.equal(q.business,'qualified');
  assert.equal(q.contact,'research decision maker');
  assert.equal(q.scope,'front of house only');
  assert.equal(q.sources.length,2);
  assert.equal(q.outreach,'blocked');
});
test('uncertain or contradictory facts stay on hold',()=>{
  const ok=page(place+' Order online');
  for(const pages of [[page(place)],[page('Bedford NH 03110 Dinner menu')],[page('Near '+place+' Order online')],
    [ok,page('We have moved to Nashua')],[ok,page(place.replace('03110','03111'))],
    [ok,page(place.replace('Court','Court Suite 3'))],[page(place+'-1111 Order online'),page(place+'-2222')],
    [page('Another Cafe '+place+' Order now')],[page(place+' Not accepting reservations')],[page(place+' No reservations')],[page(place+' Order online unavailable')],
    [page(place),page('9 Main St Nashua NH 03060 View menu','/other')],
    [page(place+' 9 Main St Nashua NH 03060 Order now')],[page('Former address '+place+' Order now')],
    [{...ok,title:'Other Cafe'}],[{...ok,sourceUrl:'https://example.org.invalid/'}],
    [{...ok,capturedAt:'2025-01-01'}],[{...ok,capturedAt:'2027-01-01'}]]){
    assert.equal(check(pages).business,'hold',JSON.stringify(pages));
  }
  assert.equal(check([ok],{client_id:21}).business,'hold');
  assert.equal(check([ok],{location:'7 Colby Court Ste 2, Bedford, NH 03110'}).business,'hold');
});
test('missing ZIP requires two distinct named branch references',()=>{
  const p=page('Juniper Kitchen 7 Colby Ct Bedford NH Order now');
  assert.equal(check([p,p]).business,'hold');
  assert.equal(check([p,{...p,sourceUrl:p.sourceUrl+'order'}]).business,'qualified');
});
test('only current, versioned, independently sourced results enter the worklist',()=>{
  const site=page(place+' Dinner menu');
  const p={index:2,queueId:row.id,domain,reason:'premises_unverified',branchReview:{...check([site]),version:2},
    sources:[{final:site.sourceUrl,at:site.capturedAt,digest:'a'.repeat(64)}]};
  const read=patch=>readDecision({...p,...patch},row,domain,now,false);
  const item={id:'s',domain,index:2,qualification:read({})};
  assert.equal(worklist([item]).length,1);
  assert.equal(worklist([item,item]).length,0);
  for(const patch of [{reason:'prior_review_hold'},{reason:'research_exhausted'},{sources:[]},{branchReview:null},{queueId:'changed'}])
    assert.equal(read(patch).business,'hold');
  assert.equal(readDecision(p,row,domain,now,true).business,'hold');
});
