'use strict';
const test=require('node:test'),assert=require('node:assert/strict');
const {forecast,allowance,ramp}=require('../services/anchorContinuousPolicy');
const scope={timeZone:'America/New_York',weekdays:[1,2,3,4,5],startHour:9,endHour:17,dailyCap:50,totalCap:879,startsAt:'2026-12-31T14:00:00Z',expiresAt:'2027-01-29T22:00:00Z'};
const now='2026-12-31T15:00:00Z';
test('forecast uses actual active sending days, eligible follow-ups, and remaining lifetime',()=>{
  const f=forecast({now,scope,usage:{days:2,today:1,total:866},followups:[
    {id:'prior',day:'2026-12-31',eligible:true,validUntil:'2027-01-03T00:00:00Z'},
    {id:'prior',day:'2026-12-31',eligible:true,validUntil:'2027-01-03T00:00:00Z'},
    {id:'suppressed',day:'2026-12-31',eligible:false,validUntil:'2027-01-03T00:00:00Z'}],ready:[]});
  assert.deepEqual(f.windows.map(w=>[w.day,w.stage,w.capacity,w.followups]),[
    ['2026-12-31',5,4,1],['2027-01-01',8,8,0],['2027-01-04',8,1,0]]);
  assert.equal(f.target,12);assert.equal(f.state,'red');
  assert.deepEqual([1,3,4,7,10,13,16,21].map(ramp),[5,5,8,12,18,25,35,50]);
});
test('expired, duplicate, and insufficient candidates cannot inflate queue coverage',()=>{
  const f=forecast({now,scope,usage:{days:0,today:0,total:0},ready:[
    {recipient:'one@a.test',company:'a',validUntil:'2027-01-04T22:00:00Z'},
    {recipient:'two@a.test',company:'a',validUntil:'2027-01-04T22:00:00Z'},
    {recipient:'one@a.test',company:'b',validUntil:'2027-01-04T22:00:00Z'},
    {recipient:'old@c.test',company:'c',validUntil:'2026-12-31T13:00:00Z'}]});
  assert.equal(f.covered,1);assert.equal(f.shortage,14);
});
test('three-day target excludes days outside the actual authorization',()=>{
  const f=forecast({now:'2026-12-31T23:00:00Z',scope:{...scope,expiresAt:'2027-01-01T12:00:00Z'},usage:{days:0,today:1,total:1}});
  assert.equal(f.windows.length,0);assert.equal(f.target,0);
  const before=forecast({now:'2026-12-31T12:00:00Z',scope,usage:{days:0,today:0,total:0,remaining:0,stop:'outside_window'}});
  assert.equal(before.windows[0].capacity,5);
});
test('free allowances never accept stale, paid, unknown or exhausted balances',()=>{
  const t=Date.parse(now),account={credits:8,confirmedAt:'2026-12-31T14:00:00Z',until:'2027-01-01T14:00:00Z',
    freeOnly:true,noPaidOverage:true,noAutoReload:true};
  const usage={daily:4,total:4,minute:0};
  const input={provider:'bouncer',account,usage,now:t};
  assert.equal(allowance(input),4);
  assert.equal(allowance({...input,account:null}),0);
  assert.equal(allowance({...input,account:{...account,until:"invalid"}}),0);
  assert.equal(allowance({...input,account:{...account,noPaidOverage:false}}),0);
  assert.equal(allowance({...input,now:Date.parse(account.until)}),0);
  assert.equal(allowance({...input,usage:{...usage,total:8}}),0);
  assert.equal(allowance({provider:'monid_enrich',usage:{daily:10,total:10,minute:3},now:t}),0);
  assert.equal(allowance({provider:'monid_search',usage:{daily:29,total:99,minute:1},now:t}),1);
});
