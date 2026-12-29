'use strict';
const {test} = require('node:test');
const assert = require('node:assert/strict');
const v = require('../services/anchorV3');
const {policy} = require('../packages/acquisition-mission/DailyOutboundPolicy');
const {createStructuredMission,freezeStructuredMission,hashStructuredMission} =
  require('../packages/acquisition-mission/StructuredMission');
const spec = {objective:'Review CRM contacts',market:{segment:'Schools'},geography:{region:'NH'}};
const review = {candidateId:'c',prospectId:'p',companyId:'co',catalog:v.DIGEST};
const planFor = rows=>freezeStructuredMission(createStructuredMission({...spec,tenantId:'10',
  anchorV3:v.DIGEST,anchorV3Reviews:rows}));
const book = {series:{manual:{kind:'manual'},event:{kind:'event'},school:{kind:'relationship',steps:[
  {subject:'For [School]',body:'Hi [First name],\n\nWho handles cleaning at [School]?'}
]}}};
const enrollment = {tenantId:'10',programId:'a',missionId:'m',candidateId:'c',catalog:v.DIGEST,
  recipient:'owner@example.invalid',series:'school',decisionHash:'hash',clear:true,validUntil:'2027-01-31'};
const r = {...enrollment,step:1,status:'sent',sentAt:'2026-12-29T15:00:00Z',messageId:'<a@example.invalid>'};
const now = new Date('2027-01-05T15:00:00Z');
test('changed catalog and unknown selections stop',()=>{
  assert.throws(()=>v.parseCatalog(Buffer.from('{}')),/catalog_changed/);
  for (const i of [0,5,'1']) assert.throws(()=>v.preview(book,'school',i,{}));
  assert.throws(()=>v.preview(book,'constructor',1,{}));
});
test('unverified or injected fields stop, absent name uses neutral greeting',()=>{
  assert.match(v.preview(book,'school',1,{School:'Lakeview'}).body,/^Hi,/);
  for (const School of [undefined,' ','TBD','[Site]','X\nBcc: a','<b>','https://example.invalid'])
    assert.throws(()=>v.preview(book,'school',1,{School}));
});
test('only reviewed ready source, no alternate preparation or discovery',()=>{
  const p = {policy:{anchorV3:v.DIGEST,tenantId:'10'},source_mission_id:'m'};
  const mission={id:'m',tenantId:'10',stage:'ready',structuredMission:planFor([review])};
  assert.equal(v.sourceOnly(p,{mission}).mission,mission);
  for (const change of [{tenantId:'21'},{id:'other'},{stage:'discover'},{structuredMission:{}},{scoutQueueOnly:true},{planCancelled:true}])
    assert.throws(()=>v.sourceOnly(p,{mission:{...mission,...change}}));
  assert.throws(()=>v.sourceOnly(p,{mission},{}));
  assert.throws(()=>policy({tenantId:'21',anchorV3:v.DIGEST,expiresAt:'2027-01-08'},now));
  assert.throws(()=>policy({tenantId:'10',anchorV3:v.DIGEST,maxSequenceStep:4,expiresAt:'2027-01-08'},now));
});
test('grant ceiling and incident stop always prevail over active-day ramp',async()=>{
  assert.deepEqual([1,3,4,6,7,10,13,16,21].map(v.ramp),[5,5,8,8,12,18,25,35,50]);
  const p={id:'a',policy:{dailyCap:3,startsAt:now}};
  const db={query:async sql=>({rows:sql.includes('email_events')?[]:[{days:5}]})};
  assert.equal(await v.limit(db,p,'2027-01-05'),3);
  await assert.rejects(v.limit({query:async()=>({rows:[{days:1}]})},p,'2027-01-05'),/incident/);
});
test('calendar, receipt chain, no automatic procurement or followup dispatch',()=>{
  assert.deepEqual(v.schedule('2026-12-29'),['2026-12-29','2027-01-02','2027-01-06','2027-01-11']);
  assert.equal(v.planNext(book,{...enrollment,series:'manual'},[],now).status,'manual');
  assert.equal(v.planNext(book,enrollment,[r],now).status,'followup_held');
  const second = {...r,step:2,sentAt:'2027-01-04T16:00:00Z',messageId:'<b@example.invalid>',inReplyTo:r.messageId};
  const third = {...r,step:3,sentAt:'2027-01-06T16:00:00Z',messageId:'<c@example.invalid>',inReplyTo:second.messageId};
  const fourth = {...r,step:4,sentAt:'2027-01-11T16:00:00Z',messageId:'<d@example.invalid>',inReplyTo:third.messageId};
  assert.equal(v.planNext(book,enrollment,[r,second],now).status,'waiting');
  assert.equal(v.planNext(book,enrollment,[r,second,third,fourth],new Date('2027-01-12')).status,'complete');
  for (const change of [{step:2},{tenantId:'21'},{recipient:'x'},{messageId:''},{status:'uncertain'},{programId:'b'}])
    assert.throws(()=>v.planNext(book,enrollment,[{...r,...change}],now));
  assert.throws(()=>v.planNext(book,enrollment,[r,r],now));
  assert.throws(()=>v.planNext(book,{...enrollment,clear:false},[r],now));
  assert.throws(()=>v.planNext(book,{...enrollment,series:'event'},[],now));
});
test('review must be unique, scoped and immutable',()=>{
  const row = {catalog:v.DIGEST,candidateId:'c',companyId:'co',prospectId:'p'};
  const mission = {tenantId:'10',structuredMission:planFor([row])};
  assert.deepEqual(v.reviewFor(mission,'c','p','co'),row);
  assert.equal(v.reviewFor(mission,'c','p','other'),null);
  mission.structuredMission.anchorV3Reviews.push(row);
  assert.equal(v.reviewFor(mission,'c','p','co'),null);
});

test('standard builder and approval bind the reviewed cohort through JSON persistence',()=>{
  const first=planFor([review]);
  const restored=JSON.parse(JSON.stringify(first));
  restored.anchorV3Reviews[0]=Object.fromEntries(Object.entries(review).reverse());
  assert.equal(hashStructuredMission(restored),first.contractHash);
  assert.throws(()=>planFor([]));
  assert.throws(()=>planFor([review,review]));
  assert.throws(()=>createStructuredMission({...spec,tenantId:21,anchorV3:v.DIGEST,anchorV3Reviews:[review]}));
  assert.equal(Object.hasOwn(createStructuredMission(spec),'anchorV3'),false);
  restored.anchorV3Reviews[0].companyId='swapped';
  assert.notEqual(hashStructuredMission(restored),first.contractHash);
  assert.equal(v.reviewFor({tenantId:'10',structuredMission:restored},'c','p','swapped'),null);
});
