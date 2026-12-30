'use strict';
const {test}=require('node:test');
const assert=require('node:assert/strict');
const {hash}=require('../packages/acquisition-mission/DailyOutboundPolicy');
const T=require('../services/anchorSearchTransfer');
const E=require('../services/anchorSearchEvidence');
const S=require('../services/scoutQueueReview');
const from='f6fd36d5104ca1425840dd3e21dc91490de8302d';
const to='a'.repeat(40);
const prior={to:from,inventory:'inventory',ramp:'ramp',sender:'sender',rampEnd:'end1',inventoryEnd:'end2'};
const p={...prior,to,from,parent:hash(prior),purpose:'anchor_search_transfer_v2',tenant:'10',
  actor:'33',freeOnly:true,perProvider24h:30,count:30};
test('transfer requires unchanged parent, accounts, free ceiling and release',()=>{
  assert.equal(T.linked(p,prior,to),true);
  for(const field of Object.keys(p))assert.equal(T.linked({...p,[field]:null},prior,to),false,field);
  assert.equal(T.linked(p,{...prior,inventory:'other'},to),false);
  assert.equal(T.linked(p,prior,from),false);
});
test('changed queue subject or wrong tenant cannot attach evidence',()=>{
  const row={client_id:10,id:'q',company:'Acme'};
  const result={queueId:row.id,rowHash:hash(row)};
  for(const change of [{company:'Other'},{client_id:21},{id:'r'}])
    assert.throws(()=>E.prepare({...row,...change},result,[],new Date()),/anchor_search_changed/);
});
test('non-manager cannot start evidence replay',async()=>{
  await assert.rejects(E.attach(null,{id:'33',role:'admin',sessionId:'s'},{id:'a'.repeat(64)}),/anchor_search_actor/);
});
test('changed first-party bytes cannot satisfy original digest',async t=>{
  const web=require('../services/scoutCommercialEvidenceCollection');
  t.mock.method(web,'resolvePublicHost',async()=>({address:'1.2.3.4'}));
  t.mock.method(web,'httpsTransport',async()=>({status:200,body:'changed'}));
  await assert.rejects(S.replayPage({sourceUrl:'https://company.org/team',snapshotSha256:'b'.repeat(64)},'company.org'),/source_changed/);
});
test('transferring does not renew an expired inventory approval',()=>{
  const I=require('../services/anchorInventoryWorker');
  const scope=I.bounds({actorId:'33',revision:from,startsAt:'2026-12-30T00:00:00.000Z',expiresAt:'2027-01-01T00:00:00.000Z'});
  const payload={type:'anchor_inventory_approved',scope};
  const row={event_type:payload.type,id:hash(payload),payload};
  assert.equal(I.validateEvent(row,from,Date.parse(scope.startsAt)).id,row.id);
  assert.throws(()=>I.validateEvent(row,from,Date.parse(scope.expiresAt)),/anchor_inventory_inactive/);
});
