'use strict';
const test=require('node:test');
const assert=require('node:assert/strict');
const b=require('../services/scoutBedfordWindow');
const {hash}=require('../services/scoutBoundedAcquisitionBudget');
const fresh=require('../utils/freshConfirmation');
const now=new Date('2026-12-30T03:00:00Z');
const schedule=b.calendar(now);

test('Bedford single window uses Eastern day and has an exclusive 15 minute end',()=>{
  assert.deepEqual(schedule,{days:['2026-12-29'],opensAt:'2026-12-30T03:02:00.000Z',
    expiresAt:'2026-12-30T03:17:00.000Z'});
  assert.deepEqual(b.calendar(new Date(+now+65000),schedule.opensAt),schedule);
  assert.equal(b.active(schedule,new Date(+now+119999)),false);
  assert.equal(b.active(schedule,new Date(schedule.opensAt)),true);
  assert.equal(b.active(schedule,new Date(Date.parse(schedule.expiresAt)-1)),true);
  assert.equal(b.active(schedule,new Date(schedule.expiresAt)),false);
  assert.equal(b.active(null,now),false);
});
test('stale, extended, midnight and overlapping replacements are rejected',()=>{
  for(const time of [now.toISOString(),new Date(+now+120001).toISOString(),'invalid',null])
    assert.throws(()=>b.calendar(now,time),/bedford/);
  for(const instant of ['2026-12-30T04:50Z','2026-12-30T21:47Z','2026-12-31T15:00Z'])
    assert.throws(()=>b.calendar(new Date(instant)),/bedford/);
  const reviewed={replacement:{programId:b.previous.programId,digest:b.previous.digest},
    approvalRef:b.reference,schedule};
  assert.ok(b.matches(reviewed));
  for(const mutation of [{replacement:null},{approvalRef:'different'},{schedule:{...schedule,days:['a','b']}},
    {schedule:{...schedule,expiresAt:'2026-12-30T03:18:00.000Z'}}])assert.ok(!b.matches({...reviewed,...mutation}));
});
test('only the pinned unspent Bedford approval can be replaced',()=>{
  const reviewed={tenantId:'10',release:b.previous.release,approvalRef:b.previous.approvalRef,start:'2026-12-30',
    sectors:[{city:'Bedford',vertical:'commercial_office'}],
    limits:{google_places:1,hunter:2,bouncer:2,dailyMicros:71500,maxMicros:103000}};
  const row={program_id:b.previous.programId,payload:{id:hash(reviewed),planHash:b.previous.digest,reviewed}};
  const usage={spent:0,cumulative:'240500',blocked:0};
  b.checkPrior(row,usage);
  for(const patch of [{spent:1},{cumulative:240501},{blocked:1}])
    assert.throws(()=>b.checkPrior(row,{...usage,...patch}),/bedford/);
  for(const patch of [{tenantId:'21'},{release:'changed'},{approvalRef:'unapproved'},
    {sectors:[{city:'Nashua',vertical:'commercial_office'}]},{limits:{...reviewed.limits,hunter:3}}]){
    const changed={...reviewed,...patch};
    assert.throws(()=>b.checkPrior({...row,payload:{...row.payload,reviewed:changed,id:hash(changed)}},usage),/bedford/);
  }
  assert.throws(()=>b.checkPrior({...row,program_id:'other'},usage),/bedford/);
  assert.throws(()=>b.checkPrior({...row,payload:{...row.payload,planHash:'other'}},usage),/bedford/);
});
test('replacement requires a fresh, plan-bound manager confirmation',async()=>{
  assert.ok(fresh.isScoutPlanBound('scout_bedford_replace'));
  const db={query(){assert.fail('invalid confirmation must never reach SQL')}};
  assert.equal(await fresh.consume(db,{userId:'33',sessionId:'sample',purpose:'scout_bedford_replace'}),false);
});
