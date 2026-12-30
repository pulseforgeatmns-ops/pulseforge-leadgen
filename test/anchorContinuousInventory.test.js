'use strict';
const {test}=require('node:test');
const assert=require('node:assert/strict');
const inv=require('../services/anchorInventory');
const ramp=require('../services/anchorRamp');
const { DIGEST }=require('../services/anchorV3');
const { hash }=require('../packages/acquisition-mission/DailyOutboundPolicy');
const now=new Date('2027-01-04T14:00:00Z');
const policy={tenantId:'10',anchorV3:DIGEST,sourceMissionId:'m',senderEmail:'anchor@example.invalid',inboxIntegrationId:'i'};
const base={program:{id:'p',tenant_id:'10',policy,policy_hash:hash(policy),source_mission_id:'m',scope_hash:'s',mode:'active'},
  source:{id:'m',tenantId:'10',structuredMission:{anchorV3:DIGEST,immutable:true}},operatorId:'1',
  dailyCap:50,totalCap:879,minimumSpacing:9,startsAt:'2027-01-01T14:00:00Z',expiresAt:'2027-01-31T14:00:00Z'};
const {scope}=ramp.proposal(base);
const stats={today:0,total:0,days:0,incident:false,uncertain:false,safeRemaining:50};
test('scope, expiry, spacing, tenant and maximum are not caller-expandable',()=>{
  for(const patch of [{program:{...base.program,tenant_id:'21'}},{program:{...base.program,policy_hash:'changed'}},
    {minimumSpacing:8},{totalCap:880},{dailyCap:51},{expiresAt:'2027-02-01'}])
    assert.throws(()=>ramp.proposal({...base,...patch}));
});
test('all attempts count, days with sends advance, spacing and lower mailbox capacity win',()=>{
  for(const [days,stage] of [[0,5],[2,5],[3,8],[6,12],[9,18],[12,25],[15,35],[20,50]]) {
    const plan=ramp.capacity(scope,{...stats,days},now);
    assert.equal(plan.remaining,stage);
    assert.equal(plan.spacing,Math.floor(480/stage));
  }
  for(const [input,expected] of [[{today:4},1],[{total:879},0],[{safeRemaining:2},2],[{today:5},0]])
    assert.equal(ramp.capacity(scope,{...stats,...input},now).remaining,expected);
  assert.equal(ramp.capacity(scope,{...stats,lastAttempt:now.toISOString()},now).due,false);
  for(const patch of [{incident:true},{uncertain:true},{days:null}])assert.throws(()=>ramp.capacity(scope,{...stats,...patch},now));
  for(const at of ['2027-01-03T14:00:00Z','2027-01-04T22:00:00Z','2027-02-01T14:00:00Z'])
    assert.equal(ramp.capacity(scope,stats,new Date(at)).remaining,0);
});
test('retained address is never authority, including a direct domain match',()=>{
  assert.equal(inv.routeAddress('info@graniteworks.net','graniteworks.net'),'shared');
  assert.equal(inv.routeAddress('jane@elsewhere.net','graniteworks.net'),'mismatch');
  assert.equal(inv.routeAddress('jane@graniteworks.net','graniteworks.net'),'needs_identity_review');
  assert.equal(inv.disposition({client_id:21,id:'x'},null,null,false),'invalid_scope');
  const a={client_id:10,id:'x',eligibility:'terminal_excluded',source:'google_places'};
  assert.equal(inv.disposition(a,null,null,false),'terminal_excluded');
  assert.equal(inv.disposition(a,null,null,true),'ownership_or_suppression');
});
test('unsupported segment, manual procurement and expired event cannot silently become relationship copy',()=>{
  const event={eventId:'e',series:'opening',verified:true,status:'active',verifiedAt:'2027-01-01',endsAt:'2027-01-15'};
  assert.equal(inv.seriesFor('manufacturer'),'manufacturing');
  assert.equal(inv.seriesFor('restaurant'),'restaurant');
  assert.equal(inv.seriesFor('realtor'),null);
  assert.equal(inv.seriesFor('school',event,+now),'opening');
  for(const patch of [{verified:false},{endsAt:'2027-01-02'},{series:'procurement'}])
    assert.equal(inv.seriesFor('school',{...event,...patch},+now),null);
});
test('A prior Wednesday receipt schedules step 2 after the weekend without repeating step 1',()=>{
  const book={series:{property:{kind:'relationship',steps:[1,2,3,4].map(i=>({subject:'Office cleaning',body:'Hi [First name],\n\nChecking on your service schedule for week '+i+'.'}))}}};
  const e={tenantId:'10',programId:'p',missionId:'m',candidateId:'c',catalog:DIGEST,companyId:'a',prospectId:'1',
    recipient:'x@graniteworks.net',series:'property',decisionHash:'d',clear:true,validUntil:'2027-01-25'};
  const first={...e,step:1,status:'sent',sentAt:'2026-12-30T14:01:55Z',messageId:'<one@graniteworks.net>'};
  const row={enrollment:e,fields:{'First name':'Lee'},receipts:[first]};
  const newRow={...row,enrollment:{...e,companyId:'b',candidateId:'2',recipient:'other@graniteworks.net'},receipts:[]};
  const p=ramp.planDay({book,rows:[newRow,row,row],limit:1,now});
  assert.equal(p.entries.length,1);
  assert.equal(p.entries[0].step,2);assert.equal(p.entries[0].inReplyTo,first.messageId);
  for(const patch of [{status:'uncertain'},{recipient:'other@graniteworks.net'},{messageId:''}])
    assert.equal(ramp.planDay({book,rows:[{...row,receipts:[{...first,...patch}]}],limit:2,now}).entries.length,0);
});
test('inventory authority expires and does not survive a release, revoke or scope change',()=>{
  const w=require('../services/anchorInventoryWorker');
  const revision='a'.repeat(40);
  const grant=w.bounds({actorId:'33',revision,startsAt:new Date(base.startsAt).toISOString(),expiresAt:new Date(base.expiresAt).toISOString()});
  const payload={scope:grant,previousId:null,type:'anchor_inventory_approved'};
  const event={event_type:payload.type,id:hash(payload),payload};
  assert.equal(w.validateEvent(event,revision,+now).id,event.id);
  assert.throws(()=>w.validateEvent(event,'b'.repeat(40),+now));
  assert.throws(()=>w.validateEvent(event,revision,Date.parse(grant.expiresAt)));
  assert.throws(()=>w.validateEvent({...event,event_type:'anchor_inventory_revoked'},revision,+now));
  for(const patch of [{tenantId:'21'},{actorId:'1'},{bouncerCredits:1},{send:true},{per24Hours:31},{costUSD:1}]){
    const changed={...payload,scope:{...grant,...patch}};
    assert.throws(()=>w.validateEvent({...event,payload:changed,id:hash(changed)},revision,+now));
  }
});
test('past attempts including failures are never resubmitted and raw records need independent review',()=>{
  const row={client_id:10,id:'x',eligibility:'eligible_now',location:'Nashua, NH',source:'governed_research_reconciliation',vertical:'school'};
  assert.equal(inv.disposition({...row,prior_attempt:true},'graniteworks.net',null,false),'prior_lookup');
  assert.equal(inv.disposition(row,'graniteworks.net',null,false),'assess_monid');
  assert.notEqual(inv.disposition({...row,source:'google_places'},'graniteworks.net',null,false),'assess_monid');
});
test('ramp is bound to one release, one actor and the existing exhausted Anchor program',()=>{
  const {validate,ROOT,childPolicy}=require('../services/anchorRampGrant');
  const spec={...scope,operatorId:'33',purpose:'anchor_emmett_v3_30d',revision:'d'.repeat(40),prior:ROOT};
  function row(delta){
    const payload={scope:{...spec,...delta},type:'anchor_ramp_approved',previousId:null};
    return {id:hash(payload),event_type:payload.type,payload};
  }
  const valid=row({});
  assert.deepEqual(validate(valid,spec.revision,+now),spec);
  for(const patch of [{tenantId:'21'},{dailyCap:51},{totalCap:880},{minimumSpacing:8},{prior:'old'},
    {operatorId:'6'},{revision:'c'.repeat(40)},{weekdays:[1,2,3,4,5,6]},{endHour:19},{expiresAt:'2027-02-01'}])
    assert.throws(()=>validate(row(patch),spec.revision,+now));
  assert.throws(()=>validate({...valid,event_type:'anchor_ramp_revoked'},spec.revision,+now));
  assert.throws(()=>validate(valid,spec.revision,Date.parse(spec.expiresAt)));
  assert.equal(childPolicy(spec,valid.id,'next').anchorRampGrant,valid.id);
  const {policy}=require('../packages/acquisition-mission/DailyOutboundPolicy');
  assert.throws(()=>policy({...base.program.policy,anchorV3:null,aoOwnerIds:[1],dailyCap:50,totalCap:879,
    startsAt:scope.startsAt,expiresAt:scope.expiresAt,spacingMinutes:9},now));
});
test('followups require an exact frozen identity and contiguous accepted receipts',()=>{
  const {thread}=require('../services/anchorRampDispatch');
  const book={series:{office:{kind:'relationship'}}};
  const review={catalog:DIGEST,series:'office',email:'x@graniteworks.net',candidateId:'1',
    prospectId:'1',companyId:'a',validUntil:'2027-01-21'};
  const first={id:'f',approval_id:'approved',program_id:'p',mission_id:'m',candidate_id:'1',
    company_id:'a',prospect_id:'1',email:review.email,status:'sent',provider_message_id:'<first@x.com>',
    sent_at:'2026-12-30T14:01:00.000Z',snapshot:{...review,message:{qualificationRecordHash:'qualified'}}};
  const second={tenant_id:'10',first_item_id:'f',company_id:'a',prospect_id:'1',email:review.email,step:2,
    sent_at:'2027-01-04T15:03:00Z',status:'sent',provider_message_id:'<second@x.com>',previous_message_id:first.provider_message_id};
  assert.equal(thread(first,review,[],book,now).step,2);
  const date=new Date('2027-01-07T14:00:00Z');
  assert.equal(thread(first,review,[second],book,date).step,3);
  for(const patch of [{tenant_id:'21'},{status:'attempted'},{status:'uncertain'},{step:3},
    {first_item_id:'other'},{previous_message_id:'<wrong@x.com>'},{email:'other@graniteworks.net'}])
    assert.throws(()=>thread(first,review,[{...second,...patch}],book,date));
  assert.throws(()=>thread(first,{...review,validUntil:'2026-12-30'},[],book,date));
});
test('only the canonical READY operator prompt can enter a ramp shadow',()=>{
  const {reviewable}=require('../services/anchorRampDispatch');
  const m={stage:'ready',pendingOperatorDecision:{kind:'execution_approval'},createdBy:'33',
    crmPreparation:{preparationOnly:true,providerCalls:0}};
  assert.ok(reviewable(m,'33'));
  for(const change of [{createdBy:'1'},{stage:'execute'},{planCancelled:true},{pendingOperatorDecision:null},
    {pendingOperatorDecision:{kind:'approve_prioritization'}},{crmPreparation:{preparationOnly:true,providerCalls:1}}])
    assert.equal(reviewable({...m,...change},'33'),false);
});
