'use strict';
const guard=require('./helpers/denyExternalProviders.cjs');
const test=require('node:test');
const assert=require('node:assert/strict');
const {createHash}=require('node:crypto');
const intake=require('../services/scoutQueueIntake');
const review=require('../services/scoutQueueReview');
const {materialize}=require('../services/scoutQueueAdmission');
const {queueHold}=require('../services/scoutUnfinishedIntake');

const now=new Date('2027-01-04T22:00:00Z');
const domain='maple.example.org';
const address='44 Elm Street, Manchester, NH 03101';
const production='<p>We operate a manufacturing facility. Our facilities director manages janitorial contracts.</p>';
const card=(name,location)=>'<section><h2>'+name+'</h2><address>'+location+'</address></section>';
const valid=card('Maple Works',address);
function packet(html) {
  return intake.prepareDiscoveredPacket({
    previousAuthority:'a'.repeat(64),now,scope:{cities:['Manchester'],segment:'managed_facilities'},
    candidate:{companyName:'Maple Works',website:'https://'+domain+'/',domain,address,businessStatus:'OPERATIONAL'},
    originals:[{sourceUrl:'https://'+domain+'/',capturedAt:now.toISOString(),html:production+html}],
  });
}

test('SCOUT-P0-026B preparation, replay and materialization require the same visible premises',async t=>{
  const good=packet(valid);
  let html=production+valid;
  t.mock.method(review,'replayPage',async()=>html);
  const verified=await intake.replay(good,true);
  const row={id:'synthetic',company:good.company.name,location:address,domain,website_url:'https://'+domain+'/',notes:verified.notes};
  const spec={tenantId:'10',verifiedAt:now.toISOString(),pages:verified.sources};
  assert.ok(materialize(row,spec,[html]).records.length>=2);
  for(const [label,fragment] of [
    ['crossed directory',card('Maple Works','12 Oak Street, Manchester, NH 03101')+card('Other Works',address)],
    ['unrelated blocks','<section><h2>Maple Works</h2></section><section><address>'+address+'</address></section>'],
    ['wrong company',card('Old Maple Works Group',address)],
    ['another business in the same paragraph','<p>Maple Works partners with Other Works at '+address+'</p>'],
    ['suffix unit',card('Maple Works',address+' Suite 29')],
    ['detached suite',valid+'<p>Suite 29</p>'],
    ['additional address',valid+card('Maple Works','88 Main Street, Manchester, NH 03101')],
    ['hidden proof','<div hidden>'+valid+'</div>'],
    ['concealed proof','<div style="display:none">'+valid+'</div>'],
    ['two headings','<section><h2>Another Company</h2><h2>Maple Works</h2><address>'+address+'</address></section>'],
    ['separated heading','<h1>Maple Works</h1><p>Unrelated directory</p><address>'+address+'</address>'],
    ['locality only',card('Maple Works','Manchester, NH 03101')],
  ]) await t.test(label,async()=>{
    html=production+fragment;
    assert.throws(()=>packet(fragment),{code:'scout_queue_intake_identity'});
    // These are internally consistent altered snapshots. Identity is the
    // only reason to reject them, even after recomputing the page digest.
    const snapshotSha256=createHash('sha256').update(html).digest('hex');
    await assert.rejects(intake.replay({...good,pages:[{...good.pages[0],snapshotSha256}]},true),
      {code:'scout_queue_intake_identity'});
    assert.throws(()=>materialize(row,{...spec,pages:[{...spec.pages[0],snapshotSha256}]},[html]),
      {code:'scout_queue_intake_identity'});
  });
  assert.equal(guard.attempts(),0);
});

test('SCOUT-P0-026B preserve prior research, evidence, exhausted work and uncertain instructions',()=>{
  for(const marker of ['buyer_evidence_completion: {"attempts":1}',
    'buyer_evidence_completion: {"attempts":3,"autonomousExhausted":true}',
    'buyer_evidence_completion: malformed','business_evidence: {"quote":"prior work"}',
    'operator_review: {}','facility_decision: {}','queue_terminal_archived: {}',
    'pending_contact_resolution: {}','unknown marker']) {
    const row={notes:'Discovery | '+marker};
    assert.ok(queueHold(row,{}),marker);
    assert.equal(row.notes,'Discovery | '+marker);
  }
  assert.equal(queueHold({notes:'Discovery | discovery: {"source":"google_places"}'},{}),null);
});
