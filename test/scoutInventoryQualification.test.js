'use strict';
// Supplemental, synthetic probes written from the 026D objectives. Run from repo root.
// These assertions are independent of the requested external review archive.
const {test}=require('node:test');
const assert=require('node:assert/strict');
const guard=require('./helpers/denyExternalProviders.cjs');
const identity=require('../services/scoutIntakeIdentity');
const {premisesKey}=require('../services/scoutDiscoveryProtection');
const intake=require('../services/scoutQueueIntake');
const admission=require('../services/scoutQueueAdmission');
const review=require('../services/scoutQueueReview');
const now=new Date('2027-01-04T22:00:00Z');
const name='Maple Works',domain='maple.example.org',website='https://'+domain+'/';
const address=unit=>'44 Elm Street'+(unit?', '+unit:'')+', Manchester, NH 03101';
const card=unit=>'<section><h2>Maple Works</h2><address>'+address(unit)+'</address></section>';
const buyer='Our facilities director manages janitorial contracts.';
const operations='We operate a manufacturing facility.';
const proof='<p>'+operations+' '+buyer+'</p>';
const key=(name,location)=>premisesKey({name,location,domain});
function packet(html,unit){
  return intake.prepareDiscoveredPacket({previousAuthority:'a'.repeat(64),now,
    scope:{cities:['Manchester'],segment:'managed_facilities'},
    candidate:{companyName:name,website,domain,address:address(unit),businessStatus:'OPERATIONAL'},
    originals:[{sourceUrl:website,capturedAt:now.toISOString(),html}]});
}
for(const unit of ['Suite 7-A','Unit 12','Building D','Floor 2','Building D, Suite 7-A']) {
  test('SCOUT-P0-026D supplemental city-qualified alias with '+unit,()=>{
    assert.ok(key(name,address(unit)));
    assert.equal(key('Maple Works | Manchester, New Hampshire',address(unit)),key(name,address(unit)));
    assert.notEqual(key(name,address(unit)),key('Maple Works | Nashua, New Hampshire',address(unit)));
    assert.equal(identity.displayName('Maple Works | Manchester, NH',address(unit)),name);
  });
}
for(const [label,unit,fragment] of [
  ['compound suite','Suite 7-A', '<p>Visit us in Suite 7-B.</p>'],
  ['numeric ordinal','Floor 2','<p>Visit us on the 3rd floor.</p>'],
  ['written ordinal','Floor 2','<p>Our showroom is on the third floor.</p>'],
]) test('SCOUT-P0-026D supplemental conflicting '+label,()=>{
  assert.equal(identity.matches(card(unit)+proof+fragment,{name,location:address(unit)}),false);
});
for (const [label,fragment] of [
  ['modifier','<p>Birch Machines operates a large manufacturing facility. '+buyer+'</p>'],
  ['inline company label','<p><span>Birch Machines:</span> '+operations+' '+buyer+'</p>'],
  ['flattened third-party buyer','<p>'+operations+'</p><p>Birch Machines: '+buyer+'</p>'],
  ['inline purchaser role','<p>'+operations+' Birch Machines’ facilities director manages janitorial contracts.</p>'],
]) test('SCOUT-P0-026D supplemental reject '+label,()=>{
  assert.throws(()=>packet(card()+fragment),e=>/^scout_queue_(intake_identity|insufficient_verified|premises|provenance)$/.test(e.code));
});
for (const [label,html,unit] of [
  ['footer heading',card()+proof+'<footer><h3>Quick Links</h3></footer>'],
  ['inline emphasis',card()+'<p>We operate a <strong>manufacturing facility</strong>. '+buyer+'</p>'],
  ['equivalent ordinal',card('Floor 2')+proof+'<p>Visit us on the 2nd floor.</p>','Floor 2'],
  ['equivalent compound suite',card('Suite 7-A')+proof+'<p>Visit our facility in Ste. 7-A.</p>','Suite 7-A'],
]) test('SCOUT-P0-026D supplemental positive '+label,async t=>{
  const prepared=packet(html,unit);
  t.mock.method(review,'replayPage',async()=>html);
  const verified=await intake.replay(prepared,true);
  const row={id:'synthetic',company:name,domain,location:address(unit),website_url:website,notes:verified.notes};
  const spec={tenantId:'10',verifiedAt:now.toISOString(),pages:verified.sources};
  assert.ok(admission.materialize(row,spec,[html]).records.length>=2);
  assert.throws(()=>admission.materialize(row,spec,[html+' ']),{code:'scout_queue_snapshot'});
  assert.equal(guard.attempts(),0);
});

test('SCOUT-P0-026D full compound identifiers and city aliases stay consistent across punctuation',()=>{
  const canonical=key(name,address('Suite 7-A'));
  assert.equal(key('Maple Works | Manchester, NH','44 Elm St,Ste. #7‑A,Manchester,NH 03101, USA'),canonical);
  assert.notEqual(key(name,address('Suite 7-B')),canonical);
  assert.notEqual(key('Maple Metals',address('Suite 7-A')),canonical);
  assert.equal(key(name,address('2nd Floor')),key(name,address('Floor 2')));
  assert.equal(key(name,address('Second Floor')),key(name,address('Floor 2')));
  assert.equal(identity.city('44 Elm Street, Building A, Suite 7, West Lebanon, New Hampshire 03784'),'west lebanon');
});

for(const [label,html] of [
  ['line break',card()+'<p><b>Birch Machines</b><br>'+operations+' '+buyer+'</p>'],
  ['separate label',card()+'<div><em>Birch Machines, Inc.</em></div>'+proof],
  ['foreign first person after punctuation',card()+'<p>Birch Machines. '+operations+' '+buyer+'</p>'],
  ['nested inline subject',card()+'<p><span>Birch</span> <b>Machines</b> operates a very large manufacturing facility. '+buyer+'</p>'],
  ['buyer in neighboring entry',card()+'<p>'+operations+'</p><section><h3>Birch Machines</h3><p>'+buyer+'</p></section>'],
]) test('SCOUT-P0-026D bind preparation, replay and materialization for '+label,async t=>{
  const original=card()+proof;
  const good=packet(original);
  let capture=original;
  t.mock.method(review,'replayPage',async()=>capture);
  const verified=await intake.replay(good,true);
  const row={id:'synthetic',company:name,domain,location:address(),website_url:website,notes:verified.notes};
  capture=html;
  const snapshotSha256=require('node:crypto').createHash('sha256').update(html).digest('hex');
  const held=e=>/^scout_queue_(intake_identity|insufficient_verified|premises|provenance|statement)$/.test(e.code);
  assert.throws(()=>packet(html),held);
  await assert.rejects(intake.replay({...good,pages:[{...good.pages[0],snapshotSha256}]},true),held);
  assert.throws(()=>admission.materialize(row,{tenantId:'10',verifiedAt:now.toISOString(),
    pages:[{...verified.sources[0],snapshotSha256}]},[html]),held);
  assert.equal(guard.attempts(),0);
});

for (const [label,intro] of [
  ['first-person name change','<p>We are Birch Machines.</p>'],
  ['descriptive introduction','<p>Birch Machines is a large manufacturer.</p>'],
  ['label followed by a generic heading','<p><b>Birch Machines</b><br>Contact Us</p>'],
  ['other company location','<p>Birch Machines is located at 17 Elm Street.</p>'],
]) test('SCOUT-P0-026D do not inherit pronouns after '+label,()=>{
  assert.throws(()=>packet(card()+intro+proof),{code:'scout_queue_intake_identity'});
});
test('SCOUT-P0-026D an introduction by the reviewed business retains its speaker',()=>{
  assert.equal(packet(card()+'<p>We are Maple Works.</p>'+proof).company.name,name);
});
test('SCOUT-P0-026D check orphan text and inline fragments around address blocks for floor conflicts',()=>{
  const location=address('Floor 1');
  const message='Our office is on the second floor.';
  for(const fragment of [message,'<span>'+message+'</span>','Our office is on the <b>second</b> floor.']) {
    const html=card('Floor 1').replace('</section>',fragment+'</section>')+proof;
    assert.equal(identity.matches(html,{name,location}),false,fragment);
    assert.throws(()=>packet(html,'Floor 1'),{code:'scout_queue_intake_identity'});
  }
});
test('SCOUT-P0-026D compound ordinal floors must retain the tens digit',()=>{
  assert.equal(key(name,address('twenty-first floor')),key(name,address('Floor 21')));
  assert.equal(key(name,address('twenty first floor')),key(name,address('21st Floor')));
  assert.equal(identity.matches(card('Floor 1')+'<p>We are on the twenty-first floor.</p>',
    {name,location:address('Floor 1')}),false);
});
test('SCOUT-P0-026D keep case-independent labels separate from ordinary service text',()=>{
  assert.throws(()=>packet(card()+'<p><span>birch machines.</span></p>'+proof),{code:'scout_queue_intake_identity'});
  const service='<p>Floor care is available at our manufacturing facility.</p><p>Building maintenance</p>';
  assert.equal(packet(card()+service+proof).company.name,name);
});
