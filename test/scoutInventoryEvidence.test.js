'use strict';
// Supplemental synthetic examples based on the 026C brief. No historical captures.
const guard=require('./helpers/denyExternalProviders.cjs');
const {test}=require('node:test');
const assert=require('node:assert/strict');
const {createHash}=require('node:crypto');
const intake=require('../services/scoutQueueIntake');
const review=require('../services/scoutQueueReview');
const admission=require('../services/scoutQueueAdmission');
const identity=require('../services/scoutIntakeIdentity');
const now=new Date('2027-01-04T22:00:00Z');
const domain='maple.example.org', name='Maple Works', location='44 Elm Street, Manchester, NH 03101';
const card='<section><h2>Maple Works</h2><address>'+location+'</address></section>';
const buyer='We operate a manufacturing facility. Our facilities director manages janitorial contracts.';
const other=quote=>card+'<section><h2>Cedar Metals</h2><p>'+quote+'</p></section>';
const valid='<section><h2>Maple Works</h2><address>'+location+'</address><p>'+buyer+'</p></section>';
function packet(html) {
  return intake.prepareDiscoveredPacket({
    previousAuthority:'a'.repeat(64),now,scope:{cities:['Manchester'],segment:'managed_facilities'},
    candidate:{companyName:name,website:'https://'+domain+'/',domain,address:location,businessStatus:'OPERATIONAL'},
    originals:[{sourceUrl:'https://'+domain+'/',capturedAt:now.toISOString(),html}],
  });
}

for(const [label,html] of [
  ['named neighboring buyer',other('Cedar Metals operates a manufacturing facility. Its facilities director awards janitorial contracts.')],
  ['first-person neighboring buyer',other(buyer)],
  ['inline foreign operator',card+'<p>Cedar Metals operates a manufacturing facility. Our facilities director manages janitorial contracts.</p>'],
  ['standalone neighboring heading',card+'<h2>Cedar Metals</h2><p>'+buyer+'</p>'],
  ['foreign purchaser in second sentence',card+'<p>We operate a manufacturing facility. Cedar Metals manages janitorial contracts.</p>'],
  ['unrelated list entry','<ul><li>'+card+'</li><li><strong>Cedar Metals</strong><p>'+buyer+'</p></li></ul>'],
]) test('SCOUT-P0-026C reject '+label,()=>{
  assert.throws(()=>packet(html),e=>/^scout_queue_(intake_identity|insufficient_verified|provenance|premises)$/.test(e.code));
});

for(const stage of ['replay','materialize']) test('SCOUT-P0-026C '+stage+' cannot move intact quotes into a different business card',async t=>{
  // Keep the body text and its hashable statements identical. Only the
  // structural context changes, and the supplied snapshot hash is accurate.
  const original='<section><p>'+buyer+'</p><h2>Maple Works</h2><address>'+location+'</address></section>';
  const good=packet(original);
  let html=original;
  t.mock.method(review,'replayPage',async()=>html);
  const verified=await intake.replay(good,true);
  const row={id:'synthetic',company:name,domain,location,website_url:'https://'+domain+'/',notes:verified.notes};
  const spec={tenantId:'10',verifiedAt:now.toISOString(),pages:verified.sources};
  assert.ok(admission.materialize(row,spec,[original]).records.length>=2);
  html='<section><h2>Cedar Metals.</h2><p>'+buyer+'</p></section>'+card;
  const snapshotSha256=createHash('sha256').update(html).digest('hex');
  const isHold=e=>/^scout_queue_(intake_identity|insufficient_verified|provenance|premises)$/.test(e.code);
  if(stage==='replay') await assert.rejects(intake.replay({...good,pages:[{...good.pages[0],snapshotSha256}]},true),isHold);
  else assert.throws(()=>admission.materialize(row,{...spec,pages:[{...spec.pages[0],snapshotSha256}]},[html]),isHold);
});

for(const phrase of ['floor care','building maintenance','building a team']) test('SCOUT-P0-026C ordinary language about '+phrase+' remains eligible',()=>{
  const html=valid+'<p>Our facilities director manages '+phrase+' contracts.</p>';
  assert.equal(packet(html).company.name,name);
});
test('SCOUT-P0-026C genuine premises contradictions remain blocked',()=>{
  for(const suffix of ['Suite 23','Unit B','Floor 4','Building C','Bldg 2','3rd Floor','Second Floor','#200',
    'Visit us in Suite 29.', 'Office on Floor 4', 'Building B, east entrance']) {
    assert.equal(identity.matches(valid+'<p>'+suffix+'</p>',{name,location}),false,suffix);
  }
  assert.equal(guard.attempts(),0);
});

test('SCOUT-P0-026C normalize premises designators without dropping units',()=>{
  const key=require('../services/scoutDiscoveryProtection').premisesKey;
  const premises=unit=>key({domain,name,address:'44 Elm St '+unit+', Manchester, NH 03101'});
  assert.ok(premises('Building B Suite #7'));
  assert.equal(premises('Bldg B Ste 7'),premises('Building B Suite #7'));
  assert.notEqual(premises('Bldg B Ste 7'),premises('Building C Suite #7'));
  assert.notEqual(premises('Suite 7'),premises('Suite 8'));
});
