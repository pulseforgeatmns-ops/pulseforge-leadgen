'use strict';
const guard=require('./helpers/denyExternalProviders.cjs');
const test=require('node:test');
const assert=require('node:assert/strict');
const {createHash}=require('node:crypto');
const intake=require('../services/scoutQueueIntake');
const {hash}=require('../services/scoutBoundedAcquisitionBudget');

// Synthetic first-party pages shaped like the reported failures; these are
// deliberately not presented as historical captures or real company facts.
const cases=[
  ['Benchmark | Nashua, New Hampshire','Benchmark','100 Innovative Way, Nashua, NH 03062','100 Innovative Way, Nashua, New Hampshire 03062'],
  ['Critical Process Filtration, Inc.','Critical Process Filtration','1 Chestnut St, Nashua, NH 03060','1 Chestnut Street, Nashua, NH 03060'],
  ['Alpha Additive Manufacturing Technologies','Alpha Additive Manufacturing Technologies','300 Innovative Way Ste 2221, Nashua, NH 03062','300 Innovative Way Suite 2221, Nashua, New Hampshire 03062'],
  ['UNFI Londonderry','UNFI','6 Rockingham Rd, Londonderry, NH 03053','6 Rockingham Road, Londonderry, NH 03053'],
  ['American Tire Distributors','American Tire Distributors','29 Jacks Bridge Rd, Londonderry, NH 03053','29 Jacks Bridge Road, Londonderry, NH 03053'],
];
function fixture(index,locationOverride=null,nameOverride=null,substantive=true) {
  const [name,official,location,address]=cases[index];
  const domain='synthetic'+index+'.example.org';
  const candidate={companyName:name,domain,website:'https://'+domain+'/',address:location,businessStatus:'OPERATIONAL'};
  const now=new Date('2027-01-04T22:00:00Z');
  const capture=(path,html)=>({sourceUrl:'https://'+domain+path,html,capturedAt:now.toISOString()});
  const originals=[capture('/',substantive ? '<p>We operate a manufacturing facility. Our facilities director manages janitorial contracts.</p>':'<p>Welcome to our website.</p>'),
    capture('/locations/new-hampshire','<p>'+(nameOverride || official)+'</p><address>'+(locationOverride || address)+'</address>')];
  return {candidate,originals,previousAuthority:'a'.repeat(64),scope:{cities:['Nashua','Londonderry'],segment:'managed_facilities',eligibleSubsegments:['managed_facilities']},now};
}

test('reported name and address shapes accept only observed official identity and replayed premises',async t=>{
  for(let i=0;i<cases.length;i++) await t.test(cases[i][0],async sub=>{
    const input=fixture(i),packet=intake.prepareDiscoveredPacket(input);
    assert.equal(packet.pages.length,2);
    const review=require('../services/scoutQueueReview');
    sub.mock.method(review,'replayPage',async page=>input.originals.find(x=>x.sourceUrl===page.sourceUrl).html);
    const verified=await intake.replay(packet,true);
    const row={id:'synthetic-queue',company:packet.company.name,domain:packet.company.domain,
      website_url:input.candidate.website,location:packet.company.location,vertical:packet.company.vertical,notes:verified.notes};
    const spec={tenantId:'10',candidateId:row.id,queueHash:hash(row),classification:row.vertical,
      verifiedAt:input.now.toISOString(),pages:verified.sources};
    const materialized=require('../services/scoutQueueAdmission').materialize(row,spec,verified.captures);
    assert.ok(materialized.records.length>=2);
    assert.throws(()=>intake.prepareDiscoveredPacket(fixture(i,null,'Other Company')),{code:'scout_queue_intake_identity'});
    assert.throws(()=>intake.prepareDiscoveredPacket(fixture(i,'99 Other Road, Nashua, NH 03062')),{code:'scout_queue_intake_identity'});
    assert.throws(()=>intake.prepareDiscoveredPacket(fixture(i,null,null,false)),{code:'scout_queue_insufficient_verified'});
  });
  assert.throws(()=>intake.prepareDiscoveredPacket(fixture(2,'300 Innovative Way Suite 2222, Nashua, NH 03062')),{code:'scout_queue_intake_identity'});
  assert.equal(require('../services/scoutIntakeIdentity').name('Inc Magazine','1 Elm St, Nashua, NH 03060'),'inc magazine');
  const longDirectory=fixture(0);
  longDirectory.originals[1].html='<h1>Benchmark</h1><p>'+('Directory entries. '.repeat(200))+
    '</p><address>100 Innovative Way, Nashua, NH 03062</address>';
  assert.equal(intake.prepareDiscoveredPacket(longDirectory).pages.length,2);
  const split=fixture(0);split.originals[1].html='<p>Benchmark</p>';split.originals[0].html+='<p>100 Innovative Way, Nashua, NH 03062</p>';
  assert.throws(()=>intake.prepareDiscoveredPacket(split),{code:'scout_queue_intake_identity'});
  const foreign=fixture(0);foreign.originals[1].sourceUrl='https://wrong.example.org/locations';
  assert.throws(()=>intake.prepareDiscoveredPacket(foreign),{code:'destination_not_official_public_https'});
  assert.equal(guard.attempts(),0);
});

test('source failures preserve stage and safe HTTP/network codes without transport messages',async t=>{
  const web=require('../services/scoutCommercialEvidenceCollection');
  const review=require('../services/scoutQueueReview');
  const html='<p>Original</p>';
  const page={sourceUrl:'https://synthetic.example.org/',snapshotSha256:createHash('sha256').update(html).digest('hex')};
  t.mock.method(web,'resolvePublicHost',async()=>({address:'192.0.2.1'}));
  const transport=t.mock.method(web,'httpsTransport',async()=>({status:503,body:'private response'}));
  await assert.rejects(review.replayPage(page,'synthetic.example.org'),error=>{
    assert.deepEqual(error.sourceFailure,{stage:'source_replay',networkCode:null,httpStatus:503});return true;
  });
  transport.mock.mockImplementation(async()=>{throw Object.assign(Error('private credential'),{code:'ETIMEDOUT'})});
  await assert.rejects(review.replayPage(page,'synthetic.example.org'),error=>{
    assert.deepEqual(error.sourceFailure,{stage:'source_replay',networkCode:'ETIMEDOUT',httpStatus:null});
    assert.doesNotMatch(JSON.stringify(error.sourceFailure),/private/);return true;
  });
  transport.mock.mockImplementation(async()=>({status:200,body:'changed'}));
  await assert.rejects(review.replayPage(page,'synthetic.example.org'),error=>{
    assert.equal(error.code,'scout_queue_source_changed');assert.equal(error.sourceFailure.stage,'source_replay');return true;
  });
  transport.mock.mockImplementation(async()=>{throw Error('request_timeout')});
  await assert.rejects(review.replayPage(page,'synthetic.example.org'),error=>{
    assert.equal(error.sourceFailure.transportReason,'request_timeout');return true;
  });
  t.mock.method(web,'resolvePublicHost',async()=>{throw Object.assign(Error('private resolver'),{code:'ENOTFOUND'})});
  await assert.rejects(review.replayPage(page,'synthetic.example.org'),error=>{
    assert.deepEqual(error.sourceFailure,{stage:'source_dns',networkCode:'ENOTFOUND',httpStatus:null});return true;
  });
  assert.equal(guard.attempts(),0);
});
