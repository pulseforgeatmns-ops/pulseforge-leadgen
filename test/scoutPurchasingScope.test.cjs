'use strict';
// Synthetic first-party captures only. All three entry points see the same original bytes.
const {test}=require('node:test');
const assert=require('node:assert/strict');
const {createHash}=require('node:crypto');
const repo=require('node:module').createRequire(process.cwd()+'/package.json');
const guard=repo('./test/helpers/denyExternalProviders.cjs');
const intake=repo('./services/scoutQueueIntake');
const admission=repo('./services/scoutQueueAdmission');
const website=repo('./services/scoutCommercialEvidenceCollection');
const identity=repo('./services/scoutIntakeIdentity');
const domain='copper.example.org',url='https://'+domain+'/',name='Granite Instruments';
const location='64 Grove Street, Manchester, NH 03101';
const candidate={companyName:name,domain,website:url,address:location,businessStatus:'OPERATIONAL'};
const now=new Date('2027-01-04T22:00:00Z');
const hash=text=>createHash('sha256').update(text).digest('hex');
const card=(site=location)=>'<section><h2>'+name+'</h2><address>'+site+'</address></section>';
const operation='We operate a manufacturing facility.';
const buyer='Our facilities director manages janitorial contracts.';
const copy='<p>'+operation+' '+buyer+'</p>';
function setup(t,bodies,site=location) {
  const originals=bodies.map((html,i)=>({sourceUrl:url+(i?'locations/'+i:''),capturedAt:now.toISOString(),html}));
  t.mock.method(website,'resolvePublicHost',async host=>{assert.equal(host,domain);return {address:'192.0.2.13'}});
  t.mock.method(website,'httpsTransport',async target=>{
    const page=originals.find(p=>p.sourceUrl===target.href);
    assert.ok(page);
    return {status:200,body:page.html};
  });
  t.after(()=>assert.equal(guard.attempts(),0));
  const prepare=()=>intake.prepareDiscoveredPacket({candidate:{...candidate,address:site},originals,now,previousAuthority:'a'.repeat(64),
    scope:{cities:['Manchester'],segment:'managed_facilities'}});
  async function check() {
    const packet=prepare(), replay=await intake.replay(packet,true);
    const row={id:'sample',company:name,domain,location:site,website_url:url,notes:replay.notes};
    const spec={tenantId:'10',verifiedAt:now.toISOString(),pages:replay.sources};
    const materialize=()=>admission.materialize(row,spec,originals.map(o=>o.html));
    const records=materialize().records;
    assert.ok(records.length>=2);
    for(const record of records) {
      const original=originals.find(p=>p.sourceUrl===record.body.sourceUrl);
      assert.equal(record.metadata.snapshotSha256,hash(original.html));
      assert.equal(record.metadata.businessBinding,admission.businessBinding(row));
    }
    return {packet,spec,materialize};
  }
  return {originals,prepare,check};
}
const held=e=>/^scout_queue_(?:intake_identity|insufficient_verified|provenance|premises|statement)$/.test(e.code);
const fact=statement=>({statement,source:'company_website',kind:'facility_operator'});
const page=line=>'<p>'+line+'</p>';
const business={name,location,domain};

const {classifyStatement}=repo('./services/scoutQualificationPolarity');
const own=identity.speaker(business);
function purchasingCase(line,expected) {
  test('026L '+(expected?'bound ':'withhold ')+line,async t=>{
    const subject=setup(t,[card()+page(operation+' '+line)]);
    const evidence=[fact(operation),fact(line)];
    if(expected) {
      const {packet}=await subject.check();
      assert.ok(packet.pages[0].statements.includes(line));
      assert.equal(classifyStatement(line,own).purchaser,true);
      assert.equal(admission.substantiveEvidence(evidence,business).length,2);
    } else {
      assert.throws(subject.prepare,held);
      assert.equal(classifyStatement(line,own).purchaser,false);
      assert.throws(()=>admission.substantiveEvidence(evidence,business),held);
    }
  });
}

for(const predicate of [
  subject=>'Our procurement team manages '+subject+' janitorial contracts.',
  subject=>subject+' cleaning vendors are selected by our facilities director.',
  subject=>'Our facilities manager approves '+subject+' janitorial contracts.',
]) for(const suffix of ["'","’","'s","’s"]) {
  purchasingCase(predicate(name+suffix),true);
  purchasingCase(predicate('Harbor Products'+suffix),false);
}
for(const statement of [
  target=>'Our facilities manager selects cleaning vendors for '+target+'.',
  target=>'All janitorial contracts for '+target+' are managed by our procurement department.',
  target=>'Janitorial services are purchased by our procurement team for '+target+'.',
]) {
  for(const place of ['Manchester','Manchester, NH','Manchester, New Hampshire','Manchester, NH 03101']) {
    purchasingCase(statement(name+' in '+place),true);
    purchasingCase(statement('Harbor Products in '+place),false);
  }
  for(const remote of ['New Boston, NH','Manchester, VT','Manchester, NH 03105','Manchester Heights']) {
    purchasingCase(statement(name+' in '+remote),false);
  }
  purchasingCase(statement(name+' at our Manchester branch'),true);
  purchasingCase(statement(name+' at our Salem branch'),false);
}
for(const line of [
  'Our procurement team has six employees.',
  'Our purchasing department has eight people.',
  'Our company has a purchasing department.',
  'Our facilities director manages five janitorial employees.',
  'Our facilities manager oversees the cleaning staff.',
  'Our facilities team handles janitorial tasks.',
  'Our company has janitorial services available.',
  'Our company offers janitorial services.',
  'Our janitorial staff is managed by our facilities director.',
  'Our janitorial department is managed by our facilities director.',
  'Our facilities director manages a team of cleaning technicians.',
  'We have twelve janitorial employees.',
  'Our team manages cleaning services for other businesses.',
  'Our facilities director is responsible for janitorial staffing.',
]) purchasingCase(line,false);
for(const line of [
  'Our facilities manager selects janitorial vendors.',
  'Our procurement department manages cleaning contracts.',
  'Our facilities director purchases cleaning services provided by an outside contractor.',
  'Our facilities team has sole purchasing authority for janitorial services.',
  'Janitorial contracts are awarded by our facilities manager.',
  'Our facilities director directly approves cleaning contracts.',
]) purchasingCase(line,true);
for(const suffix of ['',' NH',' New Hampshire',' NH 03101']) {
  const city='Manchester'+suffix;
  for(const continuation of ['and employ forty technicians','and assemble parts','and ship products to Concord']) {
    const line='We operate a manufacturing facility in '+city+' '+continuation+'.';
    test('026L local continuation '+line,async t=>{
      const {packet}=await setup(t,[card()+page(line+' '+buyer)]).check();
      assert.ok(packet.pages[0].statements.includes(line));
      assert.equal(classifyStatement(line,own).current,true);
    });
  }
  for(const continuation of ['and operate another facility in Concord','and run a factory in Salem']) {
    const line='We operate a manufacturing facility in '+city+' '+continuation+'.';
    test('026L conflicting operation '+line,t=>{
      assert.throws(setup(t,[card()+page(line+' '+buyer)]).prepare,held);
      assert.equal(classifyStatement(line,own).contradiction,true);
    });
  }
}

for(const target of ['our facility','our warehouse','our plant']) {
  for(const place of ['Manchester','Manchester, NH','Manchester, NH 03101','Dover, NH','Manchester, VT','Manchester, NH 03108']) {
    const expected=['Manchester','Manchester, NH','Manchester, NH 03101'].includes(place);
    purchasingCase('All cleaning contracts for '+target+' in '+place+' are approved by our facilities manager.',expected);
    purchasingCase('Our facilities manager approves cleaning contracts for '+target+' in '+place+'.',expected);
  }
}
for(const line of [
  'We have 13 janitorial employees.',
  'We have a cleaning services division.',
  'Our procurement team has 23 employees.',
  'Our facilities manager oversees the cleaning staff.',
  'Our company manages a team of cleaning technicians.',
]) test('026L no extracted authority from '+line,()=>{
  const {extractFacilityBuyerStatements}=repo('./services/scoutFacilityBuyerEvidenceCompletion');
  assert.deepEqual(extractFacilityBuyerStatements([{url,text:page(line)}],domain,own),[]);
});
test('026L v9 proof cannot certify the current purchase decision',()=>{
  const row={id:'sample',company:name,domain,location};
  const old=repo('./services/scoutBoundedAcquisitionBudget').hash(['scout_business_evidence_v9',row.id,name,domain,location]);
  assert.notEqual(admission.businessBinding(row),old);
});

// Every recognized decision predicate must check the beneficiary of its
// object. Changing the verb or inserting a modifier must not change ownership.
for(const statement of [
  owner=>'We hold '+owner+"' janitorial contracts.",
  owner=>'We have '+owner+'’ cleaning contracts.',
  owner=>'We retain '+owner+'’ cleaning contracts.',
  owner=>'We award '+owner+"' janitorial contracts.",
  owner=>'We buy '+owner+'’ cleaning services.',
  owner=>'We procure '+owner+"' janitorial services.",
  owner=>'We choose '+owner+'’ cleaning vendors.',
  owner=>'We outsource '+owner+"' cleaning services.",
  owner=>'Our facilities manager directly approves all '+owner+'’ cleaning contracts.',
  owner=>'All '+owner+"' janitorial contracts are held by our facilities manager.",
]) {
  purchasingCase(statement(name),true);
  purchasingCase(statement('Harbor Products'),false);
}
