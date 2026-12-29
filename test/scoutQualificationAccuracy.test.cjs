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
const discovery=repo('./services/scoutDiscoveryProtection');
const buyerEvidence=repo('./services/scoutFacilityBuyerEvidenceCompletion');
const scoring=repo('./services/acquisitionFacilityBuyerQualification');
const domain='ridge.example.org',url='https://'+domain+'/',name='Granite Tooling';
const location='61 Union Street, Manchester, NH 03101';
const candidate={companyName:name,domain,website:url,address:location,businessStatus:'OPERATIONAL'};
const now=new Date('2027-01-04T22:00:00Z');
const hash=text=>createHash('sha256').update(text).digest('hex');
const card=(site=location)=>'<section><h2>'+name+'</h2><address>'+site+'</address></section>';
const operation='We operate a manufacturing facility.';
const buyer='Our facilities director manages janitorial contracts.';
const copy='<p>'+operation+' '+buyer+'</p>';
function setup(t,bodies) {
  const originals=bodies.map((html,i)=>({sourceUrl:url+(i?'locations/'+i:''),capturedAt:now.toISOString(),html}));
  t.mock.method(website,'resolvePublicHost',async host=>{assert.equal(host,domain);return {address:'192.0.2.13'}});
  t.mock.method(website,'httpsTransport',async target=>{
    const page=originals.find(p=>p.sourceUrl===target.href);
    assert.ok(page);
    return {status:200,body:page.html};
  });
  t.after(()=>assert.equal(guard.attempts(),0));
  const prepare=()=>intake.prepareDiscoveredPacket({candidate,originals,now,previousAuthority:'a'.repeat(64),
    scope:{cities:['Manchester'],segment:'managed_facilities'}});
  async function check() {
    const packet=prepare(), replay=await intake.replay(packet,true);
    const row={id:'sample',company:name,domain,location,website_url:url,notes:replay.notes};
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
for(const [label,html] of [
  ['measurement after a preposition','<p>Production runs in 75000 square feet.</p>'+copy],
  ['measurement abbreviation','<p>Production area is 42000 sq. ft.</p>'+copy],
  ['measurement and unit count','<p>Annual output is 75000 parts.</p>'+copy],
  ['measurement before abbreviated street','<p>We operate a manufacturing facility of 75000 square feet at 61 Union St. '+buyer+'</p>'],
  ['formatted area before short street','<p>We operate a 75,000 square foot manufacturing facility at 61 Union Street. '+buyer+'</p>'],
  ['abbreviated street','<p>We operate a manufacturing facility at 61 Union St. '+buyer+'</p>'],
  ['numbered list with emphasis','<ol><li>We operate a <strong>manufacturing facility</strong>.</li><li>'+buyer+'</li></ol>'],
  ['nested list paragraphs','<ul><li><p>'+operation+'</p></li><li><p>'+buyer+'</p></li></ul>'],
  ['matching location in mixed case','<p>We operate a manufacturing facility in MANCHESTER, where we build tools. '+buyer+'</p>'],
  ['matching introduction with clause','<p>Our company name is '+name+', an industrial supplier.</p>'+copy],
  ['matching city with state and clause','<p>Our plant is in Manchester, New Hampshire, where we assemble tooling.</p>'+copy],
  ['matching postal extension',card(location+'-4567')+copy],
]) test('026F accept '+label,async t=>{
  const {originals,check}=setup(t,[card()+html]);
  const {packet,materialize}=await check();
  originals[0].html+=' ';
  await assert.rejects(intake.replay(packet,true),{code:'scout_queue_source_changed'});
  assert.throws(materialize,{code:'scout_queue_snapshot'});
});
const held=e=>/^scout_queue_(?:intake_identity|insufficient_verified|provenance|premises|statement)$/.test(e.code);
for(const [label,change] of [
  ['company identity declaration','<p>Our legal business name is Forest Machines, a regional employer.</p>'+copy],
  ['named list entry','<ul><li><strong>Forest Machines</strong></li><li>'+operation+'</li><li>'+buyer+'</li></ul>'],
  ['independent directory entry','<ol><li><h3>Forest Machines</h3>'+copy+'</li><li>Contact us</li></ol>'],
  ['measurement before a wrong street','<p>We operate a manufacturing facility of 75000 square feet at 85 Pine Street.</p>'+copy],
  ['street change','<p>Our plant is at 62 Union St.</p>'+copy],
  ['same street foreign city','<p>Our plant is at 61 Union St, Nashua.</p>'+copy],
  ['wrong unit','<p>Our plant is at 61 Union St, Unit 5-B.</p>'+copy],
  ['uppercase locality and suffix','<p>Our warehouse is located in NASHUA where we store our supplies.</p>'+copy],
  ['lowercase locality with clause','<p>Our production facility is in nashua, serving the region.</p>'+copy],
  ['longer city with shared prefix','<p>Our plant is located in Manchester Center.</p>'+copy],
  ['same city in a different state','<p>Our plant is in Manchester, VT.</p>'+copy],
  ['competing postal extensions',card(location+'-1111')+card(location+'-2222')+copy],
  ['permanent closure with old marketing copy','<p>Our plant has been closed permanently.</p>'+copy],
  ['negated purchasing with old marketing copy','<p>We no longer purchase janitorial services.</p>'+copy],
  ['negated operation','<p>We do not operate a manufacturing facility.</p>'+copy],
]) for(const i of [0,1]) test('026F hold '+label+' page '+(i+1),async t=>{
  const {originals,prepare,check}=setup(t,i?[card(),copy]:[copy,card()]);
  const {packet,spec,materialize}=await check();
  originals[i].html=change;
  // Recompute the tampered hash, so only the meaning or provenance can block it.
  packet.pages[i].snapshotSha256=spec.pages[i].snapshotSha256=hash(change);
  assert.throws(prepare,held);
  await assert.rejects(intake.replay(packet,true),held);
  assert.throws(materialize,held);
});
test('026F street alone never establishes the complete business identity',()=>{
  assert.equal(identity.matches(card('61 Union St'),{name,location}),false);
});
test('026F compatible precision does not erase the source ZIP or collapse unit identifiers',()=>{
  const key=address=>discovery.premisesKey({name,domain,address});
  assert.equal(key(location),key(location+'-1234'));
  assert.notEqual(identity.address(location),identity.address(location+'-1234'));
  for(const [a,b] of [['Suite 7-A','Suite 7-B'],['Building A','Building B'],['Floor 2','Floor 3']])
    assert.notEqual(key(location.replace('Street','Street '+a)),key(location.replace('Street','Street '+b)+'-1234'));
  assert.notEqual(key(location),key(location.replace('03101','03102')));
});
for(const text of [
  'Our manufacturing facility is permanently closed.',
  'We never outsource commercial cleaning contracts.',
  'We have no facilities director or contracts.',
  "We don't manage cleaning contracts at this facility.",
  'Our company no longer operates commercial facilities.',
]) test('026F reject unsupported buyer evidence even with a trusted kind '+text,()=>{
  const item={statement:text,kind:'verified_role',source:'company_website'};
  assert.equal(buyerEvidence.isUsefulBuyerStatement(text),false);
  assert.deepEqual(buyerEvidence.extractFacilityBuyerStatements([{url,text:'<p>'+text+'</p>'}],domain),[]);
  assert.equal(scoring.isSourcedBuyerEvidence(item),false);
  assert.equal(scoring.hasSubstantiveBuyerEvidence([{...item,statement:operation},item]),false);
});

test('026F contradictory extensions stay held across separate captures and a ZIP5 identity',async t=>{
  const {originals,prepare,check}=setup(t,[card(location+'-1234'),copy]);
  const {packet,spec,materialize}=await check();
  originals[1].html=card(location+'-4321')+copy;
  packet.pages[1].snapshotSha256=spec.pages[1].snapshotSha256=hash(originals[1].html);
  assert.throws(prepare,held);
  await assert.rejects(intake.replay(packet,true),held);
  assert.throws(materialize,held);
});
test('026F stored negative evidence and prior evidence bindings cannot supply current proof',()=>{
  const row={id:'sample',company:name,domain,location};
  const digest=repo('./services/scoutBoundedAcquisitionBudget').hash;
  const old=digest(['scout_business_evidence_v3',row.id,name,domain,location]);
  assert.notEqual(admission.businessBinding(row),old);
  const facts=[operation,buyer].map(statement=>({statement,source:'company_website',kind:'facility_operator'}));
  assert.equal(admission.substantiveEvidence(facts).length,2);
  assert.throws(()=>admission.substantiveEvidence([...facts,{...facts[0],statement:'We never purchase janitorial services.'}]),held);
});
