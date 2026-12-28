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
// Invariance under structure-preserving changes, including combinations.
const site='61 North Union Parkway West, Building D, Floor 2, Suite 7-A, Manchester, NH 03101';
const addressCard='61 N. Union Pkwy W., Ste 7-A, 2nd Floor, Bldg D, Manchester, NH 03101';
const key=location=>discovery.premisesKey({name,domain,location});
const entity=location=>({name,domain,location});
for(const [direction,short] of [['North','N'],['South','S'],['East','E'],['West','W'],['Northeast','NE'],['Southwest','SW']]) {
  for(const position of ['prefix','suffix']) test('026H equivalent '+position+' '+direction,()=>{
    const full=site.replace('North',direction).replace('West',direction);
    const abbreviated=addressCard.replace('N.',position==='prefix'?short+'.':direction)
      .replace(' W.,',' '+(position==='suffix'?short+'.':direction)+',');
    assert.ok(key(full));
    assert.equal(key(full),key(abbreviated));
    for(const [a,b] of [[full,abbreviated],[abbreviated,full]]) {
      assert.ok(identity.same(entity(a),entity(b)));
      assert.ok(identity.matches(card(a),entity(b)));
    }
  });
}
for(const [before,after] of [
  ['North','South'],['West','East'],['North ',''],[' West',''],['61','62'],['Union','Union Hill'],
  ['Parkway','Road'],['Building D','Building E'],['Floor 2','Floor 12'],['Suite','Unit'],['7-A','7-B'],
  ['03101','03102'],['Manchester','Hooksett'],['NH','VT'],
]) test('026H preserve distinct '+before+' / '+after,()=>{
  const different=site.replace(before,after);
  assert.notEqual(key(different),key(addressCard));
  assert.equal(identity.same(entity(addressCard),entity(different)),false);
  assert.equal(identity.matches(card(different),entity(addressCard)),false);
});
test('026H preserve direction words used as the street name and do not move directions',()=>{
  const value=part=>part+', Manchester, NH 03101';
  for(const [a,b] of [['44 North Street','44 N Street'],['44 North Elm Street','44 Elm Street North'],
    ['44 North Elm Street','44 South Elm Street'],['44 North Star Road','44 North Road']]) {
    assert.ok(key(value(a)));
    assert.notEqual(key(value(a)),key(value(b)));
  }
});
for(const malformed of ['Manchester, NH 03101','61 North, Manchester, NH 03101','61 North Union Parkway, NH 03101',
  site.replace('Suite 7-A','Suite 7-A Suite 7-B'),site.replace('Building D','Building D Building E'),
  site.replace('Floor 2','Floor 2 Floor 4'),site.replace('Suite 7-A','Suite')])
  test('026H do not authorize ambiguous identity '+malformed,()=>{
    assert.equal(identity.compatible(malformed,malformed),false);
    assert.equal(identity.same(entity(malformed),entity(malformed)),false);
    assert.equal(identity.matches(card(malformed),entity(malformed)),false);
  });
test('026H typed components and postal extensions are independent',()=>{
  assert.ok(identity.compatible(site+'-1234',addressCard));
  assert.equal(identity.compatible(site+'-1234',addressCard+'-9911'),false);
  assert.equal(identity.matches(card(site+'-1234'),entity(addressCard+'-9911')),false);
});
for(const line of [
  'We are currently operating a manufacturing facility at our Manchester campus.',
  'We are manufacturing valve components at our production facility in Manchester.',
  'We currently operate our <em>manufacturing facility</em> at our Manchester campus.',
  'We also operate a 26,500 sq. ft. manufacturing facility in Manchester.',
  'We operate a <strong>26,500 sq.</strong> ft. manufacturing facility.',
  'We proudly operate a 26000 square foot manufacturing facility.',
  'We manufacture industrial fasteners at our production facility in Manchester.',
  'We currently manufacture valves at our <b>manufacturing facility</b> in Manchester.',
  'We produce specialty parts in our manufacturing facility in Manchester.',
  'We assemble industrial motors at our manufacturing facility on our Manchester campus.',
  'Granite Tooling currently operates a manufacturing facility in Manchester.',
  'Our company directly operates a manufacturing facility in Manchester.',
]) test('026H unambiguous physical operator '+line,async t=>{
  const {originals,check}=setup(t,[card(addressCard)+page(line+' '+buyer)],site);
  const {packet,materialize}=await check();
  assert.equal(packet.company.vertical,'manufacturer');
  assert.ok(packet.pages[0].statements.includes(buyer));
  assert.match(packet.company.description,/facility/i);
  assert.ok(!packet.company.description.includes(buyer));
  originals[0].html+=' ';
  await assert.rejects(intake.replay(packet,true),{code:'scout_queue_source_changed'});
  assert.throws(materialize,{code:'scout_queue_snapshot'});
});
for(const line of [
  'Our software customers are currently operating a manufacturing facility.',
  'We simulate running a manufacturing facility.',
  'We develop training software for businesses operating manufacturing facilities.',
  'We advise customers who operate a manufacturing facility.',
  'We consult for clients operating a manufacturing facility.',
  'We help customers operate their manufacturing facility.',
  'We operate software that simulates a manufacturing facility.',
  'Our customers operate a manufacturing facility in Manchester.',
  'We model what operating a manufacturing facility would cost.',
  'We manufacture precision parts for other companies operating a manufacturing facility.',
  'We plan to manufacture tooling at our manufacturing facility next year.',
  'We previously manufactured tooling at our manufacturing facility.',
  'We do not manufacture anything at our manufacturing facility.',
  'We produce software for manufacturing facility operators.',
  'We provide simulations of a manufacturing facility in operation.',
]) test('026H absent or indirect physical activity '+line,t=>{
  const {prepare}=setup(t,[card()+page(line+' '+buyer)]);
  assert.throws(prepare,held);
  assert.throws(()=>admission.substantiveEvidence([fact(line),fact(buyer)]),held);
});
for(const line of [
  'We offer tours of our manufacturing facility.',
  'We do not offer public tours of our manufacturing facility.',
  'Our manufacturing facility is not open for tours.',
  'No public tours of our production facility are available.',
  'We do not allow visitors at our manufacturing facility.',
  'Our manufacturing facility is closed to visitors.',
]) test('026H visitor policy is neutral '+line,async t=>{
  const {originals,check,prepare}=setup(t,[card()+page(line)+copy]);
  const {packet}=await check();
  assert.deepEqual(packet.pages[0].statements,[operation,buyer]);
  assert.equal(buyerEvidence.isUsefulBuyerStatement(line),false);
  assert.equal(scoring.isSourcedBuyerEvidence(fact(line)),false);
  originals[0].html=card()+page(line+' '+buyer);
  assert.throws(prepare,held);
});
for(const line of [
  'We operate our manufacturing facility at our Concord campus.',
  'We operate a manufacturing facility on the Nashua campus.',
  'We manufacture tools at our production facility in Concord.',
  'Our manufacturing facility is located at our Londonderry plant.',
  'We have no authority to purchase janitorial services.',
  'Our manufacturing facility has permanently closed.',
  'We do not offer tours, and we have no purchasing authority.',
]) for(const tag of ['section','footer','aside']) test('026H visible conflict in '+tag+' '+line,async t=>{
  const {originals,check,prepare}=setup(t,[card()+copy]);
  const {packet,spec,materialize}=await check();
  const changed=originals[0].html+='<'+tag+'>'+page(line)+'</'+tag+'>';
  packet.pages[0].snapshotSha256=spec.pages[0].snapshotSha256=hash(changed);
  assert.throws(prepare,held);
  await assert.rejects(intake.replay(packet,true),held);
  assert.throws(materialize,held);
});
test('026H hidden notices do not veto and footer claims cannot establish a facility',async t=>{
  const {originals,prepare,check}=setup(t,[card()+copy+'<footer><span hidden>Our facility closed permanently.</span></footer>']);
  await check();
  originals[0].html=card()+page(buyer)+'<footer>'+page(operation)+'</footer>';
  assert.throws(prepare,held);
});
test('026H a named local site and an emphasized manufacturing verb remain attributable',async t=>{
  const {check}=setup(t,[card()+page('We manu<em>facture</em> parts at our Manchester manufacturing facility. '+buyer)]);
  const {packet}=await check();
  assert.equal(packet.company.description,'We manufacture parts at our Manchester manufacturing facility.');
});
test('026H a named remote facility cannot stand in for the assigned one',t=>{
  const {prepare}=setup(t,[card()+page('We operate our Nashua manufacturing facility. '+buyer)]);
  assert.throws(prepare,held);
});
test('026H footer denials and positive claims use the same visibility rules at extraction',t=>{
  const facts=html=>buyerEvidence.extractFacilityBuyerStatements([{url,text:html}],domain);
  const denial="Granite Tooling’s only facility has closed permanently.";
  assert.deepEqual(facts('<footer>'+copy+'</footer>'),[]);
  assert.deepEqual(facts(copy+'<footer>'+denial+'</footer>'),[]);
  assert.equal(facts(copy+'<footer hidden>'+denial+'</footer>').length,2);
  const {prepare}=setup(t,[card()+copy+'<footer>'+denial+'</footer>']);
  assert.throws(prepare,held);
});

test('026H an office facility and office software have different operating objects',()=>{
  const business={company:name,domain,location};
  const statement=object=>fact(name+' operates commercial office '+object+' in Manchester.');
  assert.equal(admission.substantiveEvidence([statement('facilities'),fact(buyer)],business).length,2);
  assert.throws(()=>admission.substantiveEvidence([statement('software for facilities'),fact(buyer)],business),held);
});
