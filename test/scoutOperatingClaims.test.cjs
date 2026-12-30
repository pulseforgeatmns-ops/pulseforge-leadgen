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
const held=e=>/^scout_queue_(?:intake_identity|insufficient_verified|provenance|premises|statement)$/.test(e.code);
const fact=statement=>({statement,source:'company_website',kind:'facility_operator'});
const page=line=>'<p>'+line+'</p>';
for(const line of [
  'Our manufacturing facility is closed on weekends.',
  'Our office is temporarily closed for repairs.',
  'We are closed on Mondays.',
  'Our facility is closed to the public.',
  'Visitors do not need an appointment to tour our facility.',
  'No reservation is needed for a plant tour.',
  'An appointment is required to visit our manufacturing facility.',
  'Our plant is open weekdays only.',
  'No appointment is required for a facility tour',
  'Our facility is temporarily closed for maintenance.',
]) test('026G non-evidence does not veto or supply operating proof — '+line,async t=>{
  const {check,prepare,originals}=setup(t,[card()+page(line)+copy]);
  const {packet}=await check();
  assert.deepEqual(packet.pages[0].statements,[operation,buyer]);
  originals[0].html=card()+page(line)+page(buyer);
  assert.throws(prepare,held);
  assert.equal(scoring.isSourcedBuyerEvidence(fact(line)),false);
  assert.equal(scoring.hasSubstantiveBuyerEvidence([fact(operation),fact(line)]),false);
  assert.equal(buyerEvidence.isUsefulBuyerStatement(line),false);
  assert.deepEqual(buyerEvidence.extractFacilityBuyerStatements([{url,text:page(line)}],domain),[]);
  assert.throws(()=>admission.substantiveEvidence([fact(operation),fact(line)]),held);
});
for(const statement of [
  'Our manufacturing facility is operational.',
  'We operate a manufacturing facility only in Manchester.',
  'We operate a manufacturing facility solely in MANCHESTER, NH.',
  'We operate a manufacturing facility in Manchester only.',
  'We operate a manufacturing facility exclusively in Manchester, where we produce parts.',
  'We operate a manufacturing facility; our office is closed on weekends.',
  'Our manufacturing facility opened in 2023.',
]) test('026G current operating proof — '+statement,async t=>{
  const {check}=setup(t,[card()+page(statement)+page(buyer)]);
  const {packet}=await check();
  assert.equal(packet.company.description,statement.split(';')[0]);
});
for(const statement of [
  'Our facility has been demolished.',
  'Our manufacturing facility was razed last year.',
  'Our plant ceased operations last month.',
  'Our office is closed on Sundays; our facility shut down permanently.',
  'Our manufacturing facility has closed for good.',
  'We have no authority to purchase janitorial services.',
  'We have zero authority to award cleaning contracts.',
  'Our purchasing authority is absent.',
  'Our facilities director lacks purchasing authority.',
  'Our plant is closed on weekends but we have no purchasing authority.',
  'Visitors need no appointment; we have zero janitorial contracts.',
  'We operate only in Nashua.',
  'We operate a manufacturing facility outside Manchester.',
  'separate operators, we operate a manufacturing facility.',
  'Our manufacturing facility is operational exclusively in Nashua.',
  'We operate a manufacturing facility solely from Nashua.',
  'Our only manufacturing facility is planned for 2031.',
  'Our factory is located solely in Concord.',
  'Our manufacturing facility operates exclusively in Nashua, NH.',
  'We operate a manufacturing facility in Concord only.',
  'We operate a manufacturing facility exclusively in Manchester Center.',
  'We operate a manufacturing facility only in Manchester, VT.',
  'We operate a manufacturing facility; Birch Tools manages janitorial contracts.',
  'We operate a manufacturing facility and Birch Tools manages janitorial contracts.',
  'We are Birch Tools and closed on Fridays.',
  'Birch Tools operates a manufacturing facility on weekdays.',
  'We are Birch Tools. Our office is closed on Fridays.',
]) test('026G conflicting statement remains held through replay — '+statement,async t=>{
  const {originals,check,prepare}=setup(t,[card()+copy]);
  const {packet,spec,materialize}=await check();
  const changed=originals[0].html+=page(statement);
  packet.pages[0].snapshotSha256=spec.pages[0].snapshotSha256=hash(changed);
  assert.throws(prepare,held);
  await assert.rejects(intake.replay(packet,true),held);
  assert.throws(materialize,held);
});
for(const line of [
  'Our manufacturing facility is planned for 2030.',
  'We intend to operate a manufacturing facility.',
  'We will operate a manufacturing facility in Manchester.',
  'Our manufacturing facility will open in 2031.',
  'We operated a manufacturing facility in 2002.',
  'We design manufacturing facilities.',
  'We operate a directory for manufacturing facilities.',
  'We run tours of a manufacturing facility.',
  'Our manufacturing facility brochure is available.',
  'Our manufacturing facility is under construction.',
]) test('026G no current operating proof — '+line,t=>{
  const {prepare}=setup(t,[card()+page(line)+page(buyer)]);
  assert.throws(prepare,held);
  assert.throws(()=>admission.substantiveEvidence([fact(line),fact(buyer)]),held);
});
test('026G a future project does not establish or erase independent, current operations',async t=>{
  const {check}=setup(t,[card()+copy+page('Our next manufacturing facility will open in 2031.')]);
  const {packet}=await check();
  assert.deepEqual(packet.pages[0].statements,[operation,buyer]);
});
const premises='61 North Union Parkway, Building 8, Floor 2, Suite 7-A, Manchester, NH 03101';
const business=location=>({name,domain,location});
const key=location=>discovery.premisesKey(business(location));
for(const [suffix,short] of Object.entries({Parkway:'Pkwy',Court:'Ct',Place:'Pl',Circle:'Cir',
  Terrace:'Ter',Trail:'Trl',Turnpike:'Tpke',Plaza:'Plz',Highway:'Hwy',Road:'Rd',Boulevard:'Blvd'}))
  test('026G equivalent full and abbreviated '+suffix+' with a compound unit',()=>{
    const a=premises.replace('Parkway',suffix),b=premises.replace('Parkway',short+'.');
    assert.ok(key(a));
    assert.equal(key(a),key(b));
    for(const [x,y] of [[a,b],[b,a]]) {
      assert.equal(identity.same(business(x),business(y)),true);
      assert.equal(identity.matches(card(x),business(y)),true);
    }
  });
test('026G address and business distinctions survive suffix normalization',()=>{
  for(const [a,b] of [['61','62'],['North','South'],['North ',''],['8','9'],['Floor 2','Floor 3'],
      ['7-A','7-B'],['Suite','Unit'],['Manchester','Londonderry'],['03101','03102'],['Pkwy','Rd']]) {
    const different=premises.replace('Parkway','Pkwy').replace(a,b);
    assert.notEqual(key(premises),key(different));
    assert.equal(identity.same(business(premises),business(different)),false);
    assert.equal(identity.matches(card(different),business(premises)),false);
  }
  assert.equal(identity.same(business(premises),business(premises+'-0142')),true);
  assert.equal(identity.same(business(premises+'-0182'),business(premises+'-0142')),false);
  assert.notEqual(key(premises),discovery.premisesKey({...business(premises),name:'Separate Tools'}));
});
test('026G a contrary source claim cannot be omitted from the buyer extraction',()=>{
  for(const line of ['No purchasing authority.','Our plant was demolished.','We never buy cleaning services.']) {
    const pages=[{url,text:copy},{url:url+'faq',text:page(line)}];
    assert.deepEqual(buyerEvidence.extractFacilityBuyerStatements(pages,domain),[]);
    assert.throws(()=>admission.substantiveEvidence([fact(operation),fact(buyer),fact(line)]),held);
  }
});
test('026G a pre-classification business binding cannot stand in for current evidence',()=>{
  const row={id:'legacy',company:name,domain,location};
  const digest=repo('./services/scoutBoundedAcquisitionBudget').hash;
  assert.notEqual(admission.businessBinding(row),digest(['scout_business_evidence_v4',row.id,name,domain,location]));
});

const office='We operate a commercial office building.';
for(const [label,statement,header] of [
  ['named operator at its full address',name+' operates a commercial office building at '+location+'.',''],
  ['operator on an address card',office,card()],
  ['matching locality','We operate a commercial office building in Manchester, NH.',card()],
  ['local branch','Our Manchester commercial office building is operational.',card()],
  ['professional premises',name+' operates the professional office building at '+location+'.',''],
]) test('office building accepts '+label,async t=>{
  const {check,originals}=setup(t,[header+page(statement+' '+buyer)]);
  const {packet,materialize}=await check();
  assert.equal(packet.company.vertical,'commercial_office');
  assert.equal(packet.company.description,statement);
  assert.deepEqual(packet.pages[0].statements,[statement,buyer]);
  originals[0].html+=' ';
  await assert.rejects(intake.replay(packet,true),{code:'scout_queue_source_changed'});
  assert.throws(materialize,{code:'scout_queue_snapshot'});
});

for(const [reason,html] of [
  ['no purchaser',card()+page(office)],
  ['no address',page(office+' '+buyer)],
  ['different operator',page('Birch Tools operates a commercial office building at '+location+'. '+buyer)],
  ['other premises',page(name+' operates a commercial office building at 89 Oak Street, Manchester, NH 03101. '+buyer)],
  ['software',card()+page('We operate commercial office building software. '+buyer)],
  ['maintenance service',card()+page('We operate a commercial office building maintenance service. '+buyer)],
  ['virtual site',card()+page('We operate a virtual commercial office building. '+buyer)],
  ['customer activity',card()+page('Our clients operate a commercial office building. '+buyer)],
  ['other beneficiary',card()+page('We operate a commercial office building for another company. '+buyer)],
  ['different town',card()+page('We operate a commercial office building in a different town. '+buyer)],
  ['other branch',card()+page('We operate a Nashua commercial office building. '+buyer)],
  ['other subject location',card()+page('Our Nashua commercial office building is operational. '+buyer)],
  ['future site',card()+page('We will operate a commercial office building. '+buyer)],
  ['closed site',card()+page('Our commercial office building is permanently closed. '+buyer)],
]) test('office building holds '+reason,t=>{
  assert.throws(setup(t,[html]).prepare,held);
});

for(const statement of [
  'We operate a commercial office building in Nashua.',
  'We operate a Nashua commercial office building.',
  'Our Nashua commercial office building is operational.',
  'Our professional office building is located in Manchester, VT.',
  'We operate a commercial office building at 61 Union Street, Suite 9.',
  'We operate a commercial office building outside Manchester.',
  'Birch Tools operates a commercial office building.',
]) test('office building conflict blocks the entire capture — '+statement,async t=>{
  const {originals,check,prepare}=setup(t,[card()+page('We operate a facility in this commercial office building. '+buyer)]);
  const {packet,spec,materialize}=await check();
  originals[0].html+=page(statement);
  // Preserve the cited sentences and refresh the digest to isolate attribution.
  packet.pages[0].snapshotSha256=spec.pages[0].snapshotSha256=hash(originals[0].html);
  assert.throws(prepare,held);
  await assert.rejects(intake.replay(packet,true),held);
  assert.throws(materialize,held);
});
