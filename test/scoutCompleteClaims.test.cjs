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
const key=(company,address=location)=>discovery.premisesKey({name:company,domain,address});
const business={name,location,domain};
for(const forms of [['LLC','L.L.C.','L. L. C.'],['Inc','I.N.C.','Inc.'],['Corp','C.O.R.P.','Corp.'],['Ltd','L.T.D.','Ltd.']]) {
  for(const ending of forms) test('026I terminal legal designation '+ending,()=>{
    const org=name+', '+ending;
    assert.equal(key(org),key(name));
    assert.equal(key(org+' | Manchester, NH'),key(name));
    assert.notEqual(key('Other Tooling, '+ending),key(name));
    assert.notEqual(key(org+' Distribution'),key(name));
    assert.ok(identity.matches(card().replace(name,org),business));
  });
}
for(const [long,abbr] of [['Northeast','NE'],['Southwest','SW'],['Southeast','SE'],['Northwest','NW']]) {
  for(const position of ['prefix','suffix']) test('026I compound '+position+' '+long,()=>{
    const site=part=>position==='prefix'?location.replace('Union',part+' Union'):location.replace('Street','Street '+part);
    const current=site(long);
    for(const spelling of [abbr,abbr.split('').join('.')+'.',abbr.split('').join('. ')+'.']) {
      const other=site(spelling);
      assert.ok(key(name,current));
      assert.equal(key(name,current),key(name+', L.L.C.',other));
      assert.ok(identity.same({...business,location:current},{...business,location:other}));
      assert.ok(identity.matches(card(other),{...business,location:current}));
      assert.notEqual(key(name,current),key(name,site(spelling.replace(/[NS]/,abbr[0]==='N'?'S':'N'))));
      assert.notEqual(key(name,current),key(name,site(spelling).replace('61 ','16 ')));
    }
  });
}
test('026I compound abbreviations do not collapse initials in names or identifiers',()=>{
  assert.notEqual(key('N.E. Tooling'),key('Northeast Tooling'));
  assert.notEqual(key(name,location.replace('Street','Street Building NE')),key(name,location.replace('Street','Street Building Northeast')));
  assert.notEqual(key(name,location.replace('Union','N.E.')),key(name,location.replace('Union','Northeast')));
});
for(const line of [
 'We operate a manufacturing facility in Manchester and ship to customers in Nashua, NH 03060.',
 'We are currently operating a manufacturing facility in Manchester and supply goods to Boston.',
 'Granite Tooling, L.L.C. owns and operates our manufacturing facility in Manchester.',
 'We operate a manufacturing facility where we use simulations in training.',
 'We own, manage and operate our manufacturing facility in Manchester.',
 'We operate and own a manufacturing facility in Manchester.',
 'We own and currently operate a manufacturing facility at our Manchester headquarters.',
 'Our company owns and operates a manufacturing facility.',
 'Granite Tooling owns and runs a manufacturing facility.',
 'We own the building and operate a manufacturing facility in Manchester.',
 'We ship tools nationwide and operate a manufacturing facility in Manchester.',
 'We operate a manufacturing facility in Manchester and deliver products to Nashua.',
 'We operate a manufacturing facility in Manchester and serve customers in Concord.',
 'We operate a manufacturing facility in Manchester, New Hampshire 03101-4078.',
 'We operate a manufacturing facility in Manchester, NH 03101 and ship tools nationwide.',
 'We operate a manufacturing facility at our Manchester production location.',
 'We operate our Manchester manufacturing facility, which makes tools for simulations.',
 'We operate a manufacturing facility where we use digital simulation tools.',
 'We operate an active manufacturing facility and have moved our shipping desk.',
 'We operate a manufacturing facility in Manchester and offer service in Nashua.',
 'We <em>own</em> and <strong>operate</strong> a 20,000 sq. ft. manufacturing facility in Manchester.',
]) test('026I supported physical operation '+line,async t=>{
  const {check}=setup(t,[card()+page(line+' '+buyer)]);
  const {packet}=await check();
  assert.equal(packet.company.vertical,'manufacturer');
  assert.ok(packet.pages[0].statements.includes(buyer));
  assert.match(packet.company.description,/manufacturing facility/);
});
for(const line of [
 'Our procurement team exclusively purchases janitorial services.',
 'Our facilities director is the only party authorized to purchase janitorial services.',
 'Our facilities director exclusively controls janitorial purchasing.',
 'Our facilities team has sole responsibility for cleaning contracts.',
 'Our facilities director holds sole purchasing authority for janitorial services.',
 'Our procurement team has exclusive authority to award cleaning contracts.',
 'Our facilities director alone selects janitorial vendors.',
 'Our company retains exclusive purchasing authority for janitorial services.',
 'We have sole responsibility for janitorial purchasing.',
]) test('026I internal purchaser '+line,async t=>{
  const {check}=setup(t,[card()+page(line+' '+operation)]);
  const {packet}=await check();
  assert.ok(packet.pages[0].statements.includes(line));
});
for(const line of [
 'We own a manufacturing facility but our customers operate it.',
 'Our clients own and operate a manufacturing facility.',
 'We sell equipment to people who own and operate a manufacturing facility.',
 'We plan to own and operate a manufacturing facility.',
 'We used to own and operate a manufacturing facility.',
 'We own but do not operate a manufacturing facility.',
 'We simulate owning and operating a manufacturing facility.',
 'We own and operate a virtual manufacturing facility.',
 'We operate a manufacturing facility which exists solely inside a computer model.',
 'We operate a manufacturing facility that is entirely simulated.',
 'We own and operate a manufacturing facility in a virtual world.',
 'We previously ran a manufacturing facility.',
]) test('026I no current physical operator '+line,t=>{
  const {prepare}=setup(t,[card()+page(line+' '+buyer)]);
  assert.throws(prepare,held);
  assert.throws(()=>admission.substantiveEvidence([fact(line),fact(buyer)],business),held);
});
for(const line of [
 'Our landlord exclusively purchases janitorial services.',
 'Our landlord is the only party authorized to purchase janitorial services.',
 'We have delegated all janitorial purchasing to our landlord.',
 'We assigned sole authority over cleaning contracts to an outside firm.',
 'Our facility is now entirely virtual.',
 'Our manufacturing facility exists purely in a digital environment.',
 'We have since moved to Nashua.',
 'Our only manufacturing facility has since moved permanently to Nashua.',
 'We moved our shipping desk and relocated our factory to Bedford.',
 'We operate a manufacturing facility in Manchester that exists only in a simulation.',
 'We operate a manufacturing facility which is part of a simulation.',
 'Our landlord is solely responsible for purchasing janitorial services.',
 'Our sole purchasing authority is our landlord.',
 'Our landlord has exclusive purchasing authority for janitorial services provided by our facilities team.',
 'Our landlord chooses every cleaning vendor.',
 'Our company moved its manufacturing plant to Concord.',
 'We relocated our factory from Manchester to Bedford.',
 'Our only plant has been moved to Nashua.',
 'Our manufacturing facility exists only in a virtual simulation.',
 'Our property owner holds sole purchasing authority for janitorial services.',
 'The landlord alone controls purchasing for cleaning services.',
 'Exclusive purchasing authority for cleaning contracts rests with our landlord.',
 'Only our landlord may award janitorial contracts.',
 'Our cleaning contracts are awarded exclusively by an outside company.',
 'We operate a manufacturing facility at our Bedford headquarters.',
 'Our manufacturing facility is located at our Nashua location.',
 'We own and operate a manufacturing facility in Manchester, NH 03102.',
 'We operate a manufacturing facility in Manchester, VT 03101.',
 'We operate a manufacturing facility in Manchester and run another plant in Nashua.',
]) for(const tag of ['p','footer']) test('026I contradiction in '+tag+' '+line,async t=>{
  const {check,originals,prepare}=setup(t,[card()+copy]);
  const {packet,spec,materialize}=await check();
  const changed=originals[0].html+='<'+tag+'>'+line+'</'+tag+'>';
  packet.pages[0].snapshotSha256=spec.pages[0].snapshotSha256=hash(changed);
  assert.throws(prepare,held);
  await assert.rejects(intake.replay(packet,true),held);
  assert.throws(materialize,held);
  assert.throws(()=>admission.substantiveEvidence([fact(operation),fact(buyer),fact(line)],business),held);
  assert.deepEqual(buyerEvidence.extractFacilityBuyerStatements([{url,text:changed}],domain,identity.speaker(business)),[]);
});
test('026I compatible postal precision never reconciles conflicting extensions',t=>{
  const {prepare}=setup(t,[card(location+'-1234')+copy+page('Our manufacturing facility is in Manchester, NH 03101-2345.')]);
  assert.throws(prepare,held);
});
test('026I combined entity, operator and locality facts survive exact snapshot verification',async t=>{
  const site='61 Southwest Union Street, Suite 7-B, Building A, Manchester, NH 03101';
  const alternate='61 S.W. Union St, Bldg A, Ste 7-B, Manchester, NH 03101';
  const html=card(alternate).replace(name,name+', L.L.C.')+
    page('We own and <strong>operate</strong> a manufacturing facility in Manchester, NH 03101 and ship nationwide. '+buyer);
  const {check,prepare,originals}=setup(t,[html],site);
  const {packet,materialize}=await check();
  assert.equal(packet.pages[0].snapshotSha256,hash(html));
  originals[0].html=html.replace('7-B','7-A');
  assert.throws(prepare,held);
  await assert.rejects(intake.replay(packet,true),{code:'scout_queue_source_changed'});
  assert.throws(materialize,{code:'scout_queue_snapshot'});
});
