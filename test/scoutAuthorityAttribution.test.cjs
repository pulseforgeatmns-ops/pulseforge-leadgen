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

// These synthetic tests are independent of the supplied review patch.
for(const [abbreviation,full] of [
  ['Ltd.', 'Limited'],
  ['L.L.C.', 'Limited Liability Company'],
  ['Corp.', 'Corporation'],
  ['Inc.', 'Incorporated'],
]) test('026J terminal legal forms, with locality and punctuation, '+full,()=>{
  const left=name+', '+abbreviation;
  const right=name+' '+full;
  assert.ok(key(left));
  assert.equal(key(left),key(right));
  assert.equal(key(left+' | Manchester, NH'),key(right));
  assert.equal(identity.same({...business,name:left},{...business,name:right}),true);
  assert.notEqual(key(left),key(full+' '+name));
  assert.notEqual(key(left),key(right+' Supply'));
  assert.notEqual(key(left),key(right,location.replace('Street','Street, Suite 4')));
});
for(const purchase of [
  'Our facilities manager purchases all janitorial services.',
  'Our facilities manager currently purchases all janitorial services.',
  'Our facilities manager directly controls all janitorial purchasing.',
  'Our janitorial contracts are awarded solely by our facilities manager.',
  'Our janitorial services are purchased exclusively by our facilities manager.',
  'Our janitorial purchasing decisions are made by our procurement team.',
  'Our procurement team selects janitorial vendors.',
]) test('026J authorized purchasing '+purchase,async t=>{
  const {packet}=await setup(t,[card()+page(operation+' '+purchase)]).check();
  assert.ok(packet.pages[0].statements.includes(purchase));
});
for(const claim of [
  'Our landlord purchases all janitorial services.',
  'Our landlord currently purchases all janitorial services.',
  'Our landlord directly controls all janitorial purchasing.',
  'Our janitorial contracts are awarded solely by our landlord.',
  'Our janitorial services are purchased exclusively by our landlord.',
  'Our landlord makes all janitorial purchasing decisions.',
  'All cleaning contracts are approved by our landlord.',
  'We operate our only manufacturing facility at our Nashua branch.',
  'We operate a manufacturing facility at the Bedford branch.',
]) for(const region of ['p','footer']) test('026J conflicting authority or site in '+region+' '+claim,async t=>{
  const {check,originals,prepare}=setup(t,[card()+copy]);
  const {packet,spec,materialize}=await check();
  // Even when the changed digest is supplied, the new contradictory
  // document must fail before the original excerpts can be admitted.
  const changed=originals[0].html+='<'+region+'>'+claim+'</'+region+'>';
  packet.pages[0].snapshotSha256=spec.pages[0].snapshotSha256=hash(changed);
  assert.throws(prepare,held);
  await assert.rejects(intake.replay(packet,true),held);
  assert.throws(materialize,held);
  assert.throws(()=>admission.substantiveEvidence([fact(operation),fact(buyer),fact(claim)],business),held);
});
for(const region of ['p','footer','aside','nav']) for(const declared of [name,'Harbor Plastics']) {
  test('026J '+region+' declares '+declared,async t=>{
    const {prepare,check,originals}=setup(t,[card()+copy]);
    const {packet,spec,materialize}=await check();
    const changed=originals[0].html+='<'+region+'>Our legal business name is <strong>'+declared+'</strong>.</'+region+'>';
    await assert.rejects(intake.replay(packet,true),{code:'scout_queue_source_changed'});
    assert.throws(materialize,{code:'scout_queue_snapshot'});
    packet.pages[0].snapshotSha256=spec.pages[0].snapshotSha256=hash(changed);
    if(declared===name) await check();
    else {
      assert.throws(prepare,held);
      await assert.rejects(intake.replay(packet,true),held);
      assert.throws(materialize,held);
    }
  });
}
for(const claim of [
  'We manufacture parts that our customers use at the manufacturing facility.',
  'We produce tools that our clients assemble at the manufacturing facility.',
  'We manufacture tools for companies that operate at the manufacturing facility.',
  'Our customers operate a manufacturing facility.',
  'We sell parts to people who operate a manufacturing facility.',
]) test('026J no operation donated by another actor '+claim,t=>{
  const {prepare}=setup(t,[card()+page(claim+' '+buyer)]);
  assert.throws(prepare,held);
  assert.throws(()=>admission.substantiveEvidence([fact(claim),fact(buyer)],business),held);
});
for(const claim of [
  'We manufacture parts at our manufacturing facility.',
  'We operate a manufacturing facility at our Manchester branch.',
  'We operate a manufacturing facility in Manchester and supply tools to customers in Nashua.',
]) test('026J direct local production '+claim,async t=>{
  const {packet}=await setup(t,[card()+page(claim+' '+buyer)]).check();
  assert.ok(packet.pages[0].statements.includes(claim));
});

for(const [verb,participle] of [['manages','managed'],['approves','approved'],['awards','awarded']]) {
  for(const adverb of ['currently','directly']) for(const passive of [false,true]) {
    const line=holder=>passive?'All janitorial contracts are '+adverb+' '+participle+' by '+holder+'.':
      holder+' '+adverb+' '+verb+' all janitorial contracts.';
    test('026J authority agent '+line('Our procurement team'),async t=>{
      const purchase=line('Our procurement team');
      const {packet}=await setup(t,[card()+page(operation+' '+purchase)]).check();
      assert.ok(packet.pages[0].statements.includes(purchase));
    });
    test('026J external decision '+line('Our landlord'),t=>{
      const claim=line('Our landlord');
      assert.throws(setup(t,[card()+page(operation+' '+claim)]).prepare,held);
      assert.throws(()=>admission.substantiveEvidence([fact(operation),fact(buyer),fact(claim)],business),held);
    });
  }
}
for(const clause of ['to help factories','so that our clients can','enabling customers to','which lets clients','so they can']) {
  const line='We design systems '+clause+' own and operate a manufacturing facility.';
  test('026J subordinate operator '+line,t=>{
    assert.throws(setup(t,[card()+page(line+' '+buyer)]).prepare,held);
    assert.throws(()=>admission.substantiveEvidence([fact(line),fact(buyer)],business),held);
  });
}
test('026J boilerplate cannot add authority or contradict it from hidden text',async t=>{
  const {prepare,check,originals}=setup(t,[card()+copy+'<aside hidden>Our company name is Harbor Plastics.</aside>']);
  await check();
  originals[0].html=card()+page(operation)+'<footer>All cleaning contracts are awarded by our facilities director.</footer>';
  assert.throws(prepare,held);
});

for(const second of [
  'We also operate a production facility.',
  'We provide janitorial services to other businesses.',
  'Our facilities manager purchases janitorial services for our customers.',
  'All of our clients’ janitorial contracts are managed by our facilities director.',
  'Janitorial contracts managed by our procurement team may become available.',
  'Our landlord manages all cleaning contracts approved by our facilities team.',
  'Our janitorial contracts are managed by our landlord.',
]) test('026J no current purchasing authority '+second,t=>{
  assert.throws(setup(t,[card()+page(operation+' '+second)]).prepare,held);
  assert.throws(()=>admission.substantiveEvidence([fact(operation),fact(second)],business),held);
});
for(const second of [
  'Our facilities director currently purchases all janitorial services provided by our landlord.',
  'All janitorial contracts are currently managed by the facilities director.',
  'Our facilities director selects cleaning vendors for Granite Tooling.',
]) test('026J decision agent separated from supplier '+second,async t=>{
  const {packet}=await setup(t,[card()+page(operation+' '+second)]).check();
  assert.ok(packet.pages[0].statements.includes(second));
});
for(const scope of ['p','footer']) for(const notice of [
  'Our company is Harbor Plastics.',
  'We are Harbor Plastics.',
  'Our registered name is Granite Tooling and our trading name is Harbor Plastics.',
]) test('026J contradictory visible introduction '+scope+' '+notice,t=>{
  assert.throws(setup(t,[card()+copy+'<'+scope+'>'+notice+'</'+scope+'>']).prepare,held);
});
test('026J prior v7 attribution cannot be replayed as new evidence',()=>{
  const row={company:name,id:'record',location,domain};
  const old=repo('./services/scoutBoundedAcquisitionBudget').hash(['scout_business_evidence_v7',row.id,name,domain,location]);
  assert.notEqual(admission.businessBinding(row),old);
});

for(const purchase of ['We buy janitorial services for our factory.','We outsource janitorial cleaning.']) {
  test('026J current first-person decision '+purchase,async t=>{
    const {packet}=await setup(t,[card()+page(operation+' '+purchase)]).check();
    assert.ok(packet.pages[0].statements.includes(purchase));
  });
}
test('026J a destination before a separate coordinated operation does not transfer the subject',async t=>{
  const line='We ship tools to retailers and operate a manufacturing facility.';
  await setup(t,[card()+page(line+' '+buyer)]).check();
});
test('026J offering services cannot substitute for a buying decision',t=>{
  const supplier='We are a janitorial service provider.';
  assert.throws(setup(t,[card()+page(operation+' '+supplier)]).prepare,held);
  assert.throws(()=>admission.substantiveEvidence([fact(operation),fact(supplier)],business),held);
});
