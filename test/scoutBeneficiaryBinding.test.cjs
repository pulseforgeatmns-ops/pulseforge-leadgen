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
const business={name,location,domain};

// Synthetic scope controls. These test names, hosts and localities are
// intentionally independent of the supplied review fixture.
const {classifyStatement}=repo('./services/scoutQualificationPolarity');
const {extractFacilityBuyerStatements}=repo('./services/scoutFacilityBuyerEvidenceCompletion');
const own=identity.speaker(business);
for(const host of [domain+'.',domain.toUpperCase()+'.','www.'+domain+'.','https://www.'+domain+'./about']) {
  test('026K historical host spelling '+host,()=>{
    const original=Object.freeze({...business,domain:host});
    const key=discovery.premisesKey(original);
    assert.ok(key);
    assert.equal(key,discovery.premisesKey(business));
    assert.ok(identity.same(original,business));
    assert.equal(original.domain,host);
    for(const alternative of [{name:'Independent Fabrication'},{domain:'sales.'+domain},
      {domain:domain+'.invalid'},{location:location.replace('61 ','16 ')},
      {location:location.replace('Street','Street Suite 2')}]) {
      assert.notEqual(key,discovery.premisesKey({...business,...alternative}));
    }
  });
}
for(const bad of [domain+'..','.'+domain,'ridge..example.org','www.'+domain+'...']) {
  test('026K no automatic equivalence for malformed host '+bad,()=>{
    assert.ok(!identity.same({...business,domain:bad},business));
    assert.notEqual(discovery.premisesKey({...business,domain:bad}),discovery.premisesKey(business));
  });
}
for(const kind of ['branch','address','production location','warehouse','campus']) {
  for(const region of ['',', NH',', New Hampshire']) {
    // Keep a single approved category. Manufacturing + warehouse in one
    // description remains a targeting conflict even at the right branch.
    const building=kind==='warehouse'?'distribution facility':'manufacturing facility';
    const line='We operate a '+building+' at our Manchester'+region+' '+kind+'.';
    test('026K local named site '+line,async t=>{
      const {packet}=await setup(t,[card()+page(line+' '+buyer)]).check();
      assert.ok(packet.pages[0].statements.includes(line));
      assert.ok(classifyStatement(line,own).current);
      if(kind==='warehouse') {
        const ambiguous=line.replace('distribution','manufacturing');
        assert.ok(classifyStatement(ambiguous,own).current);
        assert.throws(setup(t,[card()+page(ambiguous+' '+buyer)]).prepare,{code:'scout_queue_premises'});
      }
    });
  }
}
for(const [at,description] of [
  ['New Boston','New Boston, NH'],['New Boston','New Boston, New Hampshire'],
  ['New London','New London'],['North Hampton','North Hampton, NH'],
]) test('026K structured multiword municipality '+description,()=>{
  const actor=identity.speaker({...business,location:location.replace('Manchester',at)});
  const claim=site=>'We operate a manufacturing facility at our '+site+' branch.';
  assert.equal(classifyStatement(claim(description),actor).current,true);
  assert.equal(classifyStatement(claim(at+', MA'),actor).contradiction,true);
  assert.equal(classifyStatement(claim(at+' Heights, NH'),actor).contradiction,true);
});
for(const line of [
 'Our manufacturing facility is now located in Keene.',
 'Our only factory is currently based in Concord, New Hampshire.',
 'Our facility is now at our Bedford address.',
 'Our office is now in Manchester, VT.',
 'Our manufacturing facility is now in Manchester, NH 03102.',
 'Our facility is at our Manchester, MA branch.',
 'We operate a manufacturing facility at our Manchester, Massachusetts branch.',
 'Our current operating address is in Concord.',
 'Our plant is now located at 62 Union Street, Manchester, NH 03101.',
 'Our factory is now at our Nashua, NH address.',
]) for(const tag of ['p','footer']) test('026K veto '+tag+' '+line,async t=>{
  const {prepare,originals,check}=setup(t,[card()+copy]);
  const {packet,spec,materialize}=await check();
  const changed=originals[0].html+='<'+tag+'>'+line+'</'+tag+'>';
  await assert.rejects(intake.replay(packet,true),{code:'scout_queue_source_changed'});
  assert.throws(materialize,{code:'scout_queue_snapshot'});
  packet.pages[0].snapshotSha256=spec.pages[0].snapshotSha256=hash(changed);
  assert.throws(prepare,held);
  await assert.rejects(intake.replay(packet,true),held);
  assert.throws(materialize,held);
  assert.throws(()=>admission.substantiveEvidence([fact(operation),fact(buyer),fact(line)],business),held);
});
for(const line of [
  'Our only factory is now in Manchester, New Hampshire.',
  'Our facility is currently located at our Manchester, NH address.',
  'We operate a manufacturing facility in Manchester and ship goods to customers in Concord, NH 03301.',
  'We deliver products to customers in Boston, MA 02108.',
  'Our operating address is now 61 Union Street, Manchester, NH 03101.',
]) test('026K legitimate local reference or delivery '+line,async t=>{
  await setup(t,[card()+copy+page(line)]).check();
});
const formations=[
  target=>'Our procurement team selects cleaning vendors exclusively for '+target+'.',
  target=>'All janitorial contracts for '+target+' are currently managed by our facilities manager.',
  target=>'Our facilities manager directly approves janitorial contracts for '+target+'.',
  target=>'Janitorial services are purchased by our procurement team for '+target+'.',
];
for(const form of formations) {
  for(const target of [name,name+' Ltd.','our Manchester branch','our Manchester, NH branch',
    'our Manchester, New Hampshire facility','our company']) {
    const line=form(target);
    test('026K business and premises match '+line,async t=>{
      const {packet}=await setup(t,[card()+page(operation+' '+line)]).check();
      assert.ok(packet.pages[0].statements.includes(line));
      assert.equal(classifyStatement(line,own).purchaser,true);
    });
  }
  for(const target of ['Seaside Engineering','Granite Tooling Services','our Dover branch',
    'our Manchester, ME office','our Bedford, New Hampshire facility','our clients',
    'a third party','the tenant','our other branch']) {
    const line=form(target);
    test('026K wrong or unresolved beneficiary '+line,t=>{
      assert.throws(setup(t,[card()+page(operation+' '+line)]).prepare,held);
      assert.equal(classifyStatement(line,own).purchaser,false);
      assert.throws(()=>admission.substantiveEvidence([fact(operation),fact(line)],business),held);
      assert.deepEqual(extractFacilityBuyerStatements([{url,text:page(line)}],domain,own),[]);
    });
  }
}
for(const line of [
  'Our facilities director purchases janitorial services provided by our landlord.',
  'Our facilities director selects cleaning vendors for Granite Tooling, supplied by our landlord.',
  'All janitorial services for Granite Tooling are purchased by our procurement department.',
]) test('026K supplier distinct from buyer '+line,async t=>{
  const {packet}=await setup(t,[card()+page(operation+' '+line)]).check();
  assert.ok(packet.pages[0].statements.includes(line));
});
test('026K v9 binding cannot be inferred from v8',()=>{
  const row={id:'sample',company:name,domain,location};
  const old=repo('./services/scoutBoundedAcquisitionBudget').hash(['scout_business_evidence_v8',row.id,name,domain,location]);
  assert.notEqual(admission.businessBinding(row),old);
});

for(const target of [name,'Seaside Engineering']) {
  const right=target===name;
  for(const line of [
    'Our facilities manager selects janitorial vendors on behalf of '+target+'.',
    'We manage '+target+'’s janitorial contracts.',
    target+'’s janitorial contracts are managed by our facilities manager.',
    'Janitorial services are purchased by our procurement team at '+target+'.',
    'Our procurement team manages all cleaning contracts at '+target+'.',
  ]) test('026K controlled beneficiary '+line,async t=>{
    const checked=setup(t,[card()+page(operation+' '+line)]);
    assert.equal(classifyStatement(line,own).purchaser,right);
    if(right) await checked.check();
    else assert.throws(checked.prepare,held);
  });
}
