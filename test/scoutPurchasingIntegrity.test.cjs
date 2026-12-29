'use strict';
// Independent scope and coordination cases, scoped to a single business and street.
const assert=require('node:assert/strict');
const {test}=require('node:test');
const repo=require('node:module').createRequire(process.cwd()+'/package.json');
const admission=repo('./services/scoutQueueAdmission');
const intake=repo('./services/scoutQueueIntake');
const source=repo('./services/scoutCommercialEvidenceCollection');
const {extractFacilityBuyerStatements}=repo('./services/scoutFacilityBuyerEvidenceCompletion');
const {classifyStatement}=repo('./services/scoutQualificationPolarity');
const denial=repo('./test/helpers/denyExternalProviders.cjs');
const tenantId='10',domain='rivertools.example.org',website='https://'+domain+'/';
const name='River Tools',location='242 Oak Street, Manchester, NH 03101';
const company={name,domain,location},speaker=repo('./services/scoutIntakeIdentity').speaker(company);
const now=new Date('2027-01-04T22:00:00Z');
const operation='We operate a manufacturing facility.';
const fact=statement=>({source:'company_website',kind:'facility_operator',statement});
const held=e=>/^scout_queue_(?:insufficient_verified|intake_identity|provenance|premises|statement)$/.test(e.code);
function scenario(line,allowed) {
  test('026N '+(allowed?'purchaser ':'withhold ')+line,async t=>{
    const html='<section><h2>'+name+'</h2><address>'+location+'</address></section>'+
      '<p>'+operation+'</p><p>'+line+'</p>';
    const candidate={companyName:name,domain,website,address:location,businessStatus:'OPERATIONAL'};
    const prepare=()=>intake.prepareDiscoveredPacket({candidate,now,previousAuthority:'b'.repeat(64),
      scope:{cities:['Manchester'],segment:'managed_facilities'},
      originals:[{sourceUrl:website,html,capturedAt:now.toISOString()}]});
    const evidence=[fact(operation),fact(line)];
    const extracted=extractFacilityBuyerStatements([{url:website,text:html}],domain,speaker);
    t.after(()=>assert.equal(denial.attempts(),0));
    assert.equal(classifyStatement(line,speaker).purchaser,allowed);
    assert.equal(extracted.some(x=>classifyStatement(x.statement,speaker).purchaser),allowed);
    if(!allowed) {
      assert.throws(prepare,held);
      assert.throws(()=>admission.substantiveEvidence(evidence,company),held);
      return;
    }
    assert.equal(admission.substantiveEvidence(evidence,company).length,2);
    const packet=prepare();
    assert.ok(packet.pages[0].statements.includes(line));
    t.mock.method(source,'resolvePublicHost',async()=>({address:'192.0.2.7'}));
    t.mock.method(source,'httpsTransport',async target=>{
      assert.equal(target.href,website);
      return {status:200,body:html};
    });
    const replay=await intake.replay(packet,true);
    const row={company:name,domain,location,id:'fixture',notes:replay.notes,website_url:website};
    const claims=admission.materialize(row,{tenantId,verifiedAt:now.toISOString(),pages:replay.sources},[html]);
    assert.ok(claims.evidence.some(x=>x.statement===line));
    assert.ok(claims.records.some(x=>x.body.statement===line));
    if(/\bonly\b/i.test(line)) {
      const altered=structuredClone(packet);
      altered.pages[0].statements=altered.pages[0].statements.map(x=>x===line?'We purchase cleaning services':x);
      await assert.rejects(intake.replay(altered,true),held);
    }
    assert.ok(claims.records.every(x=>x.metadata.businessBinding===admission.businessBinding(row)));
  });
}
for(const join of [' but only for ', ', but solely for ', ' — exclusively for ', '; however, only for ',
  ' and only for ', ', solely for ', ' (only for ', ' but just for ', '. Only for ']) {
  for(const target of ['our Manchester facility','River Tools','our clients','our tenants','our customers',
    'our Dover facility','Harbor Products','other companies']) {
    scenario('We purchase cleaning services'+join+target+(join.includes('(')?')':'')+'.',
      ['our Manchester facility','River Tools'].includes(target));
  }
}
for(const line of [
  'We purchase floor cleaning machines and janitorial supplies annually.',
  'We buy equipment leases and cleaning supplies every quarter.',
  'We purchase software and scheduling services from a janitorial contractor.',
  'Our facilities team leases cleaning equipment and buys chemicals.',
  'We select and hire cleaning employees.',
  'Our procurement team renews our cleaning software contract.',
  'We purchase supplies and provide cleaning services to customers.',
  'We sell cleaning services and purchase janitorial equipment.',
  'We purchase equipment and our landlord buys janitorial services.',
  'We select and hire janitorial contractors, but only at our Dover site.',
  'We purchase janitorial services and office supplies but only for our tenants.',
  'We buy cleaning supplies and janitorial services, exclusively for our clients.',
  'We buy cleaning services from a vendor but only for our customers.',
  'We buy commercial cleaning services on behalf of Harbor Products.',
  'We sign cleaning contracts, limited to our Concord plant.',
  'We purchase cleaning services from a supplier for our other branch.',
  'We hire an independent contractor to clean our customers’ offices.',
  'We hire a licensed contractor to clean our Dover warehouse.',
  'Our landlord selects and hires janitorial vendors.',
  'Our procurement team renews cleaning contracts to provide services to our clients.',
  'Our cleaning contract is renewed by our landlord.',
  'Cleaning services are bought by our operations manager but only for our clients.',
  'We do not renew our cleaning agreements.',
  'Our facilities team will renew our janitorial contract next month.',
  'We purchase janitorial services restricted to another company.',
  'We purchase cleaning supplies from a vendor and equipment from a cleaning contractor.',
  'We purchase machinery from a supplier of janitorial services.',
  'We buy equipment, software and janitorial supplies.',
  'Our purchasing manager approves and signs equipment leasing agreements.',
  'We buy cleaning services, but only on behalf of our tenants.',
]) scenario(line,false);
for(const line of [
  'We purchase janitorial services and cleaning chemicals every quarter.',
  'We purchase cleaning equipment and commercial cleaning services monthly.',
  'We buy office supplies, software and janitorial services.',
  'We procure commercial cleaning services, equipment, and cleaning supplies.',
  'We buy supplies and cleaning services from an outside provider.',
  'Our procurement team buys cleaning supplies and contracts for janitorial services.',
  'We purchase equipment and hire a local contractor to clean our offices.',
  'We regularly procure industrial cleaning services.',
  'We purchase janitorial services twice a year.',
  'Our procurement team purchases janitorial services on a monthly basis.',
  'We buy cleaning services every week for our Manchester facility.',
  'We hire an experienced local contractor to clean our facility.',
  'We hire a licensed cleaning contractor.',
  'We hire a local contractor to clean our Manchester factory.',
  'Our procurement department selects and directly hires cleaning contractors.',
  'Our purchasing team approves and signs janitorial agreements.',
  'Our facilities manager selects, hires and manages cleaning contractors.',
  'We renew our commercial cleaning agreement every year.',
  'Our procurement team annually renews our cleaning contract.',
  'Our cleaning contract is renewed by our facilities director.',
  'Our facilities team negotiates and renews our janitorial contracts.',
  'We purchase commercial cleaning services from a supplier for our Manchester facility.',
  'We purchase cleaning services but only at our Manchester facility.',
  'We purchase cleaning services, limited to our Manchester plant.',
  'We buy cleaning supplies and janitorial services exclusively for River Tools.',
]) scenario(line,true);
test('026N v11 proof cannot certify an excerpt from the previous parser',()=>{
  const id='legacy';
  const old=repo('./services/scoutBoundedAcquisitionBudget').hash(['scout_business_evidence_v11',id,name,domain,location]);
  assert.notEqual(admission.businessBinding({id,company:name,domain,location}),old);
});
test('026N never clip a sentence into an apparently unrestricted purchase',()=>{
  const line='We purchase janitorial services from a contractor '+('in the area '.repeat(32))+'but only for our customers.';
  const facts=extractFacilityBuyerStatements([{url:website,text:'<p>'+line+'</p>'}],domain,speaker);
  assert.deepEqual(facts,[]);
});

// Restrictions may refer to the purchase from the following clause.
for(const line of [
  'We buy cleaning services, but those services are only for our customers.',
  'We purchase cleaning services. These are exclusively for our Dover facility.',
  'We buy janitorial services but the contract is restricted to our clients.',
  'We purchase cleaning services but only in Dover.',
  'We buy cleaning services, but solely to serve clients.',
  'We purchase cleaning services for this facility and our clients.',
  'We purchase janitorial services for our facility and our Dover branch.',
  'We purchase equipment from a company selling tools and cleaning services.',
  'We buy equipment from a supplier of chemicals and janitorial services.',
]) scenario(line,false);
for(const line of [
  'We buy janitorial services, but those services are only for our Manchester facility.',
  'We purchase cleaning services. These are exclusively for our Manchester facility.',
  'We buy supplies from a vendor of equipment and procure janitorial services.',
]) scenario(line,true);
