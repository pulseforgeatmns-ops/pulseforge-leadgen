'use strict';
// Independent synthetic captures, scoped to a single business and street.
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
  test('026M '+(allowed?'purchaser ':'withhold ')+line,async t=>{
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
    assert.ok(claims.records.every(x=>x.metadata.businessBinding===admission.businessBinding(row)));
  });
}
for(const item of ['cleaning solvents','janitorial paper goods','cleaning supplies','cleaning products',
  'floor cleaning machines','cleaning equipment','janitorial tools','janitorial supplies and chemicals',
  'cleaning software','cleaning service scheduling software','cleaning service brochures']) {
  scenario('Our procurement team currently purchases '+item+'.',false);
  scenario('All '+item+' are purchased by our facilities director.',false);
  scenario('We sign contracts for '+item+'.',false);
}
for(const item of ['office furniture','freight','computer','catering','insurance','cleaning supply','cleaning equipment']) {
  scenario('Our facilities director chooses '+item+' vendors.',false);
  scenario('Our facilities department oversees '+item+' contracts.',false);
  scenario('Our procurement director is responsible for selecting '+item+' vendors.',false);
}
for(const verb of ['provide','supply','deliver','perform','sell']) {
  scenario('We have a service agreement to '+verb+' commercial cleaning services.',false);
  scenario('Our facilities manager signs contracts to '+verb+' janitorial services to customers.',false);
  scenario('Contracts to '+verb+' cleaning services are signed by our facilities team.',false);
}
for(const line of [
  'We have a contract with customers to clean their facilities.',
  'We offer janitorial contracts to our customers.',
  'We hire a janitorial contractor on behalf of other companies.',
  'We sign janitorial agreements for Valley Fabrics.',
  'We hire cleaning contractors for our Dover branch.',
  'Our facilities team signs Valley Fabrics’ cleaning contracts.',
  'We purchase cleaning services for our clients.',
  'Our landlord hires our cleaning contractor.',
  'We are responsible for cleaning our offices.',
  'Our facilities manager hires cleaning employees.',
  'Our facilities director signs vendor agreements.',
  'Our facilities director manages all contracts.',
  'Our facilities team is responsible for selecting vendors.',
  'We purchase office furniture from a cleaning company.',
  'We do not hire commercial cleaning contractors.',
  'Our procurement team plans to sign cleaning contracts.',
  'We sign janitorial contracts to service our clients.',
  'Our facilities director has sole authority over janitorial equipment.',
  'Our facilities director controls purchasing of cleaning products.',
  'Cleaning service contracts are signed by our clients.',
]) scenario(line,false);
for(const service of ['janitorial','cleaning','commercial cleaning']) {
  for(const line of [
    'Our procurement director is responsible for selecting '+service+' vendors.',
    'Our facilities team is in charge of hiring '+service+' contractors.',
    'Our facilities manager directly signs '+service+' contracts.',
    'We sign agreements for '+service+' services.',
    'We currently hire a '+service+' contractor.',
    'Our '+service+' contractor is hired by our facilities department.',
    'All '+service+' contracts are signed by our procurement team.',
    'We outsource our '+service+' services to an outside company.',
    'Our '+service+' services are outsourced by our facilities manager.',
    'We contract with an independent vendor for '+service+' services.',
    'We buy '+service+' services from an outside provider.',
    'Our purchasing manager selects '+service+' vendors for River Tools.',
    'Our facilities department is responsible for procuring '+service+' services.',
    'We retain exclusive purchasing authority for '+service+' services.',
    'Our facilities manager chooses a vendor for '+service+' services.',
    'We purchase '+service+' services supplied by our landlord.',
  ]) scenario(line,true);
}
for(const line of [
  'We hire an outside contractor to clean our facility.',
  'Our facilities director selects a contractor for janitorial services.',
  'Our facilities team signs contracts with an outside cleaning contractor.',
  'Our procurement team is authorized to hire cleaning contractors.',
  'We are responsible for managing our cleaning contracts.',
  'Our operations manager signs River Tools’ janitorial agreements.',
  'Our procurement team is responsible for choosing cleaning vendors for our Manchester branch.',
]) scenario(line,true);
test('026M previous buyer proof cannot satisfy a new admission',()=>{
  const id='sample';
  const old=repo('./services/scoutBoundedAcquisitionBudget').hash(['scout_business_evidence_v10',id,name,domain,location]);
  assert.notEqual(admission.businessBinding({id,company:name,domain,location}),old);
});
