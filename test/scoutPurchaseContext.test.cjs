'use strict';
// Raw excerpt, page capture, stored evidence, replay and materialization
// must all describe one applicable purchase, including its limitations.
const assert=require('node:assert/strict');
const test=require('node:test');
const repo=require('node:module').createRequire(process.cwd()+'/package.json');
const guard=repo('./test/helpers/denyExternalProviders.cjs');
const intake=repo('./services/scoutQueueIntake');
const admission=repo('./services/scoutQueueAdmission');
const source=repo('./services/scoutCommercialEvidenceCollection');
const {speaker}=repo('./services/scoutIntakeIdentity');
const {classifyStatement}=repo('./services/scoutQualificationPolarity');
const {extractFacilityBuyerStatements}=repo('./services/scoutFacilityBuyerEvidenceCompletion');
const company={name:'Copper Mill',domain:'copper-mill.example.org',location:'58 Lake Road, Nashua, NH 03060'};
const {name,domain,location}=company,own=speaker(company);
const website='https://'+domain+'/',now=new Date('2027-01-04T22:00:00Z');
const operation='We operate a manufacturing facility.';
const evidence=statement=>({source:'company_website',kind:'facility_operator',statement});
const held=err=>/^scout_queue_(?:insufficient_verified|intake_identity|provenance|premises|statement|snapshot)$/.test(err.code);
function check(line,buyer,blocks=false) {
  test('026O '+(buyer?'accept ':'hold ')+line+(blocks?' [separate paragraphs]':''),async t=>{
    const content=blocks?line.replace('. ','.</p><p>'):line;
    const html='<h2>'+name+'</h2><address>'+location+'</address><p>'+operation+'</p><p>'+content+'</p>';
    const prepare=()=>intake.prepareDiscoveredPacket({
      candidate:{companyName:name,address:location,domain,website,businessStatus:'OPERATIONAL'},
      previousAuthority:'9'.repeat(64),now,scope:{cities:['Nashua'],segment:'managed_facilities'},
      originals:[{sourceUrl:website,html,capturedAt:now.toISOString()}],
    });
    t.after(()=>assert.equal(guard.attempts(),0));
    assert.equal(classifyStatement(line,own).purchaser,buyer);
    const facts=extractFacilityBuyerStatements([{url:website,text:html}],domain,own);
    const purchases=facts.filter(x=>classifyStatement(x.statement,own).purchaser);
    assert.deepEqual(purchases.map(x=>x.statement),buyer?[line]:[]);
    const stored=()=>admission.substantiveEvidence([evidence(operation),evidence(line)],company);
    if(!buyer) {
      assert.throws(prepare,held);
      assert.throws(stored,held);
      return;
    }
    assert.equal(stored().length,2);
    const packet=prepare();
    assert.ok(packet.pages[0].statements.includes(line));
    t.mock.method(source,'resolvePublicHost',async()=>({address:'192.0.2.23'}));
    t.mock.method(source,'httpsTransport',async target=>{
      assert.equal(target.href,website);
      return {status:200,body:html};
    });
    const replay=await intake.replay(packet,true);
    const row={company:name,domain,location,website_url:website,id:'review',notes:replay.notes};
    const review={tenantId:'10',verifiedAt:now.toISOString(),pages:replay.sources};
    const proof=admission.materialize(row,review,[html]);
    assert.ok(proof.records.some(r=>r.body.statement===line && r.metadata.businessBinding===admission.businessBinding(row)));
    assert.throws(()=>admission.materialize(row,review,[html+' ']),held);
    const altered=structuredClone(packet);
    const prefix=line.split(/\. |; |, but /)[0];
    if(prefix!==line) {
      altered.pages[0].statements=altered.pages[0].statements.map(x=>x===line?prefix+'.':x);
      await assert.rejects(intake.replay(altered,true),held);
    }
  });
}

for(const intro of [
  'We procure janitorial services. We do so exclusively for ',
  'We buy commercial cleaning services, but we do so only for ',
  'We purchase cleaning services. All these purchases are for ',
  'We sign janitorial agreements. All of those agreements apply only to ',
  'We hire janitorial contractors. All of our contracts are solely for ',
  'We renew our cleaning contract; this agreement is strictly for ',
  'We purchase cleaning services. Those services are for ',
  'Our operations team hires cleaning contractors. It does so only for ',
  'We sign cleaning contracts. Each of these contracts is for ',
  'We buy both janitorial services and equipment. These purchases are only for ',
]) {
  for(const target of ['our Nashua factory','Copper Mill','our clients','other businesses','our Dover site','our tenants']) {
    const allowed=['our Nashua factory','Copper Mill'].includes(target);
    check(intro+target+'.',allowed);
    if(intro.includes('. ') && ['our Nashua factory','our clients'].includes(target)) check(intro+target+'.',allowed,true);
  }
}
for(const cadence of ['every two weeks','every six months','every 18 months','every twenty-four months',
  'once every three years','twice per year','every 2 years','each quarter']) {
  check('Our purchasing department renews cleaning agreements '+cadence+'.',true);
  check('We purchase janitorial equipment '+cadence+'.',false);
  check('We procure commercial cleaning services '+cadence+' for our customers.',false);
}
for(const goods of ['floor machines','cleaning equipment','cleaning products','cleaning software']) {
  check('We procure both '+goods+' and janitorial services.',true);
  check('We procure both janitorial services and '+goods+'.',true);
  check('We procure both '+goods+' and janitorial supplies.',false);
  check('We procure both '+goods+' and janitorial services only for our clients.',false);
}
for(const line of [
  'We hire an independent commercial cleaning company to clean our warehouse.',
  'We hire a cleaning firm to clean our Nashua facility.',
  'We hire a local janitorial company.',
  'Our procurement team engages a professional cleaning contractor.',
  'We purchase both office furniture and cleaning services every 12 months.',
  'We purchase cleaning services every 12 months. We do so for our own company.',
  'We hire both janitorial contractors and maintenance specialists.',
  'We renew our janitorial agreement every other year.',
  'We sign janitorial contracts. These contracts are limited to our Nashua facility.',
]) check(line,true);
for(const line of [
  'We hire an equipment company to supply our cleaning products.',
  'We hire a cleaning company to clean our customers’ facilities.',
  'We hire a local cleaning company to clean our other branch.',
  'We hire a company that sells commercial cleaning equipment.',
  'We purchase both cleaning supplies and janitorial services scheduling software.',
  'We buy supplies from a supplier of both equipment and cleaning services.',
  'We purchase products and supply cleaning services to our tenants.',
  'Our landlord hires a cleaning company for our warehouse.',
  'We hire janitorial contractors. All of these contracts are for another company.',
  'We renew cleaning agreements every two years. We do so on behalf of our customers.',
  'We buy cleaning services. These purchases are only for an unnamed location.',
  'We buy janitorial services. We do so only for our Dover factory.',
  'We buy cleaning services. These services are for our Nashua facility. We do so only for clients.',
  'We buy cleaning services. They are for other businesses.',
  'We buy cleaning services. These services are restricted to other facilities.',
  'We procure janitorial services. These purchases benefit our tenants exclusively.',
  'We buy janitorial services. We do so to serve our clients.',
  'We purchase cleaning services. Those services are solely for an undisclosed party.',
  'We hire contractors to clean our facility. This is only for another company.',
]) check(line,false);
