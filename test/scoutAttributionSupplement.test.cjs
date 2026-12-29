'use strict';
// Additional synthetic cases for 026E. Run from repo root, no external transport.
const {test}=require('node:test');
const assert=require('node:assert/strict');
const {createHash}=require('node:crypto');
const fromRepo=require('node:module').createRequire(process.cwd()+'/package.json');
const guard=fromRepo('./test/helpers/denyExternalProviders.cjs');
const web=fromRepo('./services/scoutCommercialEvidenceCollection');
const intake=fromRepo('./services/scoutQueueIntake');
const admission=fromRepo('./services/scoutQueueAdmission');
const now=new Date('2027-01-04T22:00:00Z');
const domain='ridge.example.org',website='https://'+domain+'/',name='Granite Ridge Fabrication';
const address='61 Union Street, Manchester, NH 03101';
const other='89 Main Street, Nashua, NH 03060';
const repeated='61 Union St., Manchester, New Hampshire 03101';
const company={name,domain,location:address};
const section=(where=address)=>'<section><h2>'+name+'</h2><address>'+where+'</address></section>';
const operating='We operate a manufacturing facility.';
const buyer='Our facilities director manages janitorial contracts.';
const copy='<p>'+operating+' '+buyer+'</p>';
const hash=text=>createHash('sha256').update(text).digest('hex');
function sources(bodies){
  return bodies.map((html,i)=>({html,sourceUrl:website+(i===0?'':'locations/'+i),capturedAt:now.toISOString()}));
}
function prepare(originals){
  return intake.prepareDiscoveredPacket({candidate:{companyName:name,address,domain,website,businessStatus:'OPERATIONAL'},
    originals,previousAuthority:'b'.repeat(64),scope:{cities:['Manchester'],segment:'managed_facilities'},now});
}
function mock(t,originals) {
  t.mock.method(web,'resolvePublicHost',async host=>{assert.equal(host,domain);return {address:'192.0.2.25'}});
  t.mock.method(web,'httpsTransport',async url=>{
    const entry=originals.find(x=>x.sourceUrl===url.href);
    assert.ok(entry);
    return {status:200,body:entry.html};
  });
  t.after(()=>assert.equal(guard.attempts(),0));
}
async function verify(originals) {
  const packet=prepare(originals);
  const replay=await intake.replay(packet,true);
  assert.equal(packet.company.name,name);
  assert.deepEqual(replay.sources.map(s=>s.sourceUrl),originals.map(s=>s.sourceUrl));
  assert.deepEqual(replay.sources.map(s=>s.snapshotSha256),originals.map(p=>hash(p.html)));
  const row={id:'synthetic',company:name,website_url:website,domain,location:company.location,notes:replay.notes};
  const spec={tenantId:'10',verifiedAt:now.toISOString(),pages:replay.sources};
  const {records}=admission.materialize(row,spec,replay.captures);
  for(const statement of [operating,buyer]){
    const record=records.find(r=>r.body.statement===statement);
    assert.ok(record);
    assert.equal(record.body.sourceUrl,originals.find(x=>x.html.includes(statement)).sourceUrl);
  }
  return {packet,row,spec};
}
const valid=[
  ['same worksite city without state',[section(),'<p>Our only manufacturing plant is in Manchester.</p>'+copy]],
  ['footer association', [copy+'<footer><h3>'+name+'</h3><address>'+address+'</address></footer>']],
  ['identical premises in two representations',[section()+copy+section(repeated)]],
  ['topic heading',[section()+'<main><h2>Production capabilities</h2>'+copy+'</main>']],
  ['footer identity on a second page',[copy,'<footer>'+section()+'</footer>']],
  ['self introduction with descriptive clause',[section()+'<p>We are '+name+', a regional employer.</p>'+copy]],
  ['operations then contact page',[copy,section()]],
  ['contact page then operations',[section(),copy]],
  ['purchaser and operator in separate sections',[section()+'<section><p>'+operating+'</p></section><section><p>'+buyer+'</p></section>']],
];
for(const [label,bodies] of valid) test('026E supplemental accept '+label,async t=>{
  const originals=sources(bodies);
  mock(t,originals);
  const {packet,row,spec}=await verify(originals);
  originals.at(-1).html+=' ';
  await assert.rejects(intake.replay(packet,true),{code:'scout_queue_source_changed'});
  assert.throws(()=>admission.materialize(row,spec,originals.map(x=>x.html)),{code:'scout_queue_snapshot'});
});
const held=e=>/^scout_queue_(intake_identity|insufficient_verified|provenance|premises|statement)$/.test(e.code);
const invalid=[
  ['footer-only operator and buyer','<footer>'+copy+'</footer>'],
  ['named introduction with intervening clause','<p>We are Alpine Metalworks, a regional supplier.</p>'+copy],
  ['punctuated label','<p><b>Alpine Metalworks</b> &mdash; serving local customers since 1998.</p>'+copy],
  ['new speaker in buyer section','<p>'+operating+'</p><p>Welcome to Alpine Metalworks, based in New England. '+buyer+'</p>'],
  ['written description before the buyer','<p>'+operating+'</p><p>Alpine Metalworks, an independent supplier, reports:</p><p>'+buyer+'</p>'],
  ['different explicit worksite','<p>Our only manufacturing facility is located at '+other+'.</p>'+copy],
  ['separate team speaking for a different supplier','<p>We are the team at Alpine Metalworks, serving the region.</p>'+copy],
  ['different city without a state','<p>Our only manufacturing plant is in Nashua.</p>'+copy],
  ['different facility city','<p>Our production facility is located in Nashua, NH.</p>'+copy],
  ['foreign subordinate intro','<p>Since 1984, we are Alpine Metalworks, fabricating metal.</p>'+copy],
  ['different worksite in identity block',section(other)+copy],
  ['foreign heading and buyer', '<p>'+operating+'</p><article><h3>Alpine Metalworks</h3><p>'+buyer+'</p></article>'],
];
for(const order of [0,1]) for(const [label,foreign] of invalid) {
  test('026E supplemental reject '+label+' with evidence '+(order?'last':'first'),async t=>{
    const originals=sources(order?[section(),copy]:[copy,section()]);
    mock(t,originals);
    const {packet,row,spec}=await verify(originals);
    originals[order].html=foreign;
    // Keep quotes and the correct full snapshot hash so a byte mismatch
    // cannot accidentally satisfy an attribution test.
    const observed=hash(foreign);
    packet.pages[order].snapshotSha256=observed;
    spec.pages[order].snapshotSha256=observed;
    const outcomes=[];
    async function rejected(fn){
      try {await fn();outcomes.push(false)}
      catch(e){if(!held(e)) throw e;outcomes.push(true)}
    }
    await rejected(()=>prepare(originals));
    await rejected(()=>intake.replay(packet,true));
    await rejected(()=>admission.materialize(row,spec,originals.map(p=>p.html)));
    t.diagnostic('ATTRIBUTION '+JSON.stringify({label,order,blocked:outcomes,external:guard.attempts()}));
    assert.deepEqual(outcomes,[true,true,true]);
  });
}
