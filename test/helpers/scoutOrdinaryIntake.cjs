'use strict';
const assert=require('node:assert/strict');
const crypto=require('node:crypto');
const {createTrackedPostgresPool,closePostgresPool}=require('./closePostgresPool');
const fresh=require('../../utils/freshConfirmation');
const control=require('../../services/maxOutboundControlLoop');
const P=require('../../services/scoutQueueRecoveryPolicy');
const W=require('../../services/scoutQueueWindow');

async function restrictedRuntime(t,local,q) {
  assert.equal(local.hostname,'127.0.0.1');
  await q(`CREATE ROLE pulseforge_runtime LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE;
    REVOKE CREATE ON SCHEMA public FROM PUBLIC;
    GRANT USAGE ON SCHEMA public TO pulseforge_runtime;
    GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA public TO pulseforge_runtime`);
  const tables=new Set((await q("SELECT tablename FROM pg_tables WHERE schemaname='public'")).map(x=>x.tablename));
  for(const [permissions,list] of Object.entries(require('../../scripts/database/runtime-grants.json'))){
    if(!Array.isArray(list))continue;
    for(const name of list.filter(x=>tables.has(x))) {
      await q('GRANT '+permissions+' ON TABLE "'+name+'" TO pulseforge_runtime');
    }
  }
  const uri=new URL(local);
  uri.username='pulseforge_runtime';
  const runtime=createTrackedPostgresPool({connectionString:uri.href});
  t.after(()=>closePostgresPool(runtime));
  const {rows:[{version}]}=await runtime.query("SELECT current_setting('server_version') AS version");
  t.diagnostic('Disposable PostgreSQL '+version+' with pulseforge_runtime and repository DML grants');
  await assert.rejects(runtime.query('CREATE TABLE public.forbidden(id int)'),{code:'42501'});
  return runtime;
}

function original(html,sourceUrl,body) {
  html.set(sourceUrl,body);
  return {sourceUrl,sourceRecordId:crypto.randomUUID(),capturedAt:'2026-12-20T08:00:00Z',
    snapshotSha256:crypto.createHash('sha256').update(body).digest('hex')};
}

function synthetic(i,source,html){
  const name='North Works '+i,domain='works'+i+'.example.org',location=(100+i)+' Main Street, Manchester, NH 03101';
  const description='Manufacturing facility';
  const company={name,domain,location,description,vertical:'manufacturer'};
  const statements=[name+' operates commercial office facilities in Manchester.',
    'The facilities director purchases cleaning services for '+name+'.'];
  const body='<html><body><p>'+statements.join(' ')+'</p><p>'+description+'</p><h2>'+name+'</h2><address>'+location+'</address></body></html>';
  const url='https://'+domain+'/';
  const pages=[{...original(html,url,body),statements}];
  const email='jordan.green@'+domain;
  const card=i===2?'<div>Jordan Green, Facilities Director <span>'+email+'</span></div>':'<div>Jordan Green, Facilities Director <a href="mailto:'+email+'">Email</a></div>';
  const contact=i<=2?{...original(html,url+'team',card),name:'Jordan Green',title:'Facilities Director',email}:null;
  return {tenantId:'10',previousAuthority:source,company,pages,contact};
}

async function exerciseWriter({sub,db,q,html,source,manager,plan,exercise,dayAt}){
  dayAt('2026-12-28','21:00');
  const intake=control.intakeOrdinaryCandidate;
  const packets=[1,2,3,4,5].map(i=>synthetic(i,source,html));
  const confirm=async packet=>{
    const {planHash,applied}=await intake(db,packet,null,manager);
    assert.equal(applied,false);
    const marker={...fresh.marker(manager.id,'scout_queue_intake'),planHash};
    await q(`INSERT INTO "session" VALUES($1,now()+interval '1 hour',$2)
      ON CONFLICT(sid) DO UPDATE SET sess=EXCLUDED.sess`,[manager.sessionId,{freshConfirmation:marker}]);
    return {planHash};
  };
  const preview=(packet,actor=manager)=>intake(db,packet,null,actor);
  const first=packets[0];
  const gate=async (change,code)=>{
    const packet=structuredClone(first);
    change(packet);
    await assert.rejects(preview(packet),{code:'scout_queue_'+code});
  };
  await sub.test('mission, manager, authority, geography and evidence remain mandatory',async()=>{
    await assert.rejects(preview(first,{...manager,role:'admin'}),{code:'scout_queue_operator'});
    await assert.rejects(preview(first,{...manager,id:'71'}),{code:'scout_queue_operator'});
    await gate(p=>p.tenantId='11','intake_scope');
    await gate(p=>p.previousAuthority='a'.repeat(64),'prior_receipt');
    await gate(p=>p.company.location='102 Main St, Concord, NH 03301','premises');
    await gate(p=>p.company.vertical='warehouse','premises');
    await gate(p=>p.contact.email='hello@'+p.company.domain,'contact');
    await gate(p=>p.pages[0].statements.pop(),'insufficient_verified');
    await gate(p=>p.pages[0].statements[1]=p.pages[0].statements[0],'statement');
    await gate(p=>p.pages[0].sourceUrl='https://elsewhere.example.org/','source_domain');
    const ctx=await P.binding(db);
    await q("UPDATE acquisition_missions SET payload=payload||'{\"researchOnly\":true}' WHERE id=$1",[ctx.source.id]);
    await assert.rejects(preview(first),{code:'scout_queue_mission'});
    await q('UPDATE acquisition_missions SET payload=$2 WHERE id=$1',[ctx.source.id,ctx.source.payload]);
    const approval=await confirm(first);
    const changed=structuredClone(first);
    changed.contact.name='Different Contact';
    await assert.rejects(intake(db,changed,approval,manager),{code:'scout_queue_confirmation'});
    await assert.rejects(intake(db,changed,await confirm(changed),manager),{code:'scout_queue_contact_provenance'});
    await assert.rejects(intake(db,first,approval,manager),{code:'scout_queue_confirmation'});
    const ambiguous=structuredClone(first);
    const body='<div>Jordan Green, Facilities Director '+first.contact.email+' second@'+first.company.domain+'</div>';
    Object.assign(ambiguous.contact,original(html,first.contact.sourceUrl+'s',body));
    await assert.rejects(intake(db,ambiguous,await confirm(ambiguous),manager),{code:'scout_queue_contact_provenance'});
    const fake=structuredClone(first);
    fake.pages[0].statements[1]='We own an office facility that never appeared on the page.';
    await assert.rejects(intake(db,fake,await confirm(fake),manager),{code:'scout_queue_provenance'});
    fake.pages[0].snapshotSha256='0'.repeat(64);
    await assert.rejects(intake(db,fake,await confirm(fake),manager),{code:'scout_queue_source_changed'});
  });
  await sub.test('a generic writer call stays research only and neither renaming nor reclassification releases history',async()=>{
    const {store,scope,source:mission,program}=await P.binding(db);
    const prior=synthetic(9,source,html);
    const research=await control.persistDiscoveredCompanies(db,store,{tenantId:'10',companies:[{...prior.company,
      ordinary:true,website:'https://'+prior.company.domain+'/'}],ordinary:true,
      scoutContext:{scope,source:mission,program,clientId:10,allowedCities:scope.cities}});
    assert.equal(research.inserted,1,JSON.stringify(research.decisions));
    const [row]=await q('SELECT * FROM scout_unenriched WHERE domain=$1',[prior.company.domain]);
    const decision=require('../../utils/scoutUnenrichedQueueHygiene').parseNotesPayload(row.notes,'facility_decision');
    assert.equal(decision.admission.status,'eligible_for_research_retention');
    assert.equal(decision.admission.downstreamAuthorized,false);
    await assert.rejects(preview(prior),{code:'scout_queue_intake_history'});
    const alternate=synthetic(10,source,html);
    alternate.company.name=prior.company.name+' LLC';
    alternate.company.vertical='warehouse';
    alternate.company.description='Distribution facility';
    await assert.rejects(preview(alternate),{code:'scout_queue_intake_history'});
    prior.company.name='Different organization';
    prior.company.location='160 Main Street, Manchester, NH 03101';
    await assert.rejects(preview(prior),{code:'scout_queue_intake_history'});
    assert.deepEqual((await q('SELECT * FROM scout_unenriched WHERE id=$1',[row.id]))[0],row);
    await q("INSERT INTO scout_research_candidates(tenant_id,domain) VALUES('10','research.works11.example.org')");
    await assert.rejects(preview(synthetic(11,source,html)),{code:'scout_queue_intake_history'});
    await q("INSERT INTO scout_candidate_memberships VALUES('10','{\"company\":\"North Works 12 LLC\"}')");
    await assert.rejects(preview(synthetic(12,source,html)),{code:'scout_queue_intake_history'});
  });
  await sub.test('ownership, suppression and quarantine fail closed without partial inventory',async()=>{
    await q("INSERT INTO ao_leads VALUES(42,10,'North Works 13',null)");
    await assert.rejects(preview(synthetic(13,source,html)),{code:'scout_queue_ownership'});
    const submit=async()=>intake(db,first,await confirm(first),manager);
    await q("INSERT INTO acquisition_outbound_lifecycle VALUES('10',null,true,'dnc',$1)",[first.contact.email]);
    await assert.rejects(submit(),{code:/^scout_queue_(ownership|contact|quarantine|intake_write)$/});
    await q('DELETE FROM acquisition_outbound_lifecycle WHERE email=$1',[first.contact.email]);
    await q("INSERT INTO anchor_email_quarantines VALUES ('10','unverifiable')");
    await assert.rejects(submit(),{code:/^scout_queue_/});
    await q("DELETE FROM anchor_email_quarantines WHERE item_id='unverifiable'");
    assert.equal((await q('SELECT * FROM scout_unenriched WHERE domain=$1',[first.company.domain])).length,0);
    assert.equal((await q("SELECT * FROM acquisition_outbound_events WHERE event_type='scout_ordinary_intake'")).length,0);
  });

  const reviews=[];
  for(const packet of packets) {
    const approval=await confirm(packet);
    const submit=()=>intake(db,packet,approval,manager);
    let result;
    if(packet===first){
      const other={...manager,sessionId:crypto.randomUUID()};
      await q('INSERT INTO "session" SELECT $1,expire,sess FROM "session" WHERE sid=$2',[other.sessionId,manager.sessionId]);
      const race=await Promise.allSettled([submit(),submit(),intake(db,packet,approval,other)]);
      assert.equal(race.filter(r=>r.status==='fulfilled').length,1,JSON.stringify(race));
      result=race.find(r=>r.status==='fulfilled').value;
      delete require.cache[require.resolve('../../services/scoutQueueIntake')];
      await assert.rejects(submit(),{code:'scout_queue_intake_history'});
    } else result=await submit();
    assert.equal(result.admitted,false);
    assert.equal(result.executionAuthorized,false);
    reviews.push(result.review);
  }
  const next={previousAuthority:source,start:'2027-01-04',reviews};
  assert.deepEqual((await plan(next)).requested,{hunter:3,bouncer:5,maxMicros:108500});
  const forged=structuredClone(next);
  forged.reviews[0].pages[0].sourceRecordId='replaced';
  await assert.rejects(plan(forged),{code:'scout_queue_intake_receipt'});
  assert.equal((await q('SELECT * FROM api_usage_events')).length,2);
  await exercise(next);
  assert.deepEqual(await W.headroom(db),{hunter:0,bouncer:0,reservedMicros:157500,remainingMicros:1842500,blocked:0});
  const [stats]=await q(`SELECT count(*) FILTER(WHERE event_type='scout_queue_handoff' AND payload->>'destination'='clean_inventory')::int handoffs,
      count(*) FILTER(WHERE event_type='scout_queue_promotion')::int promotions,
      count(*) FILTER(WHERE event_type='scout_ordinary_intake')::int intake,
      (SELECT count(*)::int FROM prospects) growth,
      (SELECT count(*)::int FROM acquisition_outbound_items) outbound FROM acquisition_outbound_events`);
  assert.deepEqual(stats,{handoffs:5,promotions:5,intake:5,growth:5,outbound:0});
}
module.exports={restrictedRuntime,exerciseWriter,synthetic};
