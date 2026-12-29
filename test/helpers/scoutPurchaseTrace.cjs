'use strict';
// Supplemental synthetic read-only baseline traces. Independent review inputs are separate.
const load = require('node:module').createRequire(process.cwd()+'/package.json');
const guard=load('./test/helpers/denyExternalProviders.cjs');
const H=load('./utils/scoutUnenrichedQueueHygiene');
const Q=load('./services/acquisitionFacilityBuyerQualification');
const P=load('./services/scoutQueueRecoveryPolicy');
const I=load('./services/scoutIntakeIdentity');
const A=load('./services/scoutQueueAdmission');
const intake=load('./services/scoutQueueIntake');
const {classifyStatement,sentences}=load('./services/scoutQualificationPolarity');
const source=load('./services/scoutCommercialEvidenceCollection');
const {evaluateTargetingRationale,facilityBuyerRationaleFromRecord}=load('./utils/targetingRationaleGate');
const topic='We procure janitorial services.';
const lines=[
 [true,topic+' They are provided solely to our Nashua facility.'],
 [true,topic+' We buy them for our current site only.'],
 [true,topic+' They are for our facility only.'],
 [true,topic+' We use them only at this site.'],
 [true,topic+' We provide them exclusively to our own premises.'],
 [false,topic+' They are provided exclusively to an unnamed location.'],
 [false,topic+' We buy them only for a third party.'],
 [false,topic+' We procure those services for resale.'],
 [false,topic+' These purchases are for our Dover plant alone.'],
 [false,topic+' We only purchase them for our clients.'],
 [false,topic+' They are provided to our clients and our staff.'],
 [false,topic+' We do not buy them for this location.'],
 [false,'We pay our supplier for cleaning products every Monday.'],
 [false,'We pay a cleaning contractor to clean our clients’ offices on weekdays.'],
 [false,'We are paid to clean our customers’ offices.'],
 [false,'Our landlord pays a cleaning contractor to clean our offices.'],
 [false,'We hire contractors to install cleaning equipment on Fridays.'],
 [false,'We buy janitorial software monthly.'],
 [true,'We pay an external cleaning contractor to clean this plant every Friday.'],
 [true,'We pay a janitorial company to clean our own offices on weekdays.'],
 [true,'Our facilities manager pays a contractor to clean our warehouse.'],
 [true,'We purchase cleaning services three times weekly.'],
 [true,'We procure commercial cleaning services at least twice per month.'],
 [true,'We buy janitorial services each Saturday.'],
 [true,'We procure cleaning services every Monday and Wednesday.'],
 [true,'We purchase cleaning services on Mondays and Fridays.'],
 [true,topic],
 [false,topic+' They are provided exclusively to our customers.'],
 [false,topic+' We provide them exclusively to our clients.'],
 [false,topic+' We purchase them solely for our Dover branch.'],
 [false,topic+' We purchase these services only for our customers.'],
 [false,topic+' We use them only at our other site.'],
 [false,topic+' Those services benefit our clients.'],
 [true,topic+' We purchase them solely for this facility.'],
 [true,topic+' These purchases benefit our own premises.'],
 [true,'We purchase cleaning services twice weekly.'],
 [true,'We procure janitorial services at least once a week.'],
 [true,'We outsource cleaning services every Tuesday.'],
 [true,'We purchase commercial cleaning services on Fridays.'],
 [true,'We purchase commercial cleaning services on weekdays.'],
 [true,'We purchase commercial cleaning services Monday through Friday.'],
 [true,'We pay a contractor to clean our offices.'],
 [true,'We hire an independent cleaning company to clean our offices.'],
 [true,'We hire a commercial cleaning firm to clean our Nashua plant.'],
 [false,'We hire an independent cleaning company to clean our customers’ offices.'],
 [false,'We pay a contractor to clean our other facility.'],
 [false,'Our landlord buys janitorial services for our offices.'],
 [false,'We purchase janitorial equipment twice weekly.'],
 [false,'We purchase commercial cleaning supplies for resale.'],
 [false,'We never pay contractors to clean our offices.'],
 [false,'We provide cleaning services to clients every Wednesday.']
];
const company={name:'Granite Fabrication',domain:'granite-fab.example.org',location:'200 Elm Street, Nashua, NH 03060'};
const {name,domain,location}=company, website='https://'+domain+'/',own=I.speaker(company);
const now=new Date('2027-01-04T22:00:00Z'),capturedAt=now.toISOString();
const scope={cities:['Nashua'],segment:'managed_facilities'};
const ctx={cfg:{},source:{payload:{structuredMission:{market:{segment:scope.segment},geography:{cities:scope.cities}}}}};
for(const [goal,line] of lines.slice()) {
  if(line.startsWith(topic+' ')) lines.push([goal,line,true]);
}
const observations=[];
(async()=>{
 for (const [expected,line,separate=false] of lines){
   const content=separate?line.replace('. ','.</p><p>'):line;
   const html='<h2>'+name+'</h2><address>'+location+'</address><p>We operate a manufacturing facility.</p><p>'+content+'</p>';
   const seen={expected,line,separate,sentences:sentences(line),scoped:classifyStatement(line,own),unscoped:classifyStatement(line)};
   observations.push(seen);
   seen.quotes=I.statements(I.qualificationPage(html,company),website,domain).facts.map(x=>x.statement);
   source.resolvePublicHost=async()=>({address:'192.0.2.25'});
   source.httpsTransport=async target=>{
     if(target.href!==website) throw Error('Unexpected destination');
     return {status:200,body:html};
   };
   let stage='prepare';
   try{
     const packet=intake.prepareDiscoveredPacket({candidate:{companyName:name,address:location,domain,website,businessStatus:'OPERATIONAL'},previousAuthority:'9'.repeat(64),now,scope,originals:[{sourceUrl:website,html,capturedAt}]});
     seen.packet=packet.pages[0].statements;
     stage='replay';
     const replay=await intake.replay(packet,true);
     const row={id:'probe',client_id:10,source:'max_buffer_replenishment',company:name,location,website_url:website,domain,notes:replay.notes,vertical:packet.company.vertical};
     const evidence=H.extractQualificationEvidenceFromNotes(row.notes);
     const normalized=Q.normalizedEvidenceRows({evidence});
     const {rationale}=facilityBuyerRationaleFromRecord({evidence});
     const decision=Q.evaluateFacilityBuyerCandidate({name,location,vertical:row.vertical,evidence,rationale,targetingAlignment:{facilityBuyer:true}});
     Object.assign(seen,{notes:evidence.map(x=>x.statement),normalized:normalized.map(x=>x.statement),
       rawEnough:Q.hasSubstantiveBuyerEvidence(evidence),normalizedEnough:Q.hasSubstantiveBuyerEvidence(normalized),
       withSite:Q.hasSubstantiveBuyerEvidence(normalized,{own,requireCurrentOperation:true,requirePurchaser:true}),
       deferred:H.deferPaidVerificationBeforeBouncer(row),decision:decision.disposition,rationale:evaluateTargetingRationale(decision,company).code});
     stage='materialization';
     A.materialize(row,{tenantId:'10',verifiedAt:capturedAt,pages:replay.sources},[html]);
     stage='preliminary';
     P.preliminary(row,ctx);
     seen.reachedPreliminary=true;
     try {
       A.substantiveEvidence(evidence,{name});
       seen.acceptedUnbound=true;
     } catch(err) {
       if(!err.code?.startsWith('scout_queue_')) throw err;
       seen.acceptedUnbound=false;
     }
     if(line.startsWith(topic+' ')){
       const changed=structuredClone(packet);
       changed.pages[0].statements=changed.pages[0].statements.map(text=>text===line?topic:text);
       try {
         await intake.replay(changed,true);
         seen.acceptedShortened=true;
       } catch(err) {
         if(!err.code?.startsWith('scout_queue_')) throw err;
         seen.acceptedShortened=false;
       }
     }
   }catch(e){
     if(!e.code?.startsWith('scout_queue_'))throw e;
     seen.stop={stage,code:e.code};
   }
 }
 if(guard.attempts())throw Error('External operation attempted');
 console.log(JSON.stringify({synthetic:true,observations,external:guard.attempts()},null,2));
})().catch(e=>{console.error(e);process.exitCode=1});
