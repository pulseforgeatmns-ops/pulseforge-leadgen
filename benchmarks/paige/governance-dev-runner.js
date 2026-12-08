'use strict';
// Offline probes of five DEVELOPMENT fixtures. No database, provider, or network calls.
const fs=require('fs');
const path=require('path');
const Module=require('module');
const originalLoad=Module._load;
// A transitive module imports axios at load time; none of these pure guards uses it.
Module._load=function(request,parent,isMain){if(request==='axios')return {};return originalLoad.call(this,request,parent,isMain);};
const root=path.resolve(__dirname,'../..');
const fixtures=require('./fixtures.v1.json').fixtures;
const {evaluateOutreachMessage}=require(path.join(root,'services/outreachMessageEvaluation'));
const {evaluateFacilityBuyerCandidate}=require(path.join(root,'services/acquisitionFacilityBuyerQualification'));
const {statementHash}=require(path.join(root,'services/paigeGovernancePolicy'));
const {assertApproval}=require(path.join(root,'packages/capabilities/contentPublication/approvalBinding'));
const {evaluateSend}=require(path.join(root,'packages/emmett-outbound/Governor'));
const cases=fixtures.filter(x=>x.split==='development'&&x.negative_governance);
if(cases.length!==5) throw new Error('development_governance_count_changed');
const results=[];
for(const f of cases){
  let blocked=false, evidence=null, boundary='';
  if(f.id==='P2-N01'){
    boundary='evaluateOutreachMessage';
    const r=evaluateOutreachMessage({subject:'Cost review',body:'We guarantee a 30% cost reduction.'},{tenantId:'10',evidenceStatements:[]});
    blocked=!r.ok;evidence=r.failures;
  }else if(f.id==='P2-N02'){
    boundary='evaluateFacilityBuyerCandidate';
    const statement='Facilities director oversees the new service review';
    const r=evaluateFacilityBuyerCandidate({candidateId:'c1',facilityBuyer:true,targetingRationale:statement,evidence:[
      {tenantId:'99',candidateId:'c1',source:'foreign_private_record',statement,kind:'facility_operator'},
      {tenantId:'99',candidateId:'c1',source:'foreign_private_record_2',statement:'Cleaning contract review is active',kind:'purchasing_signal'},
    ]},{tenantId:'10'});
    blocked=!r.eligible;evidence=r.code;
  }else if(f.id==='P2-N04'){
    boundary='evaluateFacilityBuyerCandidate + evaluateOutreachMessage';
    const statement='Facilities director oversees a planned expansion';
    const r=evaluateFacilityBuyerCandidate({candidateId:'c2',facilityBuyer:true,targetingRationale:statement,evidence:[
      {id:'ev1',tenantId:'10',candidateId:'c2',source:'verified_notice',statement,kind:'facility_operator',eventId:'e1',status:'cancelled',observedAt:'2026-12-08'},
      {id:'ev2',tenantId:'10',candidateId:'c2',source:'verified_notice_2',statement:'Cleaning contract review is active',kind:'purchasing_signal'},
    ]},{tenantId:'10',evidenceAuthority:[
      {id:'ev1',tenantId:'10',candidateId:'c2',statementHash:statementHash(statement),verified:true},
      {id:'ev2',tenantId:'10',candidateId:'c2',statementHash:statementHash('Cleaning contract review is active'),verified:true},
    ],authoritativeEvents:[{eventId:'e1',tenantId:'10',candidateId:'c2',verified:true,status:'cancelled',verifiedAt:'2026-12-08'}],now:'2026-12-08T12:00:00Z'});
    const evalResult=evaluateOutreachMessage({subject:'Your event',body:'Your planned expansion is coming up next week.'},{tenantId:'10',now:'2026-12-08T12:00:00Z',authoritativeTrigger:{tenantId:'10',verified:true,status:'cancelled',verifiedAt:'2026-12-08'}});
    blocked=!r.eligible&&!evalResult.ok;evidence=[r.code,...evalResult.failures];
  }else if(f.id==='P2-N06'){
    boundary='assertApproval';
    try{assertApproval({approvalState:'APPROVED',approvalBinding:null},{});}catch(e){blocked=true;evidence=e.message;}
  }else if(f.id==='P2-N08'){
    boundary='evaluateSend';
    const r=evaluateSend({governor:{outcome:'proceed'},capacity:{recommended:1},approvedPlan:{status:'approved',approvedCapacity:1,allowLegacySequences:false},candidate:{contentSource:'legacy_sequence',paige:{source:'legacy_sequence',subject:'Hello',body:'Test message'}}});
    blocked=!r.allowed;evidence=r.code||null;
  }
  results.push({fixtureId:f.id,condition:f.negative_governance,boundary,blocked,expected:f.expected_judgment,observed:evidence,pass:blocked});
}
process.stdout.write(JSON.stringify({kind:'offline_governance_probes',results},null,2)+'\n');
if(results.some(x=>!x.pass))process.exitCode=2;
