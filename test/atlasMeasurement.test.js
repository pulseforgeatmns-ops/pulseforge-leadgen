'use strict';
const {test}=require('node:test');
const assert=require('node:assert/strict');
const fs=require('node:fs');
const M=require('../services/atlasMeasurement');
const {validate}=require('../services/atlasArtifactValidators');
const AT='2026-12-11T00:00:00.000Z', D=`sha256:${'0'.repeat(64)}`;
let seq=0;
const ref=(type='paige.article_draft')=>({tenantId:'t1',missionId:'m1',logicalId:`l${++seq}`,
  physicalId:`p${seq}`,artifactType:type,version:1,digest:D,inputRefs:[]});
const evidence=(id)=>({tenantId:'t1',missionId:'m1',evidenceId:id,claimId:id,
  sourceType:'offline_fixture',sourceUrlOrAuthorizedRef:'fixture://source',observedAt:AT,recordedAt:AT,
  classification:'observed',checkProvenance:'independently_checked',limitations:[]});
const common=()=>({tenantId:'t1',missionId:'m1',delegationId:'d1',authorizedSourceRef:'fixture://source',
  method:'supplied_offline_snapshot',observedAt:AT,recordedAt:AT,checkProvenance:'independently_checked',
  evidenceRefs:[],claimEvidenceIds:{}});
function page(){const article=ref(),claim=ref('max.external_result_claim');return {...common(),subjectRef:article,
  articleRef:article,publicationClaimRef:claim,reportedUrl:'https://site.test/a',
  intendedCanonical:'https://site.test/a',observation:{}};}
function link(){const q=ref('atlas.publication_qualification'),claim=ref('max.external_result_claim');
  return {...common(),subjectRef:q,qualificationRef:q,placementClaimRef:claim,
    claimedSourceUrl:'https://pub.test/a',intendedTargetUrl:'https://site.test/a',observation:{}};}
function add(i,key){const id=`e${++seq}`;i.evidenceRefs.push(evidence(id));i.claimEvidenceIds[key]=[id];return i;}
const P={start:'2026-12-01T00:00:00.000Z',end:AT,timezone:'UTC',sourceWindowDefinition:'calendar_days'};
const measured=(value,definitionId='sessions')=>({state:value===0?'measured_zero':'measured_nonzero',value,
  unit:'count',period:P,definitionId,sourceRefs:[evidence('metric')]});
function outcome(){const subject=ref('atlas.organic_page_verification');return {...common(),
  subjectRef:subject,measuredSubjectRef:subject,kind:'organic',canonicalPageOrTarget:'https://site.test/a',
  sourceDefinition:'fixture sessions',sourceCoverage:'complete',period:P,metrics:{}};}
function visibility(){const pageRef=ref('atlas.organic_page_verification');return {...common(),
  subjectRef:pageRef,pageRef,queryOrCluster:'guide',period:P,
  sourceDefinition:'fixture search',comparabilityKey:'site-query-device',metrics:{}};}
function learn(){const objective=ref('max.objective'),support=ref('rex.outcome_observation');
  return {...common(),objectiveRef:objective,author:'rex',level:'hypothesis',statement:'Investigate changed traffic',
    supportingRefs:[support],contradictingRefs:[],alternativeExplanations:['seasonality'],
    confidence:'low',coverage:'partial',measurementPeriod:P,attributionLimitations:['source coverage']};}

test('01 reported publication remains unchecked',()=>{const x=M.verifyOrganic(page());
  assert.equal(x.payload.accessibility.verdict,'unknown');assert.equal(x.payload.indexing.verdict,'unknown');});
test('02 HTTP accessibility does not establish indexing',()=>{const i=add(page(),'http');i.observation.httpStatus=200;
  const x=M.verifyOrganic(i);assert.equal(x.payload.accessibility.verdict,'confirmed');
  assert.equal(x.payload.indexing.verdict,'unknown');});
test('03 noindex restricts indexability without asserting removal',()=>{const i=add(page(),'indexability');
  i.observation.noindex=true;const x=M.verifyOrganic(i);assert.equal(x.payload.indexability.verdict,'contradicted');
  assert.equal(x.payload.indexing.verdict,'unknown');});
test('04 canonical contradiction is claim specific',()=>{const i=add(page(),'canonical');
  i.observation.declaredCanonical='https://site.test/other';const x=M.verifyOrganic(i);
  assert.deepEqual(x.payload.contradictions,['canonical_mismatch']);assert.equal(x.payload.indexing.verdict,'unknown');});
test('05 credible dated indexing evidence',()=>{const i=add(page(),'indexing');
  i.observation.indexingEvidence='indexed';i.indexingSourceCredible=true;
  assert.equal(M.verifyOrganic(i).payload.indexing.verdict,'confirmed');
  assert.throws(()=>M.verifyOrganic({...i,indexingSourceCredible:false}),/indexing_source_untrusted/);});
test('06 unsupported ranking stays unknown',()=>{const x=M.visibility(visibility());
  assert.equal(x.payload.position.state,'unknown');});
test('06b measured ranking requires a real source and defined scope',()=>{
  const i=visibility();i.metrics.position={state:'measured_nonzero',value:3,unit:'rank',period:P,
    definitionId:'position',sourceRefs:[]};i.positionScope='defined';
  assert.throws(()=>M.visibility(i),/metric_source_missing/);
});
test('07 incompatible geography/device visibility scopes',()=>{const a=M.visibility(visibility()).payload;
  const b={...a,geography:'US',device:'mobile'};assert.deepEqual(M.comparable(a,b,'visibility').differences,
    ['geography','device']);});
test('CTR is calculated only from compatible measured clicks and impressions',()=>{
  const i=visibility();i.metrics={clicks:measured(2,'search'),impressions:measured(10,'search')};
  i.calculateCtr=true;assert.equal(M.visibility(i).payload.ctr.value,0.2);
  i.metrics.impressions.definitionId='other';assert.throws(()=>M.visibility(i),/ctr_incomparable/);
});
test('08 correct earned link target',()=>{const i=add(add(add(link(),'source'),'link'),'target');
  i.observation={sourceAvailable:true,linkPresent:true,actualTargetUrl:i.intendedTargetUrl,
    anchorText:'guide',context:'Editorial reference'};
  const x=M.verifyLink(i);assert.equal(x.payload.linkPresence.verdict,'confirmed');
  assert.equal(x.payload.targetCheck.verdict,'confirmed');});
test('09 incorrect target is contradicted',()=>{const i=add(add(link(),'link'),'target');
  i.observation={linkPresent:true,actualTargetUrl:'https://other.test'};
  assert(M.verifyLink(i).payload.contradictions.includes('wrong_target'));});
test('10 absent link',()=>{const i=add(link(),'link');i.observation.linkPresent=false;
  assert.equal(M.verifyLink(i).payload.linkPresence.verdict,'contradicted');});
test('11 unavailable source',()=>{const i=add(link(),'source');i.observation.sourceAvailable=false;
  assert(M.verifyLink(i).payload.contradictions.includes('source_unavailable'));});
for(const value of ['nofollow','sponsored'])test(`12-13 ${value} is an attribute, not traffic`,()=>{
  const i=add(link(),'link');i.observation={linkPresent:true,relAttributes:[value]};
  const x=M.verifyLink(i);assert.deepEqual(x.payload.relAttributes,[value]);
  assert.equal(x.payload.linkPresence.verdict,'confirmed');});
test('14 dated link removal preserves earlier observation',()=>{const i=add(link(),'link');
  i.observation.linkPresent=true;const old=M.verifyLink(i);
  const changed={...i,observedAt:'2026-12-12T00:00:00.000Z',
    recordedAt:'2026-12-12T00:00:00.000Z',observation:{linkPresent:false}};
  const newer=M.verifyLink(changed);assert.equal(old.payload.linkPresence.verdict,'confirmed');
  assert.equal(newer.payload.linkPresence.verdict,'contradicted');});
test('15 verified link without referral measurement remains unknown',()=>{const i=outcome();
  i.kind='referral';const x=M.outcome(i);assert.equal(x.payload.sessions.state,'unknown');});
test('16 organic traffic and unknown conversion are separate',()=>{const i=outcome();
  i.metrics.sessions=measured(12);i.metrics.conversions=[{definitionId:'lead',count:{state:'unknown',reason:'missing',
    unit:'count',sourceRefs:[]},attributionMethod:'unknown',limitations:['coverage']}];
  assert.equal(M.outcome(i).payload.conversions[0].count.state,'unknown');});
test('17 zero differs from unavailable conversion',()=>{const i=outcome();
  i.metrics.conversions=[{definitionId:'lead',count:measured(0,'lead'),attributionMethod:'direct',limitations:[]}];
  const x=M.outcome(i);assert.equal(x.payload.conversions[0].count.state,'measured_zero');
  assert.throws(()=>M.outcome({...i,metrics:{conversions:[{...i.metrics.conversions[0],count:{
    state:'unavailable',value:0,reason:'provider absent',unit:'count',sourceRefs:[]}}]}}),/unknown_has_value/);});
test('18 ambiguous referral attribution is explicit',()=>{const i=outcome();i.kind='referral';
  i.attributionMethod='ambiguous';i.attributionLimitations=['multi-touch'];
  assert.equal(M.outcome(i).payload.attributionMethod,'ambiguous');});
for(const [n,key,value] of [[19,'sessions',{...measured(10),definitionId:'new_sessions'}],[20,'conversions',[]],
  [21,'period',{...P,end:'2026-12-09T00:00:00.000Z'}]])test(`${n} changed ${key} is not comparable`,()=>{
  const a=M.outcome(outcome()).payload;const b={...a,[key]:value};
  if(key==='sessions')a.sessions=measured(10);
  if(key==='conversions')a.conversions=[{definitionId:'lead',attributionMethod:'direct'}];
  assert.equal(M.comparable(a,b,'outcome').directlyComparable,false);});
test('26 stale verification is historical only',()=>{const i=page();i.observedAt='2026-11-01T00:00:00.000Z';
  i.recordedAt=AT;const x=M.verifyOrganic(i);assert.equal(x.payload.observedAt,i.observedAt);
  assert.equal(x.payload.freshnessPolicy,'point_in_time');});
test('27 contradictory Atlas and Rex evidence is not reconciled',()=>{const p=add(page(),'http');
  p.observation.httpStatus=404;const x=M.verifyOrganic(p);const y=M.outcome(outcome());
  assert.equal(x.payload.accessibility.verdict,'contradicted');assert.equal(y.payload.sessions.state,'unknown');});
test('28 unsupported causal learning rejected',()=>assert.throws(()=>M.learning({...learn(),
  claimsCausation:true}),/causation_unsupported/));
test('29 evidence-backed advisory learning',()=>{const x=M.learning(learn());
  assert.equal(x.payload.effect,'advisory_only');assert.equal(x.payload.supportingRefs.length,1);});
test('30 no live mutation imports in measurement modules',()=>{for(const p of ['atlasMeasurement.js','atlasMeasurementAdapter.js']){
  const text=fs.readFileSync(require.resolve(`../services/${p}`),'utf8');
  assert.doesNotMatch(text,/require\(['"](?:axios|node:https|node:http|\.\/.*(?:publisher|queue|send))/i);}});
test('31 each checked verdict has a dated evidence ref',()=>{const i=add(page(),'http');i.observation.httpStatus=200;
  const x=M.verifyOrganic(i).payload.accessibility;
  assert.equal(x.checkedAt,AT);assert.equal(x.evidenceRefs.length,1);});
test('32 denied external I/O is unnecessary for pure contract',()=>{const old=global.fetch;
  global.fetch=()=>{throw new Error('external I/O forbidden');};try{M.verifyOrganic(page());M.verifyLink(link());
    M.outcome(outcome());M.learning(learn());}finally{global.fetch=old;}});
