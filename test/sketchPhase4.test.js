'use strict';
const test=require('node:test');const assert=require('node:assert/strict');
const {createCreativeContractV1,validateCreativeContractV1}=require('../packages/max/sketch/CreativeContracts');
const {verifyCreativeAuthority,authorizeCreativeResources,buildGroundedCritique,
  compareRenderedEvidence,planTargetedRevision}=require('../packages/max/sketch/CreativeIntelligence');
const {sha256}=require('../packages/max/sketch/ArtifactManifest');
const H='a'.repeat(64),FUTURE='2030-01-01T00:00:00.000Z';
const identity={tenantId:'tenant-1',objectiveId:'objective-1',taskId:'task-1',delegationId:'delegation-1',
  siteId:'site-1',revisionId:'rev-1',parentRevisionId:null};
const authority={brandRef:'brand-1',brandHash:H,brandConstraints:['Use approved purple palette'],
  paigeMessages:[{ref:'copy-1',hash:H}]};
const provenance={evidenceRefs:[{ref:'evidence-1',tenantId:'tenant-1',hash:H,kind:'observed'}],operatorDirectionRef:null};
const base={identity,authority,provenance};
function brief(){return createCreativeContractV1('CreativeBriefV1',{...base,content:{audience:'Local owners',goals:['Show local coverage'],
  visualDirection:'Service map motif',claims:[{text:'Local coverage',evidenceRef:'evidence-1',paigeMessageRef:'copy-1'}],
  messageRefs:['copy-1'],unresolved:[]}});}
function concept(){return createCreativeContractV1('DesignConceptV1',{...base,content:{visualThesis:'A mapped service area guides the visitor from neighborhood to action',
  distinctiveDecisions:[{id:'map',decision:'Use neighborhood map shapes',why:'Coverage is the primary user question',evidenceRef:'evidence-1'},
    {id:'cta',decision:'Keep Paige call to action prominent',why:'Message hierarchy',evidenceRef:'evidence-1'}],
  preservedConstraintRefs:['Use approved purple palette'],messageRefs:['copy-1'],claimRefs:['evidence-1'],
  conceptArtifactRef:'concept-1',designSystemArtifactId:'system-1',designSystemManifestHash:H}});}
function critique(){return createCreativeContractV1('CreativeCritiqueV1',{...base,content:{renderEvidenceArtifactId:'render-eval-1',
  renderEvidenceHash:H,screenshotRefs:['shot-1'],findings:[
    {id:'finding-1',classification:'objective_defect',criterion:'responsive_overflow',verdict:'fail',
      evidenceRef:'render-eval-1',decisionId:null,explanation:'Mobile overflow'},
    {id:'finding-2',classification:'subjective_judgment',criterion:'hierarchy',verdict:'fail',
      evidenceRef:'shot-1',decisionId:'map',explanation:'Map dominates the call to action'}],overallState:'review_required'}});}
function resource(){return {approved:true,tenantId:'tenant-1',authorizationRef:'budget-1',maximumRevisionIterations:1,
  maximumProviderCalls:0,maximumChargeMicros:'0',spentMicros:'0',deadlineAt:FUTURE};}
const registry=new Map([['fixture',{approved:true,tenantId:'tenant-1',authorizationRef:'budget-1',kind:'deterministic_fixture'}]]);

test('five creative contracts validate and deep-freeze immutable refs',()=>{
  const records=[brief(),createCreativeContractV1('DesignSystemV1',{...base,content:{tokens:[{name:'primary',value:'#663399',purpose:'Brand accent'}],
    componentRules:['Primary call to action remains visible'],brandConstraintRefs:['Use approved purple palette']}}),concept(),
    createCreativeContractV1('CreativeImplementationV1',{...base,content:{conceptArtifactId:'concept-1',conceptManifestHash:H,
      sourceBundleArtifactId:'source-1',sourceBundleHash:H,preservedDecisionIds:['cta'],changedDecisionIds:['map']}}),critique()];
  assert.equal(records.length,5);for(const x of records)assert.equal(Object.isFrozen(x.content),true);
  const changed=JSON.parse(JSON.stringify(brief()));changed.authority.brandHash='b'.repeat(64);
  assert.throws(()=>validateCreativeContractV1('CreativeBriefV1',changed),/fingerprint/);
  assert.throws(()=>validateCreativeContractV1('CreativeBriefV1',{...brief(),providerKey:'secret'}),/root/);
});
test('brand, Paige and unsupported business claim references fail closed',()=>{
  const b=brief();const trusted={tenantId:'tenant-1',objectiveId:'objective-1',brand:{ref:'brand-1',hash:H,
    constraints:['Use approved purple palette'],conflict:false,materialContextComplete:true},
    paigeMessages:[{ref:'copy-1',hash:H}],evidenceRefs:provenance.evidenceRefs,operatorDirectionRef:null};
  assert.equal(verifyCreativeAuthority(b,trusted),true);
  assert.throws(()=>verifyCreativeAuthority(b,{...trusted,brand:{...trusted.brand,conflict:true}}),{code:'sketch_creative_brand_authority'});
  assert.throws(()=>verifyCreativeAuthority(b,{...trusted,paigeMessages:[]}),{code:'sketch_creative_paige_authority'});
  assert.throws(()=>createCreativeContractV1('CreativeBriefV1',{...base,content:{...b.content,
    claims:[{text:'Unproved claim',evidenceRef:'unknown',paigeMessageRef:'copy-1'}]}}),/content.claim.authority/);
});
test('generic concepts are rejected without a quality-score threshold',()=>{
  const c=concept();assert.throws(()=>createCreativeContractV1('DesignConceptV1',{...base,
    content:{...c.content,visualThesis:'Modern clean professional'}}),/genericConcept/);
  assert.throws(()=>createCreativeContractV1('DesignConceptV1',{...base,
    content:{...c.content,distinctiveDecisions:[]}}),/genericConcept/);
});
test('fixture-only metering, budget, deadline and iteration controls',()=>{
  assert.equal(authorizeCreativeResources({authorization:resource(),providerRegistry:registry,providerRef:'fixture'}).chargeMicros,'0');
  assert.throws(()=>authorizeCreativeResources({authorization:resource(),providerRegistry:registry,providerRef:'fixture',chargeMicros:'1'}),/spend_limit/);
  assert.throws(()=>authorizeCreativeResources({authorization:resource(),providerRegistry:registry,providerRef:'fixture',iteration:2}),/iteration_limit/);
  assert.throws(()=>authorizeCreativeResources({authorization:resource(),providerRegistry:registry,providerRef:'live-model'}),/provider_unapproved/);
});
test('targeted revision preserves successful decisions and respects admitted limit',()=>{
  const plan=planTargetedRevision({concept:concept(),critique:critique(),authorization:resource(),iteration:0,
    revisionId:'rev-2',expectedPointerVersion:1});
  assert.deepEqual(plan.preservedDecisionIds,['cta']);assert.deepEqual(plan.targetedDecisionIds,['map']);
  assert.deepEqual(plan.targetedFindingIds,['finding-1','finding-2']);
  assert.throws(()=>planTargetedRevision({concept:concept(),critique:critique(),authorization:resource(),iteration:1,
    revisionId:'rev-3',expectedPointerVersion:2}),/iteration_limit/);
});
function renderEvidence(rev='rev-1',verdict='pass',shots=[]){return {schemaVersion:'sketch.render.evidence.v1',jobId:`job-${rev}`,jobFingerprint:H,
  tenantId:'tenant-1',objectiveId:'objective-1',taskId:'task-1',delegationId:'delegation-1',siteId:'site-1',
  sourceRevisionId:rev,sourceArtifactId:'source-1',sourceManifestHash:H,sourceContentHash:H,profileId:'fixture-1',
  rendererVersion:'sketch-renderer-1',browserVersion:'Chrome.147',status:shots.length===3?'completed':'partial',
  screenshots:shots,findings:[{viewport:'mobile',route:'/',criterion:'responsive_overflow',verdict,
    detail:'Overflow checked',simulated:false}],networkBlockedCount:0,formsSimulated:0,startedAt:FUTURE,completedAt:FUTURE};}
test('render-grounded critique classifies objective, subjective and unverified findings',async()=>{
  const png=Buffer.from('verified fixture screenshot');const hash=sha256(png);
  const shots=['desktop','tablet','mobile'].map(v=>({viewport:v,artifactId:`shot-${v}`,sha256:hash,width:390,height:844}));
  const evidence=renderEvidence('rev-1','fail',shots);
  const store={getArtifact:async(_auth,{artifactId})=>artifactId==='render-eval-1'
    ?{manifest:{kind:'evaluation',siteId:'site-1',revisionId:'rev-1',manifestHash:H},bytes:Buffer.from(JSON.stringify(evidence))}
    :{manifest:{kind:'rendered_preview',revisionId:'rev-1'},bytes:png}};
  const auth={authenticated:true,tenantId:'tenant-1',objectiveId:'objective-1'};
  const q=await buildGroundedCritique({store,auth,identity,authority,provenance,renderEvidenceArtifactId:'render-eval-1',
    visualEvaluator:{approved:true,kind:'deterministic_fixture',tenantId:'tenant-1',evaluate:async({verifiedScreenshots})=>{
      assert.equal(verifiedScreenshots.length,3);assert.deepEqual(verifiedScreenshots[0].bytes,png);
      return [{screenshotArtifactId:'shot-mobile',criterion:'hierarchy',verdict:'fail',explanation:'CTA obscured',decisionId:'map'}];}}});
  assert.equal(q.content.overallState,'review_required');
  assert.ok(q.content.findings.some(f=>f.classification==='objective_defect'));
  assert.ok(q.content.findings.some(f=>f.classification==='subjective_judgment'));
  const pending=await buildGroundedCritique({store,auth,identity,authority,provenance,renderEvidenceArtifactId:'render-eval-1'});
  assert.equal(pending.content.overallState,'incomplete');
  assert.ok(pending.content.findings.some(f=>f.classification==='unverified'));
  const sourceOnly={getArtifact:async()=>({manifest:{kind:'evaluation',siteId:'site-1',revisionId:'rev-1',manifestHash:H},
    bytes:Buffer.from(JSON.stringify(renderEvidence('rev-1','indeterminate',[])))})};
  const noRender=await buildGroundedCritique({store:sourceOnly,auth,identity,authority,provenance,renderEvidenceArtifactId:'render-eval-1'});
  assert.equal(noRender.content.overallState,'incomplete');
  assert.ok(noRender.content.findings.some(f=>f.criterion==='visual_quality'&&f.verdict==='indeterminate'));
  const tampered={getArtifact:async(_auth,{artifactId})=>artifactId==='render-eval-1'
    ?{manifest:{kind:'evaluation',siteId:'site-1',revisionId:'rev-1',manifestHash:H},bytes:Buffer.from(JSON.stringify(evidence))}
    :{manifest:{kind:'rendered_preview',revisionId:'rev-1'},bytes:Buffer.from('tampered')}};
  await assert.rejects(buildGroundedCritique({store:tampered,auth,identity,authority,provenance,renderEvidenceArtifactId:'render-eval-1'}),
    {code:'sketch_creative_screenshot_integrity'});
  const comparison=compareRenderedEvidence(renderEvidence('rev-1','pass',shots),renderEvidence('rev-2','fail',shots));
  assert.equal(comparison.regressions.length,1);
});
