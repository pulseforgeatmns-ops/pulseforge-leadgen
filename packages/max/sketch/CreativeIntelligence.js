'use strict';

const {createCreativeContractV1,validateCreativeContractV1}=require('./CreativeContracts');
const {validateRenderEvidencePayloadV1}=require('./RenderContracts');
const {sha256}=require('./ArtifactManifest');
function block(code){const e=new Error(code);e.code=code;throw e;}

function verifyCreativeAuthority(contract,trusted){
  if(!trusted||trusted.tenantId!==contract.identity.tenantId||trusted.objectiveId!==contract.identity.objectiveId
    ||trusted.brand?.ref!==contract.authority.brandRef||trusted.brand?.hash!==contract.authority.brandHash
    ||trusted.brand.conflict===true||trusted.brand.materialContextComplete!==true)block('sketch_creative_brand_authority');
  const constraints=new Set(trusted.brand.constraints||[]);
  if(constraints.size!==contract.authority.brandConstraints.length
    ||contract.authority.brandConstraints.some(x=>!constraints.has(x)))block('sketch_creative_brand_authority');
  const paige=new Map((trusted.paigeMessages||[]).map(x=>[x.ref,x.hash]));
  if(contract.authority.paigeMessages.some(x=>paige.get(x.ref)!==x.hash))block('sketch_creative_paige_authority');
  const evidence=new Map((trusted.evidenceRefs||[]).map(x=>[x.ref,x]));
  for(const x of contract.provenance.evidenceRefs){const source=evidence.get(x.ref);
    if(!source||source.hash!==x.hash||source.kind!==x.kind||source.tenantId!==x.tenantId)block('sketch_creative_evidence_authority');}
  if(contract.provenance.operatorDirectionRef!==trusted.operatorDirectionRef)block('sketch_creative_operator_direction');
  if(contract.schemaVersion==='sketch.creative.brief.v1'&&contract.content.unresolved.length)block('sketch_creative_material_context_missing');
  return true;
}
function authorizeCreativeResources({authorization,providerRegistry,providerRef,chargeMicros='0',providerCalls=0,iteration=0,now=Date.now()}){
  if(!authorization||authorization.approved!==true||typeof authorization.authorizationRef!=='string'
    ||!Number.isSafeInteger(authorization.maximumRevisionIterations)||authorization.maximumRevisionIterations<0
    ||!Number.isSafeInteger(authorization.maximumProviderCalls)||authorization.maximumProviderCalls<0
    ||typeof authorization.maximumChargeMicros!=='string'||!/^(0|[1-9]\d*)$/.test(authorization.maximumChargeMicros)
    ||typeof authorization.spentMicros!=='string'||!/^(0|[1-9]\d*)$/.test(authorization.spentMicros)
    ||typeof authorization.deadlineAt!=='string'||Number.isNaN(Date.parse(authorization.deadlineAt)))block('sketch_creative_budget_authorization');
  if(now>=Date.parse(authorization.deadlineAt))block('sketch_creative_deadline');
  if(!Number.isSafeInteger(iteration)||iteration<0||iteration>authorization.maximumRevisionIterations)block('sketch_creative_iteration_limit');
  if(!Number.isSafeInteger(providerCalls)||providerCalls<0||providerCalls>authorization.maximumProviderCalls)block('sketch_creative_provider_limit');
  if(typeof chargeMicros!=='string'||!/^(0|[1-9]\d*)$/.test(chargeMicros)
    ||BigInt(authorization.spentMicros)+BigInt(chargeMicros)>BigInt(authorization.maximumChargeMicros))block('sketch_creative_spend_limit');
  const entry=providerRegistry?.get(providerRef);
  if(!entry||entry.approved!==true||entry.tenantId!==authorization.tenantId
    ||entry.authorizationRef!==authorization.authorizationRef||entry.kind!=='deterministic_fixture'
    ||providerCalls!==0||chargeMicros!=='0')block('sketch_creative_provider_unapproved');
  return Object.freeze({providerRef,authorizationRef:authorization.authorizationRef,chargeMicros,providerCalls,iteration});
}
async function loadBoundRenderEvidence({store,auth,identity,renderEvidenceArtifactId}){
  if(!auth?.authenticated||String(auth.tenantId)!==identity.tenantId||auth.objectiveId!==identity.objectiveId)block('sketch_creative_unauthorized');
  const artifact=await store.getArtifact(auth,{tenantId:identity.tenantId,artifactId:renderEvidenceArtifactId});
  if(artifact.manifest.kind!=='evaluation'||artifact.manifest.siteId!==identity.siteId
    ||artifact.manifest.revisionId!==identity.revisionId)block('sketch_creative_render_binding');
  let evidence;try{evidence=validateRenderEvidencePayloadV1(JSON.parse(artifact.bytes.toString('utf8')));}catch{block('sketch_creative_render_invalid');}
  if(evidence.tenantId!==identity.tenantId||evidence.objectiveId!==identity.objectiveId
    ||evidence.taskId!==identity.taskId||evidence.delegationId!==identity.delegationId
    ||evidence.siteId!==identity.siteId||evidence.sourceRevisionId!==identity.revisionId)block('sketch_creative_render_binding');
  const verifiedScreenshots=[];
  for(const shot of evidence.screenshots){const item=await store.getArtifact(auth,{tenantId:identity.tenantId,artifactId:shot.artifactId});
    if(item.manifest.kind!=='rendered_preview'||item.manifest.revisionId!==identity.revisionId
      ||sha256(item.bytes)!==shot.sha256)block('sketch_creative_screenshot_integrity');
    verifiedScreenshots.push(Object.freeze({...shot,bytes:Buffer.from(item.bytes)}));}
  return {evidence,manifest:artifact.manifest,verifiedScreenshots};
}
async function buildGroundedCritique({store,auth,identity,authority,provenance,renderEvidenceArtifactId,visualEvaluator=null}){
  const {evidence,manifest,verifiedScreenshots}=await loadBoundRenderEvidence({store,auth,identity,renderEvidenceArtifactId});
  const screenshots=new Set(evidence.screenshots.map(x=>x.artifactId));
  const findings=evidence.findings.map((f,i)=>({id:`render-${i}`,classification:f.verdict==='indeterminate'?'unverified':f.verdict==='fail'?'objective_defect':'objective_check',
    criterion:f.criterion,verdict:f.verdict,evidenceRef:renderEvidenceArtifactId,decisionId:null,
    explanation:`${f.viewport} ${f.route}: ${f.detail}`.slice(0,1000)}));
  let visualJudgments=[];
  if(visualEvaluator){
    if(visualEvaluator.approved!==true||visualEvaluator.kind!=='deterministic_fixture'
      ||visualEvaluator.tenantId!==identity.tenantId||typeof visualEvaluator.evaluate!=='function')block('sketch_creative_visual_evaluator_unapproved');
    visualJudgments=await visualEvaluator.evaluate(Object.freeze({identity,evidence,verifiedScreenshots:Object.freeze(verifiedScreenshots)}));
  }
  if(!Array.isArray(visualJudgments))block('sketch_creative_visual_judgments');
  for(const [i,j] of visualJudgments.entries()){
    if(!j||!screenshots.has(j.screenshotArtifactId)||!['pass','fail','indeterminate'].includes(j.verdict)
      ||typeof j.criterion!=='string'||!/^[A-Za-z0-9_-]{3,64}$/.test(j.criterion)
      ||typeof j.explanation!=='string'||!j.explanation.trim())block('sketch_creative_visual_judgments');
    findings.push({id:`visual-${i}`,classification:'subjective_judgment',criterion:j.criterion,
      verdict:j.verdict,evidenceRef:j.screenshotArtifactId,decisionId:j.decisionId||null,explanation:j.explanation});
  }
  if(!visualJudgments.length)findings.push({id:'visual-unverified',classification:'unverified',criterion:'visual_quality',
    verdict:'indeterminate',evidenceRef:renderEvidenceArtifactId,decisionId:null,
    explanation:screenshots.size?'Verified screenshots await creative review.':'No verified browser screenshot exists.'});
  const full=evidence.status==='completed'&&screenshots.size===3&&visualJudgments.length>0;
  return createCreativeContractV1('CreativeCritiqueV1',{identity,authority,provenance,content:{
    renderEvidenceArtifactId,renderEvidenceHash:manifest.manifestHash,screenshotRefs:[...screenshots],findings,
    overallState:full?'review_required':'incomplete'}});
}
function compareRenderedEvidence(before,after){
  const a=validateRenderEvidencePayloadV1(before),b=validateRenderEvidencePayloadV1(after);
  if(a.tenantId!==b.tenantId||a.objectiveId!==b.objectiveId||a.siteId!==b.siteId
    ||a.sourceRevisionId===b.sourceRevisionId)block('sketch_creative_comparison_binding');
  const prior=new Map(a.findings.map(f=>[`${f.viewport}:${f.route}:${f.criterion}`,f.verdict]));
  return Object.freeze({beforeRevisionId:a.sourceRevisionId,afterRevisionId:b.sourceRevisionId,
    regressions:Object.freeze(b.findings.filter(f=>f.verdict==='fail'&&prior.get(`${f.viewport}:${f.route}:${f.criterion}`)==='pass')),
    unresolved:Object.freeze(b.findings.filter(f=>f.verdict==='indeterminate'))});
}
function planTargetedRevision({concept,critique,authorization,iteration,revisionId,expectedPointerVersion}){
  const c=validateCreativeContractV1('DesignConceptV1',concept),q=validateCreativeContractV1('CreativeCritiqueV1',critique);
  if(c.identity.tenantId!==q.identity.tenantId||c.identity.siteId!==q.identity.siteId
    ||c.identity.revisionId!==q.identity.revisionId)block('sketch_creative_revision_binding');
  if(!Number.isSafeInteger(iteration)||iteration<0||iteration>=authorization?.maximumRevisionIterations)block('sketch_creative_iteration_limit');
  if(!Number.isSafeInteger(expectedPointerVersion)||expectedPointerVersion<0)block('sketch_creative_stale_pointer');
  const weaknesses=q.content.findings.filter(f=>f.verdict==='fail');
  if(!weaknesses.length)block('sketch_creative_revision_not_targeted');
  const targeted=new Set(weaknesses.map(x=>x.decisionId).filter(Boolean));
  const known=new Set(c.content.distinctiveDecisions.map(x=>x.id));
  for(const id of targeted)if(!known.has(id))block('sketch_creative_revision_binding');
  const plan={tenantId:c.identity.tenantId,objectiveId:c.identity.objectiveId,siteId:c.identity.siteId,
    parentRevisionId:c.identity.revisionId,revisionId,expectedPointerVersion,iteration:iteration+1,
    preservedDecisionIds:c.content.distinctiveDecisions.map(x=>x.id).filter(id=>!targeted.has(id)),
    targetedDecisionIds:[...targeted],targetedFindingIds:weaknesses.map(x=>x.id),
    conceptFingerprint:c.fingerprint,critiqueFingerprint:q.fingerprint};
  return Object.freeze({...plan,inputFingerprint:sha256(JSON.stringify(plan))});
}
module.exports={verifyCreativeAuthority,authorizeCreativeResources,loadBoundRenderEvidence,
  buildGroundedCritique,compareRenderedEvidence,planTargetedRevision};
