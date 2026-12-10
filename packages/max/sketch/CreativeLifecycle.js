'use strict';

const {sha256}=require('./ArtifactManifest');
const {authorizeCreativeResources,planTargetedRevision,verifyCreativeAuthority,loadBoundRenderEvidence}=require('./CreativeIntelligence');
const {validateCreativeContractV1}=require('./CreativeContracts');
const STAGES=Object.freeze(['research','creative_brief','design_concept','implementation','render','critique','revise','final_preview']);
const KINDS=Object.freeze({research:'evaluation',creative_brief:'creative_brief',design_concept:'design_concept',
  implementation:'evaluation',render:'evaluation',critique:'evaluation',revise:'evaluation',final_preview:'rendered_preview'});
function block(code){const e=new Error(code);e.code=code;throw e;}
function predecessor(stage,iteration){
  if(stage==='research')return null;
  if(stage==='creative_brief')return ['research',0];
  if(stage==='design_concept')return ['creative_brief',0];
  if(stage==='implementation')return iteration?['revise',iteration-1]:['design_concept',0];
  if(stage==='render')return ['implementation',iteration];
  if(stage==='critique')return ['render',iteration];
  if(stage==='revise'||stage==='final_preview')return ['critique',iteration];
  block('sketch_creative_stage');
}
function key(stage,iteration){return `creative:${iteration}:${stage}`;}
function checkpointFingerprint(v){return sha256(JSON.stringify(v));}
async function recordCreativeCheckpoint({store,auth,identity,stage,iteration,artifactId,manifestHash,
  fenceEpoch,authorization,providerRegistry,trustedContext,providerRef='fixture',now=Date.now()}){
  if(!STAGES.includes(stage)||!Number.isSafeInteger(iteration)||iteration<0||iteration>1000
    ||!auth?.authenticated||!auth.canWrite||String(auth.tenantId)!==identity.tenantId
    ||auth.objectiveId!==identity.objectiveId||authorization?.tenantId!==identity.tenantId)block('sketch_creative_checkpoint_authority');
  if(['research','creative_brief','design_concept'].includes(stage)&&iteration!==0)block('sketch_creative_stage_order');
  const artifact=await store.getArtifact(auth,{tenantId:identity.tenantId,artifactId});
  const m=artifact.manifest;
  if(m.tenantId!==identity.tenantId||m.objectiveId!==identity.objectiveId||m.siteId!==identity.siteId
    ||m.revisionId!==identity.revisionId||m.taskId!==identity.taskId||m.delegationId!==identity.delegationId
    ||m.kind!==KINDS[stage]||m.manifestHash!==manifestHash)block('sketch_creative_checkpoint_binding');
  const detail={stage,iteration,artifactId,manifestHash,taskId:identity.taskId,delegationId:identity.delegationId,
    fenceEpoch,authorizationRef:authorization?.authorizationRef,providerRef,providerCalls:0,chargeMicros:'0'};
  const fingerprint=checkpointFingerprint(detail),eventKey=key(stage,iteration);
  return store.tx(async q=>{
    const site=(await q.query('SELECT objective_id FROM sketch_sites WHERE tenant_id=$1 AND site_id=$2',
      [identity.tenantId,identity.siteId])).rows[0];
    if(!site||site.objective_id!==identity.objectiveId)block('sketch_creative_checkpoint_binding');
    const existing=(await q.query('SELECT detail FROM sketch_artifact_events WHERE tenant_id=$1 AND site_id=$2 AND event_key=$3',
      [identity.tenantId,identity.siteId,eventKey])).rows[0];
    if(existing){if(existing.detail.fingerprint!==fingerprint)block('sketch_creative_replay_conflict');
      return Object.freeze({stage,iteration,artifactId,manifestHash,replay:true});}
    if(stage==='revise'&&iteration>=authorization?.maximumRevisionIterations)block('sketch_creative_iteration_limit');
    authorizeCreativeResources({authorization,providerRegistry,providerRef,iteration,now});
    if(stage==='research'){
      let research;try{research=JSON.parse(artifact.bytes.toString('utf8'));}catch{block('sketch_creative_research_evidence');}
      if(!research||Object.keys(research).sort().join(',')!=='evidenceRefs,objectiveId,schemaVersion,tenantId'
        ||research.schemaVersion!=='sketch.creative.research.v1'||research.tenantId!==identity.tenantId
        ||research.objectiveId!==identity.objectiveId||!Array.isArray(research.evidenceRefs)
        ||!research.evidenceRefs.length)block('sketch_creative_research_evidence');
      const trusted=new Map((trustedContext?.evidenceRefs||[]).map(x=>[x.ref,x.hash]));
      for(const ref of research.evidenceRefs)if(!ref||Object.keys(ref).sort().join(',')!=='hash,ref'
        ||trusted.get(ref.ref)!==ref.hash)block('sketch_creative_research_evidence');
    }
    if(['creative_brief','design_concept','implementation','critique'].includes(stage)){
      const contractKind={creative_brief:'CreativeBriefV1',design_concept:'DesignConceptV1',
        implementation:'CreativeImplementationV1',critique:'CreativeCritiqueV1'}[stage];
      let contract;try{contract=validateCreativeContractV1(contractKind,JSON.parse(artifact.bytes.toString('utf8')));}catch{block('sketch_creative_checkpoint_content');}
      for(const k of ['tenantId','objectiveId','taskId','delegationId','siteId','revisionId','parentRevisionId'])
        if(contract.identity[k]!==identity[k])block('sketch_creative_checkpoint_binding');
      verifyCreativeAuthority(contract,trustedContext);
      if(stage==='design_concept'){
        const systemArtifact=await store.getArtifact(auth,{tenantId:identity.tenantId,artifactId:contract.content.designSystemArtifactId});
        if(systemArtifact.manifest.kind!=='design_concept'||systemArtifact.manifest.revisionId!==identity.revisionId
          ||systemArtifact.manifest.manifestHash!==contract.content.designSystemManifestHash)block('sketch_creative_checkpoint_binding');
        let system;try{system=validateCreativeContractV1('DesignSystemV1',JSON.parse(systemArtifact.bytes.toString('utf8')));}catch{block('sketch_creative_checkpoint_content');}
        verifyCreativeAuthority(system,trustedContext);
        const briefEvent=(await q.query('SELECT detail FROM sketch_artifact_events WHERE tenant_id=$1 AND site_id=$2 AND event_key=$3',
          [identity.tenantId,identity.siteId,key('creative_brief',0)])).rows[0];
        if(!briefEvent)block('sketch_creative_stage_order');
        const briefArtifact=await store.getArtifact(auth,{tenantId:identity.tenantId,artifactId:briefEvent.detail.artifactId});
        let brief;try{brief=validateCreativeContractV1('CreativeBriefV1',JSON.parse(briefArtifact.bytes.toString('utf8')));}catch{block('sketch_creative_checkpoint_content');}
        const claimRefs=new Set(brief.content.claims.map(x=>x.evidenceRef));
        if(contract.content.claimRefs.some(x=>!claimRefs.has(x))
          ||contract.content.messageRefs.some(x=>!brief.content.messageRefs.includes(x)))block('sketch_creative_paige_authority');
      }
      if(stage==='implementation'){
        const concept=await store.getArtifact(auth,{tenantId:identity.tenantId,artifactId:contract.content.conceptArtifactId});
        if(concept.manifest.kind!=='design_concept'||concept.manifest.revisionId!==identity.revisionId
          ||concept.manifest.manifestHash!==contract.content.conceptManifestHash)block('sketch_creative_checkpoint_binding');
        let design;try{design=validateCreativeContractV1('DesignConceptV1',JSON.parse(concept.bytes.toString('utf8')));}catch{block('sketch_creative_checkpoint_content');}
        const declared=new Set([...contract.content.preservedDecisionIds,...contract.content.changedDecisionIds]);
        if(declared.size!==design.content.distinctiveDecisions.length
          ||design.content.distinctiveDecisions.some(x=>!declared.has(x.id)))block('sketch_creative_checkpoint_binding');
        const source=await store.getArtifact(auth,{tenantId:identity.tenantId,artifactId:contract.content.sourceBundleArtifactId});
        if(source.manifest.kind!=='source_bundle'||source.manifest.revisionId!==identity.revisionId
          ||source.manifest.blob.sha256!==contract.content.sourceBundleHash)block('sketch_creative_checkpoint_binding');
      }
      if(stage==='critique'){
        const render=await loadBoundRenderEvidence({store,auth,identity,
          renderEvidenceArtifactId:contract.content.renderEvidenceArtifactId});
        if(render.manifest.manifestHash!==contract.content.renderEvidenceHash)block('sketch_creative_checkpoint_binding');
      }
    }
    if(stage==='render')await loadBoundRenderEvidence({store,auth,identity,renderEvidenceArtifactId:artifactId});
    if(stage==='final_preview'&&m.blob.mimeType!=='image/png')block('sketch_creative_checkpoint_binding');
    await store.assertFence(q,{tenantId:identity.tenantId,objectiveId:identity.objectiveId,
      taskId:identity.taskId,delegationId:identity.delegationId,fenceEpoch});
    const prev=predecessor(stage,iteration);
    if(prev){const row=(await q.query('SELECT 1 FROM sketch_artifact_events WHERE tenant_id=$1 AND site_id=$2 AND event_key=$3',
      [identity.tenantId,identity.siteId,key(...prev)])).rows[0];
      if(!row)block('sketch_creative_stage_order');}
    const inserted=await q.query(`INSERT INTO sketch_artifact_events(tenant_id,site_id,revision_id,event_type,event_key,detail)
      VALUES($1,$2,$3,'creative_stage_checkpoint',$4,$5)
      ON CONFLICT(tenant_id,site_id,event_key) DO NOTHING RETURNING event_id`,
    [identity.tenantId,identity.siteId,identity.revisionId,eventKey,JSON.stringify({...detail,fingerprint})]);
    if(!inserted.rows[0]){
      const winner=(await q.query('SELECT detail FROM sketch_artifact_events WHERE tenant_id=$1 AND site_id=$2 AND event_key=$3',
        [identity.tenantId,identity.siteId,eventKey])).rows[0];
      if(!winner||winner.detail.fingerprint!==fingerprint)block('sketch_creative_replay_conflict');
    }
    return Object.freeze({stage,iteration,artifactId,manifestHash,replay:!inserted.rows[0]});
  });
}
async function admitTargetedRevision({store,auth,concept,critique,authorization,providerRegistry,providerRef='fixture',
  critiqueArtifactId,iteration,revisionId,expectedPointerVersion,fenceEpoch,logicalKey,now=Date.now()}){
  const plan=planTargetedRevision({concept,critique,authorization,iteration,revisionId,expectedPointerVersion});
  if(!auth?.authenticated||!auth.canWrite||String(auth.tenantId)!==plan.tenantId
    ||auth.objectiveId!==plan.objectiveId||authorization?.tenantId!==plan.tenantId)block('sketch_creative_revision_authority');
  const identity=concept.identity;
  const [conceptArtifact,critiqueArtifact]=await Promise.all([
    store.getArtifact(auth,{tenantId:plan.tenantId,artifactId:concept.content.conceptArtifactRef}),
    store.getArtifact(auth,{tenantId:plan.tenantId,artifactId:critiqueArtifactId})]);
  if(conceptArtifact.manifest.kind!=='design_concept'||critiqueArtifact.manifest.kind!=='evaluation'
    ||conceptArtifact.manifest.revisionId!==plan.parentRevisionId
    ||critiqueArtifact.manifest.revisionId!==plan.parentRevisionId)block('sketch_creative_revision_binding');
  let storedConcept,storedCritique;
  try{storedConcept=validateCreativeContractV1('DesignConceptV1',JSON.parse(conceptArtifact.bytes.toString('utf8')));
    storedCritique=validateCreativeContractV1('CreativeCritiqueV1',JSON.parse(critiqueArtifact.bytes.toString('utf8')));}catch{block('sketch_creative_revision_binding');}
  if(storedConcept.fingerprint!==concept.fingerprint||storedCritique.fingerprint!==critique.fingerprint)block('sketch_creative_revision_binding');
  if(iteration===0){const conceptCheckpoint=(await store.db.query('SELECT detail FROM sketch_artifact_events WHERE tenant_id=$1 AND site_id=$2 AND event_key=$3',
    [plan.tenantId,plan.siteId,key('design_concept',0)])).rows[0];
    if(!conceptCheckpoint||conceptCheckpoint.detail.artifactId!==concept.content.conceptArtifactRef
      ||conceptCheckpoint.detail.manifestHash!==conceptArtifact.manifest.manifestHash)block('sketch_creative_stage_order');}
  const checkpoint=(await store.db.query('SELECT detail FROM sketch_artifact_events WHERE tenant_id=$1 AND site_id=$2 AND event_key=$3',
    [plan.tenantId,plan.siteId,key('critique',iteration)])).rows[0];
  if(!checkpoint||checkpoint.detail.artifactId!==critiqueArtifactId
    ||checkpoint.detail.manifestHash!==critiqueArtifact.manifest.manifestHash)block('sketch_creative_stage_order');
  const prior=(await store.db.query('SELECT * FROM sketch_revisions WHERE tenant_id=$1 AND site_id=$2 AND logical_key=$3',
    [plan.tenantId,plan.siteId,logicalKey])).rows[0];
  if(prior){
    if(prior.revision_id!==revisionId||prior.parent_revision_id!==plan.parentRevisionId
      ||prior.input_fingerprint!==plan.inputFingerprint||prior.task_id!==identity.taskId
      ||prior.delegation_id!==identity.delegationId||Number(prior.fence_epoch)!==fenceEpoch)block('sketch_creative_replay_conflict');
    return Object.freeze({plan,revision:prior,replay:true});
  }
  authorizeCreativeResources({authorization,providerRegistry,providerRef,iteration:iteration+1,now});
  const revision=await store.createRevision(auth,{tenantId:plan.tenantId,siteId:plan.siteId,revisionId,
    parentRevisionId:plan.parentRevisionId,objectiveId:plan.objectiveId,taskId:identity.taskId,
    delegationId:identity.delegationId,fenceEpoch,logicalKey,inputFingerprint:plan.inputFingerprint,
    expectedPointerVersion});
  return Object.freeze({plan,revision,replay:false});
}
async function getCreativeStudioSummary({store,auth,tenantId,objectiveId,siteId,revisionId}){
  if(!auth?.authenticated||String(auth.tenantId)!==tenantId||auth.objectiveId!==objectiveId)block('sketch_creative_unauthorized');
  const site=(await store.db.query('SELECT objective_id FROM sketch_sites WHERE tenant_id=$1 AND site_id=$2', [tenantId,siteId])).rows[0];
  if(!site||site.objective_id!==objectiveId)block('sketch_creative_unauthorized');
  const [artifacts,events]=await Promise.all([store.listArtifacts(auth,{tenantId,siteId,revisionId}),store.listEvents(auth,{tenantId,siteId})]);
  return Object.freeze({tenantId,objectiveId,siteId,revisionId,
    direction:Object.freeze(artifacts.filter(x=>['creative_brief','design_concept'].includes(x.kind)).map(x=>({kind:x.kind,artifactId:x.artifactId,manifestHash:x.manifestHash}))),
    evaluations:Object.freeze(artifacts.filter(x=>x.kind==='evaluation').map(x=>({artifactId:x.artifactId,manifestHash:x.manifestHash}))),
    history:Object.freeze(events.filter(x=>x.event_type==='creative_stage_checkpoint').map(x=>({stage:x.detail.stage,
      iteration:x.detail.iteration,revisionId:x.revision_id,artifactId:x.detail.artifactId}))),
  });
}
module.exports={STAGES,recordCreativeCheckpoint,admitTargetedRevision,getCreativeStudioSummary};
