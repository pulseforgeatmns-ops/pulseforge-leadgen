'use strict';

const { validateCanvasSelectionV1, validateStudioCollaborationTurnV1,
  validateStudioTurnFeedbackV1, fingerprintStudioTurn } = require('./StudioCanvasContracts');
const { validateRenderEvidencePayloadV1 } = require('./RenderContracts');
const { validateCreativeContractV1 } = require('./CreativeContracts');
const { parseRenderSource } = require('./RenderSource');
const { sha256 } = require('./ArtifactManifest');
const { saveStudioSnapshot, restoreStudioSnapshot } = require('./StudioSnapshot');
const { publicationReview } = require('./PublicationReview');
function deny(code){const error=new Error(code);error.code=code;throw error;}
function authorize(auth,selection){if(!auth?.authenticated||String(auth.tenantId)!==selection.tenantId||!auth.actorId)deny('sketch_studio_forbidden');}
function bound(manifest,selection,revisionId){if(manifest.tenantId!==selection.tenantId||manifest.objectiveId!==selection.objectiveId
  ||manifest.siteId!==selection.siteId||manifest.revisionId!==revisionId)deny('sketch_canvas_binding');}
function exactArtifact(artifact,manifest,selection,revisionId){if(!artifact||artifact.manifest.manifestHash!==manifest.manifestHash)deny('sketch_canvas_integrity');
  bound(artifact.manifest,selection,revisionId);return artifact;}
function creativeBound(contract,manifest,selection,revisionId){const i=contract.identity;
  if(i.tenantId!==selection.tenantId||i.objectiveId!==selection.objectiveId||i.siteId!==selection.siteId
    ||i.revisionId!==revisionId||i.taskId!==manifest.taskId||i.delegationId!==manifest.delegationId)deny('sketch_canvas_integrity');
  return contract.content;}
async function revisionView(store,auth,selection,row,approvedRevisionId){
  const revisionId=row.revision_id;
  const manifests=await store.listArtifacts(auth,{tenantId:selection.tenantId,siteId:selection.siteId,revisionId});
  for(const m of manifests)bound(m,selection,revisionId);
  const byKind=kind=>manifests.filter(m=>m.kind===kind);
  const source=byKind('source_bundle').at(-1)||null;
  const revisionHash=source?.manifestHash || sha256(manifests.map(m=>m.manifestHash).sort().join(':'));
  const pages=[];
  if(source){const item=exactArtifact(await store.getArtifact(auth,{tenantId:selection.tenantId,artifactId:source.artifactId}),source,selection,revisionId);
    const parsed=parseRenderSource(item.bytes,{maxSourceBytes:2_000_000,maxPages:20});pages.push(...parsed.keys());}
  const creative={brief:null,designSystem:null,concept:null,implementation:null,critique:null};
  const evaluations=[];
  for(const manifest of byKind('evaluation')){
    if(manifest.blob.mimeType!=='application/json')continue;
    const item=exactArtifact(await store.getArtifact(auth,{tenantId:selection.tenantId,artifactId:manifest.artifactId}),manifest,selection,revisionId);
    let json;try{json=JSON.parse(item.bytes.toString('utf8'));}catch{deny('sketch_canvas_integrity');}
    if(json.schemaVersion==='sketch.creative.critique.v1'){
      creative.critique=creativeBound(validateCreativeContractV1('CreativeCritiqueV1',json),manifest,selection,revisionId);continue;
    }
    if(json.schemaVersion==='sketch.creative.implementation.v1'){
      creative.implementation=creativeBound(validateCreativeContractV1('CreativeImplementationV1',json),manifest,selection,revisionId);continue;
    }
    if(json.schemaVersion!=='sketch.render.evidence.v1')continue;
    const evidence=validateRenderEvidencePayloadV1(json);
    if(evidence.tenantId!==selection.tenantId||evidence.objectiveId!==selection.objectiveId||evidence.siteId!==selection.siteId
      ||evidence.sourceRevisionId!==revisionId||evidence.sourceArtifactId!==source?.artifactId
      ||evidence.sourceManifestHash!==source?.manifestHash||evidence.sourceContentHash!==source?.blob.sha256)deny('sketch_canvas_integrity');
    for(const shot of evidence.screenshots){const shotManifest=manifests.find(m=>m.artifactId===shot.artifactId);
      if(!shotManifest||shotManifest.kind!=='rendered_preview'||shotManifest.blob.sha256!==shot.sha256||shotManifest.blob.mimeType!=='image/png')deny('sketch_canvas_integrity');}
    evaluations.push({artifactId:manifest.artifactId,status:evidence.status,jobId:evidence.jobId,
      screenshots:evidence.screenshots.map(s=>({...s})),findings:evidence.findings.map(f=>({...f}))});
  }
  for(const m of [...byKind('creative_brief'),...byKind('design_concept')]){
    if(m.blob.mimeType!=='application/json')continue;
    const item=exactArtifact(await store.getArtifact(auth,{tenantId:selection.tenantId,artifactId:m.artifactId}),m,selection,revisionId);
    try{const json=JSON.parse(item.bytes.toString('utf8'));
      const kind=json.schemaVersion==='sketch.creative.brief.v1'?'CreativeBriefV1'
        :json.schemaVersion==='sketch.design.system.v1'?'DesignSystemV1'
          :json.schemaVersion==='sketch.design.concept.v1'?'DesignConceptV1':null;
      if(kind){const parsed=validateCreativeContractV1(kind,json);
        creative[{CreativeBriefV1:'brief',DesignSystemV1:'designSystem',DesignConceptV1:'concept'}[kind]]=creativeBound(parsed,m,selection,revisionId);}}
    catch{deny('sketch_canvas_integrity');}
  }
  const publicationState=byKind('publication_receipt').length>0?'receipt_unverified':'not_published';
  return {revisionId,parentRevisionId:row.parent_revision_id,createdAt:row.created_at,
    revisionHash,sourceManifestHash:source?.manifestHash||null,state:approvedRevisionId===revisionId?'approved':'draft',publicationState,
    pages,render:evaluations.at(-1)||null,creative,
    artifacts:manifests.map(m=>({artifactId:m.artifactId,kind:m.kind,manifestHash:m.manifestHash}))};
}
async function readStudioCanvas({store,auth,rawSelection,publicationJournal=null,publicationReceiptReader=null}){
  const selection=validateCanvasSelectionV1(rawSelection);authorize(auth,selection);
  if(!store||!store.db||typeof store.listArtifacts!=='function'||typeof store.getArtifact!=='function')deny('sketch_canvas_store_unavailable');
  const site=(await store.db.query(`SELECT objective_id,current_revision_id,approved_revision_id FROM sketch_sites
    WHERE tenant_id=$1 AND site_id=$2`,[selection.tenantId,selection.siteId])).rows[0];
  if(!site||site.objective_id!==selection.objectiveId)deny('sketch_studio_not_found');
  const rows=(await store.db.query(`SELECT revision_id,parent_revision_id,created_at FROM sketch_revisions
    WHERE tenant_id=$1 AND site_id=$2 AND objective_id=$3 ORDER BY created_at,revision_id`,
  [selection.tenantId,selection.siteId,selection.objectiveId])).rows;
  const ids=[selection.revisionId,selection.comparedRevisionId].filter(Boolean);
  if(ids.some(id=>!rows.some(row=>row.revision_id===id)))deny('sketch_studio_not_found');
  const selected=selection.revisionId ? await revisionView(store,auth,selection,rows.find(r=>r.revision_id===selection.revisionId),site.approved_revision_id):null;
  const publicationRecord=selected&&publicationJournal ? await publicationJournal.latest({tenantId:selection.tenantId,
    objectiveId:selection.objectiveId,siteId:selection.siteId,sourceRevisionId:selected.revisionId}):null;
  const receiptStatus=publicationReceiptReader&&publicationRecord
    ? await publicationReceiptReader.latestStatus(auth,{tenantId:selection.tenantId,objectiveId:selection.objectiveId,
      siteId:selection.siteId,sourceRevisionId:selected.revisionId,candidateHash:publicationRecord.candidateHash})
    : undefined;
  const publication=selected&&publicationJournal ? publicationReview(publicationRecord,
    {tenantId:selection.tenantId,objectiveId:selection.objectiveId,siteId:selection.siteId,revisionId:selected.revisionId},
    publicationReceiptReader?receiptStatus:undefined) : null;
  const compared=selection.comparedRevisionId ? await revisionView(store,auth,selection,rows.find(r=>r.revision_id===selection.comparedRevisionId),site.approved_revision_id):null;
  const history=rows.map(r=>({revisionId:r.revision_id,parentRevisionId:r.parent_revision_id,createdAt:r.created_at,
    state:r.revision_id===site.approved_revision_id?'approved':'draft'}));
  const changedViews=[];const evaluationChanges=[];
  if(selected&&compared){
    for(const viewport of ['desktop','tablet','mobile']){
      const left=selected.render?.screenshots.find(s=>s.viewport===viewport);
      const right=compared.render?.screenshots.find(s=>s.viewport===viewport);
      if(left&&right&&left.sha256!==right.sha256)changedViews.push({pagePath:'/',viewport,basis:'screenshot_hash_diff',localization:'not_available'});
    }
    const old=new Map((compared.render?.findings||[]).map(f=>[`${f.viewport}:${f.route}:${f.criterion}`,f.verdict]));
    for(const finding of selected.render?.findings||[]){const before=old.get(`${finding.viewport}:${finding.route}:${finding.criterion}`);
      if(before&&before!==finding.verdict)evaluationChanges.push({pagePath:finding.route,viewport:finding.viewport,criterion:finding.criterion,from:before,to:finding.verdict});}
  }
  return {schemaVersion:'sketch.canvas.view.v1',selection,currentRevisionId:site.current_revision_id,
    approvedRevisionId:site.approved_revision_id,history,selected,compared,publicationReview:publication,
    changed:selected&&compared?selected.revisionHash!==compared.revisionHash:null,
    comparison:selected&&compared?{changedViews,evaluationChanges}:null};
}
async function readCanvasScreenshot({store,auth,rawSelection,artifactId,expectedHash}){
  const view=await readStudioCanvas({store,auth,rawSelection});
  if(!view.selected||!artifactId||!/^[a-f0-9]{64}$/.test(expectedHash))deny('sketch_canvas_not_found');
  const shot=view.selected.render?.screenshots.find(x=>x.artifactId===artifactId&&x.viewport===view.selection.viewport&&x.sha256===expectedHash);
  if(!shot)deny('sketch_canvas_not_found');
  const item=await store.getArtifact(auth,{tenantId:view.selection.tenantId,artifactId});
  bound(item.manifest,view.selection,view.selected.revisionId);
  if(item.manifest.kind!=='rendered_preview'||item.manifest.blob.mimeType!=='image/png'||sha256(item.bytes)!==expectedHash)deny('sketch_canvas_integrity');
  return item.bytes;
}
async function saveStudioCanvasState({store,auth,rawSelection,version,inspectorOpen}){
  const selection=validateCanvasSelectionV1(rawSelection);authorize(auth,selection);
  if(!store||typeof store.tx!=='function'||!store.db)deny('sketch_canvas_store_unavailable');
  if(!Number.isSafeInteger(version)||version<0||typeof inspectorOpen!=='boolean')deny('sketch_studio_contract_invalid');
  const current=await restoreStudioSnapshot(store,auth,{tenantId:selection.tenantId,actorId:auth.actorId,siteId:selection.siteId});
  if((current?.version||0)!==version||current&&current.objectiveId!==selection.objectiveId)deny('sketch_studio_stale_snapshot');
  return saveStudioSnapshot(store,auth,{schemaVersion:'sketch.studio.snapshot.v1',tenantId:selection.tenantId,
    actorId:auth.actorId,objectiveId:selection.objectiveId,siteId:selection.siteId,
    selectedRevisionId:selection.revisionId,comparedRevisionId:selection.comparedRevisionId,
    viewport:selection.viewport,inspectorOpen,taskId:current?.taskId||null,
    originView:current?.originView||'living_workspace',version});
}
async function readStudioEventCursor({db,auth,tenantId,objectiveId,siteId,cursor}){
  if(!auth?.authenticated||String(auth.tenantId)!==tenantId||!auth.actorId)deny('sketch_studio_forbidden');
  if(!Number.isSafeInteger(cursor)||cursor<0)deny('sketch_studio_contract_invalid');
  const site=(await db.query('SELECT objective_id FROM sketch_sites WHERE tenant_id=$1 AND site_id=$2',[tenantId,siteId])).rows[0];
  if(!site||site.objective_id!==objectiveId)deny('sketch_studio_not_found');
  const rows=(await db.query(`SELECT event_id,revision_id,event_type,created_at FROM sketch_artifact_events
    WHERE tenant_id=$1 AND site_id=$2 AND event_id>$3 ORDER BY event_id LIMIT 50`,[tenantId,siteId,cursor])).rows;
  return {schemaVersion:'sketch.studio.events.v1',cursor:rows.length?Number(rows.at(-1).event_id):cursor,
    events:rows.map(r=>({eventId:Number(r.event_id),revisionId:r.revision_id,type:r.event_type,createdAt:r.created_at}))};
}
async function submitStudioTurn({store,auth,rawTurn,ledger,maxTurn}){
  const turn=validateStudioCollaborationTurnV1(rawTurn);
  authorize(auth,turn);
  if(!ledger||typeof ledger.executeOnce!=='function'||typeof maxTurn!=='function')
    return validateStudioTurnFeedbackV1({schemaVersion:'sketch.studio.feedback.v1',turnId:turn.turnId,status:'blocked',
      conversationSessionId:turn.conversationSessionId,reply:'Design requests are unavailable in this workspace.',taskId:null,
      revisionId:turn.baseRevisionId,clarification:'',uncertainty:'Canonical Max collaboration is not enabled.'});
  const site=(await store.db.query('SELECT objective_id FROM sketch_sites WHERE tenant_id=$1 AND site_id=$2',
    [turn.tenantId,turn.siteId])).rows[0];
  if(!site||site.objective_id!==turn.objectiveId)deny('sketch_studio_not_found');
  const fingerprint=fingerprintStudioTurn(turn);
  return ledger.executeOnce({tenantId:turn.tenantId,idempotencyKey:turn.idempotencyKey,fingerprint},async()=>{
    const selection={schemaVersion:'sketch.canvas.selection.v1',tenantId:turn.tenantId,objectiveId:turn.objectiveId,
      siteId:turn.siteId,revisionId:turn.baseRevisionId,comparedRevisionId:null,viewport:'desktop',pagePath:'/',scaleMode:'fit'};
    const view=await readStudioCanvas({store,auth,rawSelection:selection});
    if(view.currentRevisionId!==turn.baseRevisionId||view.selected?.revisionHash!==turn.baseManifestHash)
      deny('sketch_studio_stale_baseline');
    const findingIds=new Set(view.selected?.render?.findings.map((_,i)=>`finding:${i}`)||[]);
    if(turn.selectedFindingRefs.some(ref=>!findingIds.has(ref)))deny('sketch_studio_finding_invalid');
    const result=await maxTurn({turn,objectiveId:turn.objectiveId,siteId:turn.siteId,revisionId:turn.baseRevisionId,
      selectedFindings:turn.selectedFindingRefs.map(ref=>view.selected.render.findings[Number(ref.split(':')[1])])});
    return validateStudioTurnFeedbackV1(result);
  });
}
module.exports={readStudioCanvas,readCanvasScreenshot,saveStudioCanvasState,readStudioEventCursor,submitStudioTurn};
