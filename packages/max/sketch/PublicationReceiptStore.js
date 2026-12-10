'use strict';

/** Persistence only. There is no publication adapter, dispatcher or provider call. */
const {sha256,validateSketchArtifactManifestV1}=require('./ArtifactManifest');
const {fingerprint,canonical,validateSketchPublicationCandidateV1,validateSketchPublicationApprovalV1}=require('./PublicationContracts');
const {createSketchPublicationReceiptV1,validateSketchPublicationReceiptV1,
  createSketchPublicationVerificationEventV1,validateSketchPublicationVerificationEventV1}=require('./PublicationReceiptContracts');
function deny(code){const e=new Error(code);e.code=code;throw e;}
function same(a,t){if(!a?.authenticated||a.tenantId!==t)deny('sketch_receipt_unauthorized');}
function bytesOk(bytes){if(!Buffer.isBuffer(bytes)||bytes.length<1||bytes.length>50_000_000)deny('sketch_receipt_payload_invalid');}
async function tx(pool,fn){const db=await pool.connect();try{await db.query('BEGIN');const result=await fn(db);await db.query('COMMIT');return result;}
  catch(e){await db.query('ROLLBACK').catch(()=>{});throw e;}finally{db.release();}}
function verifyPayload(bytes,p){if(sha256(bytes)!==p.sha256||bytes.length!==p.byteLength)deny('sketch_receipt_content_mismatch');}
function publicationStateFromEvidence(claimState,{observedLive=false,verified=false,rollbackUnderReview=false}={}){
  if(claimState==='outcome_unknown')return 'uncertain';
  if(['failed_definitive','abandoned_not_dispatched'].includes(claimState))return 'failed';
  if(!claimState||claimState==='claimed')return 'claimed';
  if(rollbackUnderReview)return 'rollback_under_review';
  if(claimState==='verified'&&verified&&observedLive)return 'verified';
  if(observedLive)return 'live_unverified';
  if(claimState==='provider_acknowledged'||claimState==='verified')return 'provider_acknowledged';
  if(claimState==='dispatch_attempted')return 'dispatch_attempted';
  return 'claimed';
}
class SketchPublicationReceiptStore{
  constructor({db,privateBlobs,sourceStore,publicationAuthority,verificationAuthority,journal=null}){
    if(typeof db?.connect!=='function'||typeof privateBlobs?.putPrivate!=='function'
      ||typeof privateBlobs?.getPrivate!=='function'||typeof publicationAuthority?.assertAuthorized!=='function'
      ||typeof verificationAuthority?.assertAuthorized!=='function'||typeof sourceStore?.getArtifact!=='function')
      deny('sketch_receipt_dependencies_missing');
    if(journal!==null&&typeof journal.get!=='function')deny('sketch_receipt_dependencies_missing');
    Object.assign(this,{db,privateBlobs,sourceStore,publicationAuthority,verificationAuthority,journal});
  }
  async stage(tenantId,blobId,bytes){bytesOk(bytes);const storageRef=await this.privateBlobs.putPrivate({tenantId,blobId,bytes});
    return {blobId,storageRef,sha256:sha256(bytes),byteLength:bytes.length,mimeType:'application/json'};}
  async receipt(auth,{fields,payloadBytes,candidate,candidateEnvelopeBytes,approval,fence}){
    if(!process.env.NODE_TEST_CONTEXT||auth?.fixtureOnly!==true)deny('sketch_receipt_not_activated');
    same(auth,fields?.tenantId);const c=validateSketchPublicationCandidateV1(candidate);
    if(!Buffer.isBuffer(candidateEnvelopeBytes)||!candidateEnvelopeBytes.equals(Buffer.from(canonical(c))))
      deny('sketch_receipt_candidate_envelope_invalid');
    const a=validateSketchPublicationApprovalV1(approval);
    if(a.revokedAt!==null||Date.parse(a.expiresAt)<=Date.now())deny('sketch_receipt_approval_unavailable');
    if(!fence?.ownershipToken||!Number.isSafeInteger(fence.fenceEpoch))deny('sketch_receipt_stale_fence');
    bytesOk(payloadBytes);
    let payload={blobId:`receipt:${fields.receiptId}`,storageRef:'private:pending',
      sha256:sha256(payloadBytes),byteLength:payloadBytes.length,mimeType:'application/json'};
    let receipt=createSketchPublicationReceiptV1({...fields,payload});
    const sourceBytes=await this.sourceStore.getArtifact({authenticated:true,tenantId:receipt.tenantId,
      objectiveId:receipt.objectiveId},{tenantId:receipt.tenantId,artifactId:receipt.sourceArtifactId});
    if(sourceBytes.manifest?.manifestHash!==receipt.sourceManifestHash
      ||sha256(sourceBytes.bytes)!==receipt.sourceContentHash)deny('sketch_receipt_source_integrity');
    if(a.actor.id!==auth.actorId||a.tenantId!==receipt.tenantId||a.objectiveId!==receipt.objectiveId
      ||a.siteId!==receipt.siteId||a.taskId!==receipt.publicationTaskId||a.delegationId!==receipt.publicationDelegationId
      ||a.fenceEpoch!==fence.fenceEpoch||a.operation!==receipt.operation||a.candidateHash!==receipt.candidateHash
      ||a.sourceRevisionId!==receipt.sourceRevisionId||a.sourceArtifactId!==receipt.sourceArtifactId
      ||a.sourceManifestHash!==receipt.sourceManifestHash||a.sourceContentHash!==receipt.sourceContentHash
      ||a.destinationId!==receipt.destinationId||a.environmentId!==receipt.environmentId
      ||c.tenantId!==receipt.tenantId||c.objectiveId!==receipt.objectiveId||c.siteId!==receipt.siteId
      ||c.sourceRevisionId!==receipt.sourceRevisionId||c.sourceArtifactId!==receipt.sourceArtifactId
      ||c.sourceManifestHash!==receipt.sourceManifestHash||c.sourceContentHash!==receipt.sourceContentHash
      ||c.destinationId!==receipt.destinationId||c.environmentId!==receipt.environmentId
      ||c.operation!==receipt.operation||c.candidateHash!==receipt.candidateHash
      ||sha256(candidateEnvelopeBytes)!==receipt.candidateEnvelopeHash)deny('sketch_receipt_approval_binding');
    return tx(this.db,async db=>{
      const task=(await db.query(`SELECT * FROM max_durable_execution_tasks WHERE tenant_id=$1 AND id=$2 FOR UPDATE`,
        [receipt.tenantId,receipt.publicationTaskId])).rows[0];
      if(!task||task.objective_id!==receipt.objectiveId||task.state!=='running'
        ||task.ownership_token!==fence.ownershipToken||Number(task.fence_epoch)!==fence.fenceEpoch
        ||!task.lease_expires_at||new Date(task.lease_expires_at).getTime()<=Date.now())deny('sketch_receipt_stale_fence');
      const delegation=(await db.query(`SELECT * FROM specialist_delegations WHERE tenant_id=$1 AND id=$2`,
        [receipt.tenantId,receipt.publicationDelegationId])).rows[0];
      if(!delegation||delegation.specialist!=='sketch'||delegation.capability!=='approved_publication'
        ||delegation.authority!=='execute_after_approval')deny('sketch_receipt_publication_delegation');
      const source=(await db.query(`SELECT a.manifest,a.manifest_hash,r.task_id,r.delegation_id,r.objective_id
        FROM sketch_artifacts a JOIN sketch_revisions r ON r.tenant_id=a.tenant_id
          AND r.site_id=a.site_id AND r.revision_id=a.revision_id
        WHERE a.tenant_id=$1 AND a.site_id=$2 AND a.revision_id=$3 AND a.artifact_id=$4`,
        [receipt.tenantId,receipt.siteId,receipt.sourceRevisionId,receipt.sourceArtifactId])).rows[0];
      if(!source||source.objective_id!==receipt.objectiveId||source.task_id!==receipt.sourceCreatorTaskId
        ||source.delegation_id!==receipt.sourceCreatorDelegationId)deny('sketch_receipt_source_binding');
      const m=validateSketchArtifactManifestV1(source.manifest);
      if(m.kind!=='source_bundle'||m.manifestHash!==receipt.sourceManifestHash
        ||source.manifest_hash!==receipt.sourceManifestHash||m.blob.sha256!==receipt.sourceContentHash
        ||m.taskId!==receipt.sourceCreatorTaskId||m.delegationId!==receipt.sourceCreatorDelegationId)
        deny('sketch_receipt_source_integrity');
      const claim=(await db.query(`SELECT * FROM max_external_action_claims WHERE tenant_id=$1 AND idempotency_key=$2 FOR SHARE`,
        [receipt.tenantId,receipt.claimKey])).rows[0];
      if(!claim||claim.task_id!==receipt.publicationTaskId||claim.request_fingerprint!==receipt.claimFingerprint
        ||claim.idempotency_key!==receipt.logicalEffectKey||receipt.effectFingerprint!==receipt.claimFingerprint
        ||claim.action_kind!=='sketch_activate'
        ||!['claimed','dispatch_attempted','provider_acknowledged','outcome_unknown','verified'].includes(claim.state)
        ||(claim.correlation_id||null)!==receipt.providerCorrelationId)deny('sketch_receipt_claim_binding');
      if(await this.publicationAuthority.assertAuthorized({db,auth,receipt,candidate:c,approval:a,task,claim})!==true)
        deny('sketch_receipt_authority_denied');
      payload=await this.stage(fields.tenantId,`receipt:${fields.receiptId}`,payloadBytes);
      receipt=createSketchPublicationReceiptV1({...fields,payload});
      if(await this.publicationAuthority.assertAuthorized({db,auth,receipt,candidate:c,approval:a,task,claim})!==true)
        deny('sketch_receipt_authority_denied');
      const prior=(await db.query(`SELECT receipt FROM sketch_publication_receipts WHERE tenant_id=$1
        AND logical_effect_key=$2`,[receipt.tenantId,receipt.logicalEffectKey])).rows[0];
      if(prior){const old=validateSketchPublicationReceiptV1(prior.receipt);
        if(old.receiptHash!==receipt.receiptHash)deny('sketch_receipt_replay_conflict');
        verifyPayload(await this.privateBlobs.getPrivate({tenantId:old.tenantId,blobId:old.payload.blobId}),old.payload);
        return {receipt:old,replay:true};}
      await db.query(`INSERT INTO sketch_publication_receipts(tenant_id,receipt_id,objective_id,site_id,
        source_revision_id,source_artifact_id,publication_task_id,publication_delegation_id,
        source_creator_task_id,source_creator_delegation_id,candidate_hash,candidate_envelope_hash,
        logical_effect_key,effect_fingerprint,claim_key,claim_fingerprint,operation,destination_id,
        environment_id,provider_correlation_id,payload_blob_id,payload_storage_ref,payload_sha256,
        payload_bytes,receipt,receipt_hash,created_at)
        VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,$20,$21,$22,$23,$24,$25,$26,$27)`,
        [receipt.tenantId,receipt.receiptId,receipt.objectiveId,receipt.siteId,receipt.sourceRevisionId,
          receipt.sourceArtifactId,receipt.publicationTaskId,receipt.publicationDelegationId,
          receipt.sourceCreatorTaskId,receipt.sourceCreatorDelegationId,receipt.candidateHash,
          receipt.candidateEnvelopeHash,receipt.logicalEffectKey,receipt.effectFingerprint,
          receipt.claimKey,receipt.claimFingerprint,receipt.operation,receipt.destinationId,
          receipt.environmentId,receipt.providerCorrelationId,payload.blobId,payload.storageRef,payload.sha256,
          payload.byteLength,JSON.stringify(receipt),receipt.receiptHash,receipt.createdAt]);
      return {receipt,replay:false};
    }).catch(async e=>{
      if(e.code!=='23505')throw e;
      const row=(await this.db.query(`SELECT receipt_id FROM sketch_publication_receipts WHERE tenant_id=$1
        AND logical_effect_key=$2`,[receipt.tenantId,receipt.logicalEffectKey])).rows[0];
      if(!row)deny('sketch_receipt_replay_conflict');
      const prior=await this.read(auth,{tenantId:receipt.tenantId,receiptId:row.receipt_id});
      if(prior.receipt.receiptHash!==receipt.receiptHash)deny('sketch_receipt_replay_conflict');
      return {receipt:prior.receipt,replay:true};
    });
  }
  async read(auth,{tenantId,receiptId}){
    same(auth,tenantId);
    const row=(await this.db.query(`SELECT receipt,receipt_hash,payload_sha256,payload_storage_ref
      FROM sketch_publication_receipts WHERE tenant_id=$1 AND receipt_id=$2`,[tenantId,receiptId])).rows[0];
    if(!row)deny('sketch_receipt_missing');const receipt=validateSketchPublicationReceiptV1(row.receipt);
    if(receipt.receiptHash!==row.receipt_hash||receipt.payload.sha256!==row.payload_sha256
      ||receipt.payload.storageRef!==row.payload_storage_ref)deny('sketch_receipt_integrity');
    const bytes=await this.privateBlobs.getPrivate({tenantId,blobId:receipt.payload.blobId});verifyPayload(bytes,receipt.payload);
    return {receipt,bytes};
  }
  async verify(auth,{fields,evidenceBytes,fence}){
    if(!process.env.NODE_TEST_CONTEXT||auth?.fixtureOnly!==true)deny('sketch_receipt_not_activated');
    same(auth,fields?.tenantId);if(!fence?.ownershipToken||!Number.isSafeInteger(fence.fenceEpoch))deny('sketch_receipt_stale_fence');
    bytesOk(evidenceBytes);
    let evidence={blobId:`verification:${fields.eventId}`,storageRef:'private:pending',
      sha256:sha256(evidenceBytes),byteLength:evidenceBytes.length,mimeType:'application/json'};
    let event=createSketchPublicationVerificationEventV1({...fields,evidence});
    return tx(this.db,async db=>{
      const receipt=(await db.query(`SELECT receipt FROM sketch_publication_receipts WHERE tenant_id=$1
        AND receipt_id=$2`,[event.tenantId,event.receiptId])).rows[0];
      if(!receipt)deny('sketch_receipt_missing');
      const r=validateSketchPublicationReceiptV1(receipt.receipt);
      if(r.siteId!==event.siteId||r.publicationTaskId!==event.publicationTaskId
        ||r.sourceCreatorTaskId===event.verificationTaskId
        ||r.sourceCreatorDelegationId===event.verificationDelegationId)
        deny('sketch_receipt_verification_binding');
      const task=(await db.query(`SELECT * FROM max_durable_execution_tasks WHERE tenant_id=$1 AND id=$2 FOR UPDATE`,
        [event.tenantId,event.verificationTaskId])).rows[0];
      if(!task||task.objective_id!==r.objectiveId||task.state!=='running'
        ||task.ownership_token!==fence.ownershipToken||Number(task.fence_epoch)!==fence.fenceEpoch
        ||!task.lease_expires_at||new Date(task.lease_expires_at).getTime()<=Date.now())deny('sketch_receipt_stale_fence');
      const delegation=(await db.query('SELECT * FROM specialist_delegations WHERE tenant_id=$1 AND id=$2',
        [event.tenantId,event.verificationDelegationId])).rows[0];
      if(!delegation||delegation.specialist!=='sketch'||delegation.capability!=='visual_evaluation'
        ||delegation.authority!=='observe')deny('sketch_receipt_verification_delegation');
      if(await this.verificationAuthority.assertAuthorized({db,auth,event,receipt:r,task})!==true)
        deny('sketch_receipt_verifier_denied');
      evidence=await this.stage(fields.tenantId,`verification:${fields.eventId}`,evidenceBytes);
      event=createSketchPublicationVerificationEventV1({...fields,evidence});
      if(await this.verificationAuthority.assertAuthorized({db,auth,event,receipt:r,task})!==true)
        deny('sketch_receipt_verifier_denied');
      const prior=(await db.query(`SELECT verification_event FROM sketch_publication_verification_events
        WHERE tenant_id=$1 AND receipt_id=$2 AND logical_verification_key=$3`,
        [event.tenantId,event.receiptId,event.logicalVerificationKey])).rows[0];
      if(prior){const old=validateSketchPublicationVerificationEventV1(prior.verification_event);
        if(old.eventHash!==event.eventHash)deny('sketch_receipt_replay_conflict');
        verifyPayload(await this.privateBlobs.getPrivate({tenantId:old.tenantId,blobId:old.evidence.blobId}),old.evidence);
        return {event:old,replay:true};}
      await db.query(`INSERT INTO sketch_publication_verification_events(tenant_id,event_id,receipt_id,site_id,
        publication_task_id,verification_task_id,verification_delegation_id,verifier_id,logical_verification_key,
        verdict,evidence_blob_id,evidence_storage_ref,evidence_sha256,evidence_bytes,observed_at,
        verification_event,event_hash) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17)`,
        [event.tenantId,event.eventId,event.receiptId,event.siteId,event.publicationTaskId,
          event.verificationTaskId,event.verificationDelegationId,event.verifierId,event.logicalVerificationKey,
          event.verdict,evidence.blobId,evidence.storageRef,evidence.sha256,evidence.byteLength,
          event.observedAt,JSON.stringify(event),event.eventHash]);
      return {event,replay:false};
    }).catch(async e=>{
      if(e.code!=='23505')throw e;
      const row=(await this.db.query(`SELECT event_id FROM sketch_publication_verification_events
        WHERE tenant_id=$1 AND receipt_id=$2 AND logical_verification_key=$3`,
        [event.tenantId,event.receiptId,event.logicalVerificationKey])).rows[0];
      if(!row)deny('sketch_receipt_replay_conflict');
      const old=await this.readVerification(auth,{tenantId:event.tenantId,eventId:row.event_id});
      if(old.event.eventHash!==event.eventHash)deny('sketch_receipt_replay_conflict');
      return {event:old.event,replay:true};
    });
  }
  async readVerification(auth,{tenantId,eventId}){
    same(auth,tenantId);const row=(await this.db.query(`SELECT verification_event,event_hash,evidence_sha256
      FROM sketch_publication_verification_events WHERE tenant_id=$1 AND event_id=$2`,[tenantId,eventId])).rows[0];
    if(!row)deny('sketch_receipt_verification_missing');
    const event=validateSketchPublicationVerificationEventV1(row.verification_event);
    if(event.eventHash!==row.event_hash||event.evidence.sha256!==row.evidence_sha256)deny('sketch_receipt_verification_integrity');
    const bytes=await this.privateBlobs.getPrivate({tenantId,blobId:event.evidence.blobId});verifyPayload(bytes,event.evidence);
    return {event,bytes};
  }
  async status(auth,{tenantId,receiptId}){
    const {receipt}=await this.read(auth,{tenantId,receiptId});
    const claim=(await this.db.query(`SELECT state FROM max_external_action_claims WHERE tenant_id=$1 AND idempotency_key=$2`,
      [tenantId,receipt.claimKey])).rows[0];
    const rows=(await this.db.query(`SELECT event_id FROM sketch_publication_verification_events
      WHERE tenant_id=$1 AND receipt_id=$2 ORDER BY observed_at,event_id`,[tenantId,receiptId])).rows;
    const events=[];let evidenceUnavailable=false;
    for(const row of rows){try{events.push((await this.readVerification(auth,{tenantId,eventId:row.event_id})).event);}
      catch(_){evidenceUnavailable=true;break;}}
    const latest=events.at(-1)||null;
    const journalRecord=this.journal?await this.journal.get({tenantId,candidateHash:receipt.candidateHash}):null;
    const v=journalRecord?.verification;
    const observedLive=Boolean(v&&['verified','contradicted'].includes(v.state)
      &&v.tenantId===tenantId&&v.objectiveId===receipt.objectiveId&&v.siteId===receipt.siteId
      &&v.destinationId===receipt.destinationId&&v.environmentId===receipt.environmentId
      &&v.candidateHash===receipt.candidateHash&&v.deploymentId===journalRecord.deploymentId
      &&v.checks?.destination===true&&v.checks?.liveIdentity===true&&v.checks?.source===true
      &&fingerprint(Object.fromEntries(Object.entries(v).filter(([key])=>key!=='evidenceHash')))===v.evidenceHash);
    const verified=!evidenceUnavailable&&latest?.verdict==='verified'&&v?.state==='verified';
    const state=publicationStateFromEvidence(claim?.state,{observedLive,verified,
      rollbackUnderReview:journalRecord?.state==='rollback_under_review'});
    return Object.freeze({receiptId,tenantId,objectiveId:receipt.objectiveId,siteId:receipt.siteId,
      sourceRevisionId:receipt.sourceRevisionId,candidateHash:receipt.candidateHash,
      state,verified:state==='verified',claimState:claim?.state||'missing',latestEventId:latest?.eventId||null,
      evidenceUnavailable});
  }
  async latestStatus(auth,{tenantId,objectiveId,siteId,sourceRevisionId,candidateHash}){
    same(auth,tenantId);
    const row=(await this.db.query(`SELECT receipt_id FROM sketch_publication_receipts WHERE tenant_id=$1
      AND objective_id=$2 AND site_id=$3 AND source_revision_id=$4 AND candidate_hash=$5
      ORDER BY created_at DESC,receipt_id DESC LIMIT 1`,
      [tenantId,objectiveId,siteId,sourceRevisionId,candidateHash])).rows[0];
    return row?this.status(auth,{tenantId,receiptId:row.receipt_id}):null;
  }
  /** Classification only. Provider-specific deletion and retention policy are not selected. */
  async cleanupEligibility(auth,{tenantId,blobId,taskId,claimKey}){
    same(auth,tenantId);
    if(typeof blobId!=='string'||!(/^(receipt|verification):[A-Za-z0-9._:-]+$/.test(blobId)))
      deny('sketch_receipt_cleanup_identity_invalid');
    const refs=(await this.db.query(`SELECT
      (SELECT count(*)::int FROM sketch_publication_receipts WHERE tenant_id=$1 AND payload_blob_id=$2) AS receipts,
      (SELECT count(*)::int FROM sketch_publication_verification_events WHERE tenant_id=$1 AND evidence_blob_id=$2) AS verifications`,
      [tenantId,blobId])).rows[0];
    if(refs.receipts||refs.verifications)return Object.freeze({eligible:false,reason:'retained_reference'});
    const task=(await this.db.query('SELECT state FROM max_durable_execution_tasks WHERE tenant_id=$1 AND id=$2',
      [tenantId,taskId])).rows[0];
    const claim=(await this.db.query('SELECT state,task_id FROM max_external_action_claims WHERE tenant_id=$1 AND idempotency_key=$2',
      [tenantId,claimKey])).rows[0];
    // No durable staging identity or approved retention provider exists yet.
    // Even a terminal claim cannot prove that an orphaned blob is unrelated to
    // another interrupted effect, so this interface never authorizes deletion.
    return Object.freeze({eligible:false,reason:task&&claim&&claim.task_id===taskId
      &&['abandoned_not_dispatched','failed_definitive'].includes(claim.state)
      ?'requires_durable_stage_proof':'retain_unresolved'});
  }
}
module.exports={SketchPublicationReceiptStore,publicationStateFromEvidence};
