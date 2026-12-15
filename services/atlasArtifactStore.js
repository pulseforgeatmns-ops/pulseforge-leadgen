'use strict';

// Isolated ATLAS-PERSIST-002 library. No capability registration or route uses it.
const { resolveMissionRuntimeOwner } = require('../packages/acquisition-mission/MissionRuntimeOwnership');
const contracts = require('./atlasCanonicalContracts');
const { PROFILE, canonical, hashPreimage, preimage, sortRefs, instant } = contracts;
const { validate: validatePayload, evidence: validateEvidence, OWNERS } = require('./atlasArtifactValidators');
const {compare:compareCosmetic}=require('./atlasCosmeticDiff');
const REF_KEYS = ['tenantId', 'missionId', 'logicalId', 'physicalId', 'artifactType', 'version', 'digest'];
const PACKAGE_ROLES = Object.freeze({
  'atlas.publication_package': ['objective', 'article', 'atlas_review', 'paige_dispositions'],
  'atlas.outreach_package': ['objective', 'qualification', 'scout_contact', 'recipient', 'sender', 'authorization',
    'paige_pitch', 'emmett_item', 'emmett_assessment'],
});
const PACKAGE_ROLE_TYPES = Object.freeze({
  objective: 'max.objective', article: 'paige.article_draft', atlas_review: 'atlas.seo_review',
  paige_dispositions: 'paige.finding_dispositions', qualification: 'atlas.publication_qualification',
  scout_contact: 'scout.verified_contact', paige_pitch: 'paige.outreach_pitch',
  emmett_item: 'emmett.prepared_item', emmett_assessment: 'emmett.safety_assessment',
  contribution: 'paige.editorial_contribution',
  review_applicability:'max.seo_review_applicability_decision',
  recipient: 'max.recipient_identity', sender: 'max.sender_identity', authorization: 'max.contact_authorization',
});

function fail(code) { const error = new Error(code); error.code = code; throw error; }
function requiredString(value, name) {
  if (typeof value !== 'string' || !value.trim()) fail(`atlas_${name}_required`);
  return value;
}
function digest(value) { return hashPreimage(value.schema ? value : preimage(value)); }
function assertRef(ref, tenantId, missionId) {
  if (!ref || typeof ref !== 'object') fail('atlas_reference_invalid');
  for (const key of REF_KEYS) if (ref[key] == null) fail(`atlas_reference_${key}_missing`);
  if (ref.tenantId !== tenantId || ref.missionId !== missionId) fail('atlas_reference_scope_invalid');
  if (!Number.isSafeInteger(ref.version) || ref.version < 1 || !contracts.DIGEST.test(ref.digest)) fail('atlas_reference_invalid');
  if (!Array.isArray(ref.inputRefs) || (ref.version > 1 && !ref.parent) || (ref.version === 1 && ref.parent != null))
    fail('atlas_reference_invalid');
}
function assertPackage(content, objective) {
  const roles = PACKAGE_ROLES[content.artifactType];
  if (!roles) return;
  const p = content.payload;
  if (!p || p.packageType !== content.artifactType || p.objective !== objective) fail('atlas_package_identity_invalid');
  if (canonical(p.bindings) !== canonical(content.dependencies)) fail('atlas_package_binding_mismatch');
  const present = content.dependencies.map((r) => r.role);
  if (new Set(present).size !== present.length || roles.some((r) => !present.includes(r))
    || present.some((r) => !roles.includes(r)
      && !(content.artifactType === 'atlas.outreach_package' && r === 'contribution')
      && !(content.artifactType === 'atlas.publication_package' && r === 'review_applicability')))
    fail('atlas_package_dependencies_invalid');
  for (const ref of content.dependencies) {
    if (ref.artifactType !== PACKAGE_ROLE_TYPES[ref.role]) fail('atlas_package_dependency_type_invalid');
  }
  const fields = content.artifactType === 'atlas.publication_package'
    ? ['siteId', 'publicationPath', 'canonicalUrl', 'title', 'metadata', 'internalLinkPlan',
      'blockingFindingIds', 'validationEvidenceRefs', 'presentedAt']
    : ['publicationUrl', 'recipient', 'sender', 'targetUrl', 'contactRestrictions', 'contactAuthorization',
      'assessmentObservedAt', 'unresolvedBlockers', 'presentedAt'];
  for (const field of fields) if (p[field] == null || (typeof p[field] === 'string' && !p[field])) fail(`atlas_package_${field}_missing`);
  if (Object.keys(p).some((key) => !['packageType', 'objective', 'bindings', ...fields].includes(key)))
    fail('atlas_package_extra_field');
  if (content.artifactType === 'atlas.publication_package'
      && (!Array.isArray(p.internalLinkPlan) || !Array.isArray(p.blockingFindingIds)
          || !Array.isArray(p.validationEvidenceRefs) || typeof p.metadata !== 'object' || p.metadata === null))
    fail('atlas_publication_package_shape_invalid');
  if (content.artifactType === 'atlas.outreach_package'
      && (!Array.isArray(p.contactRestrictions) || !Array.isArray(p.unresolvedBlockers)))
    fail('atlas_outreach_package_shape_invalid');
  if (content.artifactType === 'atlas.outreach_package' && p.contactAuthorization !== 'authorized_for_preparation')
    fail('atlas_contact_authorization_missing');
}
function sameRef(value, ref) {
  return value && REF_KEYS.every((key) => value[key] === ref[key]);
}
async function assertPackageRelations(client, content) {
  if (!PACKAGE_ROLES[content.artifactType]) return;
  const bound = {};
  for (const ref of content.dependencies) {
    const row = (await client.query('SELECT * FROM atlas_artifact_versions WHERE physical_id=$1', [ref.physicalId])).rows[0];
    if (!row || row.tenant_id !== content.tenantId || row.mission_id !== content.missionId
        || row.content_digest !== ref.digest || row.artifact_type !== ref.artifactType) fail('atlas_package_dependency_invalid');
    bound[ref.role] = { ref, value: verifyRow(row).content.payload };
  }
  const value = (role) => bound[role]?.value;
  const ref = (role) => bound[role]?.ref;
  if (value('objective')?.objective !== content.payload.objective) fail('atlas_package_objective_mismatch');
  if (content.artifactType === 'atlas.publication_package') {
    const carry=ref('review_applicability');
    if ((carry ? !sameRef(value('review_applicability')?.originalDraftRef,value('atlas_review')?.draftRef)
          || !sameRef(value('review_applicability')?.revisedDraftRef,ref('article'))
          || !sameRef(value('review_applicability')?.reviewRef,ref('atlas_review'))
          : !sameRef(value('atlas_review')?.draftRef,ref('article')))
        || !sameRef(value('paige_dispositions')?.reviewRef, ref('atlas_review'))
        || value('article')?.title !== content.payload.title
        || canonical(value('article')?.metadata) !== canonical(content.payload.metadata)
        || value('article')?.siteId !== content.payload.siteId
        || value('article')?.publicationPath !== content.payload.publicationPath
        || value('article')?.canonicalUrl !== content.payload.canonicalUrl)
      fail('atlas_publication_package_relation_invalid');
    if(carry)await validateCarryDecision(client,carry,content.tenantId,content.missionId);
  } else {
    const p = content.payload;
    if (value('qualification')?.publicationUrl !== p.publicationUrl
        || value('qualification')?.targetUrl !== p.targetUrl
        || value('scout_contact')?.recipient !== p.recipient
        || !sameRef(value('paige_pitch')?.contactRef, ref('scout_contact'))
        || value('paige_pitch')?.recipient !== p.recipient
        || value('paige_pitch')?.targetUrl !== p.targetUrl
        || !sameRef(value('emmett_item')?.pitchRef, ref('paige_pitch'))
        || !sameRef(value('emmett_item')?.contactRef, ref('scout_contact'))
        || value('emmett_item')?.recipient !== p.recipient
        || value('emmett_item')?.sender !== p.sender
        || value('emmett_item')?.targetUrl !== p.targetUrl
        || !sameRef(value('emmett_assessment')?.itemRef, ref('emmett_item'))
        || value('emmett_assessment')?.status !== 'clear'
        || !['proceed', 'slow'].includes(value('emmett_assessment')?.governorObservation)
        || value('emmett_assessment')?.observedAt !== p.assessmentObservedAt
        || Boolean(ref('contribution')) !== Boolean(value('emmett_item')?.contributionRef)
        || (ref('contribution') && !sameRef(value('emmett_item')?.contributionRef, ref('contribution'))))
      fail('atlas_outreach_package_relation_invalid');
  }
}
async function validateCarryDecision(client,ref,tenantId,missionId){
  const invalidations=(await client.query(`SELECT * FROM atlas_artifact_versions WHERE tenant_id=$1
    AND mission_id=$2 AND artifact_type='max.mission_audit_event'`,[tenantId,missionId])).rows;
  for(const event of invalidations){
    const payload=verifyRow(event).content.payload;
    if(payload.kind==='seo_review_applicability_invalidated'
        &&sameRef(payload.decisionRef,ref))fail('atlas_review_applicability_invalidated');
  }
  const row=(await client.query('SELECT * FROM atlas_artifact_versions WHERE physical_id=$1',[ref.physicalId])).rows[0];
  if(!row||row.tenant_id!==tenantId||row.mission_id!==missionId||row.content_digest!==ref.digest)
    fail('atlas_review_applicability_invalid');
  const decision=verifyRow(row).content.payload;
  const lookup=async(r,type)=>{
    if(!r||r.tenantId!==tenantId||r.missionId!==missionId||r.artifactType!==type)
      fail('atlas_review_applicability_invalid');
    const found=(await client.query('SELECT * FROM atlas_artifact_versions WHERE physical_id=$1',[r.physicalId])).rows[0];
    if(!found||found.content_digest!==r.digest||found.tenant_id!==tenantId||found.mission_id!==missionId)
      fail('atlas_review_applicability_invalid');
    return verifyRow(found).content;
  };
  const original=await lookup(decision.originalDraftRef,'paige.article_draft');
  const previous=await lookup(decision.previousDraftRef,'paige.article_draft');
  const revised=await lookup(decision.revisedDraftRef,'paige.article_draft');
  const review=await lookup(decision.reviewRef,'atlas.seo_review');
  const audit=await lookup(decision.auditEventRef,'max.mission_audit_event');
  if(!sameRef(review.payload.draftRef,decision.originalDraftRef)
      ||review.payload.assessment!=='clear'||review.payload.findings.length
      ||original.logicalId!==previous.logicalId||original.logicalId!==revised.logicalId
      ||revised.version!==previous.version+1||!sameRef(revised.parent,decision.previousDraftRef)
      ||revised.version-original.version<1||revised.version-original.version>2
      ||audit.payload.kind!=='seo_review_applicability_authorized'
      ||audit.payload.decisionId!==decision.decisionId
      ||audit.payload.authorizationRef!==decision.authorizationRef
      ||audit.payload.actor!=='max')fail('atlas_review_applicability_invalid');
  const step=compareCosmetic(previous.payload,revised.payload,previous.contentDigest||decision.previousDraftRef.digest,
    decision.revisedDraftRef.digest);
  const cumulative=compareCosmetic(original.payload,revised.payload,decision.originalDraftRef.digest,
    decision.revisedDraftRef.digest);
  if(canonical(step)!==canonical(decision.stepDiff)||canonical(cumulative)!==canonical(decision.cumulativeDiff))
    fail('atlas_review_applicability_diff_invalid');
  if(revised.version-original.version===1){if(decision.previousDecisionRef)fail('atlas_review_applicability_chain_invalid');}
  else{
    if(!decision.previousDecisionRef)fail('atlas_review_applicability_chain_invalid');
    const prior=await lookup(decision.previousDecisionRef,'max.seo_review_applicability_decision');
    if(!sameRef(prior.payload.originalDraftRef,decision.originalDraftRef)
        ||!sameRef(prior.payload.revisedDraftRef,decision.previousDraftRef)
        ||!sameRef(prior.payload.reviewRef,decision.reviewRef))fail('atlas_review_applicability_chain_invalid');
    await validateCarryDecision(client,decision.previousDecisionRef,tenantId,missionId);
  }
}
async function assertNewReviewDecision(client,content){
  const p=content.payload;
  const lookup=async(ref,type)=>{
    if(!ref||ref.artifactType!==type||ref.tenantId!==content.tenantId
        ||ref.missionId!==content.missionId)fail('atlas_review_decision_reference_invalid');
    const row=(await client.query('SELECT * FROM atlas_artifact_versions WHERE physical_id=$1',
      [ref.physicalId])).rows[0];
    if(!row||row.tenant_id!==content.tenantId||row.mission_id!==content.missionId
        ||row.content_digest!==ref.digest)fail('atlas_review_decision_reference_invalid');
    const verified=verifyRow(row);
    if(!sameRef(verified.ref,ref))fail('atlas_review_decision_reference_invalid');
    return verified.content;
  };
  const original=await lookup(p.originalDraftRef,'paige.article_draft');
  const previous=await lookup(p.previousDraftRef,'paige.article_draft');
  const revised=await lookup(p.revisedDraftRef,'paige.article_draft');
  const review=await lookup(p.reviewRef,'atlas.seo_review');
  const audit=await lookup(p.auditEventRef,'max.mission_audit_event');
  if(!sameRef(review.payload.draftRef,p.originalDraftRef)||review.payload.assessment!=='clear'
      ||review.payload.findings.length||original.logicalId!==previous.logicalId
      ||original.logicalId!==revised.logicalId||revised.version!==previous.version+1
      ||!sameRef(revised.parent,p.previousDraftRef)||revised.version-original.version<1
      ||revised.version-original.version>2||audit.payload.kind!=='seo_review_applicability_authorized'
      ||audit.payload.actor!=='max'||audit.payload.decisionId!==p.decisionId
      ||audit.payload.authorizationRef!==p.authorizationRef
      ||canonical(audit.payload.evidenceRefs)!==canonical(content.evidence))
    fail('atlas_review_decision_relation_invalid');
  const step=compareCosmetic(previous.payload,revised.payload,p.previousDraftRef.digest,p.revisedDraftRef.digest);
  const cumulative=compareCosmetic(original.payload,revised.payload,p.originalDraftRef.digest,p.revisedDraftRef.digest);
  if(canonical(step)!==canonical(p.stepDiff)||canonical(cumulative)!==canonical(p.cumulativeDiff))
    fail('atlas_review_decision_diff_invalid');
  if(revised.version-original.version===1){if(p.previousDecisionRef)
    fail('atlas_review_decision_chain_invalid');}
  else{
    const prior=await lookup(p.previousDecisionRef,'max.seo_review_applicability_decision');
    if(!sameRef(prior.payload.originalDraftRef,p.originalDraftRef)
        ||!sameRef(prior.payload.revisedDraftRef,p.previousDraftRef)
        ||!sameRef(prior.payload.reviewRef,p.reviewRef))fail('atlas_review_decision_chain_invalid');
    await validateCarryDecision(client,p.previousDecisionRef,content.tenantId,content.missionId);
  }
}
function refFrom(row) {
  const wrapper = JSON.parse(row.canonical_json);
  const value = { tenantId: row.tenant_id, missionId: row.mission_id, logicalId: row.logical_id,
    physicalId: row.physical_id, artifactType: row.artifact_type, version: row.version,
    digest: row.content_digest, inputRefs: wrapper.dependencies };
  if (row.version > 1) value.parent = wrapper.parent;
  return value;
}
function verifyRow(row) {
  if (!row) fail('atlas_artifact_missing');
  const value = JSON.parse(row.canonical_json);
  if (!OWNERS[value.artifactType]?.includes(value.responsibleActor)) fail('atlas_specialist_owner_invalid');
  if (canonical(contracts.normalizeTimestamps(value)) !== canonical(value)
      || canonical(value) !== row.canonical_json || canonical(preimage(value)) !== row.preimage_json
      || hashPreimage(preimage(value)) !== row.content_digest || row.digest_profile !== PROFILE)
    fail('atlas_artifact_integrity_failed');
  const ref = refFrom(row);
  for (const [key, expected] of Object.entries(ref)) {
    if (key === 'digest' || key === 'inputRefs' || key === 'parent') continue;
    if (value[key] !== expected) fail('atlas_artifact_binding_failed');
  }
  if (canonical(value.parent) !== canonical(ref.parent || null)) fail('atlas_artifact_binding_failed');
  if (canonical(value.dependencies) !== canonical(row.dependency_refs)
      || canonical(value.evidence) !== canonical(row.evidence_refs)) fail('atlas_artifact_binding_failed');
  if (!PACKAGE_ROLES[value.artifactType]) validatePayload(value.artifactType, value.payload,
    { tenantId: value.tenantId, missionId: value.missionId, dependencies: value.dependencies, evidence: value.evidence });
  return { ref, content: value, createdAt: row.created_at };
}
async function missionFor(client, context) {
  const { tenantId, missionId } = context;
  requiredString(tenantId, 'tenant'); requiredString(missionId, 'mission');
  if (context.authorized !== true || !context.principalId || !Array.isArray(context.permissions))
    fail('atlas_authorization_required');
  const result = await client.query('SELECT * FROM acquisition_missions WHERE id = $1 AND tenant_id = $2',
    [missionId, tenantId]);
  const row = result.rows[0];
  if (!row) fail('atlas_mission_scope_invalid');
  const mission = { ...row.payload, id: row.id, stage: row.stage };
  if (resolveMissionRuntimeOwner(mission) !== 'amo' || row.payload?.runtimeOwner !== 'amo'
      || context.runtimeOwner !== 'amo') fail('atlas_runtime_owner_invalid');
  if (context.objective !== row.objective) fail('atlas_objective_invalid');
  return row;
}
async function read(client, context, physicalId) {
  await missionFor(client, context);
  const result = await client.query('SELECT * FROM atlas_artifact_versions WHERE physical_id=$1 AND tenant_id=$2 AND mission_id=$3',
    [physicalId, context.tenantId, context.missionId]);
  return verifyRow(result.rows[0]);
}
async function write(pool, context, input) {
  const client = await pool.connect();
  let bytes;
  let preimageBytes;
  try {
    await client.query('BEGIN');
    if (context.assertWrite) await context.assertWrite(client);
    const mission = await missionFor(client, context);
    const { tenantId, missionId } = context;
    requiredString(input.physicalId, 'physical_id'); requiredString(input.logicalId, 'logical_id');
    requiredString(input.artifactType, 'artifact_type'); requiredString(input.responsibleActor, 'responsible_actor');
    if (!OWNERS[input.artifactType]?.includes(input.responsibleActor)) fail('atlas_specialist_owner_invalid');
    if (!Number.isSafeInteger(input.version) || input.version < 1) fail('atlas_version_invalid');
    const dependencies = sortRefs(input.dependencies || [], 'input_refs');
    const evidence = sortRefs((input.evidence || []).map((item) => contracts.normalizeTimestamps(item)), 'evidence_refs');
    if (!Array.isArray(dependencies) || !Array.isArray(evidence)) fail('atlas_references_invalid');
    for (const ref of dependencies) assertRef(ref, tenantId, missionId);
    for (const ref of evidence) validateEvidence(ref, { tenantId, missionId });
    const parentRow = input.parentPhysicalId
      ? (await client.query('SELECT * FROM atlas_artifact_versions WHERE physical_id=$1', [input.parentPhysicalId])).rows[0] : null;
    const parent = parentRow ? refFrom(parentRow) : null;
    if (PACKAGE_ROLES[input.artifactType]
        && canonical(sortRefs(input.payload?.bindings || [], 'package_bindings')) !== canonical(dependencies))
      fail('atlas_package_binding_mismatch');
    const normalizedPayload = contracts.normalizeTimestamps(input.payload);
    const payload = PACKAGE_ROLES[input.artifactType]
      ? { ...normalizedPayload, bindings: dependencies } : normalizedPayload;
    const content = { tenantId, missionId, physicalId: input.physicalId, logicalId: input.logicalId,
      artifactType: input.artifactType, version: input.version, parentPhysicalId: input.parentPhysicalId || null,
      parent, createdAt: instant(input.createdAt), dependencies, evidence,
      responsibleActor: input.responsibleActor, payload };
    if (!PACKAGE_ROLES[content.artifactType]) validatePayload(content.artifactType, content.payload,
      { tenantId, missionId, dependencies, evidence });
    if(content.artifactType==='max.seo_review_applicability_decision'
        ||(content.artifactType==='max.mission_audit_event'
          &&['seo_review_applicability_authorized','seo_review_applicability_invalidated']
            .includes(content.payload.kind))){
      if(!context.permissions.includes('review.applicability.decide')||context.principalId!=='max'
          ||context.runtimeOwner!=='amo'||!context.authorizationRef
          ||context.authorizationRef!==content.payload.authorizationRef)
        fail('atlas_review_authority_invalid');
    }
    if (content.artifactType === 'max.approval_decision') {
      if (!context.permissions.includes('approval.decide') || !context.approvedBy
          || content.payload.approverId !== context.approvedBy) fail('atlas_approval_authority_invalid');
      const packageRef = content.payload.packageRef;
      const packageRow = (await client.query(`SELECT * FROM atlas_artifact_versions
        WHERE physical_id=$1 AND tenant_id=$2 AND mission_id=$3`,
      [packageRef.physicalId, tenantId, missionId])).rows[0];
      if (!packageRow || packageRow.content_digest !== packageRef.digest
          || !PACKAGE_ROLES[packageRow.artifact_type]
          || content.payload.kind !== (packageRow.artifact_type === 'atlas.publication_package' ? 'publication' : 'outreach')
          || content.payload.expectedPackageDigest !== packageRow.content_digest)
        fail('atlas_approval_package_invalid');
      const packageContent = verifyRow(packageRow).content;
      const lockKeys = [packageRef, ...packageContent.dependencies]
        .map((ref) => [tenantId, missionId, ref.logicalId].join('\u001f')).sort();
      for (const lockKey of [...new Set(lockKeys)])
        await client.query('SELECT pg_advisory_xact_lock(hashtextextended($1, 917))', [lockKey]);
      const status = await packageApplicability(client, context, packageRef.physicalId);
      if (!status.applicable) fail('atlas_approval_package_invalidated');
      const blockers = packageContent.payload;
      if (content.payload.decision === 'approved_for_internal_handoff'
          && ((blockers.blockingFindingIds || blockers.unresolvedBlockers || []).length > 0))
        fail('atlas_approval_blocked');
    }
    assertPackage(content, mission.objective);
    if(content.artifactType==='max.seo_review_applicability_decision')
      await assertNewReviewDecision(client,content);
    await assertPackageRelations(client, content);
    bytes = canonical(content);
    preimageBytes = canonical(preimage(content));
    const hash = digest(content);
    const existing = (await client.query('SELECT * FROM atlas_artifact_versions WHERE physical_id=$1', [input.physicalId])).rows[0];
    if (existing) {
      const checked = verifyRow(existing);
      if (existing.tenant_id !== tenantId || existing.mission_id !== missionId || existing.canonical_json !== bytes
          || existing.preimage_json !== preimageBytes
          || existing.content_digest !== hash || existing.responsible_actor !== input.responsibleActor) fail('atlas_replay_conflict');
      await client.query('COMMIT');
      return { ...checked, replay: true };
    }
    await client.query(`INSERT INTO atlas_artifact_versions
      (physical_id,tenant_id,mission_id,logical_id,artifact_type,version,parent_physical_id,canonical_json,
       preimage_json,content_digest,digest_profile,dependency_refs,evidence_refs,responsible_actor,created_at)
       VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12::jsonb,$13::jsonb,$14,$15)`,
      [input.physicalId, tenantId, missionId, input.logicalId, input.artifactType, input.version,
        input.parentPhysicalId || null, bytes, preimageBytes, hash, PROFILE,
        JSON.stringify(dependencies), JSON.stringify(evidence), input.responsibleActor, content.createdAt]);
    const inserted = (await client.query('SELECT * FROM atlas_artifact_versions WHERE physical_id=$1', [input.physicalId])).rows[0];
    if (inserted.canonical_json !== bytes || inserted.preimage_json !== preimageBytes
        || inserted.content_digest !== hash) fail('atlas_readback_mismatch');
    const verified = verifyRow(inserted);
    await client.query('COMMIT');
    return { ...verified, replay: false };
  } catch (error) {
    await client.query('ROLLBACK');
    if (error.code === '23505') {
      // The unique index may have settled a concurrent identical physical-ID
      // replay. Compare the committed row, never infer equality from conflict.
      const current = (await pool.query('SELECT * FROM atlas_artifact_versions WHERE physical_id=$1', [input.physicalId])).rows[0];
      if (current) {
        const replay = verifyRow(current);
        if (current.tenant_id === context.tenantId && current.mission_id === context.missionId
            && current.canonical_json === bytes && current.preimage_json === preimageBytes
            && current.responsible_actor === input.responsibleActor)
          return { ...replay, replay: true };
      }
      fail('atlas_version_conflict');
    }
    throw error;
  } finally { client.release(); }
}
async function packageApplicability(client, context, physicalId) {
  const stored = await read(client, context, physicalId);
  if (!PACKAGE_ROLES[stored.ref.artifactType]) fail('atlas_not_approval_package');
  const latestPackage = (await client.query(`SELECT physical_id FROM atlas_artifact_versions
    WHERE tenant_id=$1 AND mission_id=$2 AND logical_id=$3 ORDER BY version DESC LIMIT 1`,
  [context.tenantId, context.missionId, stored.ref.logicalId])).rows[0];
  if (latestPackage?.physical_id !== physicalId) return { applicable: false, reason: 'package_superseded' };
  for (const ref of stored.content.dependencies) {
    const latest = (await client.query(`SELECT physical_id FROM atlas_artifact_versions
      WHERE tenant_id=$1 AND mission_id=$2 AND logical_id=$3 ORDER BY version DESC LIMIT 1`,
    [context.tenantId, context.missionId, ref.logicalId])).rows[0];
    if (latest?.physical_id !== ref.physicalId) return { applicable: false, reason: 'dependency_changed', role: ref.role };
  }
  const decision=stored.content.dependencies.find((ref)=>ref.role==='review_applicability');
  if(decision){
    const audits=(await client.query(`SELECT * FROM atlas_artifact_versions WHERE tenant_id=$1 AND mission_id=$2
      AND artifact_type='max.mission_audit_event'`,[context.tenantId,context.missionId])).rows;
    for(const audit of audits){
      const checked=verifyRow(audit).content.payload;
      if(checked.kind==='seo_review_applicability_invalidated'
          &&sameRef(checked.decisionRef,decision))
        return {applicable:false,reason:'review_applicability_invalidated'};
    }
    try{await validateCarryDecision(client,decision,context.tenantId,context.missionId);}
    catch(error){if(error.code==='atlas_review_applicability_invalidated')
      return {applicable:false,reason:'review_applicability_invalidated'};
      throw error;}
  }
  const mission = await missionFor(client, context);
  if (stored.content.payload.objective !== mission.objective) return { applicable: false, reason: 'objective_changed' };
  return { applicable: true, packageRef: stored.ref };
}
function createStore(pool, resolveAuthorizedContext, resolveAuditContext) {
  if (!pool || typeof resolveAuthorizedContext !== 'function') fail('atlas_trusted_scope_resolver_required');
  async function scope(request, operation) {
    const context = await resolveAuthorizedContext(request, operation);
    if (!context || context.authorized !== true || !context.principalId
        || !Array.isArray(context.permissions) || !context.permissions.includes(operation))
      fail('atlas_authorization_required');
    return context;
  }
  return Object.freeze({
    write: async (request, input) => write(pool,
      await scope(request, input?.artifactType === 'max.approval_decision' ? 'approval.decide'
        : input?.artifactType==='max.seo_review_applicability_decision'
          ||(input?.artifactType==='max.mission_audit_event'
            &&['seo_review_applicability_authorized','seo_review_applicability_invalidated']
              .includes(input.payload?.kind))
          ? 'review.applicability.decide':'artifact.write'), input),
    read: async (request, physicalId) => read(pool, await scope(request, 'artifact.read'), physicalId),
    packageApplicability: async (request, physicalId) => packageApplicability(pool, await scope(request, 'package.inspect'), physicalId),
    readRetained: async (request, physicalId) => {
      if (typeof resolveAuditContext !== 'function') fail('atlas_audit_authorization_required');
      const audit = await resolveAuditContext(request);
      if (!audit || audit.auditAuthorized !== true || !audit.principalId
          || !Array.isArray(audit.permissions) || !audit.permissions.includes('audit.read'))
        fail('atlas_audit_authorization_required');
      requiredString(audit.tenantId, 'tenant'); requiredString(audit.missionId, 'mission');
      const result = await pool.query(`SELECT * FROM atlas_artifact_versions
        WHERE physical_id=$1 AND tenant_id=$2 AND mission_id=$3`,
      [physicalId, audit.tenantId, audit.missionId]);
      return verifyRow(result.rows[0]);
    },
  });
}
module.exports = { PROFILE, canonical, digest, assertPackage, verifyRow, createStore };
