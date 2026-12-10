'use strict';

/** Read-only, default-deny Sketch authority. Writers and provider activation are outside Package 3. */
const { fingerprint, canonical } = require('../objectiveOrchestration/ObjectiveContract');
const { createSketchAdmissionProposalV1, createSketchAdmissionContextSnapshotV1 } = require('./StageAContracts');
const OPERATIONS = new Set(['design_objective_admission','site_design','site_revision','visual_evaluation','artifact_review','creative_window_closure']);
const HEX = /^[a-f0-9]{64}$/;
function fail(code) { const e=new Error(code);e.code=code;throw e; }
function exact(v,keys,code) {
  if (!v || typeof v!=='object' || Array.isArray(v) || Object.keys(v).sort().join()!==[...keys].sort().join()) fail(code);
}
function same(a,b) { return canonical(a)===canonical(b); }
function available(row,now) {
  return row && row.approved_at<=now && (!row.expires_at || row.expires_at>now)
    && !row.revoked_at && (!row.synthetic || Boolean(process.env.NODE_TEST_CONTEXT));
}
async function clock(db) {const r=(await db.query('SELECT clock_timestamp() AS now')).rows[0];if(!r?.now) fail('sketch_authority_unavailable');return r.now;}
async function grant(db,p,kind,ref,hash,now) {
  const args=[p.tenantId,p.target.siteId,kind,ref];
  const row=(await db.query(`SELECT * FROM sketch_context_grants
    WHERE tenant_id=$1 AND site_id=$2 AND kind=$3 AND grant_ref=$4 FOR SHARE`,args)).rows[0];
  if (row) row.revoked_at=(await db.query(`SELECT revoked_at FROM sketch_context_grant_revocations
    WHERE tenant_id=$1 AND site_id=$2 AND kind=$3 AND grant_ref=$4`,args)).rows[0]?.revoked_at||null;
  if (!available(row,now) || row.objective_id!==p.objective.id || row.environment_id!==p.target.environmentId
      || (hash && row.content_hash!==hash) || !HEX.test(row.content_hash)
      || fingerprint(row.content)!==row.content_hash) fail(`sketch_${kind}_authority_unavailable`);
  return row;
}
async function role(db,{tenantId,siteId,objectiveId,actorId,actorRole,operation},now) {
  if (!OPERATIONS.has(operation)) fail('sketch_role_operation_invalid');
  const args=[tenantId,siteId,actorId,objectiveId,operation];
  const row=(await db.query(`SELECT * FROM sketch_role_grants
    WHERE tenant_id=$1 AND site_id=$2 AND actor_id=$3 AND objective_id=$4 AND operation=$5 FOR SHARE`,args)).rows[0];
  if (row) row.revoked_at=(await db.query(`SELECT revoked_at FROM sketch_role_grant_revocations
    WHERE tenant_id=$1 AND site_id=$2 AND actor_id=$3 AND objective_id=$4 AND operation=$5`,args)).rows[0]?.revoked_at||null;
  if (!available(row,now) || row.role!==actorRole || (row.capability!==null && row.capability!==operation)) fail('sketch_role_unauthorized');
  return row;
}
async function authorizeSketchRole(db,p,operation,{upperBound=true}={}) {
  const op=operation||p.operation;
  const tenantId=p.tenantId; const siteId=p.target?.siteId||p.siteId;
  const objectiveId=p.objective?.id||p.objectiveId;
  const actorId=p.actor?.id||p.actorId; const actorRole=p.actor?.role||p.actorRole;
  const now=await clock(db);
  if (upperBound) {
    let decision;
    try { decision=await require('../../../services/maxReliability/objectiveAdmissionAuthorization')
      .authorizeObjectiveAdmission(db,{id:actorId,authorizedTenantId:tenantId},tenantId); }
    catch (_) { decision=null; }
    if (!decision || decision.authorized!==true || typeof decision.policy!=='string' || !decision.policy.trim()) fail('sketch_max_unauthorized');
  }
  const args={tenantId,siteId,objectiveId,actorId,actorRole,operation:op};
  await role(db,args,now);
  return true;
}
async function authorizeStageA({db,context,proposal:p}) {
  if (!context || String(context.tenantId)!==p.tenantId || String(context.authenticatedActorId)!==p.actor.id) return false;
  await authorizeSketchRole(db,p,'design_objective_admission');
  await authorizeSketchRole(db,p,p.capability);
  return true;
}
async function readSiteTargetSnapshotV1(db,p,now=null) {
  now=now||await clock(db);
  const site=(await db.query(`SELECT * FROM sketch_sites WHERE tenant_id=$1 AND site_id=$2 FOR SHARE`,
    [p.tenantId,p.target.siteId])).rows[0];
  if (!site || site.objective_id!==p.objective.id) fail('sketch_site_authority_unavailable');
  const row=(await db.query(`SELECT * FROM sketch_context_grants
    WHERE tenant_id=$1 AND site_id=$2 AND kind='site_target' AND content_hash=$3 FOR SHARE`,
    [p.tenantId,p.target.siteId,p.context.pins.targetHash])).rows[0];
  if (row) row.revoked_at=(await db.query(`SELECT revoked_at FROM sketch_context_grant_revocations
    WHERE tenant_id=$1 AND site_id=$2 AND kind='site_target' AND grant_ref=$3`,
    [p.tenantId,p.target.siteId,row.grant_ref])).rows[0]?.revoked_at||null;
  if (!available(row,now) || row.objective_id!==p.objective.id || row.environment_id!==p.target.environmentId
      || fingerprint(row.content)!==row.content_hash) fail('sketch_site_authority_unavailable');
  const c=row.content;
  exact(c,['schemaVersion','siteId','objectiveId','destinationId','environmentId','routes','targetVersion','contentHash','baselineKind','baselineRevisionId','designUse'],'sketch_site_authority_invalid');
  if (c.schemaVersion!=='sketch.site-target.v1' || c.siteId!==p.target.siteId || c.objectiveId!==p.objective.id
      || c.destinationId!==p.target.canonicalDestinationId || c.environmentId!==p.target.environmentId
      || !same(c.routes,p.target.routeSet) || typeof c.targetVersion!=='string' || !c.targetVersion
      || (c.contentHash!==null && !HEX.test(c.contentHash)) || c.contentHash!==p.baseline.contentHash
      || !['draft','live'].includes(c.baselineKind)
      || c.baselineRevisionId!==p.baseline.siteRevisionId
      || (c.baselineKind==='draft' ? (site.current_revision_id||null) : (site.approved_revision_id||null))!==p.baseline.siteRevisionId
      || c.designUse!==true) fail('sketch_site_authority_invalid');
  if (p.baseline.parentArtifactId) {
    const source=(await db.query(`SELECT a.artifact_id FROM sketch_artifacts a
      JOIN sketch_blob_refs b ON b.tenant_id=a.tenant_id AND b.blob_id=a.blob_id
      WHERE a.tenant_id=$1 AND a.site_id=$2 AND a.revision_id=$3 AND a.artifact_id=$4
        AND a.kind='source_bundle' AND b.sha256=$5 AND b.state='committed' FOR SHARE OF a,b`,
    [p.tenantId,p.target.siteId,p.baseline.siteRevisionId,p.baseline.parentArtifactId,p.baseline.contentHash])).rows[0];
    if (!source) fail('sketch_site_authority_invalid');
  }
  return Object.freeze({schemaVersion:'sketch.site-target-snapshot.v1',tenantId:p.tenantId,siteId:p.target.siteId,
    objectiveId:p.objective.id,grantRef:row.grant_ref,version:row.version,target:p.target,
    targetHash:row.content_hash,contentHash:c.contentHash,baselineKind:c.baselineKind,baselineRevisionId:c.baselineRevisionId,
    synthetic:row.synthetic});
}
async function readAuthoritativeContext({db,proposal:p}) {
  const now=await clock(db);
  const objective=(await db.query('SELECT id::text,tenant_id,status FROM operator_objectives WHERE id::text=$1 AND tenant_id=$2 FOR SHARE',
    [p.objective.id,p.tenantId])).rows[0];
  if (!objective || objective.status!=='active') fail('sketch_objective_authority_unavailable');
  const target=await readSiteTargetSnapshotV1(db,p,now);
  const rows=[target];
  const objectiveRef=`objective:${p.objective.id}:v${p.objective.contractVersion}`;
  const objectiveGrant=await grant(db,p,'objective',objectiveRef,null,now);
  exact(objectiveGrant.content,['schemaVersion','objective'],'sketch_objective_authority_invalid');
  if (objectiveGrant.content.schemaVersion!=='sketch.objective-context.v1' || !same(objectiveGrant.content.objective,p.objective)) fail('sketch_objective_authority_invalid');
  rows.push(objectiveGrant);
  const brand=await grant(db,p,'brand',p.context.brandSnapshotRef,p.context.brandSnapshotHash,now);
  exact(brand.content,['schemaVersion','version','rules','assets','websiteUse'],'sketch_brand_authority_invalid');
  if (brand.content.schemaVersion!=='sketch.brand-context.v1' || brand.content.version!==brand.version
      || brand.content.websiteUse!==true || !Array.isArray(brand.content.rules) || !brand.content.rules.length
      || !Array.isArray(brand.content.assets) || brand.content.assets.some(a=>!a?.ref||!HEX.test(a.hash))) fail('sketch_brand_authority_invalid');
  rows.push(brand);
  if (p.capability!=='visual_evaluation' && p.context.paigeMessageRefs.length===0) fail('sketch_paige_authority_unavailable');
  for (const ref of p.context.paigeMessageRefs) {
    const row=await grant(db,p,'paige_website',`${ref.id}:${ref.revision}`,ref.hash,now);
    const c=row.content;
    exact(c,['schemaVersion','contentId','revision','claimIds','websiteUse','permittedUse','environmentId'],'sketch_paige_authority_invalid');
    if (row.issuer!=='paige' || c.schemaVersion!=='sketch.paige-website-grant.v1' || c.contentId!==ref.id
        || c.revision!==ref.revision || c.websiteUse!==true || c.environmentId!==p.target.environmentId
        || !Array.isArray(c.permittedUse) || !c.permittedUse.includes(p.capability)
        || !Array.isArray(c.claimIds) || c.claimIds.some(x=>!x?.id||!HEX.test(x.hash))) fail('sketch_paige_authority_invalid');
    rows.push(row);
  }
  for (const ref of p.context.evidenceRefs) {
    const row=await grant(db,p,'evidence',ref.id,ref.hash,now); const c=row.content;
    exact(c,['schemaVersion','id','sourceKind','observedAt','provenance','freshnessMs'],'sketch_evidence_authority_invalid');
    const age=now.getTime()-Date.parse(c.observedAt);
    if (c.schemaVersion!=='sketch.evidence-grant.v1' || c.id!==ref.id || c.sourceKind!==ref.sourceKind
        || c.observedAt!==ref.observedAt || !c.provenance || typeof c.provenance!=='object'
        || !Number.isSafeInteger(c.freshnessMs) || c.freshnessMs<0 || age<0 || age>c.freshnessMs)
      fail('sketch_evidence_authority_invalid');
    rows.push(row);
  }
  if (p.context.operatorDirectionRef) {
    const direction=await grant(db,p,'direction',p.context.operatorDirectionRef,p.context.pins.operatorDirectionHash,now);
    exact(direction.content,['schemaVersion','text','approvedBy'],'sketch_direction_authority_invalid');
    if (direction.content.schemaVersion!=='sketch.operator-direction.v1' || !direction.content.text?.trim()
        || direction.content.approvedBy!==p.actor.id) fail('sketch_direction_authority_invalid');
    rows.push(direction);
  }
  const constraints=await grant(db,p,'constraints',p.context.constraintsRef,p.context.pins.constraintsHash,now);
  exact(constraints.content,['schemaVersion','technical','accessibility'],'sketch_constraints_authority_invalid');
  if (constraints.content.schemaVersion!=='sketch.constraints.v1' || !Array.isArray(constraints.content.technical)
      || !Array.isArray(constraints.content.accessibility)) fail('sketch_constraints_authority_invalid');
  rows.push(constraints);
  const budget=await grant(db,p,'budget',p.limits.budgetAuthorizationRef,null,now);
  exact(budget.content,['schemaVersion','currency','maximumChargeMicros','maximumProviderCalls','maximumRevisionIterations'],'sketch_budget_authority_invalid');
  const b=budget.content;
  if (b.schemaVersion!=='sketch.budget-grant.v1' || b.currency!==p.limits.currency
      || !/^(0|[1-9]\d*)$/.test(b.maximumChargeMicros) || BigInt(b.maximumChargeMicros)<BigInt(p.limits.maximumChargeMicros)
      || !Number.isSafeInteger(b.maximumProviderCalls) || b.maximumProviderCalls<p.limits.maximumProviderCalls
      || !Number.isSafeInteger(b.maximumRevisionIterations) || b.maximumRevisionIterations<p.limits.maximumRevisionIterations)
    fail('sketch_budget_authority_invalid');
  rows.push(budget);
  const synthetic=rows.every(r=>r.synthetic===true);
  if (!synthetic && rows.some(r=>r.synthetic===true)) fail('sketch_authority_mixed_sources');
  return Object.freeze({authoritative:true,synthetic,snapshot:createSketchAdmissionContextSnapshotV1(p,{synthetic}),
    target,remainingChargeMicros:b.maximumChargeMicros,remainingProviderCalls:b.maximumProviderCalls});
}
async function resolveStageA({db,proposal}) {return readAuthoritativeContext({db,proposal});}
async function revalidateStageB({db,snapshot,actor}) {
  const {canonicalHash:_h,synthetic:_s,...fields}=snapshot;
  const proposal=createSketchAdmissionProposalV1(fields);
  if (!actor || String(actor.id)!==proposal.actor.id || String(actor.authorizedTenantId)!==proposal.tenantId) fail('sketch_role_unauthorized');
  await authorizeSketchRole(db,proposal,'design_objective_admission');
  await authorizeSketchRole(db,proposal,proposal.capability);
  const resolved=await readAuthoritativeContext({db,proposal});
  if (resolved.snapshot.canonicalHash!==snapshot.canonicalHash || resolved.synthetic!==snapshot.synthetic)
    fail('sketch_context_stale');
  return resolved;
}
module.exports={authorizeStageA,resolveStageA,readSiteTargetSnapshotV1,readAuthoritativeContext,
  authorizeSketchRole,revalidateStageB};
