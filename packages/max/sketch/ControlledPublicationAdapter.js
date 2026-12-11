'use strict';

// Deterministic, memory-only destination. Deliberately has no URL, network or provider credentials.
const { fingerprint } = require('./PublicationContracts');
const trusted = new WeakSet();
const clone = value => JSON.parse(JSON.stringify(value));
function fault(code) { const e = new Error(code); e.code = code; throw e; }
function createControlledPublicationAdapter({ tenantId, destinationId, environmentId, initialDeployment = null, historicalDeployments = [], failure = null } = {}) {
  if (!tenantId || !destinationId || !environmentId || environmentId !== 'isolated_test') fault('sketch_controlled_destination_required');
  let live = initialDeployment ? clone(initialDeployment) : null;
  const staged = new Map(), deployments = new Map(), calls = { stage:0, activate:0 };
  if (live) deployments.set(live.deploymentId, live);
  for (const prior of historicalDeployments) {
    if (prior.tenantId!==tenantId || prior.destinationId!==destinationId || prior.environmentId!==environmentId) fault('sketch_destination_forbidden');
    deployments.set(prior.deploymentId,clone(prior));
  }
  const check = candidate => { if (candidate.tenantId !== tenantId || candidate.destinationId !== destinationId || candidate.environmentId !== environmentId) fault('sketch_destination_forbidden'); };
  const adapter = Object.freeze({
    kind:'sketch_controlled_fixture',
    async inspectDestination(candidate) { check(candidate); return Object.freeze({ destinationId, environmentId, liveDeploymentId:live?.deploymentId||null }); },
    async validateCandidate(candidate) { check(candidate); if (!candidate.routes.length || candidate.unresolvedBlockers.length) fault('sketch_candidate_incomplete'); return Object.freeze({ valid:true }); },
    async stage(candidate, stageId, sourceBytes) {
      check(candidate); calls.stage++;
      if (failure?.stage === 'before_effect') fault('sketch_stage_failed');
      if (!Buffer.isBuffer(sourceBytes) || require('./ArtifactManifest').sha256(sourceBytes)!==candidate.sourceContentHash) fault('sketch_source_integrity');
      const record = Object.freeze({stageId,tenantId,destinationId,candidateHash:candidate.candidateHash,
        sourceRevisionId:candidate.sourceRevisionId,sourceManifestHash:candidate.sourceManifestHash,sourceContentHash:candidate.sourceContentHash,
        routes:[...candidate.routes],viewports:[...candidate.verificationPlan.viewports],sourceBundle:sourceBytes.toString('utf8')});
      const prior = staged.get(stageId); if (prior && fingerprint(prior)!==fingerprint(record)) fault('sketch_stage_replay_conflict');
      staged.set(stageId,record);
      if (failure?.stage === 'after_effect') fault('sketch_stage_outcome_unknown');
      return {stageId};
    },
    async inspectStage(candidate, stageId) { check(candidate); const item=staged.get(stageId); return item ? clone(item) : null; },
    async activate(candidate, stageId, deploymentId) {
      check(candidate); calls.activate++;
      if (failure?.activate === 'before_effect') fault('sketch_activate_failed');
      const stage=staged.get(stageId); if (!stage || stage.candidateHash!==candidate.candidateHash) fault('sketch_stage_missing');
      if ((live?.deploymentId||null)!==candidate.expectedLiveDeploymentId) fault('sketch_stale_baseline');
      if (candidate.operation==='rollback' && !deployments.has(candidate.previousDeploymentId)) fault('sketch_rollback_target_missing');
      const target = candidate.operation==='rollback' ? deployments.get(candidate.previousDeploymentId) : {
        deploymentId,tenantId,destinationId,environmentId,sourceRevisionId:candidate.sourceRevisionId,
        sourceManifestHash:candidate.sourceManifestHash,sourceContentHash:candidate.sourceContentHash,
        routes:[...candidate.routes],viewports:[...candidate.verificationPlan.viewports],sourceBundle:stage.sourceBundle,
        navigation:failure?.verification==='navigation'?'fail':'pass',safeInteractions:'pass',assets:'pass',accessibility:'pass'};
      if (target.sourceRevisionId!==candidate.sourceRevisionId || target.sourceManifestHash!==candidate.sourceManifestHash
          || target.sourceContentHash!==candidate.sourceContentHash) fault('sketch_rollback_target_mismatch');
      live=clone(target); deployments.set(live.deploymentId,live);
      if (failure?.activate === 'after_effect') fault('sketch_activate_outcome_unknown');
      return {deploymentId:live.deploymentId};
    },
    async inspectDeployment(candidate,deploymentId) { check(candidate); const item=deployments.get(deploymentId); return item?clone(item):null; },
    // Separate read-only observation surface used by the independent verifier.
    inspector() { return Object.freeze({async inspectDestination(candidate){check(candidate);return {destinationId,environmentId,liveDeploymentId:live?.deploymentId||null};},
      async inspectDeployment(candidate,deploymentId){check(candidate);const item=deployments.get(deploymentId);return item?clone(item):null;}}); },
    metrics() { return {...calls}; },
  });
  trusted.add(adapter);
  return adapter;
}
function isControlledPublicationAdapter(value) { return trusted.has(value); }
module.exports={createControlledPublicationAdapter,isControlledPublicationAdapter};
