'use strict';

const { fingerprint } = require('./PublicationContracts');
function verifyControlledDeployment({ inspector, probe, candidate, deploymentId }) {
  if (!inspector || typeof inspector.inspectDestination!=='function' || typeof inspector.inspectDeployment!=='function') throw Error('sketch_verifier_unavailable');
  return Promise.all([inspector.inspectDestination(candidate),inspector.inspectDeployment(candidate,deploymentId)]).then(async([destination,deployment])=>{
    let observed=null;
    if (deployment && typeof probe?.inspect==='function') {
      try { observed=await probe.inspect({candidate,deployment}); } catch { observed=null; }
    }
    const checks={
      destination:destination?.destinationId===candidate.destinationId && destination?.environmentId===candidate.environmentId,
      liveIdentity:destination?.liveDeploymentId===deploymentId && deployment?.deploymentId===deploymentId,
      source:deployment?.tenantId===candidate.tenantId && deployment?.sourceRevisionId===candidate.sourceRevisionId
        && deployment?.sourceManifestHash===candidate.sourceManifestHash && deployment?.sourceContentHash===candidate.sourceContentHash,
      routes:candidate.routes.every(route=>deployment?.routes?.includes(route)&&observed?.routes?.includes(route)),
      responsive:observed?.responsive==='pass' && ['desktop','tablet','mobile'].every(viewport=>deployment?.viewports?.includes(viewport)&&observed?.viewports?.includes(viewport)),
      navigation:observed?.navigation==='pass',safeInteractions:observed?.safeInteractions==='pass',
      assets:observed?.assets==='pass',accessibility:observed?.accessibility==='pass',
    };
    if (observed?.sourceContentHash!==candidate.sourceContentHash || observed?.deploymentId!==deploymentId
        || !Array.isArray(observed.screenshotHashes) || observed.screenshotHashes.length<3
        || observed.screenshotHashes.some(x=>!/^[a-f0-9]{64}$/.test(x))) checks.responsive=false;
    const state=Object.values(checks).every(Boolean)?'verified':'contradicted';
    const evidence={schemaVersion:'sketch.publication.verification.v1',tenantId:candidate.tenantId,objectiveId:candidate.objectiveId,
      siteId:candidate.siteId,destinationId:candidate.destinationId,environmentId:candidate.environmentId,
      candidateHash:candidate.candidateHash,deploymentId,checks,state,
      screenshotHashes:observed?.screenshotHashes||[]};
    return Object.freeze({...evidence,evidenceHash:fingerprint(evidence)});
  });
}
module.exports={verifyControlledDeployment};
