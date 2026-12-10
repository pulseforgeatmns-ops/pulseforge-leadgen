'use strict';

// Phase 8 contracts are data only. No hosting provider or approval policy is selected here.
const { sha256 } = require('./ArtifactManifest');
const ID = /^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$/;
const HASH = /^[a-f0-9]{64}$/;
const ROUTE = /^\/(?:[A-Za-z0-9_-]+\/)*[A-Za-z0-9_-]*$/;
function fail(field) { const error = new Error(`Invalid Sketch publication: ${field}`); error.code = 'sketch_publication_invalid'; throw error; }
function copy(value, field = 'root', depth = 0) {
  if (depth > 12) fail(field);
  if (value === null || typeof value === 'string' || typeof value === 'boolean' || (typeof value === 'number' && Number.isFinite(value))) return value;
  if (!value || typeof value !== 'object') fail(field);
  if (Array.isArray(value)) {
    if (value.length > 100 || Reflect.ownKeys(value).length !== value.length + 1) fail(field);
    return Array.from({ length: value.length }, (_, i) => {
      const desc = Object.getOwnPropertyDescriptor(value, String(i));
      if (!desc || !Object.hasOwn(desc, 'value')) fail(field);
      return copy(desc.value, `${field}[${i}]`, depth + 1);
    });
  }
  if (![Object.prototype, null].includes(Object.getPrototypeOf(value))) fail(field);
  const out = {};
  for (const key of Reflect.ownKeys(value)) {
    if (typeof key !== 'string' || ['__proto__','constructor','prototype'].includes(key)) fail(field);
    const desc = Object.getOwnPropertyDescriptor(value, key);
    if (!desc || !Object.hasOwn(desc, 'value')) fail(`${field}.${key}`);
    out[key] = copy(desc.value, `${field}.${key}`, depth + 1);
  }
  return out;
}
function closed(v, fields, at) { if (!v || Array.isArray(v) || Object.keys(v).some(key => !fields.includes(key)) || fields.some(key => !Object.hasOwn(v, key))) fail(at); }
function id(v, at) { if (typeof v !== 'string' || !ID.test(v)) fail(at); }
function text(v, at) { if (typeof v !== 'string' || !v.trim() || v !== v.trim() || v.length > 2000) fail(at); }
function maybeId(v, at) { if (v !== null) id(v, at); }
function hash(v, at) { if (typeof v !== 'string' || !HASH.test(v)) fail(at); }
function time(v, at) { if (typeof v !== 'string' || !/^\d{4}-\d\d-\d\dT/.test(v) || !Number.isFinite(Date.parse(v))) fail(at); }
function strings(v, at, test = id) { if (!Array.isArray(v) || v.length > 100 || new Set(v).size !== v.length) fail(at); v.forEach((x, i) => test(x, `${at}[${i}]`)); }
function freeze(v) { if (v && typeof v === 'object') { Object.values(v).forEach(freeze); Object.freeze(v); } return v; }
function canonical(v) { if (Array.isArray(v)) return `[${v.map(canonical).join(',')}]`; if (v && typeof v === 'object') return `{${Object.keys(v).sort().map(k => `${JSON.stringify(k)}:${canonical(v[k])}`).join(',')}}`; return JSON.stringify(v); }
function fingerprint(v) { return sha256(canonical(v)); }
function approvalHash(value) { const v = copy(value); delete v.approvalHash; return fingerprint(v); }
function candidateHash(value) { const v = copy(value); delete v.candidateHash; return fingerprint(v); }
function validateSketchPublicationApprovalV1(value) {
  const v = copy(value);
  closed(v,['schemaVersion','approvalId','tenantId','objectiveId','siteId','actor','operation','candidateHash','sourceRevisionId','sourceArtifactId','sourceManifestHash','sourceContentHash','destinationId','environmentId','expectedLiveDeploymentId','previousDeploymentId','taskId','delegationId','fenceEpoch','issuedAt','expiresAt','revokedAt','approvalHash'],'approval');
  if (v.schemaVersion !== 'sketch.publication.approval.v1') fail('schemaVersion');
  for (const k of ['approvalId','tenantId','objectiveId','siteId','sourceRevisionId','sourceArtifactId','destinationId','environmentId','taskId','delegationId']) id(v[k], k);
  closed(v.actor,['id','role','tenantId'],'actor'); id(v.actor.id,'actor.id'); id(v.actor.role,'actor.role'); id(v.actor.tenantId,'actor.tenantId');
  if (v.actor.tenantId !== v.tenantId) fail('actor.tenantId');
  if (!['publish','rollback'].includes(v.operation)) fail('operation');
  hash(v.candidateHash,'candidateHash'); hash(v.sourceManifestHash,'sourceManifestHash'); hash(v.sourceContentHash,'sourceContentHash');
  maybeId(v.expectedLiveDeploymentId,'expectedLiveDeploymentId'); maybeId(v.previousDeploymentId,'previousDeploymentId');
  if (v.operation === 'rollback' && !v.previousDeploymentId) fail('previousDeploymentId');
  if (!Number.isSafeInteger(v.fenceEpoch) || v.fenceEpoch < 1) fail('fenceEpoch');
  time(v.issuedAt,'issuedAt'); time(v.expiresAt,'expiresAt'); if (Date.parse(v.expiresAt) <= Date.parse(v.issuedAt)) fail('expiresAt');
  if (v.revokedAt !== null) time(v.revokedAt,'revokedAt');
  hash(v.approvalHash,'approvalHash'); if (v.approvalHash !== approvalHash(v)) fail('approvalHash');
  return freeze(v);
}
function createSketchPublicationApprovalV1(fields) { const body = { schemaVersion:'sketch.publication.approval.v1',...fields }; return validateSketchPublicationApprovalV1({...body,approvalHash:approvalHash(body)}); }
function validateSketchPublicationCandidateV1(value) {
  const v = copy(value);
  closed(v,['schemaVersion','candidateId','tenantId','objectiveId','siteId','operation','sourceRevisionId','sourceArtifactId','sourceManifestHash','sourceContentHash','destinationId','environmentId','routes','expectedLiveDeploymentId','previousDeploymentId','proposedChanges','paigeMessageRefs','verificationPlan','knownRisks','unresolvedBlockers','candidateHash'],'candidate');
  if (v.schemaVersion !== 'sketch.publication.candidate.v1') fail('schemaVersion');
  for (const k of ['candidateId','tenantId','objectiveId','siteId','sourceRevisionId','sourceArtifactId','destinationId','environmentId']) id(v[k],k);
  if (!['publish','rollback'].includes(v.operation)) fail('operation');
  hash(v.sourceManifestHash,'sourceManifestHash'); hash(v.sourceContentHash,'sourceContentHash');
  maybeId(v.expectedLiveDeploymentId,'expectedLiveDeploymentId'); maybeId(v.previousDeploymentId,'previousDeploymentId');
  if (v.operation === 'rollback' && !v.previousDeploymentId) fail('previousDeploymentId');
  if (v.operation === 'publish' && v.expectedLiveDeploymentId !== v.previousDeploymentId) fail('previousDeploymentId');
  strings(v.routes,'routes',(x,at)=>{if(typeof x!=='string'||!ROUTE.test(x)||x.includes('//'))fail(at);}); if (!v.routes.length || !v.routes.includes('/')) fail('routes');
  strings(v.proposedChanges,'proposedChanges',text); if (!v.proposedChanges.length) fail('proposedChanges');
  if (!Array.isArray(v.paigeMessageRefs) || !v.paigeMessageRefs.length || v.paigeMessageRefs.length>50) fail('paigeMessageRefs');
  v.paigeMessageRefs.forEach((x,i)=>{closed(x,['id','revision','hash'],`paigeMessageRefs[${i}]`);id(x.id,'paige.id');id(x.revision,'paige.revision');hash(x.hash,'paige.hash');});
  closed(v.verificationPlan,['routes','viewports','navigation','safeInteractions','assets','accessibility'],'verificationPlan');
  strings(v.verificationPlan.routes,'verificationPlan.routes',(x,at)=>{if(typeof x!=='string'||!ROUTE.test(x))fail(at);});
  if (v.verificationPlan.routes.length!==v.routes.length || v.routes.some(x=>!v.verificationPlan.routes.includes(x))) fail('verificationPlan.routes');
  strings(v.verificationPlan.viewports,'verificationPlan.viewports');
  if (['desktop','tablet','mobile'].some(x=>!v.verificationPlan.viewports.includes(x))) fail('verificationPlan.viewports');
  for (const k of ['navigation','safeInteractions','assets','accessibility']) if (v.verificationPlan[k] !== true) fail(`verificationPlan.${k}`);
  strings(v.knownRisks,'knownRisks',text); strings(v.unresolvedBlockers,'unresolvedBlockers',text);
  if (v.unresolvedBlockers.length) fail('unresolvedBlockers');
  hash(v.candidateHash,'candidateHash'); if (v.candidateHash !== candidateHash(v)) fail('candidateHash');
  return freeze(v);
}
function createSketchPublicationCandidateV1(fields) { const body={schemaVersion:'sketch.publication.candidate.v1',...fields}; return validateSketchPublicationCandidateV1({...body,candidateHash:candidateHash(body)}); }
module.exports={validateSketchPublicationApprovalV1,createSketchPublicationApprovalV1,validateSketchPublicationCandidateV1,createSketchPublicationCandidateV1,fingerprint,canonical};
