'use strict';

// SKETCH-PLAN-003: immutable, content-addressed metadata. No storage provider.
const crypto = require('node:crypto');
const KINDS = Object.freeze(['creative_brief', 'design_concept', 'source_bundle',
  'rendered_preview', 'evaluation', 'approval_record', 'publication_receipt']);
const HEX = /^[0-9a-f]{64}$/;
const ID = /^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$/;
function fail(field) { const e = new Error(`Invalid Sketch artifact: ${field}`); e.code = 'sketch_artifact_invalid'; throw e; }
function object(v, field, keys) {
  if (!v || typeof v !== 'object' || Array.isArray(v) ||
      ![Object.prototype, null].includes(Object.getPrototypeOf(v)) ||
      Reflect.ownKeys(v).some(k => typeof k !== 'string' || !keys.includes(k) || !Object.hasOwn(Object.getOwnPropertyDescriptor(v, k), 'value'))) fail(field);
}
function id(v, field) { if (typeof v !== 'string' || !ID.test(v)) fail(field); }
function nullableId(v, field) { if (v !== null) id(v, field); }
function hash(v, field) { if (typeof v !== 'string' || !HEX.test(v)) fail(field); }
function canonical(v) {
  if (Array.isArray(v)) return `[${v.map(canonical).join(',')}]`;
  if (v && typeof v === 'object') return `{${Object.keys(v).sort().map(k => `${JSON.stringify(k)}:${canonical(v[k])}`).join(',')}}`;
  return JSON.stringify(v);
}
function sha256(v) { return crypto.createHash('sha256').update(v).digest('hex'); }
function manifestHash(m) { const { manifestHash: ignored, ...body } = m; return sha256(canonical(body)); }
function validateSketchArtifactManifestV1(input) {
  // JSON clone also denies accessors only after the descriptor walk below.
  object(input, 'manifest', ['schemaVersion','artifactId','kind','tenantId','objectiveId','taskId','delegationId',
    'siteId','revisionId','parentArtifactId','blob','approvalBinding','createdAt','manifestHash']);
  for (const [key, value] of Object.entries(input)) {
    const d = Object.getOwnPropertyDescriptor(input, key); if (!d || !Object.hasOwn(d, 'value')) fail(key);
    if (value && typeof value === 'object') object(value, key, key === 'blob' ? ['blobId','sha256','bytes','mimeType']
      : key === 'approvalBinding' ? ['approvedArtifactId','approvedManifestHash','actorId','approvalRef'] : []);
  }
  if (input.schemaVersion !== 'sketch.artifact.v1' || !KINDS.includes(input.kind)) fail('kind');
  for (const k of ['artifactId','tenantId','objectiveId','taskId','delegationId','siteId','revisionId']) id(input[k], k);
  nullableId(input.parentArtifactId, 'parentArtifactId');
  if (input.kind === 'approval_record') {
    object(input.approvalBinding, 'approvalBinding', ['approvedArtifactId','approvedManifestHash','actorId','approvalRef']);
    for (const k of ['approvedArtifactId','actorId','approvalRef']) id(input.approvalBinding[k], `approvalBinding.${k}`);
    hash(input.approvalBinding.approvedManifestHash, 'approvalBinding.approvedManifestHash');
    if (input.parentArtifactId !== input.approvalBinding.approvedArtifactId) fail('parentArtifactId');
  } else if (input.approvalBinding !== null) fail('approvalBinding');
  object(input.blob, 'blob', ['blobId','sha256','bytes','mimeType']);
  id(input.blob.blobId, 'blob.blobId'); hash(input.blob.sha256, 'blob.sha256');
  if (!Number.isSafeInteger(input.blob.bytes) || input.blob.bytes < 0 || input.blob.bytes > 50_000_000) fail('blob.bytes');
  if (typeof input.blob.mimeType !== 'string' || !['text/html','application/json','application/zip','image/png','image/webp','text/plain'].includes(input.blob.mimeType)) fail('blob.mimeType');
  if (typeof input.createdAt !== 'string' || !/^\d{4}-\d\d-\d\dT/.test(input.createdAt) || Number.isNaN(Date.parse(input.createdAt))) fail('createdAt');
  hash(input.manifestHash, 'manifestHash');
  if (input.manifestHash !== manifestHash(input)) fail('manifestHash');
  return Object.freeze({ ...input, blob: Object.freeze({ ...input.blob }),
    approvalBinding: input.approvalBinding ? Object.freeze({ ...input.approvalBinding }) : null });
}
function createSketchArtifactManifestV1(fields) {
  const body = { schemaVersion: 'sketch.artifact.v1', approvalBinding: null, ...fields };
  return validateSketchArtifactManifestV1({ ...body, manifestHash: manifestHash(body) });
}
module.exports = { KINDS, sha256, manifestHash, createSketchArtifactManifestV1, validateSketchArtifactManifestV1 };
