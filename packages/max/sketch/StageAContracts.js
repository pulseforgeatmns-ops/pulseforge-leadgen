'use strict';

// Stage A contains no durable task or delegation identity and grants no execution.
const { createHash } = require('node:crypto');
const { CAPABILITY_AUTHORITY, fingerprintSketchRequest, validateSketchExecutionRequestV1 } = require('./Contract');
const CAPABILITIES = new Set(['site_design', 'site_revision', 'visual_evaluation']);
const HEX = /^[a-f0-9]{64}$/;
function invalid(field) { const e = new Error(`Invalid Sketch Stage A field: ${field}`); e.code = 'sketch_stage_a_invalid'; throw e; }
function copy(value, at = 'root', seen = new Set()) {
  if (value === null || typeof value === 'string' || typeof value === 'boolean' || (typeof value === 'number' && Number.isFinite(value))) return value;
  if (!value || typeof value !== 'object' || seen.has(value) || (Array.isArray(value) ? value.length > 1024 : ![Object.prototype, null].includes(Object.getPrototypeOf(value)))) invalid(at);
  seen.add(value);
  const out = Array.isArray(value) ? [] : {};
  const keys = Reflect.ownKeys(value);
  if (keys.length > 256 && !Array.isArray(value)) invalid(at);
  if (Array.isArray(value) && keys.length !== value.length + 1) invalid(at);
  for (const key of keys) {
    if (key === 'length' && Array.isArray(value)) continue;
    if (typeof key !== 'string' || ['__proto__', 'constructor', 'prototype'].includes(key)) invalid(at);
    const d = Object.getOwnPropertyDescriptor(value, key);
    if (!d || !Object.hasOwn(d, 'value')) invalid(`${at}.${key}`);
    out[key] = copy(d.value, `${at}.${key}`, seen);
  }
  seen.delete(value);
  return out;
}
function canonical(v) {
  if (Array.isArray(v)) return `[${v.map(canonical).join(',')}]`;
  if (v && typeof v === 'object') return `{${Object.keys(v).sort().map(k => `${JSON.stringify(k)}:${canonical(v[k])}`).join(',')}}`;
  return JSON.stringify(v);
}
const sha = v => createHash('sha256').update(typeof v === 'string' ? v : canonical(v)).digest('hex');
function closed(v, fields, at) {
  if (!v || typeof v !== 'object' || Array.isArray(v) || Object.keys(v).sort().join() !== [...fields].sort().join()) invalid(at);
}
function freeze(v) { if (v && typeof v === 'object') { Object.values(v).forEach(freeze); Object.freeze(v); } return v; }
function validateSketchAdmissionProposalV1(input) {
  const p = copy(input);
  closed(p, ['schemaVersion','tenantId','objective','actor','source','capability','authority','target','baseline','context','limits','logicalRequestKey','admissionFingerprint'], 'proposal');
  if (p.schemaVersion !== 'sketch.admission-proposal.v1' || !CAPABILITIES.has(p.capability) || p.authority !== CAPABILITY_AUTHORITY[p.capability]) invalid('capability');
  if (typeof p.logicalRequestKey !== 'string' || !p.logicalRequestKey.trim() || p.logicalRequestKey.length > 200 || !HEX.test(p.admissionFingerprint)) invalid('identity');
  closed(p.context, ['brandSnapshotRef','brandSnapshotHash','paigeMessageRefs','evidenceRefs','operatorDirectionRef','constraintsRef','pins'], 'context');
  closed(p.context.pins, ['operatorDirectionHash','constraintsHash','parentArtifactHash','targetHash'], 'context.pins');
  for (const key of ['constraintsHash','targetHash']) if (!HEX.test(p.context.pins[key])) invalid(`context.pins.${key}`);
  for (const key of ['operatorDirectionHash','parentArtifactHash']) if (p.context.pins[key] !== null && !HEX.test(p.context.pins[key])) invalid(`context.pins.${key}`);
  if ((p.context.operatorDirectionRef === null) !== (p.context.pins.operatorDirectionHash === null)) invalid('context.pins.operatorDirectionHash');
  if ((p.baseline.parentArtifactId === null) !== (p.context.pins.parentArtifactHash === null)) invalid('context.pins.parentArtifactHash');
  // Reuse the approved Phase 1 validator for the exact executable field shapes,
  // with inert placeholders solely in memory. No task is created here.
  const { pins, ...context } = p.context;
  const probe = {schemaVersion:'sketch.execution.v1',requestId:'cer_stage_a_shape',taskId:'stage-a-not-a-task',delegationId:'stage-a-not-a-delegation',
    tenantId:p.tenantId,objective:p.objective,actor:p.actor,source:p.source,capability:p.capability,authority:p.authority,
    target:p.target,baseline:p.baseline,context,limits:p.limits,publication:null,
    idempotency:{logicalKey:p.logicalRequestKey,requestFingerprint:''}};
  probe.idempotency.requestFingerprint = fingerprintSketchRequest(probe);
  try { validateSketchExecutionRequestV1(probe); } catch (cause) { invalid(cause.field || 'proposal'); }
  if (p.admissionFingerprint !== fingerprintSketchAdmissionProposalV1(p)) invalid('admissionFingerprint');
  return freeze(p);
}
function fingerprintSketchAdmissionProposalV1(input) {
  const p = copy(input);
  if (!p || p.schemaVersion !== 'sketch.admission-proposal.v1') invalid('schemaVersion');
  delete p.admissionFingerprint;
  return sha(p);
}
function createSketchAdmissionProposalV1(fields) {
  const body = {...copy(fields), schemaVersion:'sketch.admission-proposal.v1'};
  return validateSketchAdmissionProposalV1({...body,admissionFingerprint:fingerprintSketchAdmissionProposalV1(body)});
}
function createSketchAdmissionContextSnapshotV1(proposal, {synthetic = false} = {}) {
  const p = validateSketchAdmissionProposalV1(proposal);
  const body = {schemaVersion:'sketch.admission-context.v1',synthetic,tenantId:p.tenantId,
    objective:p.objective,actor:p.actor,source:p.source,capability:p.capability,authority:p.authority,
    target:p.target,baseline:p.baseline,context:p.context,limits:p.limits,logicalRequestKey:p.logicalRequestKey};
  return validateSketchAdmissionContextSnapshotV1({...body,canonicalHash:sha(body)});
}
function validateSketchAdmissionContextSnapshotV1(input) {
  const s = copy(input);
  closed(s,['schemaVersion','synthetic','tenantId','objective','actor','source','capability','authority','target','baseline','context','limits','logicalRequestKey','canonicalHash'],'snapshot');
  if (s.schemaVersion !== 'sketch.admission-context.v1' || typeof s.synthetic !== 'boolean' || !HEX.test(s.canonicalHash)) invalid('snapshot');
  const {canonicalHash,...body} = s;
  if (sha(body) !== s.canonicalHash) invalid('canonicalHash');
  const {synthetic: ignored,...proposalBody} = body;
  validateSketchAdmissionProposalV1({...proposalBody,schemaVersion:'sketch.admission-proposal.v1',admissionFingerprint:fingerprintSketchAdmissionProposalV1({...proposalBody,schemaVersion:'sketch.admission-proposal.v1'})});
  return freeze(s);
}
module.exports = {createSketchAdmissionProposalV1,validateSketchAdmissionProposalV1,fingerprintSketchAdmissionProposalV1,
  createSketchAdmissionContextSnapshotV1,validateSketchAdmissionContextSnapshotV1};
