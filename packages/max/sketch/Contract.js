'use strict';

/** SKETCH-PLAN-002 Phase 1 wire contracts. No I/O, provider or publication. */
const crypto = require('crypto');

const CAPABILITY_AUTHORITY = Object.freeze({
  site_design: 'draft',
  site_revision: 'draft',
  visual_evaluation: 'observe',
  publication_preparation: 'draft',
  approved_publication: 'execute_after_approval',
});
const SOURCES = new Set(['chat', 'workspace', 'voice', 'api', 'approval_button', 'command_deck']);
const STATUSES = new Set(['completed', 'partial', 'blocked', 'failed', 'declined_policy']);
const HEX = /^[0-9a-f]{64}$/;

class SketchContractError extends Error {
  constructor(code, field) {
    super(`Invalid Sketch contract field: ${field}`);
    this.name = 'SketchContractError';
    this.code = code;
    this.field = field;
  }
}
const invalid = (field) => { throw new SketchContractError('sketch_contract_invalid', field); };
const plain = (v) => v !== null && typeof v === 'object' && !Array.isArray(v)
  && (Object.getPrototypeOf(v) === Object.prototype || Object.getPrototypeOf(v) === null);

// Copy only data properties. Accessors, prototypes, symbols and cycles must not
// change between validation and fingerprinting or smuggle executable values.
function dataCopy(value, field = 'root', seen = new Set()) {
  if (value === null || typeof value === 'string' || typeof value === 'boolean') return value;
  if (typeof value === 'number' && Number.isFinite(value)) return value;
  if (!Array.isArray(value) && !plain(value)) invalid(field);
  if (seen.has(value)) invalid(field);
  seen.add(value);
  let out;
  if (Array.isArray(value)) {
    if (value.length > 1024) invalid(field);
    const keys = Reflect.ownKeys(value);
    if (keys.length !== value.length + 1) invalid(field);
    out = [];
    for (let i = 0; i < value.length; i++) {
      const descriptor = Object.getOwnPropertyDescriptor(value, String(i));
      if (!descriptor || !Object.hasOwn(descriptor, 'value')) invalid(`${field}[${i}]`);
      out.push(dataCopy(descriptor.value, `${field}[${i}]`, seen));
    }
  } else {
    out = {};
    const keys = Reflect.ownKeys(value);
    if (keys.length > 256) invalid(field);
    for (const key of keys) {
      if (typeof key !== 'string' || ['__proto__', 'constructor', 'prototype'].includes(key)) invalid(field);
      const descriptor = Object.getOwnPropertyDescriptor(value, key);
      if (!descriptor || !Object.hasOwn(descriptor, 'value')) invalid(`${field}.${key}`);
      out[key] = dataCopy(descriptor.value, `${field}.${key}`, seen);
    }
  }
  seen.delete(value);
  return out;
}
function closed(v, keys, field) {
  if (!plain(v) || Object.keys(v).some((key) => !keys.includes(key))) invalid(field);
}
function str(v, field) { if (typeof v !== 'string' || !v.trim() || v !== v.trim()) invalid(field); }
function nullable(v, field) { if (v !== null) str(v, field); }
function hash(v, field) { if (typeof v !== 'string' || !HEX.test(v)) invalid(field); }
function arr(v, field, fn) {
  if (!Array.isArray(v) || v.length > 1024) invalid(field);
  v.forEach((item, i) => fn(item, `${field}[${i}]`));
}
function int(v, field) { if (!Number.isSafeInteger(v) || v < 0) invalid(field); }
function time(v, field) { str(v, field); if (!/^\d{4}-\d\d-\d\dT/.test(v) || Number.isNaN(Date.parse(v))) invalid(field); }
function deepFreeze(v) { if (v && typeof v === 'object') { Object.values(v).forEach(deepFreeze); Object.freeze(v); } return v; }
function canonical(v) {
  if (Array.isArray(v)) return `[${v.map(canonical).join(',')}]`;
  if (v && typeof v === 'object') return `{${Object.keys(v).sort().map(k => `${JSON.stringify(k)}:${canonical(v[k])}`).join(',')}}`;
  return JSON.stringify(v);
}
function sha(v) { return crypto.createHash('sha256').update(canonical(v)).digest('hex'); }

function checkRequest(r) {
  closed(r, ['schemaVersion', 'requestId', 'delegationId', 'taskId', 'tenantId', 'objective', 'actor', 'source', 'capability', 'authority', 'target', 'baseline', 'context', 'limits', 'publication', 'idempotency'], 'request');
  if (r.schemaVersion !== 'sketch.execution.v1') invalid('schemaVersion');
  for (const key of ['requestId', 'delegationId', 'taskId', 'tenantId']) str(r[key], key);
  if (!r.requestId.startsWith('cer_')) invalid('requestId');
  closed(r.objective, ['id', 'contractVersion', 'instruction', 'successPredicateRefs', 'deadlineAt'], 'objective');
  str(r.objective.id, 'objective.id'); int(r.objective.contractVersion, 'objective.contractVersion');
  if (r.objective.contractVersion < 1) invalid('objective.contractVersion');
  str(r.objective.instruction, 'objective.instruction');
  arr(r.objective.successPredicateRefs, 'objective.successPredicateRefs', str);
  time(r.objective.deadlineAt, 'objective.deadlineAt');
  closed(r.actor, ['id', 'role', 'authorizedTenantId'], 'actor');
  for (const key of ['id', 'role', 'authorizedTenantId']) str(r.actor[key], `actor.${key}`);
  if (r.actor.authorizedTenantId !== r.tenantId) invalid('actor.authorizedTenantId');
  if (!SOURCES.has(r.source)) invalid('source');
  if (!Object.hasOwn(CAPABILITY_AUTHORITY, r.capability)) invalid('capability');
  if (r.authority !== CAPABILITY_AUTHORITY[r.capability]) invalid('authority');
  closed(r.target, ['siteId', 'canonicalDestinationId', 'routeSet', 'environmentId'], 'target');
  for (const key of ['siteId', 'canonicalDestinationId', 'environmentId']) str(r.target[key], `target.${key}`);
  arr(r.target.routeSet, 'target.routeSet', str);
  closed(r.baseline, ['siteRevisionId', 'contentHash', 'parentArtifactId'], 'baseline');
  nullable(r.baseline.siteRevisionId, 'baseline.siteRevisionId');
  if (r.baseline.contentHash !== null) hash(r.baseline.contentHash, 'baseline.contentHash');
  nullable(r.baseline.parentArtifactId, 'baseline.parentArtifactId');
  if ((r.baseline.siteRevisionId === null) !== (r.baseline.contentHash === null)) invalid('baseline');
  if (['site_revision', 'visual_evaluation', 'publication_preparation', 'approved_publication'].includes(r.capability)
      && (!r.baseline.siteRevisionId || !r.baseline.parentArtifactId)) invalid('baseline');
  closed(r.context, ['brandSnapshotRef', 'brandSnapshotHash', 'paigeMessageRefs', 'evidenceRefs', 'operatorDirectionRef', 'constraintsRef'], 'context');
  str(r.context.brandSnapshotRef, 'context.brandSnapshotRef'); hash(r.context.brandSnapshotHash, 'context.brandSnapshotHash');
  arr(r.context.paigeMessageRefs, 'context.paigeMessageRefs', (x, f) => {
    closed(x, ['id', 'revision', 'hash'], f); str(x.id, `${f}.id`); str(x.revision, `${f}.revision`); hash(x.hash, `${f}.hash`);
  });
  arr(r.context.evidenceRefs, 'context.evidenceRefs', (x, f) => {
    closed(x, ['id', 'tenantId', 'hash', 'sourceKind', 'observedAt'], f);
    for (const key of ['id', 'tenantId', 'sourceKind']) str(x[key], `${f}.${key}`);
    if (x.tenantId !== r.tenantId) invalid(`${f}.tenantId`);
    hash(x.hash, `${f}.hash`); time(x.observedAt, `${f}.observedAt`);
  });
  nullable(r.context.operatorDirectionRef, 'context.operatorDirectionRef');
  str(r.context.constraintsRef, 'context.constraintsRef');
  closed(r.limits, ['budgetAuthorizationRef', 'currency', 'maximumChargeMicros', 'maximumProviderCalls', 'maximumRevisionIterations', 'deadlineAt'], 'limits');
  str(r.limits.budgetAuthorizationRef, 'limits.budgetAuthorizationRef');
  if (typeof r.limits.currency !== 'string' || !/^[A-Z]{3}$/.test(r.limits.currency)) invalid('limits.currency');
  if (typeof r.limits.maximumChargeMicros !== 'string' || !/^(0|[1-9]\d*)$/.test(r.limits.maximumChargeMicros)) invalid('limits.maximumChargeMicros');
  int(r.limits.maximumProviderCalls, 'limits.maximumProviderCalls');
  int(r.limits.maximumRevisionIterations, 'limits.maximumRevisionIterations');
  time(r.limits.deadlineAt, 'limits.deadlineAt');
  if (Date.parse(r.limits.deadlineAt) > Date.parse(r.objective.deadlineAt)) invalid('limits.deadlineAt');
  if (r.capability !== 'approved_publication') {
    if (r.publication !== null) invalid('publication');
  } else {
    closed(r.publication, ['operation', 'approvalId', 'approvedManifestHash', 'approvedArtifactHash', 'approvedDestinationId', 'expiresAt'], 'publication');
    if (!['publish', 'rollback'].includes(r.publication.operation)) invalid('publication.operation');
    str(r.publication.approvalId, 'publication.approvalId');
    hash(r.publication.approvedManifestHash, 'publication.approvedManifestHash');
    hash(r.publication.approvedArtifactHash, 'publication.approvedArtifactHash');
    str(r.publication.approvedDestinationId, 'publication.approvedDestinationId');
    if (r.publication.approvedDestinationId !== r.target.canonicalDestinationId) invalid('publication.approvedDestinationId');
    time(r.publication.expiresAt, 'publication.expiresAt');
  }
  closed(r.idempotency, ['logicalKey', 'requestFingerprint'], 'idempotency');
  str(r.idempotency.logicalKey, 'idempotency.logicalKey');
  hash(r.idempotency.requestFingerprint, 'idempotency.requestFingerprint');
  if (r.idempotency.requestFingerprint !== fingerprintSketchRequest(r)) invalid('idempotency.requestFingerprint');
}

function fingerprintSketchRequest(input) {
  const r = dataCopy(input);
  // Exclude only the fingerprint itself; all binding and effect-bearing fields
  // including the durable task and delegation identity participate.
  if (!plain(r.idempotency)) invalid('idempotency');
  delete r.idempotency.requestFingerprint;
  return sha(r);
}
function validateSketchExecutionRequestV1(input) {
  const r = dataCopy(input);
  checkRequest(r);
  return deepFreeze(r);
}

function checkResult(r) {
  closed(r, ['schemaVersion', 'requestId', 'delegationId', 'taskId', 'tenantId', 'capability', 'status', 'summary', 'contributions', 'artifactRefs', 'evaluation', 'metering', 'verification', 'errors', 'startedAt', 'completedAt'], 'result');
  if (r.schemaVersion !== 'sketch.result.v1') invalid('schemaVersion');
  for (const key of ['requestId', 'delegationId', 'taskId', 'tenantId', 'summary']) str(r[key], key);
  if (!r.requestId.startsWith('cer_') || !Object.hasOwn(CAPABILITY_AUTHORITY, r.capability) || !STATUSES.has(r.status)) invalid('result.identity');
  arr(r.contributions, 'contributions', (x, f) => {
    closed(x, ['kind', 'artifactRefs', 'evidenceRefs', 'findings', 'uncertainties'], f);
    if (!['design', 'revision', 'evaluation', 'publication_manifest', 'publication_receipt'].includes(x.kind)) invalid(`${f}.kind`);
    arr(x.artifactRefs, `${f}.artifactRefs`, str); arr(x.evidenceRefs, `${f}.evidenceRefs`, str);
    arr(x.findings, `${f}.findings`, (y, g) => { closed(y, ['code', 'severity', 'evidenceRef'], g); ['code','severity','evidenceRef'].forEach(k => str(y[k], `${g}.${k}`)); });
    arr(x.uncertainties, `${f}.uncertainties`, str);
  });
  arr(r.artifactRefs, 'artifactRefs', (x, f) => {
    closed(x, ['id', 'tenantId', 'siteId', 'revisionId', 'parentRevisionId', 'kind', 'storageRef', 'sha256', 'mimeType', 'createdAt', 'immutable'], f);
    for (const key of ['id','tenantId','siteId','revisionId','storageRef','mimeType']) str(x[key], `${f}.${key}`);
    if (x.tenantId !== r.tenantId) invalid(`${f}.tenantId`);
    nullable(x.parentRevisionId, `${f}.parentRevisionId`);
    if (!['source','render','manifest','receipt'].includes(x.kind) || x.immutable !== true) invalid(f);
    hash(x.sha256, `${f}.sha256`); time(x.createdAt, `${f}.createdAt`);
  });
  if (r.evaluation !== null) {
    const e = r.evaluation; closed(e, ['sourceRevisionId','renderEvidenceRefs','viewportResults','overallVerdict','evaluatorVersion'], 'evaluation');
    str(e.sourceRevisionId, 'evaluation.sourceRevisionId'); str(e.evaluatorVersion, 'evaluation.evaluatorVersion');
    arr(e.renderEvidenceRefs, 'evaluation.renderEvidenceRefs', str);
    arr(e.viewportResults, 'evaluation.viewportResults', (x, f) => {
      closed(x, ['viewportId','renderArtifactId','checks'], f); str(x.viewportId, `${f}.viewportId`); str(x.renderArtifactId, `${f}.renderArtifactId`);
      arr(x.checks, `${f}.checks`, (y, g) => { closed(y, ['criterionId','verdict','evidenceRef'], g); str(y.criterionId, `${g}.criterionId`); str(y.evidenceRef, `${g}.evidenceRef`); if (!['pass','fail','indeterminate'].includes(y.verdict)) invalid(`${g}.verdict`); });
    });
    if (!['pass','fail','indeterminate'].includes(e.overallVerdict)) invalid('evaluation.overallVerdict');
    if (e.overallVerdict === 'pass' && (!e.renderEvidenceRefs.length || !e.viewportResults.length)) invalid('evaluation.renderEvidenceRefs');
  }
  arr(r.metering, 'metering', (x, f) => {
    closed(x, ['reservationRef','providerRef','measuredUnits','chargeMicros','settlementRef'], f);
    ['reservationRef','providerRef','measuredUnits','settlementRef'].forEach(k => str(x[k], `${f}.${k}`));
    if (typeof x.chargeMicros !== 'string' || !/^(0|[1-9]\d*)$/.test(x.chargeMicros)) invalid(`${f}.chargeMicros`);
  });
  closed(r.verification, ['state','verifierRef','evidenceRefs'], 'verification');
  if (!['pending','verified','contradicted','unverifiable'].includes(r.verification.state)) invalid('verification.state');
  nullable(r.verification.verifierRef, 'verification.verifierRef');
  arr(r.verification.evidenceRefs, 'verification.evidenceRefs', str);
  if (r.verification.state === 'verified' && (!r.verification.verifierRef || !r.verification.evidenceRefs.length)) invalid('verification');
  arr(r.errors, 'errors', (x, f) => {
    closed(x, ['code','phase','retryClass','safeMessage','evidenceRefs'], f);
    ['code','phase','safeMessage'].forEach(k => str(x[k], `${f}.${k}`));
    if (!['none','pre_effect_transient','effect_unknown'].includes(x.retryClass)) invalid(`${f}.retryClass`);
    arr(x.evidenceRefs, `${f}.evidenceRefs`, str);
  });
  time(r.startedAt, 'startedAt'); time(r.completedAt, 'completedAt');
  if (Date.parse(r.completedAt) < Date.parse(r.startedAt)) invalid('completedAt');
  if (r.status === 'completed' && r.verification.state !== 'verified') invalid('verification.state');
  if (r.status === 'completed' && !r.artifactRefs.length) invalid('artifactRefs');
  if (r.status === 'completed' && r.capability === 'visual_evaluation' && !r.evaluation) invalid('evaluation');
}
function validateSketchResultV1(input, request) {
  const r = dataCopy(input);
  checkResult(r);
  if (request && (r.requestId !== request.requestId || r.delegationId !== request.delegationId
      || r.taskId !== request.taskId || r.tenantId !== request.tenantId || r.capability !== request.capability)) invalid('result.binding');
  return deepFreeze(r);
}

module.exports = { CAPABILITY_AUTHORITY, SketchContractError, fingerprintSketchRequest,
  validateSketchExecutionRequestV1, validateSketchResultV1 };
