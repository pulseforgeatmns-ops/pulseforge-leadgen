'use strict';

/**
 * MAX-P0-005 Package C -- pure verdict binding and outcome mapping.
 *
 * A verdict is never authority by itself. The store obtains it from a TRUSTED
 * source it resolved itself (objectiveProgressionAuthority; empty and
 * default-deny in production), computed inside the application transaction
 * over a read-only reread. This module only checks that the verdict is bound
 * to exactly the tenant, objective, root, task, result and evidence the store
 * locked, and maps its closed outcome to a task transition. Package D owns
 * producing verdicts; Package C owns applying them.
 */
const crypto = require('crypto');

const OUTCOMES = Object.freeze(['verified', 'pending', 'contradicted', 'unverifiable', 'error']);
const MAX_EVIDENCE = 10;
const MAX_EVIDENCE_LENGTH = 128;
const KEYS = Object.freeze(['outcome', 'binding', 'evidenceRefs', 'observedAt', 'predicateResults']);
const BINDING_KEYS = Object.freeze(['tenantId', 'objectiveId', 'rootTaskId', 'taskId', 'resultFingerprint', 'sourceId']);
// Package D: bound only when the store supplies them (the contract identity and the effective predecessor set).
const OPTIONAL_BINDING_KEYS = Object.freeze(['contractFingerprint', 'effectiveFingerprint']);

class ObjectiveVerdictError extends Error {
  constructor(code, message, extra = {}) { super(message); this.name = 'ObjectiveVerdictError'; this.code = code; Object.assign(this, extra); }
}
const bad = (code, message) => new ObjectiveVerdictError(code, message);
const plain = (v) => !!v && typeof v === 'object' && !Array.isArray(v);

function canonical(value) {
  if (Array.isArray(value)) return `[${value.map(canonical).join(',')}]`;
  if (plain(value)) return `{${Object.keys(value).sort().map((k) => `${JSON.stringify(k)}:${canonical(value[k])}`).join(',')}}`;
  return JSON.stringify(value === undefined ? null : value);
}
/** Fingerprint of the specialist-reported result a verdict is about (never trusted content, only identity). */
function resultFingerprint(resultRef, evidenceRefs) {
  return crypto.createHash('sha256').update(canonical({ result: resultRef == null ? null : resultRef, evidence: evidenceRefs == null ? [] : evidenceRefs })).digest('hex');
}

/** Shape validation. Rejects unknown keys so a source cannot smuggle extra authority. */
function validateVerdict(verdict) {
  if (!plain(verdict)) throw bad('objective_verdict_invalid', 'A verdict must be an object.');
  for (const k of Object.keys(verdict)) if (!KEYS.includes(k)) throw bad('objective_verdict_invalid', `Unknown verdict field: ${k}.`);
  if (!OUTCOMES.includes(verdict.outcome)) throw bad('objective_verdict_invalid', 'Unknown verdict outcome.');
  if (!plain(verdict.binding)) throw bad('objective_verdict_invalid', 'A verdict requires a binding.');
  for (const k of Object.keys(verdict.binding)) if (!BINDING_KEYS.includes(k) && !OPTIONAL_BINDING_KEYS.includes(k)) throw bad('objective_verdict_invalid', `Unknown binding field: ${k}.`);
  for (const k of BINDING_KEYS) if (typeof verdict.binding[k] !== 'string' || !verdict.binding[k]) throw bad('objective_verdict_invalid', `Binding ${k} is required.`);
  const refs = verdict.evidenceRefs;
  // A verified or contradicted verdict must cite evidence; a pending, unverifiable or error verdict may have none to cite.
  const minRefs = verdict.outcome === 'verified' || verdict.outcome === 'contradicted' ? 1 : 0;
  if (!Array.isArray(refs) || refs.length < minRefs || refs.length > MAX_EVIDENCE) throw bad('objective_verdict_invalid', 'A verdict requires 1-10 evidence refs.');
  const seen = new Set();
  for (const r of refs) {
    if (typeof r !== 'string' || !r || r.length > MAX_EVIDENCE_LENGTH || seen.has(r)) throw bad('objective_verdict_invalid', 'Invalid or duplicate evidence ref.');
    seen.add(r);
  }
  if (typeof verdict.observedAt !== 'string' || Number.isNaN(Date.parse(verdict.observedAt))) throw bad('objective_verdict_invalid', 'observedAt must be a timestamp.');
  return verdict;
}

/** The verdict must name EXACTLY what the store locked; any difference refuses it. */
function assertBinding(verdict, expected) {
  validateVerdict(verdict);
  for (const k of [...BINDING_KEYS, ...OPTIONAL_BINDING_KEYS.filter((o) => expected[o] !== undefined)]) {
    if (verdict.binding[k] === undefined || String(verdict.binding[k]) !== String(expected[k])) throw bad('objective_verdict_binding_mismatch', `The verdict is not bound to this ${k}.`);
  }
}

/**
 * Closed outcome mapping.
 *   verified     -> completed
 *   contradicted -> failed      (failure the trusted classifier may judge)
 *   unverifiable -> escalated   (nobody can establish success; a human decides)
 *   error        -> no change   (the source failed; retry later; never a success)
 *   pending      -> no change   (Package D: evidence not yet observable; re-check at a bounded next time; never a success)
 */
function transitionFor(outcome) {
  switch (outcome) {
    case 'verified': return { to: 'completed', event: 'verified' };
    case 'contradicted': return { to: 'failed', event: 'verification_contradicted' };
    case 'unverifiable': return { to: 'escalated', event: 'verification_unverifiable' };
    case 'error': return { to: null, event: 'verification_error' };
    case 'pending': return { to: null, event: 'verification_pending' };
    default: throw bad('objective_verdict_invalid', 'Unknown verdict outcome.');
  }
}

module.exports = { OUTCOMES, ObjectiveVerdictError, canonical, resultFingerprint, validateVerdict, assertBinding, transitionFor };
