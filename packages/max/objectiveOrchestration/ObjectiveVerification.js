'use strict';

/**
 * MAX-P0-005 Package D -- pure verification semantics. No I/O, no clock, no randomness.
 *
 * A verification SOURCE supplies evidence-backed OBSERVATIONS (one per required success predicate). It never supplies a
 * completion decision. The store (durableExecutionOwnership.applyVerdict) derives authority and aggregation from this
 * module: which predicates are required (the immutable contract), which kind and evidence level each one needs (the
 * trusted predicate catalog), whether the source was authorized for that kind and predicate, and the one task outcome
 * that follows. Nothing here trusts a source-authored outcome, evidence class, verifier name or level claim beyond
 * what the store re-checks against its own locked state.
 */
const crypto = require('crypto');
const { canonical } = require('./ObjectiveVerdict');

/** Closed set of verification kinds (spec 3.4). Implementations live in Package D-B; the names are fixed here. */
const KINDS = Object.freeze(['discovery_evidence', 'specialist_deliverable', 'internal_mutation', 'provider_acceptance', 'inbound_effect']);
/**
 * Evidence levels, lowest to highest. A provider ACCEPTING a request, the message being DELIVERED, and the customer
 * outcome are different facts; a lower level never satisfies a higher requirement.
 */
const LEVELS = Object.freeze(['observed', 'accepted', 'delivered', 'business_outcome']);
const PREDICATE_OUTCOMES = Object.freeze(['verified', 'pending', 'contradicted', 'unverifiable', 'error']);
/** Aggregation precedence: the first outcome present wins; `verified` needs EVERY predicate verified. */
const PRECEDENCE = Object.freeze(['contradicted', 'unverifiable', 'error', 'pending', 'verified']);

const MAX_PREDICATES = 64;
const MAX_REFS_PER_RESULT = 10;
const MAX_TOTAL_REFS = 10;
const MAX_REF_LENGTH = 128;
const REASON = /^[a-z][a-z0-9_]{0,63}$/;
const ID = /^[A-Za-z0-9][A-Za-z0-9:_.\/-]{0,127}$/;
const SOURCE_KEYS = Object.freeze(['binding', 'observedAt', 'predicateResults']);
const RESULT_KEYS = Object.freeze(['predicateId', 'kind', 'outcome', 'level', 'evidenceRefs', 'reasonCode', 'nextCheckAt']);

class ObjectiveVerificationError extends Error {
  constructor(code, message, extra = {}) { super(message); this.name = 'ObjectiveVerificationError'; this.code = code; Object.assign(this, extra); }
}
const bad = (code, message) => new ObjectiveVerificationError(code, message);
const plain = (v) => !!v && typeof v === 'object' && !Array.isArray(v);
const rank = (level) => LEVELS.indexOf(level);

const sha = (value) => crypto.createHash('sha256').update(canonical(value)).digest('hex');
/** Identity of the immutable contract a verdict was produced against. */
function contractFingerprint(contract) {
  return sha({ successPredicates: [...contract.successPredicates].sort(), evidenceFreshnessMs: contract.evidenceFreshnessMs, verification: contract.verification, version: contract.version });
}
/** Identity of the EFFECTIVE required predecessors (after supersession) and the exact result each one reported. */
function effectiveFingerprint(effectiveSteps) {
  return sha(effectiveSteps.map((s) => ({ stepId: s.stepId, taskId: String(s.taskId), resultFingerprint: s.resultFingerprint })).sort((a, b) => (a.taskId < b.taskId ? -1 : a.taskId > b.taskId ? 1 : 0)));
}

/**
 * Shape-validate what a source returned. A source may supply ONLY a binding echo, an observation time and per-predicate
 * observations; `outcome`, `evidenceRefs` and any other field are refused, so a source cannot smuggle a decision.
 */
function validateSourceOutput(out) {
  if (!plain(out)) throw bad('objective_verdict_invalid', 'A verification source must return an object.');
  for (const k of Object.keys(out)) if (!SOURCE_KEYS.includes(k)) throw bad('objective_verdict_invalid', `A verification source may not supply: ${k}.`);
  for (const k of SOURCE_KEYS) if (!(k in out)) throw bad('objective_verdict_invalid', `A verification source must supply: ${k}.`);
  if (typeof out.observedAt !== 'string' || Number.isNaN(Date.parse(out.observedAt))) throw bad('objective_verdict_invalid', 'observedAt must be a timestamp.');
  if (!Array.isArray(out.predicateResults) || out.predicateResults.length < 1 || out.predicateResults.length > MAX_PREDICATES) throw bad('objective_verdict_invalid', 'predicateResults must list 1-64 observations.');
  const seen = new Set();
  for (const r of out.predicateResults) {
    if (!plain(r)) throw bad('objective_verdict_invalid', 'Each predicate result must be an object.');
    for (const k of Object.keys(r)) if (!RESULT_KEYS.includes(k)) throw bad('objective_verdict_invalid', `Unknown predicate result field: ${k}.`);
    if (typeof r.predicateId !== 'string' || !ID.test(r.predicateId) || seen.has(r.predicateId)) throw bad('objective_verdict_invalid', 'Invalid or duplicate predicateId.');
    seen.add(r.predicateId);
    if (!KINDS.includes(r.kind)) throw bad('objective_verdict_invalid', 'Unknown verification kind.');
    if (!PREDICATE_OUTCOMES.includes(r.outcome)) throw bad('objective_verdict_invalid', 'Unknown predicate outcome.');
    if (!LEVELS.includes(r.level)) throw bad('objective_verdict_invalid', 'Unknown evidence level.');
    if (!Array.isArray(r.evidenceRefs) || r.evidenceRefs.length > MAX_REFS_PER_RESULT) throw bad('objective_verdict_invalid', 'evidenceRefs must list at most 10 references.');
    const refs = new Set();
    for (const e of r.evidenceRefs) {
      if (typeof e !== 'string' || !e || e.length > MAX_REF_LENGTH || refs.has(e)) throw bad('objective_verdict_invalid', 'Invalid or duplicate evidence ref.');
      refs.add(e);
    }
    if (r.reasonCode !== undefined && (typeof r.reasonCode !== 'string' || !REASON.test(r.reasonCode))) throw bad('objective_verdict_invalid', 'reasonCode must be a lower-case code.');
    if (r.nextCheckAt !== undefined && (typeof r.nextCheckAt !== 'string' || Number.isNaN(Date.parse(r.nextCheckAt)))) throw bad('objective_verdict_invalid', 'nextCheckAt must be a timestamp.');
    if (r.outcome === 'verified' && r.evidenceRefs.length < 1) throw bad('objective_verdict_invalid', 'A verified predicate needs at least one evidence reference.');
    if (r.outcome !== 'pending' && r.nextCheckAt !== undefined) throw bad('objective_verdict_invalid', 'Only a pending predicate may carry nextCheckAt.');
  }
  return out;
}

/**
 * Authority check, BEFORE a source runs: every required predicate must have a trusted catalog requirement, and the
 * source must be authorized for that predicate's kind and for the predicate itself. Registration alone authorizes nothing.
 * Returns { ok:true } or { ok:false, code, predicateId } (code `predicate_not_in_catalog` => unverifiable;
 * `source_not_authorized` => the call is refused).
 */
function checkAuthority(source, required, requirementOf) {
  const auth = source && source.authority;
  if (!plain(auth) || !Array.isArray(auth.kinds) || !Array.isArray(auth.predicates)) return { ok: false, code: 'source_not_authorized', predicateId: null };
  for (const predicateId of required) {
    const req = requirementOf(predicateId);
    if (!req || !KINDS.includes(req.kind) || !LEVELS.includes(req.requiredLevel)) return { ok: false, code: 'predicate_not_in_catalog', predicateId };
    if (!auth.kinds.includes(req.kind) || !auth.predicates.includes(predicateId)) return { ok: false, code: 'source_not_authorized', predicateId };
  }
  return { ok: true };
}

/**
 * Derive the task outcome from the observations. Required predicates are the immutable contract's; the source must have
 * observed EXACTLY that set. Any observation that fails a store-side check is demoted, never promoted:
 *   - wrong kind for the catalog entry, or an observed level below the required level  => unverifiable
 * `verified` needs every required predicate verified with sufficient level and at least one evidence reference.
 */
function aggregate(required, results, requirementOf) {
  const byId = new Map(results.map((r) => [r.predicateId, r]));
  if (byId.size !== required.length || required.some((p) => !byId.has(p))) throw bad('objective_verdict_coverage_mismatch', 'The source must observe exactly the required success predicates.');
  const per = [];
  for (const predicateId of [...required].sort()) {
    const r = byId.get(predicateId); const req = requirementOf(predicateId);
    let outcome = r.outcome; let reasonCode = r.reasonCode || null;
    if (r.kind !== req.kind) { outcome = 'unverifiable'; reasonCode = 'kind_mismatch'; }
    else if (outcome === 'verified' && rank(r.level) < rank(req.requiredLevel)) { outcome = 'unverifiable'; reasonCode = 'level_insufficient'; }
    per.push({ predicateId, kind: req.kind, outcome, level: r.level, requiredLevel: req.requiredLevel, reasonCode, evidenceRefs: [...r.evidenceRefs], nextCheckAt: r.nextCheckAt || null });
  }
  const outcome = PRECEDENCE.find((o) => per.some((p) => p.outcome === o)) || 'unverifiable';
  const refs = [];
  for (const p of per) for (const e of p.evidenceRefs) if (!refs.includes(e)) refs.push(e);
  if (refs.length > MAX_TOTAL_REFS) throw bad('objective_verdict_invalid', 'A verdict may reference at most 10 evidence references in total.');
  const hints = per.filter((p) => p.outcome === 'pending' && p.nextCheckAt).map((p) => p.nextCheckAt).sort();
  return { outcome, predicates: per, evidenceRefs: refs, hintNextCheckAt: hints.length ? hints[hints.length - 1] : null };
}

/** Bounded, redacted record of what was observed (ids, codes and levels only). */
/** Hardening: a verification event payload is bounded (JSONB growth). Oversize detail is compacted deterministically; still oversize is refused. */
const DETAIL_MAX_CHARS = 12288;
function boundDetail(detail, max = DETAIL_MAX_CHARS) {
  if (JSON.stringify(detail).length <= max) return detail;
  const c = { ...detail };
  if (Array.isArray(c.predicates)) c.predicates = { count: c.predicates.length, outcomes: [...new Set(c.predicates.map((p) => p.outcome))].sort(), truncated: true };
  if (Array.isArray(c.predecessors)) c.predecessors = c.predecessors.slice(0, 16);
  if (Array.isArray(c.evidenceRefs)) c.evidenceRefs = c.evidenceRefs.slice(0, 10);
  if (JSON.stringify(c).length > max) throw bad('objective_verification_payload_too_large', 'A verification event payload exceeds its bound.');
  return c;
}
function summarize(per) {
  return per.map((p) => ({ predicateId: p.predicateId, kind: p.kind, outcome: p.outcome, level: p.level, requiredLevel: p.requiredLevel, reasonCode: p.reasonCode }));
}

/**
 * Next-check scheduling. Exponential backoff from the contract's polling policy with deterministic jitter (replayable),
 * never earlier than `initialPollMs`, never later than the remaining deadline. When no whole interval fits before the
 * deadline there is no meaningful re-observation window (`window:false`) and the caller escalates instead of waiting.
 * All times are epoch milliseconds from the single database clock.
 */
function scheduleNext({ nowMs, attempt, policy, hintMs = null, deadlineMs = null, key = '' }) {
  const exp = Math.min(policy.maxPollMs, policy.initialPollMs * (policy.backoffMultiplier ** Math.max(0, attempt - 1)));
  const h = parseInt(sha({ key, attempt }).slice(0, 8), 16) / 0xffffffff; // [0,1]
  const jitter = Math.round(exp * policy.jitterRatio * (2 * h - 1));
  let interval = Math.max(policy.initialPollMs, Math.min(policy.maxPollMs, exp + jitter));
  let at = nowMs + interval;
  if (hintMs != null && Number.isFinite(hintMs)) at = Math.max(at, hintMs); // a source may only DELAY within policy
  at = Math.min(at, nowMs + policy.maxPollMs);
  if (deadlineMs != null && at >= deadlineMs) return { window: false, nextCheckMs: null, intervalMs: interval };
  return { window: true, nextCheckMs: at, intervalMs: at - nowMs };
}

module.exports = {
  KINDS, LEVELS, PREDICATE_OUTCOMES, PRECEDENCE, MAX_TOTAL_REFS, DETAIL_MAX_CHARS, boundDetail, ObjectiveVerificationError,
  contractFingerprint, effectiveFingerprint, validateSourceOutput, checkAuthority, aggregate, summarize, scheduleNext, rank,
};
