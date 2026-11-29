'use strict';

/**
 * MAX-P0-005 Package B / B1-03 -- ObjectiveContextAssembler (pure module).
 *
 * Builds the bounded, redacted, immutable ContextSnapshot for one objective root
 * from INJECTED, tenant-bound read interfaces. It owns no database, session store,
 * evidence store, memory, clock, timer, network, provider or model call. The real
 * PostgreSQL readers, authoritative tenant-policy retrieval, persisted admission and
 * the durable intervention event are PR-B2; this module never claims them.
 *
 * TRUSTED READER BOUNDARY
 *   The assembler trusts a reader to (a) scope every query by the `{tenantId,
 *   objectiveId, rootTaskId}` binding it is handed, (b) be read-only, and (c) return
 *   the SAME `null` for a foreign and for a nonexistent source. The assembler does not
 *   rely on (a)-(c) for its own guarantees; it re-checks what it can and fails closed:
 *     - each reader is snapshotted once (own data functions, known names only);
 *     - every response is read through explicit field picks (accessors refused, unknown
 *       fields never read), so session ids, tokens, conversation text, CIE blobs and any
 *       other adjacent field cannot reach the snapshot;
 *     - every response is re-checked against the binding; a mismatch is the same
 *       `context_source_not_found` as a missing source (no existence oracle);
 *     - `ref`/`source` are strict identifiers, so free text (e-mail, prose) is refused.
 *   Reader tenant isolation, SELECT-only enforcement and the database clock are real
 *   PostgreSQL obligations (PR-B2); mocked readers here prove only the assembler's own
 *   re-checks.
 *
 * AUTHORITY
 *   The ONLY authority is the contract the root reader returns, re-validated with the
 *   Package A validator. A caller-supplied contract, objective text, mutable context and
 *   evidence content have no input to authority: the request has no contract field that
 *   is read (an optional `suppliedContract` is ignored and reported only in `diagnostics`).
 *   Snapshots carry IDs, references, timestamps and allowlisted candidate values only.
 *
 * Structural misuse and refusals THROW `ObjectiveContextError`. Insufficient required
 * evidence is NOT an exception: it returns `status: 'insufficient'` with the snapshot and
 * closed-enum reasons so PR-B2 can record the intervention; `assertAdmissible` converts it
 * to an error for callers that must not proceed.
 */

const { canonical, fingerprint, validateObjectiveContract } = require('./ObjectiveContract');

const SNAPSHOT_SCHEMA_VERSION = 1;
const MAX_SNAPSHOT_BYTES = 16 * 1024;
const MAX_REFS_PER_STEP = 32;
const MAX_PLAN_EVIDENCE_REFS = 10; // ObjectivePlan.MAX_EVIDENCE_REFS (equality is tested)
const MAX_STEPS = 8;
const MAX_ID_LENGTH = 128;
const MAX_EXCLUDED_REPORTED = 20;

/** Closed Package B v1 evidence domains (a strict subset of TurnFrame.EVIDENCE_DOMAINS). */
const ALLOWED_EVIDENCE_DOMAINS = Object.freeze(['crm_pipeline', 'scout_execution']);
const SUPPORTED_CAPABILITY_NEEDS = Object.freeze(['acquisition_intelligence']);
/** The closed sufficiency reason set (B1-06), in canonical order. */
const SUFFICIENCY_REASONS = Object.freeze(['missing', 'unavailable', 'stale', 'contradicted', 'truncated', 'below_min_items']);

/** D10 / B1-11: relevance allowlist per capability need, with required fields. */
const CANDIDATE_POLICY = Object.freeze({
  acquisition_intelligence: Object.freeze({ allowed: Object.freeze(['exclusions', 'geography', 'segments']), required: Object.freeze(['geography', 'segments']) }),
});
const MAX_CANDIDATE_ITEMS = 20;
const MAX_CANDIDATE_ITEM_CHARS = 120;
const MAX_CANDIDATE_BYTES = 2048;
const AUTHORITY_SHAPED_KEY = /^(authority|allowed[a-z_]*|budget[a-z_]*|provider[a-z_]*|contract[a-z_]*|missionid|mission_id|specialist[a-z_]*|actionclass[a-z_]*|ceiling[a-z_]*)$/i;

const READER_NAMES = Object.freeze(['root', 'objective', 'evidence', 'evidenceByRef']);

class ObjectiveContextError extends Error {
  constructor(code, message, status = 400) {
    super(message);
    this.name = 'ObjectiveContextError';
    this.code = code;
    this.status = status;
  }
}
const fail = (code, message, status) => new ObjectiveContextError(code, message, status);
/** One fixed error for every missing, foreign or mismatched source: nothing distinguishes them. */
const notFound = () => fail('context_source_not_found', 'context source not found', 404);

const hasOwn = (o, k) => Object.prototype.hasOwnProperty.call(o, k);
const isPlain = (v) => !!v && typeof v === 'object' && !Array.isArray(v) && (Object.getPrototypeOf(v) === Object.prototype || Object.getPrototypeOf(v) === null);

function deepFreeze(v) {
  if (v && typeof v === 'object' && !Object.isFrozen(v)) { Object.freeze(v); for (const x of Object.values(v)) deepFreeze(x); }
  return v;
}

/* ------------------------------------------------------------ primitives */

function bindingText(v, name) {
  if (typeof v === 'number' && Number.isSafeInteger(v)) return String(v);
  if (typeof v !== 'string' || !v || v !== v.trim() || v.length > MAX_ID_LENGTH) throw fail('context_binding_required', `${name} binding is required (a trimmed non-empty string)`);
  return v;
}

/** Strictly validated injected clock: a Date or finite epoch-ms number, nothing coerced. */
function clockMs(now) {
  const n = now instanceof Date ? now.getTime() : (typeof now === 'number' ? now : NaN);
  if (!Number.isFinite(n) || !Number.isSafeInteger(Math.trunc(n))) throw fail('context_now_invalid', 'now must be supplied by the caller as a Date or finite epoch-ms number');
  return Math.trunc(n);
}

const ISO = /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d{1,3})?Z$/;
/** Date or strict ISO-8601 UTC text -> epoch ms; anything else (including numbers, '2026-13-40') -> null. */
function parseInstant(v) {
  let ms;
  if (v instanceof Date) ms = v.getTime();
  else if (typeof v === 'string' && ISO.test(v)) {
    ms = Date.parse(v);
    if (!Number.isFinite(ms) || new Date(ms).toISOString().slice(0, 19) !== v.slice(0, 19)) return null; // rejects 02-31 and the like
  } else return null;
  return Number.isFinite(ms) ? ms : null;
}
const iso = (ms) => new Date(ms).toISOString();
/** D8: a reader-supplied identity matches only as the exact string or the same safe integer; arrays, objects and `toString()` tricks never coerce into a match. */
function idMatches(v, want) { return (typeof v === 'string' || (typeof v === 'number' && Number.isSafeInteger(v))) && String(v) === want; }

const REF = /^[A-Za-z0-9][A-Za-z0-9:_.\/-]{0,127}$/;
const CODE = /^[a-z][a-z0-9_]{0,63}$/;
/** D7: `root:` and `objective:` source refs are minted by the assembler for authoritative/mutable-context rows; no evidence ref may use them (case-insensitive). */
const RESERVED_REF = /^(root|objective):/i;

/** Read ONLY the named own data properties of a reader response. Accessors are refused; other fields are never touched. */
function pick(obj, keys, what) {
  if (!isPlain(obj)) throw fail('context_reader_contract_violation', `${what} must be a plain object`);
  const out = {};
  for (const key of keys) {
    const d = Object.getOwnPropertyDescriptor(obj, key);
    if (!d) continue;
    if (!('value' in d)) throw fail('context_reader_contract_violation', `${what}.${key} must be a plain data property`);
    out[key] = d.value;
  }
  return out;
}

/* --------------------------------------------------------------- request */

const REQUEST_FIELDS = Object.freeze(['tenantId', 'objectiveId', 'rootTaskId', 'now', 'steps', 'evidenceRefs', 'suppliedContract']);
const REQUEST_REQUIRED = Object.freeze(['tenantId', 'objectiveId', 'rootTaskId', 'now', 'steps']);

function snapshotRequest(request) {
  if (!isPlain(request)) throw fail('context_request_invalid', 'assembly request must be a plain object');
  const out = {};
  for (const key of Reflect.ownKeys(request)) {
    if (typeof key !== 'string' || !REQUEST_FIELDS.includes(key)) throw fail('context_request_invalid', `assembly does not accept field: ${String(key)}`);
    const d = Object.getOwnPropertyDescriptor(request, key);
    if (!d || !('value' in d)) throw fail('context_request_invalid', `field ${key} must be a plain data property`);
    out[key] = d.value; // each field is read exactly once
  }
  for (const key of REQUEST_REQUIRED) if (!hasOwn(out, key)) throw fail('context_binding_required', `${key} is required`);
  return out;
}

const STEP_ID = /^[a-z][a-z0-9_-]{0,39}$/;
/** Validate step needs BEFORE any reader is touched (B1-07). */
function normalizeSteps(raw) {
  if (!Array.isArray(raw) || raw.length < 1 || raw.length > MAX_STEPS) throw fail('context_request_invalid', `steps must list 1..${MAX_STEPS} steps`);
  const seen = new Set();
  const steps = raw.map((s) => {
    if (!isPlain(s)) throw fail('context_request_invalid', 'step must be a plain object');
    const allowed = ['stepId', 'capabilityNeed', 'evidenceNeeds'];
    for (const k of Reflect.ownKeys(s)) if (typeof k !== 'string' || !allowed.includes(k)) throw fail('context_request_invalid', `step does not accept field: ${String(k)}`);
    const { stepId, capabilityNeed, evidenceNeeds } = pick(s, allowed, 'step');
    if (typeof stepId !== 'string' || !STEP_ID.test(stepId)) throw fail('context_request_invalid', 'stepId is malformed');
    if (seen.has(stepId)) throw fail('context_request_invalid', 'stepId repeated');
    seen.add(stepId);
    if (typeof capabilityNeed !== 'string' || !SUPPORTED_CAPABILITY_NEEDS.includes(capabilityNeed)) throw fail('context_capability_unsupported', 'capabilityNeed is not supported');
    if (!isPlain(evidenceNeeds)) throw fail('context_request_invalid', 'evidenceNeeds must be an object');
    for (const k of Reflect.ownKeys(evidenceNeeds)) if (k !== 'domains' && k !== 'minItems') throw fail('context_request_invalid', 'evidenceNeeds accepts only domains and minItems');
    const { domains, minItems } = pick(evidenceNeeds, ['domains', 'minItems'], 'evidenceNeeds');
    if (!Array.isArray(domains)) throw fail('context_request_invalid', 'evidenceNeeds.domains must be a list');
    for (const d of domains) if (typeof d !== 'string' || !ALLOWED_EVIDENCE_DOMAINS.includes(d)) throw fail('context_domain_unsupported', 'evidence domain is not supported');
    if (new Set(domains).size !== domains.length) throw fail('context_request_invalid', 'evidence domains must not repeat');
    if (!Number.isInteger(minItems) || minItems < 0 || minItems > MAX_PLAN_EVIDENCE_REFS) throw fail('context_request_invalid', `minItems must be an integer 0..${MAX_PLAN_EVIDENCE_REFS}`);
    if ((domains.length === 0) !== (minItems === 0)) throw fail('context_request_invalid', 'evidence domains and minItems must both be empty/zero or both be set');
    return { stepId, capabilityNeed, domains: [...domains].sort(), minItems };
  });
  return steps.sort((a, b) => (a.stepId < b.stepId ? -1 : a.stepId > b.stepId ? 1 : 0));
}

function normalizeRefs(raw) {
  if (raw === undefined) return [];
  if (!Array.isArray(raw) || raw.length > MAX_REFS_PER_STEP) throw fail('context_too_large', 'too many requested evidence references');
  for (const r of raw) if (typeof r !== 'string' || !REF.test(r)) throw fail('context_request_invalid', 'evidence reference is malformed');
  return [...new Set(raw)].sort();
}

/* --------------------------------------------------------------- readers */

/** Snapshot the injected readers once: known names only, own data functions only. */
function normalizeReaders(readers) {
  if (!isPlain(readers)) throw fail('context_readers_invalid', 'readers must be a plain object');
  const out = {};
  for (const key of Reflect.ownKeys(readers)) {
    if (typeof key !== 'string' || !READER_NAMES.includes(key)) throw fail('context_readers_invalid', `unknown reader: ${String(key)}`);
    const d = Object.getOwnPropertyDescriptor(readers, key);
    if (!d || !('value' in d) || typeof d.value !== 'function') throw fail('context_readers_invalid', `reader ${key} must be a function`);
    out[key] = d.value;
  }
  for (const key of ['root', 'objective', 'evidence']) if (!out[key]) throw fail('context_readers_invalid', `reader ${key} is required`);
  return Object.freeze(out);
}

/** Call a reader with a frozen copy of the binding. A throw is "unavailable" (never leaked) for evidence and "not found" for identity reads. */
async function callReader(fn, args) {
  return fn(deepFreeze({ ...args }));
}

/* --------------------------------------------------------- source building */

function freshness(observedMs, nowMs, freshnessMs) {
  if (observedMs === null) return { ageMs: null, fresh: null, state: 'unknown' };
  const age = nowMs - observedMs;
  if (age < 0) return { ageMs: age, fresh: false, state: 'future_dated' };
  return age <= freshnessMs ? { ageMs: age, fresh: true, state: 'fresh' } : { ageMs: age, fresh: false, state: 'stale' };
}

function evidenceItem(raw, binding, nowMs, freshnessMs, domain) {
  const v = pick(raw, ['ref', 'kind', 'source', 'observedAt', 'retrievedAt', 'tenantId'], 'evidence item');
  if (typeof v.ref !== 'string' || !REF.test(v.ref)) throw fail('context_item_invalid', 'evidence item ref is invalid');
  if (RESERVED_REF.test(v.ref)) throw fail('context_item_invalid', 'evidence item ref uses a reserved namespace');
  if (typeof v.source !== 'string' || !REF.test(v.source)) throw fail('context_item_invalid', 'evidence item source is invalid');
  if (v.kind !== 'observed') throw fail('context_item_invalid', 'evidence item kind must be observed');
  if (!hasOwn(v, 'observedAt') || v.observedAt === undefined) throw fail('context_item_invalid', 'evidence item must carry observedAt or an explicit null');
  const retrievedMs = parseInstant(v.retrievedAt);
  if (retrievedMs === null) throw fail('context_item_invalid', 'evidence item retrievedAt is invalid');
  let observedMs = null;
  if (v.observedAt !== null) {
    observedMs = parseInstant(v.observedAt);
    if (observedMs === null) observedMs = null; // unparseable is an unknown observation, never sufficient
  }
  if (idMatches(v.tenantId, binding.tenantId) !== true) throw notFound();
  const f = freshness(observedMs, nowMs, freshnessMs);
  return {
    ref: v.ref, kind: 'observed', source: v.source, domain,
    retrievedAt: iso(retrievedMs), observedAt: observedMs === null ? null : iso(observedMs),
    ageMs: f.ageMs, fresh: f.fresh, freshnessState: f.state,
  };
}

function readEvidencePage(page, binding, nowMs, freshnessMs, domain) {
  const p = pick(page, ['status', 'items', 'contradictions', 'unknowns'], 'evidence response');
  if (!['ok', 'unavailable', 'truncated'].includes(p.status)) throw fail('context_reader_contract_violation', 'evidence response status is invalid');
  if (p.status === 'unavailable') return { status: 'unavailable', items: [], contradictions: [], unknowns: [] };
  if (!Array.isArray(p.items)) throw fail('context_reader_contract_violation', 'evidence response items must be a list');
  if (p.items.length > MAX_REFS_PER_STEP) throw fail('context_too_large', 'evidence response exceeds the per-domain item bound');
  const byRef = new Map();
  for (const raw of p.items) {
    const item = evidenceItem(raw, binding, nowMs, freshnessMs, domain);
    const prior = byRef.get(item.ref);
    if (prior && canonical(prior) !== canonical(item)) throw fail('context_reader_contract_violation', 'conflicting duplicate evidence reference');
    byRef.set(item.ref, item);
  }
  // D2: a malformed contradiction/unknown list is a contract violation, never an empty list (a dropped contradiction would turn insufficient into sufficient).
  if (!Array.isArray(p.contradictions)) throw fail('context_reader_contract_violation', 'evidence response contradictions must be a list');
  if (!Array.isArray(p.unknowns)) throw fail('context_reader_contract_violation', 'evidence response unknowns must be a list');
  if (p.contradictions.length > 8 || p.unknowns.length > 8) throw fail('context_too_large', 'too many contradictions or unknowns');
  const contradictions = [];
  for (const raw of p.contradictions) {
    const c = pick(raw, ['code', 'refs'], 'contradiction');
    if (typeof c.code !== 'string' || !CODE.test(c.code)) throw fail('context_reader_contract_violation', 'contradiction code is invalid');
    if (!Array.isArray(c.refs)) throw fail('context_reader_contract_violation', 'contradiction refs must be a list');
    const refs = c.refs;
    if (refs.length > 8 || refs.some(r => typeof r !== 'string' || !REF.test(r) || RESERVED_REF.test(r))) throw fail('context_reader_contract_violation', 'contradiction refs are invalid');
    contradictions.push({ domain, code: c.code, refs: [...new Set(refs)].sort() });
  }
  const unknowns = [];
  for (const raw of p.unknowns) {
    const u = pick(raw, ['code'], 'unknown');
    if (typeof u.code !== 'string' || !CODE.test(u.code)) throw fail('context_reader_contract_violation', 'unknown code is invalid');
    unknowns.push({ domain, code: u.code });
  }
  const sort = (a, b) => (canonical(a) < canonical(b) ? -1 : 1);
  return { status: p.status, items: [...byRef.values()].sort((a, b) => (a.ref < b.ref ? -1 : a.ref > b.ref ? 1 : 0)), contradictions: contradictions.sort(sort), unknowns: unknowns.sort(sort) };
}

/* ------------------------------------------------------ candidate context */

function candidateString(v, field) {
  if (typeof v !== 'string') throw fail('context_candidate_invalid', `${field} items must be strings`);
  const t = v.trim();
  if (!t || t !== v || /[\u0000-\u001f\u007f]/.test(v)) throw fail('context_candidate_invalid', `${field} items must be trimmed, non-empty, without control characters`);
  if ([...v].length > MAX_CANDIDATE_ITEM_CHARS) throw fail('context_too_large', `${field} item exceeds ${MAX_CANDIDATE_ITEM_CHARS} characters`);
  return v;
}

/**
 * B1-11. Candidate fields are mutable context, never authority: only allowlisted keys are read
 * (other keys are listed by NAME and their values never touched), values are type/size checked,
 * `authority:false` is stamped, and exclusions can only remove entries from geography/segments.
 */
function extractCandidates(capabilityNeed, objective, retrievedMs, objectiveId) {
  const policy = CANDIDATE_POLICY[capabilityNeed];
  const ctx = objective.context === undefined || objective.context === null ? {} : objective.context;
  if (!isPlain(ctx)) throw fail('context_candidate_invalid', 'objective context must be an object');
  const excluded = []; let overflow = 0;
  const fields = {};
  for (const key of Reflect.ownKeys(ctx)) {
    if (typeof key !== 'string') continue;
    if (!policy.allowed.includes(key)) {
      if (excluded.length < MAX_EXCLUDED_REPORTED) excluded.push({ key: /^[A-Za-z0-9_.-]{1,64}$/.test(key) ? key : '[invalid_key]', reason: AUTHORITY_SHAPED_KEY.test(key) ? 'authority_shaped' : 'not_allowlisted' });
      else overflow += 1;
      continue;
    }
    const d = Object.getOwnPropertyDescriptor(ctx, key);
    if (!d || !('value' in d)) throw fail('context_candidate_invalid', `${key} must be a plain data property`);
    const list = d.value;
    if (!Array.isArray(list)) throw fail('context_candidate_invalid', `${key} must be a list`);
    if (list.length > MAX_CANDIDATE_ITEMS) throw fail('context_too_large', `${key} exceeds ${MAX_CANDIDATE_ITEMS} items`);
    const items = [];
    for (let i = 0; i < list.length; i += 1) {
      if (!Object.prototype.hasOwnProperty.call(list, i)) throw fail('context_candidate_invalid', `${key} must not be a sparse list`);
      items.push(candidateString(list[i], key));
    }
    fields[key] = [...new Set(items)].sort();
  }
  const sortKey = (a, b) => (canonical(a) < canonical(b) ? -1 : 1);
  excluded.sort(sortKey);
  if (Buffer.byteLength(canonical(fields), 'utf8') > MAX_CANDIDATE_BYTES) throw fail('context_too_large', `candidate context exceeds ${MAX_CANDIDATE_BYTES} bytes`);

  const exclusions = new Set((fields.exclusions || []).map(s => s.toLowerCase()));
  const effective = {};
  const missing = [];
  for (const field of policy.required) {
    if (!hasOwn(fields, field) || fields[field].length === 0) { missing.push({ field, reason: hasOwn(fields, field) ? 'empty' : 'absent' }); continue; }
    effective[field] = fields[field].filter(s => !exclusions.has(s.toLowerCase())); // narrowing only; never adds
    if (effective[field].length === 0) missing.push({ field, reason: 'excluded_all' });
  }
  return {
    capabilityNeed, status: missing.length ? 'insufficient_context' : 'complete', authority: false,
    source: 'operator_objectives.context', objectiveId, observedAt: objective.updatedAt, retrievedAt: iso(retrievedMs),
    fields, effective, missing, excluded, excludedOverflow: overflow,
  };
}

/* ----------------------------------------------------------- sufficiency */

function stepSufficiency(step, domainResults, candidates) {
  const reasons = new Set();
  const used = new Map(); const all = new Map();
  for (const domain of step.domains) {
    const r = domainResults.get(domain);
    if (r.status === 'unavailable') reasons.add('unavailable');
    if (r.status === 'truncated') reasons.add('truncated');
    if (r.status !== 'unavailable' && r.items.length === 0) reasons.add('missing');
    if (r.contradictions.length) reasons.add('contradicted');
    for (const item of r.items) { all.set(item.ref, item); if (item.fresh === true) used.set(item.ref, item); }
  }
  if (step.minItems > 0 && used.size < step.minItems && !reasons.has('missing') && !reasons.has('unavailable')) {
    if ([...all.values()].some(i => i.fresh !== true)) reasons.add('stale');
    else if (all.size > 0) reasons.add('below_min_items');
  }
  const ordered = SUFFICIENCY_REASONS.filter(r => reasons.has(r));
  const cand = candidates[step.capabilityNeed];
  const evidenceRefs = [...used.keys()].sort();
  if (evidenceRefs.length > MAX_REFS_PER_STEP) throw fail('context_too_large', 'step exceeds the per-step reference bound');
  return {
    stepId: step.stepId, capabilityNeed: step.capabilityNeed, minItems: step.minItems, domains: step.domains,
    sufficient: ordered.length === 0 && cand.status === 'complete',
    reasons: ordered, candidateStatus: cand.status, evidenceRefs,
  };
}

/* -------------------------------------------------------------- assembly */

/**
 * Assemble the context snapshot. `readers` = { root, objective, evidence, evidenceByRef? } (trusted boundary above).
 * Result: `{ status: 'sufficient'|'insufficient', admissible, snapshot, diagnostics }`.
 */
async function assembleObjectiveContext(request, readers) {
  const snap = snapshotRequest(request);
  const binding = { tenantId: bindingText(snap.tenantId, 'tenantId'), objectiveId: bindingText(snap.objectiveId, 'objectiveId'), rootTaskId: bindingText(snap.rootTaskId, 'rootTaskId') };
  const nowMs = clockMs(snap.now);
  const steps = normalizeSteps(snap.steps);              // unsupported domain/capability refused here: reader calls so far = 0
  const requestedRefs = normalizeRefs(snap.evidenceRefs);
  const rd = normalizeReaders(readers);
  if (requestedRefs.length && !rd.evidenceByRef) throw fail('context_readers_invalid', 'reader evidenceByRef is required for explicit evidence references');
  Object.freeze(binding);

  // 1. Authority: the persisted root and its contract. Missing, foreign or mismatched are indistinguishable.
  let rootRaw;
  try { rootRaw = await callReader(rd.root, binding); } catch (_) { throw notFound(); }
  if (rootRaw === null || rootRaw === undefined) throw notFound();
  const root = pick(rootRaw, ['tenantId', 'objectiveId', 'rootTaskId', 'role', 'contract', 'retrievedAt'], 'root');
  if (!idMatches(root.tenantId, binding.tenantId) || !idMatches(root.objectiveId, binding.objectiveId) || !idMatches(root.rootTaskId, binding.rootTaskId) || root.role !== 'root') throw notFound();
  const rootRetrievedMs = parseInstant(root.retrievedAt);
  if (rootRetrievedMs === null) throw fail('context_reader_contract_violation', 'root retrievedAt is invalid');
  let contract;
  try { contract = validateObjectiveContract(root.contract, { allowExpired: true }); } catch (_) { throw fail('context_reader_contract_violation', 'persisted contract failed validation'); }
  const contractFingerprint = fingerprint(contract);

  // 2. Objective row: mutable context, tenant/objective/active checks.
  let objRaw;
  try { objRaw = await callReader(rd.objective, binding); } catch (_) { throw notFound(); }
  if (objRaw === null || objRaw === undefined) throw notFound();
  const objective = pick(objRaw, ['id', 'tenantId', 'status', 'updatedAt', 'context', 'retrievedAt'], 'objective');
  if (!idMatches(objective.id, binding.objectiveId) || !idMatches(objective.tenantId, binding.tenantId)) throw notFound();
  if (objective.status !== 'active') throw fail('context_objective_not_active', 'objective is not active', 409);
  const objRetrievedMs = parseInstant(objective.retrievedAt);
  if (objRetrievedMs === null) throw fail('context_reader_contract_violation', 'objective retrievedAt is invalid');
  const updatedMs = parseInstant(objective.updatedAt);
  const objectiveForCandidates = { context: objective.context, updatedAt: updatedMs === null ? null : iso(updatedMs) };

  // 3. Candidate context, once per capability need.
  const candidates = {};
  for (const need of [...new Set(steps.map(s => s.capabilityNeed))].sort()) candidates[need] = extractCandidates(need, objectiveForCandidates, objRetrievedMs, binding.objectiveId);

  // 4. Evidence, one bounded read per distinct allowed domain, in sorted order.
  const domainResults = new Map();
  for (const domain of [...new Set(steps.flatMap(s => s.domains))].sort()) {
    let page;
    try { page = await callReader(rd.evidence, { ...binding, domain, limit: MAX_REFS_PER_STEP }); } catch (_) { page = { status: 'unavailable' }; }
    domainResults.set(domain, readEvidencePage(page, binding, nowMs, contract.evidenceFreshnessMs, domain));
  }

  // 5. Explicitly requested evidence references: missing and foreign are the same error.
  const explicit = [];
  for (const ref of requestedRefs) {
    let raw;
    try { raw = await callReader(rd.evidenceByRef, { ...binding, ref }); } catch (_) { throw notFound(); }
    if (raw === null || raw === undefined) throw notFound();
    const item = evidenceItem(raw, binding, nowMs, contract.evidenceFreshnessMs, 'requested');
    if (item.ref !== ref) throw notFound();
    explicit.push(item);
  }

  // 6. Build the snapshot from picked, validated parts only.
  const stepVerdicts = steps.map(s => stepSufficiency(s, domainResults, candidates));
  const sources = [];
  sources.push({ ref: `root:${binding.rootTaskId}`, kind: 'authoritative', source: 'max_durable_execution_tasks.root', observedAt: null, retrievedAt: iso(rootRetrievedMs), ageMs: null, fresh: null, freshnessState: 'authoritative', authority: true });
  sources.push({ ref: `objective:${binding.objectiveId}`, kind: 'authoritative', source: 'operator_objectives.identity', observedAt: null, retrievedAt: iso(objRetrievedMs), ageMs: null, fresh: null, freshnessState: 'authoritative', authority: true });
  for (const need of Object.keys(candidates)) {
    for (const field of Object.keys(candidates[need].fields).sort()) {
      sources.push({ ref: `objective:${binding.objectiveId}:context.${field}`, kind: 'mutable_context', source: `operator_objectives.context.${field}`, observedAt: objectiveForCandidates.updatedAt, retrievedAt: iso(objRetrievedMs), ageMs: null, fresh: null, freshnessState: 'not_applicable', authority: false });
    }
  }
  const evidenceByRef = new Map();
  // D3: one evidence ref is one fact. The same ref seen in several domains must agree on every field except the
  // domain label (source, observedAt, retrievedAt, freshness); a disagreement is a reader contract violation, and an
  // agreeing duplicate is kept once (first domain in sorted order) so the snapshot never shows two rows for one ref.
  for (const r of domainResults.values()) {
    for (const i of r.items) {
      const prior = evidenceByRef.get(i.ref);
      if (prior && canonical({ ...prior, domain: '' }) !== canonical({ ...i, domain: '' })) throw fail('context_reader_contract_violation', 'conflicting duplicate evidence reference');
      if (!prior) evidenceByRef.set(i.ref, i);
    }
  }
  for (const i of explicit) { const prior = evidenceByRef.get(i.ref); if (prior && canonical({ ...prior, domain: '' }) !== canonical({ ...i, domain: '' })) throw fail('context_reader_contract_violation', 'conflicting duplicate evidence reference'); if (!prior) evidenceByRef.set(i.ref, i); }
  for (const i of [...evidenceByRef.values()].sort((a, b) => (a.ref < b.ref ? -1 : 1))) sources.push({ ...i, authority: false });

  const contradictions = [...domainResults.values()].flatMap(r => r.contradictions);
  const unknowns = [...domainResults.values()].flatMap(r => r.unknowns);
  const allSufficient = stepVerdicts.every(s => s.sufficient);
  const body = {
    schemaVersion: SNAPSHOT_SCHEMA_VERSION,
    binding: { ...binding, contractFingerprint },
    assembledAt: iso(nowMs),
    evidenceFreshnessMs: contract.evidenceFreshnessMs,
    sources, candidates, contradictions, unknowns, steps: stepVerdicts,
    excluded: ['conversation_text', 'credentials', 'tokens', 'sessions', 'cie_blobs', 'foreign_tenant_data'],
  };
  if (Buffer.byteLength(canonical(body), 'utf8') > MAX_SNAPSHOT_BYTES) throw fail('context_too_large', `snapshot exceeds ${MAX_SNAPSHOT_BYTES} bytes`);
  const snapshot = deepFreeze({ ...body, fingerprint: fingerprint(body) });
  return deepFreeze({
    status: allSufficient ? 'sufficient' : 'insufficient',
    admissible: allSufficient,
    snapshot,
    diagnostics: { callerContractSupplied: hasOwn(snap, 'suppliedContract'), callerContractIgnored: hasOwn(snap, 'suppliedContract') },
  });
}

/**
 * Consumption-boundary verification (D4, MAX-P0-005 PR-B1-R1).
 *
 * A snapshot fingerprint is an UNKEYED digest: a caller can recompute it over any content, so it proves
 * canonical integrity only -- never trusted provenance. Provenance of a snapshot is PR-B2's authoritative
 * persisted retrieval; this pure module can only (a) require the consumer to state the exact binding it
 * expects, (b) reject any snapshot bound elsewhere, (c) verify canonical integrity and required
 * structure, and (d) re-derive every verdict from the snapshot's own facts so a forged `sufficient` /
 * `admissible` flag cannot independently establish eligibility.
 */
function requireExpected(expected) {
  if (!isPlain(expected)) throw fail('context_binding_required', 'tenant, objective, root and contract binding is required');
  for (const k of ['tenantId', 'objectiveId', 'rootTaskId']) {
    if (!hasOwn(expected, k) || typeof expected[k] !== 'string' || expected[k] === '') throw fail('context_binding_required', `${k} binding is required`);
  }
  if (!hasOwn(expected, 'contract') || !isPlain(expected.contract)) throw fail('context_binding_required', 'contract binding is required');
  let contract;
  try { contract = validateObjectiveContract(expected.contract, { allowExpired: true }); } catch (_) { throw fail('context_binding_required', 'contract binding failed validation'); }
  return { tenantId: expected.tenantId, objectiveId: expected.objectiveId, rootTaskId: expected.rootTaskId, contractFingerprint: fingerprint(contract) };
}

function verifyContextResult(result, expected) {
  const want = requireExpected(expected);
  const invalid = (m) => fail('context_result_invalid', m);
  if (!isPlain(result) || !isPlain(result.snapshot)) throw invalid('not a context result');
  const snap = result.snapshot;
  if (snap.schemaVersion !== SNAPSHOT_SCHEMA_VERSION || typeof snap.fingerprint !== 'string' || !isPlain(snap.binding)) throw invalid('not a context snapshot');
  const { fingerprint: claimed, ...body } = snap;
  let canon;
  try { canon = JSON.parse(JSON.stringify(body)); } catch (_) { throw invalid('snapshot is not canonical data'); }
  if (fingerprint(canon) !== claimed) throw fail('context_integrity_mismatch', 'snapshot was altered');
  const b = snap.binding;
  if (b.tenantId !== want.tenantId) throw fail('context_tenant_mismatch', 'snapshot belongs to another tenant');
  if (b.objectiveId !== want.objectiveId) throw fail('context_objective_mismatch', 'snapshot belongs to another objective');
  if (b.rootTaskId !== want.rootTaskId) throw fail('context_root_mismatch', 'snapshot belongs to another root');
  if (b.contractFingerprint !== want.contractFingerprint) throw fail('context_contract_mismatch', 'snapshot was assembled under another contract');
  if (!Array.isArray(snap.steps) || !Array.isArray(snap.sources)) throw invalid('snapshot structure is incomplete');
  const refs = new Map();
  for (const src of snap.sources) { if (!isPlain(src) || typeof src.ref !== 'string') throw invalid('snapshot source is malformed'); refs.set(src.ref, src); }
  let derived = true;
  for (const st of snap.steps) {
    if (!isPlain(st) || typeof st.stepId !== 'string' || typeof st.sufficient !== 'boolean' || !Array.isArray(st.reasons) || !Array.isArray(st.evidenceRefs)
      || !Number.isInteger(st.minItems) || st.minItems < 0 || typeof st.candidateStatus !== 'string') throw invalid('snapshot step is malformed');
    // A step is sufficient only when it says nothing is missing, its candidate is complete, and every cited
    // reference is an observed, fresh source carried by this very snapshot, in the required quantity.
    const grounded = st.evidenceRefs.length >= st.minItems && st.evidenceRefs.length <= MAX_REFS_PER_STEP
      && st.evidenceRefs.every(r => { const src = refs.get(r); return !!src && src.kind === 'observed' && src.fresh === true && typeof src.observedAt === 'string'; });
    const sufficient = st.reasons.length === 0 && st.candidateStatus === 'complete' && grounded;
    if (st.sufficient !== sufficient) throw fail('context_verdict_mismatch', 'step sufficiency does not follow from the snapshot');
    if (!sufficient) derived = false;
  }
  if (result.status !== (derived ? 'sufficient' : 'insufficient') || result.admissible !== derived) throw fail('context_verdict_mismatch', 'result verdict does not follow from the snapshot');
  return result;
}

/** Verify the result against the consumer's stated binding, then refuse an insufficient one (no intervention event is written here). */
function assertAdmissible(result, expected) {
  verifyContextResult(result, expected);
  if (result.admissible !== true || result.status !== 'sufficient') {
    const reasons = [...new Set(result.snapshot.steps.flatMap(s => (s.reasons.length ? s.reasons : (s.candidateStatus !== 'complete' ? ['insufficient_context'] : []))))];
    const err = fail('context_insufficient', 'required context is insufficient', 409);
    err.reasons = reasons;
    throw err;
  }
  return result;
}

/** Plan-input context for one step (what ObjectivePlan accepts): fresh refs and the oldest observation. Never truncates. */
function stepPlanContext(result, stepId, expected) {
  verifyContextResult(result, expected);
  const step = result.snapshot.steps.find(s => s.stepId === stepId);
  if (!step || !step.sufficient) throw fail('context_insufficient', 'step context is not sufficient', 409);
  if (step.evidenceRefs.length === 0) return {};
  if (step.evidenceRefs.length > MAX_PLAN_EVIDENCE_REFS) throw fail('context_too_large', 'step has more evidence references than a plan input can hold');
  const observed = result.snapshot.sources.filter(s => step.evidenceRefs.includes(s.ref)).map(s => Date.parse(s.observedAt));
  return { evidenceRefs: [...step.evidenceRefs], capturedAt: iso(Math.min(...observed)) };
}

module.exports = {
  SNAPSHOT_SCHEMA_VERSION, MAX_SNAPSHOT_BYTES, MAX_REFS_PER_STEP, MAX_PLAN_EVIDENCE_REFS, ALLOWED_EVIDENCE_DOMAINS, SUPPORTED_CAPABILITY_NEEDS,
  SUFFICIENCY_REASONS, CANDIDATE_POLICY, MAX_CANDIDATE_ITEMS, MAX_CANDIDATE_ITEM_CHARS, MAX_CANDIDATE_BYTES, READER_NAMES,
  ObjectiveContextError, assembleObjectiveContext, verifyContextResult, assertAdmissible, stepPlanContext,
};
