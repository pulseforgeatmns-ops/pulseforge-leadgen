'use strict';

/**
 * MAX-P0-005 Package D-B -- shared evidence helpers for the outcome verifiers. Pure functions, no I/O.
 *
 * Values arrive from the reader as JSON-shaped rows (timestamps as ISO strings, int8/numeric as strings), so every adapter normalises
 * through these helpers instead of trusting a driver type. A value that cannot be normalised is absent, never zero and never "now".
 */
const crypto = require('crypto');

const SYNTHETIC = 'synthetic_fixture';
const DAY_REF_MAX = 120;

/** ISO-8601 instant, or null. Accepts a Date or any string the platform can parse; refuses NaN dates. */
function toIso(value) {
  if (value == null || value === '') return null;
  const d = value instanceof Date ? value : new Date(value);
  return Number.isNaN(d.getTime()) ? null : d.toISOString();
}
const toMs = (value) => { const iso = toIso(value); return iso === null ? null : Date.parse(iso); };
/** Finite number, or null. int8/numeric arrive as strings; NaN, Infinity and blanks are not numbers. */
function toNum(value) {
  if (typeof value === 'number') return Number.isFinite(value) ? value : null;
  if (typeof value === 'string' && /^-?\d+(\.\d+)?$/.test(value.trim())) { const n = Number(value); return Number.isFinite(n) ? n : null; }
  return null;
}
/** Fixture or synthetic provenance is never evidence. `fixture` is the historical marker used on seeded prospect rows. */
const isSyntheticMarker = (v) => v === SYNTHETIC || v === 'fixture';
/** An evidence reference of at most 120 characters: `prefix:id`, with a long id replaced by a stable hash. */
function ref(prefix, id) {
  const text = `${prefix}:${String(id)}`;
  return text.length <= DAY_REF_MAX ? text : `${prefix}:${crypto.createHash('sha256').update(String(id)).digest('hex').slice(0, 32)}`;
}
const sameTenant = (value, tenantId) => value != null && String(value) === String(tenantId);

/** The observation shape a source may return for one predicate (the store derives everything else). */
function observation(kind, outcome, level, evidenceRefs, reasonCode, nextCheckAt) {
  const o = { kind, outcome, level, evidenceRefs: evidenceRefs || [] };
  if (reasonCode) o.reasonCode = reasonCode;
  if (nextCheckAt) o.nextCheckAt = nextCheckAt;
  return o;
}
const unverifiable = (kind, reasonCode) => observation(kind, 'unverifiable', 'observed', [], reasonCode);
const contradicted = (kind, reasonCode, refs) => observation(kind, 'contradicted', 'observed', refs || [], reasonCode);
const pending = (kind, reasonCode) => observation(kind, 'pending', 'observed', [], reasonCode);

module.exports = { SYNTHETIC, toIso, toMs, toNum, isSyntheticMarker, ref, sameTenant, observation, unverifiable, contradicted, pending };
