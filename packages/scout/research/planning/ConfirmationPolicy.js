'use strict';

/**
 * Confirmation policy for evidence readings.
 *
 * Ordinary confirmation: a second, independently prompted reading by the same model.
 * Material ambiguity (ownership, contradictory evidence, purchasing responsibility)
 * escalates to a stronger independent verification. Model agreement alone is never
 * enough: every reading must also pass the deterministic verifier, and a material fact
 * that stays unresolved ends in further investigation or a hold, never in confirmation.
 *
 * Pure decision logic over already-verified readings. It calls no model, performs no
 * escalation itself, and its output never makes anything admission-eligible
 * (`admissionEligible` is always false; admission is a separate, later authority).
 */

// Page language that moves cleaning purchasing responsibility away from the occupant.
const PURCHASING_CUE = /\b(?:janitorial|custodial|cleaning)\b[^.\n]{0,80}\b(?:provided|included|handled|covered|arranged)\b[^.\n]{0,60}\b(?:landlord|owner|property manager|management|lease)\b|\b(?:landlord|owner|property manager|management)\b[^.\n]{0,60}\b(?:provides?|handles?|arranges?|covers?|includes?)\b[^.\n]{0,60}\b(?:janitorial|custodial|cleaning|common[- ]area)\b|\b(?:janitorial|custodial|common[- ]area)\b[^.\n]{0,40}\bunder the lease\b/i;
const MATERIAL = Object.freeze({ OWNERSHIP: 'ownership_ambiguity', CONTRADICTION: 'contradictory_evidence', PURCHASING: 'purchasing_responsibility' });
const key = (s) => String(s || '').toLowerCase().replace(/[^a-z0-9 ]+/g, ' ').replace(/\s+/g, ' ').trim();

const eventOf = (v) => (v && Array.isArray(v.events) ? v.events.find((e) => e.status === 'verified') || null : null);
const readingEvent = (r, i) => (r && r.events ? r.events[i] : null);

function materialAmbiguities({ primary, secondary, pageText }) {
  const found = new Set();
  for (const r of [primary, secondary]) {
    (r.reading.events || []).forEach((e) => {
      const kinds = (e.uncertainties || []).map((u) => u.kind);
      if (kinds.includes('actor_role') || kinds.includes('actor_identity')) found.add(MATERIAL.OWNERSHIP);
      if ((e.contradictions || []).length) found.add(MATERIAL.CONTRADICTION);
    });
  }
  const a = eventOf(primary.verification); const b = eventOf(secondary.verification);
  if (a && b && (key(a.claim.organizationName) !== key(b.claim.organizationName) || a.claim.role !== b.claim.role)) found.add(MATERIAL.OWNERSHIP);
  if (PURCHASING_CUE.test(pageText || '')) found.add(MATERIAL.PURCHASING);
  return [...found];
}

/**
 * @param {object} input
 * @param {{reading, verification}} input.primary    first reading + its deterministic verification
 * @param {{reading, verification}} input.secondary  independently prompted reading (same model) + verification
 * @param {string} input.pageText
 * @param {object} [input.stronger]  result of a stronger independent verification, when one has been run:
 *        { available: boolean, reading, verification }
 * @param {object} [input.resolutions] evidence that resolves a material fact: { [materialKind]: { quote } },
 *        each quote must appear verbatim in the page (a model assertion is not evidence)
 */
function decideConfirmation({ primary, secondary, pageText, stronger = null, resolutions = {} }) {
  const base = { admissionEligible: false, requires: null, unresolved: [], findings: [] };
  const a = eventOf(primary.verification); const b = eventOf(secondary.verification);
  const norm = (s) => String(s).toLowerCase().replace(/\s+/g, ' ');
  const hasEvidence = (kind) => resolutions[kind] && typeof resolutions[kind].quote === 'string' && norm(pageText).includes(norm(resolutions[kind].quote));

  if (!a && !b) return { ...base, verdict: 'investigate', findings: ['no_verified_event_in_either_reading'] };
  if (!a || !b) return { ...base, verdict: 'investigate', findings: ['readings_disagree_on_existence_of_event'] };
  const same = key(a.claim.organizationName) === key(b.claim.organizationName) && key(a.claim.city) === key(b.claim.city) && a.claim.eventDate === b.claim.eventDate;
  const material = materialAmbiguities({ primary, secondary, pageText });

  if (!same && !material.includes(MATERIAL.OWNERSHIP)) return { ...base, verdict: 'investigate', findings: ['readings_disagree_on_actor_city_or_date'] };
  if (!material.length) return { ...base, verdict: 'confirmed', findings: ['independent_readings_agree', 'deterministic_verification_passed'] };

  // Material ambiguity: model agreement is not sufficient. Resolve each fact by the right means or hold.
  const unresolved = [];
  for (const kind of material) {
    if (hasEvidence(kind)) continue;
    if (kind === MATERIAL.OWNERSHIP && stronger && stronger.available) {
      const s = eventOf(stronger.verification);
      if (s && key(s.claim.organizationName) === key(a.claim.organizationName) && s.claim.role === a.claim.role && same) continue;
    }
    unresolved.push(kind);
  }
  if (!unresolved.length) return { ...base, verdict: 'confirmed', findings: ['material_facts_resolved', 'deterministic_verification_passed'], resolvedBy: material };
  if (!stronger) return { ...base, verdict: 'escalate', requires: 'stronger_independent_verification', unresolved, findings: ['material_ambiguity'] };
  if (!stronger.available) return { ...base, verdict: 'hold', unresolved, findings: ['stronger_verification_unavailable'] };
  // Stronger verification ran: it cannot resolve contradictory evidence or purchasing responsibility by itself.
  const needsInvestigation = unresolved.filter((k) => k !== MATERIAL.OWNERSHIP);
  return needsInvestigation.length
    ? { ...base, verdict: 'investigate', requires: 'further_investigation_evidence', unresolved, findings: ['unresolved_material_facts_need_evidence'] }
    : { ...base, verdict: 'hold', unresolved, findings: ['stronger_verification_did_not_resolve_ownership'] };
}

module.exports = { MATERIAL, PURCHASING_CUE, materialAmbiguities, decideConfirmation };
