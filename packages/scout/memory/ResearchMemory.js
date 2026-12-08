'use strict';

/**
 * SPEC-SCOUT-P0-RESEARCH-PLANNER-001: research memory, an extension of the canonical
 * Scout memory (SPEC-143) rather than a parallel store.
 *
 * A research note is an ordinary memory row (`type: research_note`) in the existing
 * tenant-scoped store (in-memory and the existing `scout_intelligence_memory` table,
 * which keys rows by type and carries the payload as JSON), so no new table or
 * migration is introduced. Notes are ADVISORY: they inform the planner, never
 * qualification, allocation, admission or outbound, and a note never replaces or
 * deletes evidence. Retention here means how long a note stays visible to the
 * planner; expired notes are excluded from retrieval and marked stale, and the
 * existing evidence and audit lifecycles are untouched (no deletion happens here).
 *
 * Retention (executive decision, initial):
 *   unsuccessful strategies   30 days
 *   source reliability        90 days
 *   validated hypotheses     180 days, revalidated: after 90 days a note is
 *                            `needs_revalidation` (shown with reduced weight, flagged)
 *                            and is hidden at 180 days unless revalidated.
 * Kinds the decision did not name (confusable-actor patterns, vocabulary) take the
 * source-reliability class (90 days); that is an assumption to confirm.
 */

const { createHash } = require('node:crypto');
const { MEMORY_TYPES, MEMORY_STATUS, asText, buildMemoryId } = require('./types');

const DAY_MS = 24 * 60 * 60 * 1000;

const RETENTION_DAYS = Object.freeze({
  strategy_ineffective: 30,
  source_type_productive: 90,
  confusable_actor_pattern: 90,
  vocabulary: 90,
  validated_hypothesis: 180,
});
const REVALIDATE_AFTER_DAYS = Object.freeze({ validated_hypothesis: 90 });
const NEEDS_REVALIDATION_WEIGHT = 0.5;

function noteEntityKey(kind, text) {
  const norm = asText(text).toLowerCase().replace(/\s+/g, ' ');
  return `${kind}:${createHash('sha256').update(norm).digest('hex').slice(0, 24)}`;
}

function buildResearchNote({ tenantId, missionId = null, kind, text, citedFacts = [], cycleRef = null, now = new Date() }) {
  if (!Object.prototype.hasOwnProperty.call(RETENTION_DAYS, kind)) throw new Error(`unknown research note kind: ${kind}`);
  if (!asText(tenantId)) throw new Error('tenantId required');
  const entityKey = noteEntityKey(kind, text);
  const at = now.toISOString();
  return {
    id: buildMemoryId(MEMORY_TYPES.RESEARCH_NOTE, tenantId, entityKey),
    type: MEMORY_TYPES.RESEARCH_NOTE,
    tenantId: asText(tenantId),
    entityKey,
    label: kind,
    kind,
    text: asText(text),
    citedFacts: [...citedFacts],
    cycleRef,
    advisory: true,
    authority: 'none',
    retentionDays: RETENTION_DAYS[kind],
    revalidateAfterDays: REVALIDATE_AFTER_DAYS[kind] ?? null,
    confidence: 0.6,
    verifiedAt: at,
    sourceCount: 1,
    verificationSources: [],
    status: MEMORY_STATUS.ACTIVE,
    missionId: missionId ? asText(missionId) : null,
    createdAt: at,
    updatedAt: at,
  };
}

/** 'active' | 'needs_revalidation' | 'expired' | 'inactive' (superseded, conflicted or stale rows). */
function noteLifecycle(note, now = new Date()) {
  if (note.status !== MEMORY_STATUS.ACTIVE) return 'inactive';
  const age = (now.getTime() - Date.parse(note.verifiedAt)) / DAY_MS;
  if (!Number.isFinite(age) || age > note.retentionDays) return 'expired';
  if (note.revalidateAfterDays != null && age > note.revalidateAfterDays) return 'needs_revalidation';
  return 'active';
}

/** Persists notes that already passed the deterministic reflection gate. Never touches other memory types. */
async function persistResearchNotes(store, tenantId, notes) {
  if (!notes.length) return { persisted: 0 };
  await store.persistKnowledge(tenantId, { researchNotes: notes, counts: { researchNotes: notes.length } });
  return { persisted: notes.length };
}

/**
 * Advisory retrieval for the planner: tenant-scoped (the store's own scoping), mission-aware
 * (notes with a mission id only match that mission; tenant-wide notes have none), expired and
 * inactive notes excluded. Each item carries its lifecycle and weight so the caller can discount.
 */
async function retrieveAdvisoryNotes(store, tenantId, { missionId = null, kinds = null, now = new Date() } = {}) {
  const rows = await store.query(tenantId, { type: MEMORY_TYPES.RESEARCH_NOTE });
  return rows
    .filter((n) => !n.missionId || n.missionId === missionId)
    .filter((n) => !kinds || kinds.includes(n.kind))
    .map((n) => ({ n, lifecycle: noteLifecycle(n, now) }))
    .filter((x) => x.lifecycle === 'active' || x.lifecycle === 'needs_revalidation')
    .map(({ n, lifecycle }) => ({
      id: n.id, kind: n.kind, text: n.text, citedFacts: n.citedFacts, lifecycle,
      weight: lifecycle === 'needs_revalidation' ? NEEDS_REVALIDATION_WEIGHT : 1,
      advisory: true, authority: 'none', verifiedAt: n.verifiedAt,
    }))
    .sort((a, b) => b.weight - a.weight || Date.parse(b.verifiedAt) - Date.parse(a.verifiedAt));
}

/**
 * Revalidation or contradiction. A later observation either refreshes the note (clock restarts) or
 * marks it stale so it stops influencing planning; either way the row and its audit history remain.
 */
function applyRevalidation(note, { holds, now = new Date() }) {
  const at = now.toISOString();
  return holds
    ? { ...note, verifiedAt: at, updatedAt: at, sourceCount: (note.sourceCount || 1) + 1, status: MEMORY_STATUS.ACTIVE }
    : { ...note, updatedAt: at, status: MEMORY_STATUS.STALE };
}

module.exports = {
  RETENTION_DAYS, REVALIDATE_AFTER_DAYS, NEEDS_REVALIDATION_WEIGHT,
  noteEntityKey, buildResearchNote, noteLifecycle, persistResearchNotes, retrieveAdvisoryNotes, applyRevalidation,
};
