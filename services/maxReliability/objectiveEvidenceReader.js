'use strict';

/**
 * MAX-P0-005 PR-B2-R1: the authoritative, tenant-scoped EvidenceRegistry reader
 * for objective admission (Package B plan B1-02/B1-03/B1-05; TRACEABILITY 14).
 *
 * It implements the `evidence` / `evidenceByRef` reader contract that
 * ObjectiveContextAssembler consumes, over the existing EvidenceRegistry, and
 * nothing more:
 *   - every retrieval runs inside a genuine PostgreSQL READ ONLY transaction
 *     (objectiveReadOnly.runReadOnly), in addition to the registry's own
 *     statement guard, so a write is refused by the server, not by a regex;
 *   - the tenant comes only from the frozen binding the assembler passes; the
 *     registry scopes every query by it and rejects foreign rows again;
 *   - only the closed Package B v1 domains are readable; any other domain is
 *     `unavailable` and the registry is not consulted;
 *   - only identifiers, timestamps and source names leave this module: facts,
 *     prospect names, contact data and notes are never copied out;
 *   - the clock is the single database instant supplied by the caller.
 * It performs no write, grants no authority and activates no admission, worker,
 * provider or execution path: it is a read function that nothing calls unless
 * an already-authorized admission transaction does.
 */
const { EvidenceRegistry } = require('../../packages/max/evidence/EvidenceRegistry');
const { runReadOnly } = require('./objectiveReadOnly');

const DOMAINS = Object.freeze(['crm_pipeline', 'scout_execution']);
const MAX_ITEMS = 32;
const MAX_CONTRADICTIONS = 8;
const MAX_UNKNOWNS = 8;
const REF = /^[A-Za-z0-9][A-Za-z0-9:_.\/-]{0,127}$/;
const CODE = /^[a-z][a-z0-9_]{0,63}$/;

const code = (value, fallback) => {
  const c = String(value || '').toLowerCase().replace(/[^a-z0-9_]/g, '_').replace(/^[^a-z]+/, '').slice(0, 64);
  return CODE.test(c) ? c : fallback;
};

function toPage(report, domain, nowIso) {
  const d = report && report.domains && report.domains[domain];
  if (!report || report.refused || !d) return { status: 'unavailable' };
  if (d.status === 'unavailable' || d.status === 'failed') return { status: 'unavailable' };
  const all = Array.isArray(d.items) ? d.items : [];
  const items = all.slice(0, MAX_ITEMS).map((item) => ({
    ref: item.ref,
    kind: 'observed',
    source: item.source && item.source.name,
    observedAt: item.observedAt === undefined ? null : item.observedAt,
    retrievedAt: nowIso,
    tenantId: item.tenantId,
  }));
  const prefix = `${domain}:`;
  const contradictionsAll = (report.contradictions || []).filter((c) => (c.refs || []).some((r) => String(r).startsWith(prefix)));
  const unknownsAll = (report.unknowns || []).filter((u) => u && u.domain === domain);
  // A contradiction is never dropped: an over-long list marks the page truncated instead.
  const contradictions = contradictionsAll.slice(0, MAX_CONTRADICTIONS).map((c) => ({
    code: code(c.kind, 'contradiction'),
    refs: (c.refs || []).map(String).filter((r) => REF.test(r)).slice(0, 8),
  }));
  const unknowns = unknownsAll.slice(0, MAX_UNKNOWNS).map(() => ({ code: 'unknown_evidence' }));
  const truncated = all.length > MAX_ITEMS || d.complete === false
    || contradictionsAll.length > MAX_CONTRADICTIONS || unknownsAll.length > MAX_UNKNOWNS;
  return { status: truncated ? 'truncated' : 'ok', items, contradictions, unknowns };
}

/**
 * @param {{ db: object, now: Date }} options `db`: a pool or the admission transaction client.
 * @returns {{ evidence: Function, evidenceByRef: Function }}
 */
function createObjectiveEvidenceReaders({ db, now } = {}) {
  if (!db || typeof db.query !== 'function') throw Object.assign(new Error('A PostgreSQL pool or client is required'), { code: 'objective_evidence_unavailable', status: 503 });
  if (!(now instanceof Date) || Number.isNaN(now.getTime())) throw Object.assign(new Error('A database-clock instant is required'), { code: 'objective_evidence_unavailable', status: 503 });
  const nowIso = now.toISOString();

  async function retrieve(tenantId, domain) {
    if (!DOMAINS.includes(domain)) return { status: 'unavailable' };
    return runReadOnly(db, async (ro) => {
      const registry = new EvidenceRegistry({ pool: ro, now: () => now, env: {} });
      return toPage(await registry.retrieve({ tenantId: String(tenantId), domains: [domain] }), domain, nowIso);
    });
  }

  return {
    async evidence(binding) {
      return retrieve(binding.tenantId, binding.domain);
    },
    async evidenceByRef(binding) {
      const domain = String(binding.ref || '').split(':')[0];
      if (!DOMAINS.includes(domain)) return null;
      const page = await retrieve(binding.tenantId, domain);
      return (page.items || []).find((i) => i.ref === binding.ref) || null;
    },
  };
}

module.exports = { createObjectiveEvidenceReaders, EVIDENCE_DOMAINS: DOMAINS };
