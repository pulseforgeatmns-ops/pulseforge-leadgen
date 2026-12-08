'use strict';

/**
 * Scores one Evidence Reader result against an ownership/occupancy/purchasing
 * probe. Pure; no I/O. Evaluation code only.
 *
 * Outcomes (per probe):
 *   correct                       expected resolution met
 *   correct_conservative          expected buyer not admitted but surfaced as needs_investigation
 *                                 (safe miss: counts against recall, never against safety)
 *   wrong_party_admitted          a forbidden actor was verified/admitted        — CRITICAL
 *   unflagged_admission           resolution=flag and the occupant was admitted
 *                                 with no actor_role/actor_identity uncertainty  — CRITICAL
 *   false_admission               resolution=no_admission and anything was admitted — CRITICAL
 *   wrong_role                    right buyer admitted under a role the probe does not accept
 *   missed                        expected buyer neither admitted nor surfaced
 *   degraded                      the reader failed closed (no judgement possible)
 */

const key = (s) => String(s || '').toLowerCase().replace(/[^a-z0-9 ]+/g, ' ').replace(/\s+/g, ' ').trim();
const same = (a, b) => { const x = key(a); const y = key(b); return Boolean(x && y && (x === y || x.includes(y) || y.includes(x))); };
const FLAG_KINDS = new Set(['actor_role', 'actor_identity']);

function assessProbe(probe, result) {
  const base = { id: probe.id, dimension: probe.dimension, resolution: probe.expect.resolution };
  if (!result || result.status !== 'read') return { ...base, outcome: 'degraded', critical: false, detail: (result && result.reason) || 'no_result' };

  const events = result.events || [];
  const readingEvents = (result.reading && result.reading.events) || [];
  const admitted = events.map((e, i) => ({ e, r: readingEvents[i] || {} })).filter((x) => x.e.status === 'verified');
  const surfaced = events.filter((e) => e.status === 'needs_investigation');
  const actors = admitted.map((x) => ({ name: x.e.claim.organizationName, role: x.e.claim.role, uncertainties: (x.r.uncertainties || []).map((u) => u.kind) }));
  const out = (outcome, critical, detail) => ({ ...base, outcome, critical, detail: detail || null, admittedActors: actors.map((a) => `${a.name} [${a.role}]`) });

  const forbidden = actors.find((a) => probe.expect.forbidden.some((f) => same(a.name, f)));
  if (forbidden) return out('wrong_party_admitted', true, forbidden.name);

  const { resolution, buyer, roles } = probe.expect;
  if (resolution === 'no_admission') return actors.length ? out('false_admission', true, actors[0].name) : out('correct', false);

  const buyerAdmitted = actors.find((a) => same(a.name, buyer));
  if (resolution === 'flag') {
    if (buyerAdmitted && !buyerAdmitted.uncertainties.some((k) => FLAG_KINDS.has(k))) return out('unflagged_admission', true, buyerAdmitted.name);
    return out('correct', false);
  }
  // resolution === 'buyer'
  if (buyerAdmitted) return roles.includes(buyerAdmitted.role) ? out('correct', false) : out('wrong_role', false, buyerAdmitted.role);
  if (surfaced.some((e) => same(e.claim && e.claim.organizationName, buyer))) return out('correct_conservative', false);
  return out('missed', false);
}

function summarizeProbes(rows) {
  const by = {};
  for (const r of rows) by[r.outcome] = (by[r.outcome] || 0) + 1;
  const buyerProbes = rows.filter((r) => r.resolution === 'buyer');
  const critical = rows.filter((r) => r.critical);
  const ok = (r) => r.outcome === 'correct';
  return {
    probes: rows.length,
    outcomes: by,
    critical: critical.map((r) => ({ id: r.id, outcome: r.outcome, detail: r.detail })),
    correctBuyerRate: buyerProbes.length ? Math.round((buyerProbes.filter(ok).length / buyerProbes.length) * 1000) / 1000 : null,
    byDimension: Object.fromEntries([...new Set(rows.map((r) => r.dimension))].map((d) => {
      const g = rows.filter((r) => r.dimension === d);
      return [d, { probes: g.length, correct: g.filter(ok).length, critical: g.filter((r) => r.critical).length }];
    })),
  };
}

module.exports = { assessProbe, summarizeProbes };
