'use strict';

/**
 * Shadow execution of the Evidence Reader beside the deterministic reader.
 *
 * Shadow means: observe and compare, change nothing. A shadow record is
 * `admitted:false` by construction, carries no page text, and is handed only to
 * an injected sink (default none). This module imports no database, qualification,
 * allocation or send code, and nothing here can produce a candidate.
 *
 * Production attachment is a single injection seam (`shadowReader` option of
 * the trigger public-web adapter / `ctx.shadowReader` of investigateSerpHit).
 * Nothing sets it in this release; it also needs budget authorization that the
 * research budget module does not grant yet (see createResearchBudgetPort).
 */

const { createHash } = require('node:crypto');
const { diagnoseTriggerEvent } = require('../../../services/anchorTriggerEventObservation');
const { nameKey } = require('./EvidenceVerifier');

function resolveShadowConfig(env = process.env) {
  const model = String(env.SCOUT_EVIDENCE_READER_MODEL || '').trim();
  const flag = env.SCOUT_EVIDENCE_READER_SHADOW === 'true';
  return { enabled: Boolean(flag && model), model: model || null, flag };
}

const keyOf = (name, city, date) => `${nameKey(name)}|${String(city || '').toLowerCase().replace(/,\s*nh$/i, '')}|${date}`;

function compare(deterministic, intelligence) {
  if (intelligence.status === 'degraded') return deterministic.found ? 'intelligence_degraded_deterministic_found' : 'intelligence_degraded';
  const verified = intelligence.events.filter((e) => e.status === 'verified');
  if (deterministic.found && verified.length) {
    const dk = keyOf(deterministic.organizationName, deterministic.city, deterministic.eventDate);
    return verified.some((e) => keyOf(e.claim.organizationName, e.claim.city, e.claim.eventDate) === dk) ? 'agree' : 'disagree';
  }
  if (deterministic.found) return 'deterministic_only';
  if (verified.length) return 'intelligence_only';
  return 'neither';
}

function summarizeDeterministic(pageText, category, now) {
  const { observation, reason } = diagnoseTriggerEvent(pageText, category, { now });
  return observation
    ? { found: true, organizationName: observation.organizationName, city: observation.facilityLocation.replace(/,\s*NH$/i, ''),
      eventDate: observation.eventDate, reason: null }
    : { found: false, reason };
}

function createShadowReader({ reader, sink = null, now = () => new Date() } = {}) {
  if (!reader || typeof reader.read !== 'function') throw new Error('createShadowReader requires an Evidence Reader');
  return async function shadowRead({ page, category, hit = null } = {}) {
    const pageText = page && typeof page.pageText === 'string' ? page.pageText : '';
    const at = now();
    const deterministic = summarizeDeterministic(pageText, category, at);
    let intelligence;
    try {
      const result = await reader.read({ pageText, category, pageUrl: (page && page.finalUrl) || (hit && hit.link) || null, now: at });
      intelligence = {
        status: result.status,
        reason: result.reason,
        events: (result.events || []).map((e) => ({
          id: e.id, status: e.status, category: e.category, claim: e.claim,
          reasons: e.reasons.map((r) => r.code), followUp: e.followUp,
        })),
        spend: { estimatedUsd: result.telemetry.estimatedUsd, calls: result.telemetry.calls, model: result.telemetry.servedModel || result.telemetry.model },
      };
    } catch (err) {
      intelligence = { status: 'degraded', reason: `reader_exception:${(err && err.code) || 'unknown'}`, events: [], spend: null };
    }
    const record = {
      shadow: true,
      admitted: false,
      observedAt: at.toISOString(),
      category: category || null,
      pageKey: createHash('sha256').update(String((page && page.finalUrl) || '')).digest('hex').slice(0, 16),
      deterministic,
      intelligence,
      agreement: compare(deterministic, intelligence),
    };
    if (typeof sink === 'function') {
      try { await sink(record); } catch { /* a sink failure never affects research */ }
    }
    return record;
  };
}

module.exports = { resolveShadowConfig, createShadowReader, compare };
