'use strict';

// Offline only. The caller supplies a dedicated reader pool and a server session ID.
// No default database, route, task producer or specialist registration.
const { createAtlasServerBinding } = require('./atlasServerBinding');

const auditKinds = new Set(['delegation_created', 'result_recorded', 'evaluation_recorded',
  'max_transition', 'package_sealed', 'approval_decision_recorded', 'package_invalidated',
  'handoff_recorded', 'seo_review_applicability_authorized', 'seo_review_applicability_invalidated']);

function unavailable() {
  return Object.assign(new Error('atlas_pilot_unavailable'), { code: 'atlas_pilot_unavailable' });
}

// Preserve the exact identity without recursively disclosing protected input refs.
function identity({ tenantId, missionId, logicalId, physicalId, artifactType, version, digest }) {
  return { tenantId, missionId, logicalId, physicalId, artifactType, version, digest };
}

function metric({ state, value, period }) {
  if (state !== 'measured_zero' && state !== 'measured_nonzero') return { state };
  return { state, value, period: { start: period.start, end: period.end } };
}

function summarize({ ref, content }, action) {
  const p = content.payload;
  function dependency(input, types) {
    const bound = content.dependencies.find(item => item.physicalId === input.physicalId
      && item.digest === input.digest && types.includes(item.artifactType));
    if (!bound || bound.tenantId !== ref.tenantId || bound.missionId !== ref.missionId
        || bound.logicalId !== input.logicalId || bound.version !== input.version
        || bound.artifactType !== input.artifactType) throw unavailable();
    return identity(bound);
  }
  const summary = { ref: identity(ref), createdAt: content.createdAt };
  if (action === 'audit.read') {
    if (ref.artifactType !== 'max.mission_audit_event') throw unavailable();
    return { ...summary, kind: auditKinds.has(p.kind) ? p.kind : 'recorded_event', at: p.at };
  }

  // No Stage B role grants contact details. Never spread payloads, evidence,
  // free-text reasons, credentials or nested references into the response.
  switch (ref.artifactType) {
    case 'atlas.evidence':
      return { ...summary, evidence: content.evidence.length ? 'recorded' : 'unavailable',
        observations: content.evidence.map(({ classification, checkProvenance, observedAt }) =>
          ({ classification, checkProvenance, observedAt })) };
    case 'atlas.organic_qualification':
    case 'atlas.publication_qualification':
      return { ...summary, decision: p.decision, unknownCount: p.unknowns.length,
        objectiveRef: dependency(p.objectiveRef, ['max.objective']) };
    case 'atlas.technical_seo_finding':
      return { ...summary, findingCount: p.findings.length, unknownCount: p.unknowns.length,
        availability: p.availability.state, crawlability: p.crawlability.state,
        indexability: p.indexability.state, indexing: p.indexing.state };
    case 'atlas.content_brief':
      return { ...summary, keywordCoverage: p.supportingKeywords.coverage.status,
        gapCoverage: p.competitiveGaps.coverage.status, linkCoverage: p.internalLinks.coverage.status };
    case 'atlas.seo_review':
      return { ...summary, assessment: p.assessment, draftRef: dependency(p.draftRef, ['paige.article_draft']),
        findings: p.findings.map(({ severity }) => ({ severity })) };
    case 'max.seo_review_applicability_decision':
      return { ...summary, classification: p.classification, reviewRef: dependency(p.reviewRef, ['atlas.seo_review']),
        revisedDraftRef: dependency(p.revisedDraftRef, ['paige.article_draft']), decidedAt: p.decidedAt };
    case 'scout.verified_contact':
      return { ...summary, verification: p.verification, verifiedAt: p.verifiedAt, detailRestricted: true };
    case 'atlas.publication_package':
    case 'atlas.outreach_package':
      return { ...summary, execution: 'unverified', detailRestricted: true };
    case 'max.approval_decision':
      return { ...summary, decision: p.decision, decidedAt: p.decidedAt,
        packageRef: dependency(p.packageRef, ['atlas.publication_package', 'atlas.outreach_package']), execution: 'unverified' };
    case 'atlas.organic_page_verification':
      return { ...summary, accessibility: p.accessibility.verdict, crawlability: p.crawlability.verdict,
        indexability: p.indexability.verdict, indexing: p.indexing.verdict };
    case 'atlas.earned_link_verification':
      return { ...summary, linkPresence: p.linkPresence.verdict };
    case 'atlas.search_visibility_observation':
      return { ...summary, position: metric(p.position), impressions: metric(p.impressions),
        clicks: metric(p.clicks), ctr: metric(p.ctr) };
    case 'rex.outcome_observation':
      return { ...summary, completeness: p.completeness, sessions: metric(p.sessions),
        qualifiedActivity: metric(p.qualifiedActivity) };
    case 'atlas.learning_recommendation':
      return { ...summary, level: p.level, effect: 'advisory_only', supportingCount: p.supportingRefs.length,
        contradictingCount: p.contradictingRefs.length };
    default:
      throw unavailable();
  }
}

function createAtlasReadOnlyPilot(readerPool) {
  async function read(sessionId, command) {
    if (!command || Object.getPrototypeOf(command) !== Object.prototype
        || Reflect.ownKeys(command).some(key => !['action', 'missionId', 'physicalId'].includes(key)))
      throw unavailable();
    const { action, missionId, physicalId } = command;
    if (!['artifact.read', 'audit.read', 'package.inspect'].includes(action)
        || ![sessionId, missionId, physicalId].every(value => typeof value === 'string' && value.trim()))
      throw unavailable();

    let client;
    let discard = false;
    try {
      client = await readerPool.connect();
      await client.query('BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY');
      // Stage B sees only a query facade on this snapshot. Neither pool can
      // acquire a writer, and the decision pool has no database capabilities.
      const { actor } = createAtlasServerBinding({
        pool: { query: client.query.bind(client) }, decisionPool: Object.freeze({}),
      });
      const row = await actor(sessionId, { action, missionId, physicalId });
      const result = action === 'package.inspect'
        ? { applicable: row.applicable, ...(row.applicable ? { packageRef: identity(row.packageRef) }
          : { reason: row.reason }), execution: 'unverified' }
        : summarize(row, action);
      await client.query('COMMIT');
      return result;
    } catch {
      // Make missing, foreign, unauthorized and invalid artifacts indistinguishable.
      try { await client?.query('ROLLBACK'); } catch { discard = true; }
      throw unavailable();
    } finally {
      client?.release(discard);
    }
  }
  return Object.freeze({ read });
}

module.exports = { createAtlasReadOnlyPilot };
