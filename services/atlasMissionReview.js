'use strict';

// Dormant composition. Max supplies the session, the exact allowed records and
// a fenced decision runner. No browser-supplied scopes, listings or task issuer.
const { randomUUID } = require('node:crypto');
const { canonical } = require('./atlasCanonicalContracts');
const { authorizeActor, createAtlasServerBinding, loadSession } = require('./atlasServerBinding');
const { resolveActiveTenantId } = require('../packages/max/workspace/TenantContextResolver');
const { createAtlasReadOnlyPilot } = require('./atlasReadOnlyPilot');
const { createAdapter } = require('./atlasWorkspaceAdapter');
const { projectMeasurements } = require('./atlasMeasurementReview');
const { recover } = require('./atlasInternalCollaboration');
const { validateDispositions } = require('./atlasOrganicCollaboration');

function check(ok) {
  if (!ok) throw Error('atlas_review_unavailable');
}
function equal(a, b) {
  return canonical(a) === canonical(b);
}
function identity(ref) {
  const { tenantId, missionId, physicalId, logicalId, artifactType, version, digest } = ref;
  return { tenantId, missionId, physicalId, logicalId, artifactType, version, digest };
}

function createMissionReview({ reader, resolveSelection, runMaxDecision, resolveMeasurement }) {
  const pilot = createAtlasReadOnlyPilot(reader);
  const server = createAtlasServerBinding({ pool: reader, decisionPool: Object.freeze({}) });

  // One handle per selected Max mission, held on the server.
  function open(sessionId, { tenantId, missionId }) {
    const scope = { tenantId, missionId };
    let generation = 0,
      pending = null;
    let closed = false;
    const close = () => {
      closed = true;
      generation++;
      pending = null;
    };
    const read = (physicalId, action = 'artifact.read') =>
      server.actor(sessionId, { missionId, physicalId, action });
    const inspect = (physicalId, action = 'artifact.read') =>
      pilot.read(sessionId, { missionId, physicalId, action });
    async function snapshot() {
      const session = await loadSession(reader, sessionId);
      check(String(resolveActiveTenantId({ session })) === tenantId);
      const actor = session.user;
      const selected = await resolveSelection({ ...scope, actorId: String(actor.id), role: actor.role });
      check(
        selected?.tenantId === tenantId &&
          selected.missionId === missionId &&
          selected.actorId === String(actor.id),
      );
      const { objectiveRef, selection, permissions } = structuredClone(selected);
      const refs = Object.values(selection).flat();
      for (const ref of [objectiveRef, ...refs]) check(ref.tenantId === tenantId && ref.missionId === missionId);
      if (actor.role === 'client') {
        // A client may inspect applicability only, never the package or mission payload.
        const inspections = [];
        for (const ref of [...(selection.publicationPackages || []), ...(selection.outreachPackages || [])]) {
          const status = await inspect(ref.physicalId, 'package.inspect');
          if (status.applicable) check(equal(identity(ref), status.packageRef));
          inspections.push({
            applicable: status.applicable,
            packageRef: status.packageRef,
            reason: status.reason,
          });
        }
        check(inspections.length && equal(session, await loadSession(reader, sessionId)));
        return { model: { mission: { ...scope }, inspections } };
      }
      check(authorizeActor({ actor, operation: 'artifact.read' }) && permissions.includes('atlas.mission.read'));
      // The offline manifest grants access to specific editorial views only.
      // No accepted server role permits raw Scout details or exact outreach approval.
      const allowed = permissions.filter((p) =>
        [
          'atlas.mission.read',
          'atlas.paige.read',
          'atlas.evidence.read',
          'atlas.emmett.read',
          'atlas.measurement.read',
          'atlas.contact.summary.read',
        ].includes(p),
      );
      if (actor.role === 'admin' && permissions.includes('atlas.audit.read')) allowed.push('atlas.audit.read');
      if (
        runMaxDecision &&
        permissions.includes('atlas.approval.publication') &&
        authorizeActor({ actor, operation: 'approval.decide' })
      )
        allowed.push('atlas.approval.publication');
      const expected = new Map([objectiveRef, ...refs].map((ref) => [ref.physicalId, ref]));
      for (const ref of [objectiveRef, ...refs])
        check(equal(identity(ref), identity(expected.get(ref.physicalId))));
      const cache = new Map();
      async function exact(id) {
        check(expected.has(id));
        if (!cache.has(id)) {
          const row = await read(id);
          check(equal(identity(row.ref), identity(expected.get(id))));
          if (row.content.payload.objectiveRef)
            check(equal(identity(row.content.payload.objectiveRef), identity(objectiveRef)));
          cache.set(id, row);
        }
        return cache.get(id);
      }
      const objective = await exact(objectiveRef.physicalId);
      check(objective.ref.artifactType === 'max.objective');
      const { journal } = await recover(reader, scope);
      const ctx = { ...scope, objectiveRef, runtimeOwner: 'amo', permissions: allowed };
      const adapter = createAdapter({
        journal,
        resolveContext: () => ctx,
        store: { read: (_, id) => exact(id), packageApplicability: (_, id) => inspect(id, 'package.inspect') },
        resolveContactSummary: async (_, ref) => {
          const safe = await inspect(ref.physicalId);
          check(safe.detailRestricted && equal(identity(ref), safe.ref));
          const row = await exact(ref.physicalId);
          return {
            ref: safe.ref,
            kind: row.content.payload.kind,
            verification: safe.verification,
            verifiedAt: safe.verifiedAt,
            readbackVerified: true,
          };
        },
      });
      // Audit rows go through the retained-history boundary and never through artifact.read.
      const model = await adapter.load(
        null,
        allowed.includes('atlas.evidence.read') ? { ...selection, audits: [] } : {},
      );
      model.groups.preparations = [];
      if (allowed.includes('atlas.emmett.read')) {
        for (const ref of selection.preparations || []) {
          const row = await exact(ref.physicalId);
          check(row.ref.artifactType === 'emmett.prepared_item');
          model.groups.preparations.push({
            specialist: 'emmett',
            ref: identity(row.ref),
            createdAt: row.content.createdAt,
            status: row.content.payload.status,
          });
        }
      }
      // The Stage F resolver is server-only. Never downgrade a failed source
      // check to the legacy Stage C summary.
      if (resolveMeasurement) {
        await projectMeasurements({ groups: model.groups, exact, read, inspect, resolveMeasurement,
          actorId: String(actor.id), objectiveRef });
      } else {
        // Older Stage E selections may contain narrow, unstamped Stage C
        // metrics only. Full observations need the offline source resolver.
        check(!model.groups.verifications.length);
        for (const group of ['visibility', 'outcomes']) {
          model.groups[group] = await Promise.all(
            model.groups[group].map(async (item) => {
              check(!(await exact(item.ref.physicalId)).content.payload.suppliedSnapshotDigest);
              const summary = await inspect(item.ref.physicalId);
              check(equal(summary.ref, identity(item.ref)));
              const base = {
                specialist: item.specialist,
                createdAt: item.createdAt,
                ref: item.ref,
                period: { start: item.period.start, end: item.period.end },
              };
              const metric = (key) => ({ ...summary[key], unit: item[key].unit });
              return group === 'visibility'
                ? {
                    ...base,
                    queryOrCluster: 'Recorded scope',
                    clicks: metric('clicks'),
                    impressions: metric('impressions'),
                    position: metric('position'),
                    ctr: metric('ctr'),
                  }
                : {
                    ...base,
                    kind: item.kind,
                    sessions: metric('sessions'),
                    qualifiedActivity: metric('qualifiedActivity'),
                    conversions: [],
                    commercialOutcomes: [],
                    limitations: ['Additional commercial details restricted'],
                  };
            }),
          );
        }
      }
      model.history = [];
      model.mission.lastDurableEventId = null;
      if (allowed.includes('atlas.audit.read')) {
        for (const ref of selection.audits || []) {
          const event = await inspect(ref.physicalId, 'audit.read');
          check(equal(identity(ref), event.ref));
          model.history.push({
            eventId: ref.physicalId,
            at: event.at,
            actor: 'Max',
            kind: event.kind,
            reason: 'Recorded event',
            relatedRefs: [],
          });
        }
        model.history.sort((a, b) => a.at.localeCompare(b.at));
        model.mission.lastDurableEventId = model.history.at(-1)?.eventId;
      }
      const stage = (
        await reader.query('SELECT stage,objective FROM acquisition_missions WHERE tenant_id=$1 AND id=$2', [
          tenantId,
          missionId,
        ])
      ).rows[0];
      check(stage && stage.objective === objective.content.payload.objective);
      model.mission.stage = stage.stage;
      for (const o of model.opportunities) o.missionStage = stage.stage;
      model.contributors = [];
      for (const [group, items] of Object.entries(model.groups)) {
        if (['audits', 'qualifications', 'opportunities'].includes(group)) continue;
        for (const item of items)
          model.contributors.push({
            actor: item.specialist,
            at: item.createdAt || item.verifiedAt,
            type: item.ref?.artifactType || 'Scout verification',
            version: item.ref?.version,
          });
      }
      for (const p of model.packages) {
        const raw = await exact(p.ref.physicalId);
        const bound = (role) => raw.content.dependencies.find((r) => r.role === role);
        check(equal(identity(bound('objective')), identity(objective.ref)));
        const status = await inspect(p.ref.physicalId, 'package.inspect');
        check(status.applicable === p.applicable);
        if (!allowed.includes('atlas.audit.read')) p.approvalEventId = null;
        if (p.packageType === 'publication' && p.reviewContentPresent) {
          const review = await exact(bound('atlas_review').physicalId);
          const dispositions = await exact(bound('paige_dispositions').physicalId);
          const article = await exact(bound('article').physicalId);
          const carry = bound('review_applicability');
          p.reviewBasis = carry ? 'cosmetic carry-forward' : 'direct review';
          try {
            check(review.content.payload.assessment !== 'partial');
            validateDispositions(
              dispositions.content.payload,
              { ...review, payload: review.content.payload },
              ctx,
              { forPackage: true },
            );
            if (carry) {
              const proof = await inspect(carry.physicalId);
              check(
                proof.classification === 'cosmetic' &&
                  equal(proof.ref, identity(carry)) &&
                  equal(proof.reviewRef, identity(review.ref)) &&
                  equal(proof.revisedDraftRef, identity(article.ref)),
              );
            } else check(equal(identity(review.content.payload.draftRef), identity(article.ref)));
          } catch {
            p.reviewBasis = 'unverified';
            p.blockers.push('Current review or dispositions could not be verified');
          }
        }
        if (!p.reviewContentPresent || p.blockers.length || p.approvalStatus !== 'awaiting_operator_approval') {
          p.approvalReady = false;
          p.canDecline = false;
        }
      }
      // Avoid unprojected nested records and recursive references in the client model.
      for (const d of model.groups.dispositions)
        d.items = d.items.map(({ findingId, decision, rationale, actor, decidedAt, reviewedDraftRef }) => ({
          findingId,
          decision,
          rationale,
          actor,
          decidedAt,
          reviewedDraftRef: identity(reviewedDraftRef),
        }));
      for (const b of model.groups.briefs)
        for (const key of ['supportingKeywords', 'competitiveGaps', 'internalLinks']) {
          const part = b[key];
          b[key] = { items: part.items, coverage: { status: part.coverage.status } };
        }
      model.groups.publicationPackages = [];
      model.groups.outreachPackages = [];
      check(equal(session, await loadSession(reader, sessionId)));
      return { model, actorId: String(actor.id), cache };
    }
    async function load(...args) {
      check(!closed && args.length === 0);
      pending = null;
      const current = ++generation;
      try {
        const { model, actorId } = await snapshot();
        check(current === generation);
        if (model.packages?.some((p) => p.approvalReady)) {
          const confirmation = randomUUID();
          pending = { actorId, confirmation, model: canonical(JSON.parse(JSON.stringify(model))) };
          model.confirmation = confirmation;
        }
        return model;
      } catch {
        throw Error('atlas_review_unavailable');
      }
    }
    async function decide(request) {
      const challenge = pending;
      pending = null;
      const current = generation;
      try {
        const copy = structuredClone(request);
        check(
          challenge &&
            copy.confirmation === challenge.confirmation &&
            copy.confirmed === true &&
            Object.keys(copy).sort().join(',') === 'confirmation,confirmed,decision,expectedDigest,packageRef',
        );
        const { decision, expectedDigest, packageRef } = copy;
        check(['approved_for_internal_handoff', 'declined'].includes(decision));
        const { model, actorId, cache } = await snapshot();
        check(
          current === generation &&
            actorId === challenge.actorId &&
            canonical(JSON.parse(JSON.stringify(model))) === challenge.model,
        );
        const p = model.packages.find((item) => equal(item.ref, packageRef));
        check(p?.approvalReady && p.digest === expectedDigest && p.packageType === 'publication');
        const ref = cache.get(packageRef.physicalId).ref;
        const id = randomUUID();
        const command = {
          flow: 'organic',
          action: 'decide',
          data: {
            packageRef: ref,
            decision,
            onlyIfPending: true,
            input: { physicalId: id, logicalId: id, version: 1, createdAt: new Date().toISOString() },
          },
        };
        const result = await runMaxDecision(command, sessionId, actorId);
        check(result.ref.physicalId === id);
        const saved = await inspect(id);
        check(
          saved.ref.artifactType === 'max.approval_decision' &&
            equal(saved.ref, identity(result.ref)) &&
            equal(saved.packageRef, packageRef) &&
            saved.decision === decision &&
            saved.execution === 'unverified',
        );
        const latest = await snapshot();
        const status = latest.model.packages.find((item) => equal(item.ref, packageRef));
        check(
          current === generation &&
            latest.actorId === actorId &&
            status?.applicable &&
            status.approvalStatus === (decision === 'declined' ? 'approval_rejected' : 'approved_for_handoff'),
        );
        return saved;
      } catch {
        throw Error('atlas_decision_unconfirmed');
      }
    }
    return Object.freeze({ load, decide, close });
  }
  return Object.freeze({ open });
}
module.exports = { createMissionReview };
