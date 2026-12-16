'use strict';

// Offline only. No dispatcher, default connection, live specialist or execution adapter.
const { createHash } = require('node:crypto');
const { currentTaskFence } = require('./maxReliability/taskExecutionContext');
const { createAtlasTrustedIntegration } = require('./atlasTrustedIntegration');
const { authorizeActor, loadSession, verifyTask } = require('./atlasServerBinding');
const { verifyRow } = require('./atlasArtifactStore');
const { canonical, instant } = require('./atlasCanonicalContracts');
const { createOfflineJournal } = require('./atlasPhase1Boundary');
const organic = require('./atlasOrganicCollaboration');
const earned = require('./atlasEarnedLinkCollaboration');
const review = require('./atlasReviewApplicability');
const intelligence = require('./atlasIntelligenceAdapter');
const { FRESHNESS_POLICY } = require('./atlasSeoIntelligence');

const organicOperations = {
  qualify_organic_opportunity: ['atlas', 'recommend', 'atlas.organic_qualification'],
  prepare_paige_brief: ['atlas', 'draft', 'atlas.content_brief'],
  draft_article: ['paige', 'draft', 'paige.article_draft'],
  review_draft: ['atlas', 'recommend', 'atlas.seo_review'],
  resolve_findings: ['paige', 'draft', 'paige.finding_dispositions'],
};
const roles = {
  recordDelegation: 'max',
  qualify: 'atlas',
  sealPackage: 'max',
  decide: 'max',
  handoff: 'max',
  makeBrief: 'atlas',
  recordDraft: 'paige',
  recordReview: 'atlas',
  recordDispositions: 'paige',
  recordContact: 'scout',
  recordContribution: 'paige',
  recordPitch: 'paige',
  recordPreparation: 'emmett',
  carry: 'max',
  invalidate: 'max',
};
const contributionPermissions = {
  makeBrief: 'organic.brief.write',
  recordDraft: 'organic.draft.write',
  recordReview: 'organic.review.write',
  recordDispositions: 'organic.disposition.write',
  recordContact: 'earned.contact.write',
  recordContribution: 'earned.contribution.write',
  recordPitch: 'earned.pitch.write',
  recordPreparation: 'earned.prepare.write',
};

function orchestrationPermissions(flow, action) {
  switch (action) {
    case 'qualify':
      return ['delegate', flow + '.result.evaluate'];
    case 'carry':
    case 'invalidate':
      return ['review.applicability.decide'];
    case 'sealPackage':
      return [flow + '.package.seal'];
    case 'handoff':
      return [flow + '.handoff.record'];
    case 'decide':
      return [];
    default:
      return [flow + '.delegate'];
  }
}

function requireScope(ok) {
  if (!ok) throw new Error('atlas_collaboration_denied');
}
function commandDigest(command) {
  return createHash('sha256')
    .update('PF-ATLAS-INTERNAL/v1\n' + canonical(command))
    .digest('hex');
}

// Keep each Stage A store write inside the same commit as its audit events.
// The store's own rollback/replay handling operates on a nested savepoint.
function transactionPool(client) {
  const statements = new Map([
    ['BEGIN', 'SAVEPOINT atlas_write'],
    ['COMMIT', 'RELEASE SAVEPOINT atlas_write'],
    ['ROLLBACK', 'ROLLBACK TO SAVEPOINT atlas_write'],
  ]);
  const query = (sql, args) => client.query(statements.get(sql) || sql, args);
  return {
    query,
    async connect() {
      return { query, release() {} };
    },
  };
}

async function recover(client, { tenantId, missionId }) {
  const { rows } = await client.query(
    `SELECT * FROM atlas_artifact_versions
    WHERE tenant_id=$1 AND mission_id=$2 AND artifact_type='max.mission_audit_event'`,
    [tenantId, missionId],
  );
  const chain = new Map();
  const grants = new Map();
  for (const row of rows) {
    const p = verifyRow(row).content.payload;
    if (!p.journalEvent) continue;
    const event = JSON.parse(p.journalEvent);
    if (p.internalGrant) grants.set(row.physical_id, p.internalGrant);
    requireScope(
      event.tenantId === tenantId &&
        event.missionId === missionId &&
        event.id === p.id &&
        event.kind === p.kind &&
        !chain.has(p.previousJournalDigest),
    );
    chain.set(p.previousJournalDigest, {
      ...event,
      digest: p.journalDigest,
      previousDigest: p.previousJournalDigest,
    });
  }
  const ordered = [];
  let previous = null;
  while (chain.size) {
    const next = chain.get(previous);
    requireScope(next && next.digest);
    ordered.push(next);
    chain.delete(previous);
    previous = next.digest;
  }
  return { journal: createOfflineJournal(ordered), grants };
}

function validateAssignment(flow, d, objectiveRef) {
  requireScope(d && canonical(d.objectiveRef) === canonical(objectiveRef));
  const rule = earned.OPERATIONS[d.operation];
  const expected =
    flow === 'organic' ? organicOperations[d.operation] : rule && [rule.specialist, rule.authority, rule.output];
  requireScope(
    Array.isArray(expected) &&
      d.specialist === expected[0] &&
      d.authority === expected[1] &&
      d.expectedOutputType === expected[2],
  );
  const capability = d.operation.startsWith('qualify_')
    ? 'atlas.seo_intelligence'
    : flow === 'organic'
      ? 'atlas.organic_collaboration'
      : 'atlas.earned_link_collaboration';
  requireScope(d.capability === capability);
}

// A digest alone cannot stand in for the complete version and input lineage.
async function verifyReferences(value, store, ticket, seen = new Map()) {
  if (!value || typeof value !== 'object') return;
  if (value.physicalId && value.artifactType && value.digest) {
    if (!seen.has(value.physicalId)) {
      const saved = await store.read(ticket, value.physicalId);
      seen.set(value.physicalId, canonical(saved.ref));
    }
    requireScope(seen.get(value.physicalId) === canonical(value));
    return;
  }
  for (const nested of Object.values(value)) await verifyReferences(nested, store, ticket, seen);
}

function createInternalCollaboration({
  pool,
  decisionPool,
  resolveEvidence,
  checkEvidenceFreshness,
  checkLinkAndDestination,
  checkFreshness,
  checkSafetyCurrent,
}) {
  requireScope(pool && decisionPool && pool !== decisionPool);
  async function run(command, serverSessionId) {
    const fence = currentTaskFence();
    requireScope(fence?.missionId);
    const copy = structuredClone(command);
    const { flow, action, data } = copy;
    const special = ['carry', 'invalidate'].includes(action);
    const domain = flow === 'organic' ? organic : earned;
    requireScope(
      ['organic', 'earned'].includes(flow) &&
        typeof action === 'string' &&
        Object.hasOwn(roles, action) &&
        (!contributionPermissions[action] || contributionPermissions[action].startsWith(flow + '.')) &&
        (!special || flow === 'organic') &&
        Object.keys(copy).length === 3,
    );
    const operation = special ? 'review.applicability.decide' : 'artifact.write';
    const client = await (special ? decisionPool : pool).connect();
    let discard = false;
    try {
      await client.query('BEGIN');
      const { tenantId, missionId } = fence;
      await client.query('SELECT pg_advisory_xact_lock(hashtextextended($1, 918))', [
        canonical([tenantId, missionId]),
      ]);
      const tx = transactionPool(client);
      const trusted = createAtlasTrustedIntegration({
        pool: special ? pool : tx,
        decisionPool: special ? tx : decisionPool,
        authorizeActor,
        async authorizeMaxInvocation(scope) {
          const objectiveRef = await verifyTask(client, fence, scope);
          return {
            authorized: true,
            objectiveRef,
            authorizationRef: `max:${fence.taskId}:${fence.fenceEpoch}`,
            assertWrite: (inner) => verifyTask(inner, fence, scope),
          };
        },
      });
      const ticket = await trusted.issueMaxTicket(fence, { tenantId, missionId, operation });
      const authority = trusted.resolveMaxContext(ticket, operation);
      const task = (
        await client.query(
          `SELECT execution_scope FROM max_durable_execution_tasks
        WHERE id=$1 AND tenant_id=$2 AND mission_id=$3`,
          [fence.taskId, tenantId, missionId],
        )
      ).rows[0].execution_scope;
      const grant = task.collaboration;
      requireScope(grant?.digest === commandDigest(copy) && grant.actor === roles[action]);
      const at = instant(grant.at);
      requireScope(
        action === 'recordDelegation' ||
          !['tenantId', 'missionId', 'actor', 'role', 'runtimeOwner'].some((key) => Object.hasOwn(data, key)),
      );
      requireScope(
        !Object.keys(data).some((key) =>
          [
            'user',
            'session',
            'approvedBy',
            'authorityRef',
            'authorizationRefOverride',
            'permissions',
            'principalId',
            'authorized',
            'asMax',
          ].includes(key),
        ),
      );
      const context = { ...grant.policy, ...authority };
      if (special) {
        const draft =
          action === 'carry'
            ? data.originalDraftRef
            : (await trusted.store.read(ticket, data.decisionRef.physicalId)).content.payload.originalDraftRef;
        const original = await trusted.store.read(ticket, draft.physicalId);
        requireScope(canonical(original.content.payload.objectiveRef) === canonical(authority.objectiveRef));
      }
      await verifyReferences(data, trusted.store, ticket);
      const { journal, grants } = await recover(client, fence);
      const events = journal.history(tenantId, missionId);
      const delegation = action === 'recordDelegation' ? data : data.delegation;
      if (delegation) {
        validateAssignment(flow, delegation, authority.objectiveRef);
        if (action !== 'recordDelegation')
          requireScope(
            events.some(
              (e) => e.kind === 'delegation_created' && canonical(e.delegation) === canonical(delegation),
            ) && delegation.specialist === grant.actor,
          );
      }
      let actorRequest;
      if (action === 'decide') {
        // A workspace confirmation cannot supersede a concurrent Max decision.
        if (data.onlyIfPending === true) {
          const status = journal.packageStatus(data.packageRef, authority);
          requireScope(status.applicable && !status.approvalEventId);
        }
        requireScope(typeof serverSessionId === 'string' && serverSessionId);
        const session = await loadSession(tx, serverSessionId);
        requireScope(String(session.user.id) === grant.approverId);
        actorRequest = { session, missionId, tenantId };
        await trusted.store.read(actorRequest, data.packageRef.physicalId);
      }
      const store = {
        read: (_, id) => trusted.store.read(ticket, id),
        packageApplicability: (_, id) => trusted.store.packageApplicability(ticket, id),
        write(_, input) {
          // Keep the first authorizing fence on identical recovery. Never persist the lease token.
          if (input.artifactType === 'max.mission_audit_event' && input.payload.journalEvent) {
            const prior = grants.get(input.physicalId);
            if (prior) requireScope(prior.digest === grant.digest && prior.actor === grant.actor);
            input.payload.internalGrant = prior || {
              authorizationRef: authority.authorizationRef,
              digest: grant.digest,
              actor: grant.actor,
              objectivePhysicalId: authority.objectiveRef.physicalId,
              objectiveDigest: authority.objectiveRef.digest,
            };
          }
          return trusted.store.write(
            input.artifactType === 'max.approval_decision' ? actorRequest : ticket,
            input,
          );
        },
      };
      const options = {
        store,
        journal,
        now: () => at,
        resolveEvidence,
        checkEvidenceFreshness,
        checkLinkAndDestination,
        checkFreshness,
        checkSafetyCurrent,
        resolveMaxContext: () => ({ ...context, permissions: orchestrationPermissions(flow, action) }),
        resolveSpecialistContext: (_, name, permission) =>
          name === grant.actor && delegation?.specialist === name && permission === contributionPermissions[action]
            ? { tenantId, missionId, runtimeOwner: 'amo', principalId: name, permissions: [permission] }
            : null,
        resolveApprovalContext: (_, permission) =>
          actorRequest && permission === flow + '.approve'
            ? { ...context, approvedBy: String(actorRequest.session.user.id), permissions: [permission] }
            : null,
        resolveReviewContext: () => null,
        resolveContactContext: () => null,
        resolveContactSummary: () => null,
      };
      const service = domain.createService(options);
      if (action === 'decide' || action === 'handoff') {
        requireScope(
          data.packageRef.artifactType ===
            (flow === 'organic' ? 'atlas.publication_package' : 'atlas.outreach_package'),
        );
        const saved = await store.read(ticket, data.packageRef.physicalId);
        requireScope(
          saved.content.dependencies.some(
            (ref) =>
              ref.role === 'objective' &&
              ref.physicalId === authority.objectiveRef.physicalId &&
              ref.digest === authority.objectiveRef.digest,
          ),
        );
      }
      let result;
      if (special) {
        const validator = review.createService(options);
        result =
          action === 'carry'
            ? await validator.decide(ticket, { ...data, authorizationRef: authority.authorizationRef })
            : await validator.invalidate(ticket, data);
      } else if (action === 'qualify') {
        requireScope(delegation.operation.startsWith('qualify_'));
        const prior = events.find((e) => e.kind === 'result_recorded' && e.delegationId === delegation.id);
        const adapter = intelligence.createAdapter({
          artifactStore: store,
          resolveEvidence,
          freshnessPolicy: FRESHNESS_POLICY,
          resolveContext: options.resolveMaxContext,
          resultStore: {
            reserve: (_, key) => ({ key, result: prior?.result }),
            async complete(id, key, value) {
              await service.recordResult(ticket, delegation, value);
              return value;
            },
          },
        });
        const value = await adapter.run(ticket, delegation, data.snapshot);
        result = { ref: value.outputRefs[0] };
      } else {
        if (action === 'handoff') {
          const status = journal.packageStatus(data.packageRef, context);
          requireScope(
            status.applicable &&
              status.approvalEventId === 'approval:' + data.approvalRef.physicalId &&
              status.decision === 'approved_for_internal_handoff',
          );
        }
        requireScope(typeof service[action] === 'function');
        result = await service[action](ticket, data);
      }
      await verifyTask(client, fence, { ...authority, operation });
      if (actorRequest)
        requireScope(canonical(await loadSession(tx, serverSessionId)) === canonical(actorRequest.session));
      await client.query('COMMIT');
      // Internal references only. Operator-facing inspection remains in Stage C.
      return result.prepared
        ? { prepared: { ref: result.prepared.ref }, assessment: { ref: result.assessment.ref } }
        : { ref: result.ref || result.auditRef };
    } catch (error) {
      try {
        await client.query('ROLLBACK');
      } catch {
        discard = true;
      }
      throw error;
    } finally {
      client.release(discard);
    }
  }
  return Object.freeze({ run });
}

module.exports = { createInternalCollaboration, commandDigest, recover };
