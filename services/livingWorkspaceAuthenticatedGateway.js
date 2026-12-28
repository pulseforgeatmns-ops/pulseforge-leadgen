'use strict';

const { createHash } = require('node:crypto');
const { createGovernedDraftIssuer } = require('./livingWorkspaceGovernedDraftIssuer');
const { createHumanReviewChallenge } = require('./livingWorkspaceHumanReviewChallenge');
const draft = require('../packages/living-workspace/GovernedDraftContract');
const evidence = require('../packages/living-workspace/GovernedDraftIssuerEvidenceContract');

const digest = value => createHash('sha256').update(draft.canonicalJson({
  domain:'living_workspace_recipient_evidence.v1', evidence:value })).digest('hex');
const emptyScope = changes => ({ artifactId:null, missionRef:null, revisionId:null,
  contentDigest:null, recipientRef:null, recipientEvidenceVersion:null,
  recipientEvidenceDigest:null, pageLimit:null, pageBefore:null,
  idempotencyKey:null, ...changes });
const same = (a,b) => draft.canonicalJson(a) === draft.canonicalJson(b);
const denied = code => Object.assign(new Error(code),{code});

function createAuthenticatedGatewayIntegration({ authority, gatewayClient,
  signer, challengeStore, canonicalOrigin, clock = Date.now } = {}) {
  if (!authority?.bindRequest || !authority?.loadIdentity || !authority?.sessionRefFor
    || !gatewayClient?.execute || !signer || !challengeStore)
    throw new Error('authenticated_gateway_dependencies_required');
  let issuer;
  async function signedRead(identity, operation, artifactId) {
    const scope = emptyScope({artifactId});
    const envelope = await issuer.issue({sessionHandle:identity.sessionHandle,
      operation, requestedScope:scope});
    const result = await gatewayClient.execute({envelope,args:{},
      sessionRef:authority.sessionRefFor(identity.sessionHandle)});
    if (!result.ok) throw denied(result.code || 'canonical_read_unavailable');
    return result;
  }
  async function reviewBinding(identity,artifactId) {
    const current = await signedRead(identity,'getDraft',artifactId);
    const readiness = await signedRead(identity,'getReadiness',artifactId);
    const artifact = current.artifact;
    const revision = current.revision;
    const recipient = revision?.recipientEvidence;
    if (!artifact || !revision || artifact.id !== artifactId
      || artifact.currentRevisionId !== revision.id
      || !artifact.recipientRef || recipient?.crmProspectId !== artifact.recipientRef
      || readiness.readiness?.state !== 'ready_for_content_review'
      || readiness.revisionId !== revision.id
      || readiness.evidenceVersion !== recipient.evidenceVersion)
      return {ready:false};
    return {ready:true,scope:emptyScope({artifactId,revisionId:revision.id,
      contentDigest:revision.contentDigest,recipientRef:artifact.recipientRef,
      recipientEvidenceVersion:recipient.evidenceVersion,
      recipientEvidenceDigest:digest(recipient)})};
  }
  async function resolveScope({identity,operation,requestedScope}) {
    if (!evidence.validScope(operation,requestedScope)) return {verified:false};
    if (operation === 'submitContentReview') {
      const bound = await reviewBinding(identity,requestedScope.artifactId);
      const scope = { ...bound.scope, idempotencyKey:requestedScope.idempotencyKey };
      return {verified:bound.ready === true && same(scope,requestedScope),scope};
    }
    // Non-review operations remain subject to the gateway's tenant, row,
    // digest, recipient, nonce and revision checks in its pinned transaction.
    return {verified:true,scope:requestedScope};
  }
  const challenges = createHumanReviewChallenge({
    loadIdentity:authority.loadIdentity,
    resolveReviewScope:({identity,artifactId})=>reviewBinding(identity,artifactId),
    store:challengeStore,canonicalOrigin,clock });
  issuer = createGovernedDraftIssuer({loadIdentity:authority.loadIdentity,
    resolveScope,signer,reviewChallenges:challenges,clock});

  async function perform({req,operation,scope,args = {}}) {
    if (operation === 'submitContentReview' || !evidence.validScope(operation,scope)
      || (operation === 'appendRevision'
        ? (!args || Object.keys(args).sort().join('|') !== 'content'
          || draft.contentDigest(args.content) !== scope.contentDigest)
        : Object.keys(args || {}).length !== 0)) throw denied('operation_denied');
    const handle = authority.bindRequest(req);
    const before = await authority.loadIdentity(handle);
    const envelope = await issuer.issue({sessionHandle:handle,operation,
      requestedScope:scope});
    const result = await gatewayClient.execute({envelope,args,
      sessionRef:authority.sessionRefFor(handle)});
    const after = await authority.loadIdentity(handle);
    if (!same({actorId:before.actorId,tenantId:before.tenantId,role:before.role,
      sessionHash:before.sessionHash},
    {actorId:after.actorId,tenantId:after.tenantId,role:after.role,
      sessionHash:after.sessionHash})) throw denied('stale_session_response');
    return result;
  }
  async function issueReviewChallenge({req,artifactId}) {
    const handle = authority.bindRequest(req);
    return challenges.issue({sessionHandle:handle,artifactId});
  }
  async function confirmReview({req,challengeId,csrfToken,action}) {
    const handle = authority.bindRequest(req);
    const event = await challenges.confirm({sessionHandle:handle,challengeId,
      csrfToken,action,request:{method:req.method,origin:req.get('origin'),
        host:req.get('host'),secFetchSite:req.get('sec-fetch-site'),
        contentType:req.get('content-type')?.split(';')[0]}});
    let envelope;
    try {
      envelope = await issuer.issue({sessionHandle:handle,
        operation:'submitContentReview',requestedScope:event.scope,humanEvent:event});
    } catch (cause) {
      await challengeStore.finalize?.(challengeId,'issuer_refused');
      throw cause;
    }
    let result;
    try {
      result = await gatewayClient.execute({envelope,args:{},
        sessionRef:authority.sessionRefFor(handle)});
    } catch (cause) {
      await challengeStore.finalize?.(challengeId,'gateway_uncertain');
      throw cause;
    }
    await challengeStore.finalize?.(challengeId,result.ok ? 'gateway_committed'
      : result.code === 'gateway_unavailable' ? 'gateway_uncertain' : 'gateway_refused');
    await authority.loadIdentity(handle);
    return result;
  }
  async function invalidateChallenges({req,reason}) {
    if(!challengeStore.invalidateSession)throw denied('challenge_invalidation_unavailable');
    const handle=authority.bindRequest(req);
    const actor=await authority.loadIdentity(handle);
    return challengeStore.invalidateSession({sessionHash:actor.sessionHash,
      tenantId:actor.tenantId,actorId:actor.actorId,reason});
  }
  return Object.freeze({perform,issueReviewChallenge,confirmReview,
    invalidateChallenges});
}
module.exports = Object.freeze({createAuthenticatedGatewayIntegration,emptyScope});
