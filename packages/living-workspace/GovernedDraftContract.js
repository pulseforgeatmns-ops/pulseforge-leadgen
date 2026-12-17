'use strict';

// Pure contract foundation. An authenticated server and canonical CRM reader
// must supply actor authority and current recipient evidence in a later milestone.
// Nothing here persists a draft, approves execution, or sends a message.
const { createHash } = require('node:crypto');

const ARTIFACT_KIND = 'living_workspace_email_draft.v1';
const REVISION_KIND = 'living_workspace_email_revision.v1';
const RECEIPT_KIND = 'living_workspace_content_review.v1';
const REVIEW_ROLES = new Set(['admin', 'manager']);
const SOURCE_KINDS = new Set(['operator_authored', 'max_assisted', 'legacy_import']);
const HEX = /^[a-f0-9]{64}$/;

function keys(value, expected) {
  return value && typeof value === 'object' && !Array.isArray(value)
    && Object.keys(value).sort().join('|') === expected.slice().sort().join('|');
}
function id(value) { return typeof value === 'string' && value.length > 0 && value.length <= 160 && !/\s/.test(value); }
function time(value) { return typeof value === 'string' && !Number.isNaN(Date.parse(value))
  && new Date(value).toISOString() === value; }
function nullableId(value) { return value === null || id(value); }
function clone(value) { return JSON.parse(JSON.stringify(value)); }
function freeze(value) {
  if (value && typeof value === 'object') {
    Object.values(value).forEach(freeze);
    Object.freeze(value);
  }
  return value;
}

// Keys sort recursively; arrays retain order; validated shapes contain no
// undefined, functions, NaN, or dates. Hash UTF-8 canonical JSON, full SHA-256.
function canonicalJson(value) {
  if (Array.isArray(value)) return `[${value.map(canonicalJson).join(',')}]`;
  if (value && typeof value === 'object') return `{${Object.keys(value).sort()
    .map(key => `${JSON.stringify(key)}:${canonicalJson(value[key])}`).join(',')}}`;
  return JSON.stringify(value);
}
function hash(value) { return createHash('sha256').update(canonicalJson(value), 'utf8').digest('hex'); }

function validContent(content) {
  return keys(content, ['subject', 'greeting', 'bodyBlocks', 'signature'])
    && typeof content.subject === 'string' && typeof content.greeting === 'string'
    && Array.isArray(content.bodyBlocks)
    && content.bodyBlocks.every(block => keys(block, ['id', 'text']) && id(block.id) && typeof block.text === 'string')
    && new Set(content.bodyBlocks.map(block => block.id)).size === content.bodyBlocks.length
    && keys(content.signature, ['closing', 'senderName'])
    && typeof content.signature.closing === 'string'
    && typeof content.signature.senderName === 'string';
}
function contentDigest(content) {
  if (!validContent(content)) return null;
  return hash({ domain: 'living_workspace_email_content.v1', content });
}
function validProvenance(value) {
  return keys(value, ['kind', 'sourceRef']) && SOURCE_KINDS.has(value.kind)
    && nullableId(value.sourceRef);
}
function validRecipientEvidence(evidence, tenantId) {
  if (!keys(evidence, ['tenantId', 'crmProspectId', 'address', 'verification',
    'eligibility', 'eligibilityReason', 'evidenceVersion', 'source'])) return false;
  if (evidence.tenantId !== tenantId || evidence.source !== 'canonical_crm_read'
    || !nullableId(evidence.crmProspectId) || !nullableId(evidence.evidenceVersion)
    || !(evidence.address === null || (typeof evidence.address === 'string' && evidence.address.trim()))) return false;
  if (!['missing', 'unverified', 'verified'].includes(evidence.verification)
    || !['unknown', 'blocked', 'eligible'].includes(evidence.eligibility)
    || !(evidence.eligibilityReason === null || id(evidence.eligibilityReason))) return false;
  if (evidence.verification === 'missing') return evidence.crmProspectId === null
    && evidence.address === null && evidence.evidenceVersion === null && evidence.eligibility === 'unknown';
  if (evidence.eligibility === 'eligible' && evidence.eligibilityReason !== null) return false;
  if (evidence.verification === 'verified') return id(evidence.crmProspectId)
    && id(evidence.evidenceVersion) && Boolean(evidence.address);
  return true;
}
function recipientDigest(evidence) { return hash({ domain: 'living_workspace_recipient_evidence.v1', evidence }); }

function validArtifact(artifact) {
  return keys(artifact, ['kind', 'id', 'tenantId', 'originActorId', 'missionRef',
    'recipientRef', 'currentRevisionId', 'createdAt', 'updatedAt', 'provenance'])
    && artifact.kind === ARTIFACT_KIND && id(artifact.id) && id(artifact.tenantId)
    && id(artifact.originActorId) && (artifact.missionRef === null
      || (id(artifact.missionRef)
        && artifact.missionRef.startsWith(`${artifact.tenantId}:executable_mission:`)))
    && nullableId(artifact.recipientRef) && nullableId(artifact.currentRevisionId)
    && time(artifact.createdAt) && time(artifact.updatedAt)
    && Date.parse(artifact.updatedAt) >= Date.parse(artifact.createdAt)
    && validProvenance(artifact.provenance);
}
function createDraftArtifact({ id: artifactId, tenantId, originActorId, missionRef = null,
  createdAt, provenance }) {
  const artifact = { kind: ARTIFACT_KIND, id: artifactId, tenantId, originActorId,
    missionRef, recipientRef: null, currentRevisionId: null, createdAt,
    updatedAt: createdAt, provenance };
  return validArtifact(artifact) ? freeze(clone(artifact)) : null;
}

function revisionIdentity(revision) {
  return hash({ domain: REVISION_KIND, artifactId: revision.artifactId,
    tenantId: revision.tenantId, number: revision.number,
    previousRevisionId: revision.previousRevisionId, contentDigest: revision.contentDigest,
    recipientEvidence: revision.recipientEvidence, authorActorId: revision.authorActorId,
    createdAt: revision.createdAt, provenance: revision.provenance });
}
function validRevision(revision, artifact) {
  if (!keys(revision, ['kind', 'id', 'artifactId', 'tenantId', 'number', 'previousRevisionId',
    'contentDigest', 'content', 'recipientEvidence', 'authorActorId', 'createdAt', 'provenance'])
    || revision.kind !== REVISION_KIND || !HEX.test(revision.id) || !id(revision.artifactId)
    || !id(revision.tenantId) || !Number.isSafeInteger(revision.number) || revision.number < 1
    || !nullableId(revision.previousRevisionId) || !id(revision.authorActorId)
    || (revision.number === 1) !== (revision.previousRevisionId === null)
    || !time(revision.createdAt) || !validProvenance(revision.provenance)
    || !validRecipientEvidence(revision.recipientEvidence, revision.tenantId)
    || revision.contentDigest !== contentDigest(revision.content)
    || revision.id !== revisionIdentity(revision)) return false;
  return !artifact || (validArtifact(artifact) && revision.artifactId === artifact.id
    && revision.tenantId === artifact.tenantId);
}
function appendDraftRevision({ artifact, previousRevision = null, content,
  recipientEvidence, authorActorId, createdAt, provenance }) {
  if (!validArtifact(artifact) || !validContent(content) || !id(authorActorId)
    || !time(createdAt) || Date.parse(createdAt) < Date.parse(artifact.updatedAt)
    || !validProvenance(provenance)
    || !validRecipientEvidence(recipientEvidence, artifact.tenantId)) return null;
  if (artifact.currentRevisionId === null ? previousRevision !== null
    : !validRevision(previousRevision, artifact) || previousRevision.id !== artifact.currentRevisionId) return null;
  const revision = { kind: REVISION_KIND, id: null, artifactId: artifact.id,
    tenantId: artifact.tenantId, number: previousRevision ? previousRevision.number + 1 : 1,
    previousRevisionId: previousRevision?.id || null, contentDigest: contentDigest(content),
    content: clone(content), recipientEvidence: clone(recipientEvidence), authorActorId,
    createdAt, provenance: clone(provenance) };
  revision.id = revisionIdentity(revision);
  const next = { ...artifact, recipientRef: recipientEvidence.crmProspectId,
    currentRevisionId: revision.id, updatedAt: createdAt };
  return freeze({ artifact: clone(next), revision });
}

function validReviewReceipt(receipt) {
  return keys(receipt, ['kind', 'id', 'tenantId', 'artifactId', 'revisionId', 'contentDigest',
    'recipientRef', 'recipientEvidenceVersion', 'recipientEvidenceDigest', 'reviewerActorId',
    'reviewerRole', 'decision', 'reviewedAt', 'authorityScope', 'sendAuthority'])
    && receipt.kind === RECEIPT_KIND && HEX.test(receipt.id) && id(receipt.tenantId)
    && id(receipt.artifactId) && HEX.test(receipt.revisionId) && HEX.test(receipt.contentDigest)
    && id(receipt.recipientRef) && id(receipt.recipientEvidenceVersion)
    && HEX.test(receipt.recipientEvidenceDigest) && id(receipt.reviewerActorId)
    && REVIEW_ROLES.has(receipt.reviewerRole) && receipt.decision === 'approved'
    && time(receipt.reviewedAt) && receipt.authorityScope === 'content_review_only'
    && receipt.sendAuthority === false
    && receipt.id === hash({ domain: RECEIPT_KIND, tenantId: receipt.tenantId,
      artifactId: receipt.artifactId, revisionId: receipt.revisionId,
      contentDigest: receipt.contentDigest, recipientRef: receipt.recipientRef,
      recipientEvidenceVersion: receipt.recipientEvidenceVersion,
      recipientEvidenceDigest: receipt.recipientEvidenceDigest,
      reviewerActorId: receipt.reviewerActorId, reviewerRole: receipt.reviewerRole,
      decision: receipt.decision, reviewedAt: receipt.reviewedAt });
}
function receiptApplies(receipt, { artifact, revision, currentEvidence }) {
  return validReviewReceipt(receipt) && validArtifact(artifact)
    && validRevision(revision, artifact) && artifact.currentRevisionId === revision.id
    && validRecipientEvidence(currentEvidence, artifact.tenantId)
    && currentEvidence.verification === 'verified' && currentEvidence.eligibility === 'eligible'
    && recipientDigest(currentEvidence) === recipientDigest(revision.recipientEvidence)
    && receipt.tenantId === artifact.tenantId && receipt.artifactId === artifact.id
    && receipt.revisionId === revision.id && receipt.contentDigest === revision.contentDigest
    && receipt.recipientRef === currentEvidence.crmProspectId
    && receipt.recipientEvidenceVersion === currentEvidence.evidenceVersion
    && receipt.recipientEvidenceDigest === recipientDigest(currentEvidence);
}
function deriveDraftReadiness({ artifact, revision, currentEvidence, receipts = [] }) {
  if (!validArtifact(artifact) || !validRevision(revision, artifact)
    || artifact.currentRevisionId !== revision.id) return { state: 'missing_information', blockers: ['invalid_or_stale_revision'] };
  if (!validRecipientEvidence(currentEvidence, artifact.tenantId)
    || currentEvidence.verification !== 'verified' || currentEvidence.eligibility !== 'eligible'
    || !currentEvidence.crmProspectId) return { state: 'missing_information', blockers: ['verified_eligible_recipient_required'] };
  if (recipientDigest(currentEvidence) !== recipientDigest(revision.recipientEvidence)
    || artifact.recipientRef !== currentEvidence.crmProspectId)
    return { state: 'missing_information', blockers: ['recipient_evidence_changed_revision_required'] };
  if (!revision.content.subject.trim() || !revision.content.greeting.trim()
    || !revision.content.bodyBlocks.some(block => block.text.trim())
    || !revision.content.signature.senderName.trim())
    return { state: 'missing_information', blockers: ['content_incomplete'] };
  if (Array.isArray(receipts) && receipts.some(receipt => receiptApplies(receipt, { artifact, revision, currentEvidence })))
    return { state: 'content_review_approved', blockers: [] };
  return { state: 'ready_for_content_review', blockers: [] };
}

function createContentReviewReceipt({ artifact, revision, currentEvidence, reviewer,
  reviewedAt, existingReceipts = [], action }) {
  if (!reviewer || reviewer.source !== 'authenticated_human_control'
    || reviewer.authorized !== true || !REVIEW_ROLES.has(reviewer.role)
    || !id(reviewer.actorId) || reviewer.tenantId !== artifact?.tenantId
    || action !== 'approve_content_review' || !time(reviewedAt)
    || !Array.isArray(existingReceipts)) return { ok: false, reason: 'unauthorized_review' };
  if (deriveDraftReadiness({ artifact, revision, currentEvidence }).state !== 'ready_for_content_review'
    || Date.parse(reviewedAt) < Date.parse(revision.createdAt))
    return { ok: false, reason: 'stale_or_unready_revision' };
  if (existingReceipts.some(receipt => receipt.tenantId === artifact.tenantId
    && receipt.artifactId === artifact.id && receipt.revisionId === revision.id
    && receipt.decision === 'approved')) return { ok: false, reason: 'duplicate_review' };
  const receipt = { kind: RECEIPT_KIND, id: null, tenantId: artifact.tenantId,
    artifactId: artifact.id, revisionId: revision.id, contentDigest: revision.contentDigest,
    recipientRef: currentEvidence.crmProspectId,
    recipientEvidenceVersion: currentEvidence.evidenceVersion,
    recipientEvidenceDigest: recipientDigest(currentEvidence),
    reviewerActorId: reviewer.actorId, reviewerRole: reviewer.role,
    decision: 'approved', reviewedAt, authorityScope: 'content_review_only', sendAuthority: false };
  receipt.id = hash({ domain: RECEIPT_KIND, tenantId: receipt.tenantId,
    artifactId: receipt.artifactId, revisionId: receipt.revisionId,
    contentDigest: receipt.contentDigest, recipientRef: receipt.recipientRef,
    recipientEvidenceVersion: receipt.recipientEvidenceVersion,
    recipientEvidenceDigest: receipt.recipientEvidenceDigest,
    reviewerActorId: receipt.reviewerActorId, reviewerRole: receipt.reviewerRole,
    decision: receipt.decision, reviewedAt: receipt.reviewedAt });
  return { ok: true, reason: null, receipt: freeze(receipt) };
}

module.exports = { ARTIFACT_KIND, REVISION_KIND, RECEIPT_KIND, canonicalJson,
  contentDigest, validArtifact, createDraftArtifact, validRecipientEvidence,
  validRevision, appendDraftRevision, validReviewReceipt, receiptApplies,
  deriveDraftReadiness, createContentReviewReceipt };
