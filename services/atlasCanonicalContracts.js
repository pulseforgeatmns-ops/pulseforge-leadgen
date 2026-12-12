'use strict';

// PLAN-010 canonical profile. This module has no database or execution access.
const { createHash } = require('node:crypto');
const PROFILE = 'PF-ATLAS-JCS-SHA256-v1';
const ARTIFACT_DOMAIN = 'PF-ATLAS-ARTIFACT/v1\n';
const PACKAGE_DOMAIN = 'PF-ATLAS-PACKAGE/v1\n';
const INSTANT = /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d{1,3})?(?:Z|[+-]\d{2}:\d{2})$/;
const DIGEST = /^sha256:[0-9a-f]{64}$/;

function invalid(code) { const error = new Error(`atlas_${code}`); error.code = `atlas_${code}`; throw error; }
function instant(value) {
  if (typeof value !== 'string' || !INSTANT.test(value)) invalid('timestamp_invalid');
  const date = new Date(value);
  if (Number.isNaN(date.getTime())) invalid('timestamp_invalid');
  return date.toISOString();
}
const TIMESTAMP_KEYS = new Set(['createdAt','observedAt','recordedAt','verifiedAt','checkedAt',
  'assessedAt','decidedAt','presentedAt','assessmentObservedAt','at']);
function normalizeTimestamps(value, key = '', parent = '') {
  if (Array.isArray(value)) return value.map((item) => normalizeTimestamps(item));
  if (value && typeof value === 'object') return Object.fromEntries(Object.entries(value)
    .map(([field, child]) => [field, normalizeTimestamps(child, field, key)]));
  return (TIMESTAMP_KEYS.has(key) || (parent === 'period' && (key === 'start' || key === 'end')))
    && value != null ? instant(value) : value;
}
function canonical(value) {
  if (value === null || typeof value === 'boolean') return JSON.stringify(value);
  if (typeof value === 'string') {
    for (let i = 0; i < value.length; i += 1) {
      const c = value.charCodeAt(i);
      if (c >= 0xd800 && c <= 0xdbff) {
        const next = value.charCodeAt(++i);
        if (!(next >= 0xdc00 && next <= 0xdfff)) invalid('invalid_unicode');
      } else if (c >= 0xdc00 && c <= 0xdfff) invalid('invalid_unicode');
    }
    return JSON.stringify(value);
  }
  if (typeof value === 'number') {
    if (!Number.isFinite(value) || (Number.isInteger(value) && !Number.isSafeInteger(value))) invalid('invalid_number');
    return JSON.stringify(value); // ECMAScript number serialization required by RFC 8785.
  }
  if (Array.isArray(value)) return `[${value.map(canonical).join(',')}]`;
  if (!value || typeof value !== 'object' || Object.getPrototypeOf(value) !== Object.prototype) invalid('invalid_json_value');
  return `{${Object.keys(value).sort().map((key) => `${canonical(key)}:${canonical(value[key])}`).join(',')}}`;
}
function hashPreimage(preimage) {
  if (!preimage || typeof preimage !== 'object') invalid('preimage_invalid');
  const domain = preimage.schema === 'atlas.package.v1' ? PACKAGE_DOMAIN
    : preimage.schema === 'atlas.artifact.v1' ? ARTIFACT_DOMAIN : null;
  if (!domain) invalid('preimage_schema_invalid');
  return `sha256:${createHash('sha256').update(domain + canonical(preimage), 'utf8').digest('hex')}`;
}
function sortRefs(refs, label = 'references') {
  if (!Array.isArray(refs)) invalid(`${label}_invalid`);
  const copy = refs.map((ref) => {
    if (!ref || typeof ref !== 'object') invalid(`${label}_invalid`);
    return ref;
  });
  copy.sort((a, b) => {
    const key = (r) => [r.tenantId, r.missionId, r.role || '', r.logicalId || r.evidenceId || '',
      String(r.version || ''), r.physicalId || '', r.digest || ''].join('\u001f');
    return key(a) < key(b) ? -1 : key(a) > key(b) ? 1 : 0;
  });
  const identities = new Set();
  for (const ref of copy) {
    const identity = [ref.tenantId, ref.missionId, ref.physicalId || ref.evidenceId].join('\u001f');
    if (identities.has(identity)) invalid(`${label}_duplicate`);
    identities.add(identity);
  }
  return copy;
}
function byRole(refs, role) {
  const found = refs.filter((ref) => ref.role === role);
  if (found.length !== 1) invalid(`package_${role}_binding`);
  const { role: _role, ...reference } = found[0];
  return reference;
}
function artifactPreimage(content) {
  return {
    schema: 'atlas.artifact.v1', tenantId: content.tenantId, missionId: content.missionId,
    logicalId: content.logicalId, artifactType: content.artifactType, version: content.version,
    parent: content.parent || null, inputRefs: sortRefs(content.dependencies, 'input_refs'),
    evidenceRefs: sortRefs(content.evidence, 'evidence_refs'), createdAt: instant(content.createdAt),
    responsibleSpecialist: content.responsibleActor, payload: content.payload,
  };
}
function packagePreimage(content) {
  const p = content.payload;
  const d = content.dependencies;
  const shared = { schema: 'atlas.package.v1', tenantId: content.tenantId,
    missionId: content.missionId, presentedAt: instant(p.presentedAt),
    objectiveRef: byRole(d, 'objective') };
  if (content.artifactType === 'atlas.publication_package') {
    const value={ ...shared, kind: 'publication', articleRef: byRole(d, 'article'), title: p.title,
      metadata: p.metadata, siteId: p.siteId, path: p.publicationPath,
      internalLinks: p.internalLinkPlan, reviewRef: byRole(d, 'atlas_review'),
      dispositionRefs: [byRole(d, 'paige_dispositions')],
      blockingFindingIds: p.blockingFindingIds, validationEvidenceRefs: p.validationEvidenceRefs };
    if(d.some((ref)=>ref.role==='review_applicability'))
      value.reviewApplicabilityRef=byRole(d,'review_applicability');
    return value;
  }
  if (content.artifactType === 'atlas.outreach_package') {
    const value = { ...shared, kind: 'outreach', qualificationRef: byRole(d, 'qualification'),
      contactRef: byRole(d, 'scout_contact'), recipientRef: byRole(d, 'recipient'),
      senderRef: byRole(d, 'sender'), pitchRef: byRole(d, 'paige_pitch'),
      targetUrl: p.targetUrl, preparedItemRef: byRole(d, 'emmett_item'),
      safetyAssessmentRef: byRole(d, 'emmett_assessment'),
      contactRestrictions: p.contactRestrictions, authorizationRef: byRole(d, 'authorization'),
      unresolvedBlockers: p.unresolvedBlockers };
    if (d.some((ref) => ref.role === 'contribution')) value.contributionRef = byRole(d, 'contribution');
    return value;
  }
  invalid('package_type_invalid');
}
function preimage(content) {
  return content.artifactType === 'atlas.publication_package' || content.artifactType === 'atlas.outreach_package'
    ? packagePreimage(content) : artifactPreimage(content);
}
module.exports = { PROFILE, DIGEST, ARTIFACT_DOMAIN, PACKAGE_DOMAIN, instant, normalizeTimestamps, canonical,
  hashPreimage, sortRefs, preimage, artifactPreimage, packagePreimage };
