'use strict';

// Offline source admission. A relationship is usable only when its own
// source-linked proof and the complete plan are bound to collection authority.
const crypto = require('node:crypto');
const net = require('node:net');
const { COHORT_IDS, TENANT, MISSION } = require('./scoutCommercialQualificationPreview');
const SNAPSHOT_SHA = '89a202cf56cb87af3fcdf3acb8759dcb7dc611f0fe4bd78b7258eed8e3df6d3d';

const TYPES = new Set(['facility_website', 'facility_location', 'parent_website', 'district_website',
  'procurement_portal', 'vendor_registration', 'contract_repository']);
const RELATIONSHIP = Object.freeze({ facility_website: 'candidate_facility',
  facility_location: 'candidate_facility', parent_website: 'facility_to_parent',
  district_website: 'facility_to_district', procurement_portal: 'procurement_for_organization',
  vendor_registration: 'procurement_for_organization', contract_repository: 'procurement_for_organization' });
const SHARED_HOSTS = new Set(['sites.google.com', 'facebook.com', 'instagram.com', 'linkedin.com',
  'cloveronline.com']);
const isSharedHost = host => [...SHARED_HOSTS].some(shared => host === shared || host.endsWith(`.${shared}`));
const norm = value => String(value || '').toLowerCase().replace(/[^a-z0-9]+/g, ' ').replace(/\s+/g, ' ').trim();
const same = (a, b) => JSON.stringify(a) === JSON.stringify(b);

function sourceUrl(raw) {
  try {
    const url = new URL(raw);
    if (url.protocol !== 'https:' || (url.port && url.port !== '443') || url.username || url.password
      || net.isIP(url.hostname) || url.hostname.startsWith('[') || url.hostname === 'localhost'
      || /\.(?:localhost|local|internal|test|example)$/.test(url.hostname)) return null;
    url.hash = '';
    return url;
  } catch { return null; }
}

function sourceBoundary(record) {
  const url = sourceUrl(record.sourceUrl);
  if (!url) return null;
  if (/\.pdf$/i.test(url.pathname)) return null; // Binary extraction is not isolated in this runner.
  const shared = isSharedHost(url.hostname);
  const prefix = record.pathPrefix || (shared ? null : '/');
  if (!prefix || !prefix.startsWith('/') || !prefix.endsWith('/') || prefix.includes('..')
    || (shared && (prefix === '/' || prefix.includes('%') || url.pathname.includes('%') || url.search))
    || !url.pathname.startsWith(prefix)) return null;
  return { host: url.hostname, pathPrefix: prefix, shared };
}

function withinSource(raw, record) {
  const target = sourceUrl(raw), boundary = sourceBoundary(record);
  if (!target || !boundary) return false;
  const hosts = boundary.shared ? [boundary.host]
    : [boundary.host, boundary.host.startsWith('www.') ? boundary.host.slice(4) : `www.${boundary.host}`];
  return hosts.includes(target.hostname) && target.pathname.startsWith(boundary.pathPrefix)
    && (!boundary.shared || !target.pathname.includes('%') && !target.search);
}

function streetKey(value) {
  return norm(value).replace(/\b(\d+)\s+([nsew])\b/g, '$1$2')
    .replace(/\b(?:drive|dr)\b/g, 'dr').replace(/\b(?:street|st)\b/g, 'st')
    .replace(/\b(?:road|rd)\b/g, 'rd').replace(/\b(?:avenue|ave)\b/g, 'ave')
    .replace(/\b(?:boulevard|blvd)\b/g, 'blvd').replace(/\b(?:parkway|pkwy)\b/g, 'pkwy');
}

function premisesProof(statement, candidate) {
  const address = candidate.retainedEvidence?.facilityDecision?.procurement?.address || candidate.location;
  const street = streetKey(String(address || '').split(',')[0]);
  const text = streetKey(statement);
  const city = String(address || '').split(',')[1]?.trim();
  return street.length >= 8 && ` ${text} `.includes(` ${street} `)
    && city && norm(statement).includes(norm(city)) && /\bNH\b|New Hampshire/i.test(statement);
}

function inspectRelationship(record, candidate, admittedOrganizations = new Set(), admittedRecords = []) {
  const facilityId = candidate.retainedEvidence?.facilityDecision?.procurement?.facilityId;
  const reasons = [];
  if (record.candidateId !== candidate.id || !facilityId || !same(record.applicablePremises, [facilityId]))
    reasons.push('premises_mismatch');
  if (!TYPES.has(record.sourceType) || !sourceBoundary(record)) reasons.push('source_boundary_invalid');
  if (record.relationship !== RELATIONSHIP[record.sourceType]) reasons.push('relationship_type_invalid');
  const evidence = Array.isArray(record.supportingEvidence) ? record.supportingEvidence : [record.supportingEvidence];
  if (!evidence.length || evidence.some(item => !item || !withinSource(item.ref, record)
    || !Number.isFinite(Date.parse(item.observedAt)) || typeof item.statement !== 'string'
    || !item.statement.trim()) || evidence[0]?.ref !== record.supportingEvidenceRef
    || evidence[0]?.observedAt !== record.observedAt)
    reasons.push('source_proof_missing');
  const statements = evidence.map(item => item?.statement || '');
  const statement = statements.join(' ');
  const name = norm(candidate.company), organization = norm(record.organizationIdentity);
  if (name.length < 8 || !statements.some(x => norm(x).includes(name))
    || !statements.some(x => premisesProof(x, candidate)))
    reasons.push('facility_identity_unverified');
  if (!organization || organization.length < 4) reasons.push('organization_identity_missing');
  if (['parent_website', 'district_website'].includes(record.sourceType)) {
    if (!statements.some(x => norm(x).includes(name) && norm(x).includes(organization)
      && /\b(?:operated by|owned by|part of|member of|school district of|district operates)\b/i.test(x)))
      reasons.push('parent_or_district_relationship_unverified');
  }
  if (['procurement_portal', 'vendor_registration', 'contract_repository'].includes(record.sourceType)) {
    if (!admittedOrganizations.has(organization) || !norm(statement).includes(organization)
      || !/\b(?:procurement|purchasing|vendor registration|supplier portal|contracts? repository|bids?)\b/i.test(statement))
      reasons.push('procurement_relationship_unverified');
  }
  if (['facility_website', 'facility_location'].includes(record.sourceType)
    && !norm(statement).includes(organization)) reasons.push('facility_organization_unverified');
  if (!['facility_website', 'facility_location'].includes(record.sourceType)) {
    const upstream = admittedRecords.find(item => {
      const eligible = ['parent_website', 'district_website'].includes(record.sourceType)
        ? ['facility_website', 'facility_location'].includes(item.sourceType)
        : norm(item.organizationIdentity) === organization;
      return eligible && withinSource(record.relationshipEvidence?.ref, item);
    });
    const link = record.relationshipEvidence;
    const linked = link && sourceUrl(link.linkedSourceUrl)?.toString() === sourceUrl(record.sourceUrl)?.toString();
    const upstreamText = link?.statement || '';
    const relationSupported = ['parent_website', 'district_website'].includes(record.sourceType)
      ? norm(upstreamText).includes(name) && norm(upstreamText).includes(organization)
        && premisesProof(upstreamText, candidate)
        && /\b(?:operated by|owned by|part of|member of|school district of|district operates)\b/i.test(upstreamText)
      : norm(upstreamText).includes(organization)
        && /\b(?:procurement|purchasing|vendor registration|supplier portal|contracts? repository|bids?)\b/i.test(upstreamText);
    if (!upstream || !linked || !Number.isFinite(Date.parse(link?.observedAt)) || !relationSupported)
      reasons.push('upstream_source_link_unverified');
  }
  return { ...record, organizationId: organization ? `org:${organization}` : null,
    verificationStatus: reasons.length ? 'unverified' : 'verified',
    unresolved: [...new Set(reasons)] };
}

function resolveRelationships(candidate, records = []) {
  const ordered = [...records].sort((a, b) => {
    const rank = x => ['facility_website', 'facility_location', 'parent_website', 'district_website',
      'procurement_portal', 'vendor_registration', 'contract_repository'].indexOf(x.sourceType);
    return rank(a) - rank(b) || String(a.sourceUrl).localeCompare(String(b.sourceUrl));
  });
  const identitiesByUrl = new Map();
  for (const record of ordered) {
    const key = sourceUrl(record.sourceUrl)?.toString();
    if (!key) continue;
    const values = identitiesByUrl.get(key) || new Set();
    values.add(norm(record.organizationIdentity)); identitiesByUrl.set(key, values);
  }
  const conflictingUrls = new Set([...identitiesByUrl].filter(([, values]) => values.size > 1)
    .map(([url]) => url));
  const admitted = new Set();
  const admittedRecords = [];
  const resolved = ordered.map(record => {
    const inspected = inspectRelationship(record, candidate, admitted, admittedRecords);
    const result = conflictingUrls.has(sourceUrl(record.sourceUrl)?.toString())
      ? { ...inspected, verificationStatus: 'conflicting',
        unresolved: [...new Set([...inspected.unresolved, 'source_organization_conflict'])] }
      : inspected;
    if (result.verificationStatus === 'verified') {
      admittedRecords.push(result);
      if (!['procurement_portal', 'vendor_registration', 'contract_repository'].includes(result.sourceType))
        admitted.add(norm(result.organizationIdentity));
    }
    return result;
  });
  return resolved;
}

function equivalentFacilityDomains(first, second, candidate, requests) {
  const a = sourceUrl(first.sourceUrl), b = sourceUrl(second.sourceUrl);
  if (!a || !b || isSharedHost(a.hostname) || isSharedHost(b.hostname)
    || first.sourceType !== second.sourceType
    || !['facility_website', 'facility_location'].includes(first.sourceType)
    || a.pathname !== b.pathname || a.search !== b.search
    || ![a.hostname, `www.${a.hostname}`].includes(b.hostname)
      && ![b.hostname, `www.${b.hostname}`].includes(a.hostname)
    || a.hostname === b.hostname || first.pathPrefix !== second.pathPrefix
    || norm(first.organizationIdentity) !== norm(second.organizationIdentity)
    || !same(first.applicablePremises, second.applicablePremises)
    || first.candidateId !== candidate.id || second.candidateId !== candidate.id)
    return false;
  const pair = new Set([a.toString(), b.toString()]);
  return requests.some((request, index) => request.candidateId === candidate.id
    && pair.has(request.url) && [301, 302, 303, 307, 308].includes(request.responseStatus)
    && requests[index + 1]?.candidateId === candidate.id
    && pair.has(requests[index + 1].url) && request.url !== requests[index + 1].url
    && requests[index + 1].responseStatus === 200);
}

function reconcileVerifiedDomains(snapshot, plan, receipt) {
  if (!plan || !receipt || receipt.status !== 'completed'
    || receipt.snapshotSha256 !== SNAPSHOT_SHA
    || receipt.sourcePlanSha256 !== sourcePlanSha256(plan)
    || !same(snapshot.candidates.map(x => x.id), COHORT_IDS)
    || !same(plan.candidates.map(x => x.candidateId), COHORT_IDS)
    || !Array.isArray(receipt.requests)) throw Error('domain_reconciliation_inputs_invalid');
  const result = structuredClone(plan);
  for (const row of result.candidates) {
    const candidate = snapshot.candidates.find(x => x.id === row.candidateId);
    const records = row.relationships;
    const reconciled = [];
    for (let i = 0; i < records.length; i++) for (let j = i + 1; j < records.length; j++) {
      const first = records[i], second = records[j];
      if (!equivalentFacilityDomains(first, second, candidate, receipt.requests)
        || ![first, second].some(x => x.verificationStatus === 'verified')) continue;
      for (const record of [first, second]) {
        const combined = [...new Map([record, record === first ? second : first]
          .flatMap(x => Array.isArray(x.supportingEvidence) ? x.supportingEvidence
            : x.supportingEvidence ? [x.supportingEvidence] : [])
          .map(x => [JSON.stringify([x.ref, x.statement]), x])).values()];
        record.supportingEvidence = combined;
        record.supportingEvidenceRef = combined[0]?.ref || null;
        record.observedAt = combined[0]?.observedAt || null;
      }
      reconciled.push({ sourceUrls: [first.sourceUrl, second.sourceUrl].sort(),
        redirectReceiptRef: receipt.authorizationRef });
    }
    if (!reconciled.length) continue;
    row.relationships = resolveRelationships(candidate, records);
    row.verifiedFacilitySource = row.relationships.some(x => ['facility_website', 'facility_location']
      .includes(x.sourceType) && x.verificationStatus === 'verified');
    if (row.relationships.filter(x => ['facility_website', 'facility_location'].includes(x.sourceType))
      .every(x => x.verificationStatus === 'verified'))
      row.unresolvedSourceIdentity = row.unresolvedSourceIdentity.filter(x => ![
        'facility_identity_unverified', 'facility_organization_unverified', 'source_proof_missing',
        'official_facility_relationship_unverified'].includes(x));
    row.domainReconciliation = reconciled;
  }
  return result;
}

function sourcePlanSha256(plan) { return crypto.createHash('sha256').update(JSON.stringify(plan)).digest('hex'); }

function assertBoundSourcePlan(authority, snapshot, plan) {
  if (!plan) {
    if (authority.sourcePlanSha256 != null) throw Error('source_plan_missing');
    return;
  }
  if (authority.sourcePlanSha256 !== sourcePlanSha256(plan) || plan.tenantId !== TENANT
    || plan.researchMissionId !== MISSION || plan.snapshotSha256 !== authority.snapshotSha256
    || !Array.isArray(plan.candidates) || !same(plan.candidates.map(x => x.candidateId), COHORT_IDS)
    || !same(snapshot.candidates.map(x => x.id), COHORT_IDS)) throw Error('source_plan_not_bound');
  for (const row of plan.candidates) {
    const candidate = snapshot.candidates.find(x => x.id === row.candidateId);
    if (!Array.isArray(row.relationships)
      || !same(resolveRelationships(candidate, row.relationships), row.relationships))
      throw Error('source_plan_relationship_unverified');
    for (const relation of row.relationships.filter(x => x.verificationStatus === 'verified')) {
      const required = ['parent_website', 'district_website'].includes(relation.sourceType)
        ? 'official_parent_website' : ['procurement_portal', 'vendor_registration',
          'contract_repository'].includes(relation.sourceType) ? 'public_procurement' : 'company_website';
      if (!authority.permittedSources.includes(required)) throw Error('source_plan_source_not_permitted');
    }
  }
}

function plannedSources(candidate, relationships, missingEvidence = []) {
  const admitted = relationships.filter(x => x.verificationStatus === 'verified');
  const central = admitted.some(x => ['parent_website', 'district_website'].includes(x.sourceType));
  const restaurant = ['restaurant', 'restaurant_foh'].includes(candidate.vertical);
  const education = ['school', 'campus', 'education', 'higher_education'].includes(candidate.vertical);
  const kinds = restaurant
    ? ['facility_location', 'facility_website', 'parent_website', 'procurement_portal',
      'vendor_registration', 'contract_repository']
    : education && central
      ? ['district_website', 'parent_website', 'procurement_portal', 'contract_repository',
        'facility_location', 'facility_website', 'vendor_registration']
      : central
        ? ['parent_website', 'procurement_portal', 'vendor_registration', 'facility_location',
          'facility_website', 'contract_repository', 'district_website']
        : ['facility_location', 'facility_website', 'parent_website', 'district_website',
          'procurement_portal', 'vendor_registration', 'contract_repository'];
  const missing = new Set(missingEvidence);
  const priority = type => kinds.indexOf(type)
    - (type === 'facility_location' && missing.has('geography') ? 2 : 0)
    - (['procurement_portal', 'contract_repository', 'vendor_registration'].includes(type)
      && (missing.has('purchasing_authority') || missing.has('service_scope')) ? 1 : 0);
  const sourceKey = record => {
    const url = sourceUrl(record.sourceUrl);
    if (!url || isSharedHost(url.hostname)
      || !['facility_website', 'facility_location'].includes(record.sourceType)) return record.sourceUrl;
    const host = url.hostname.startsWith('www.') ? url.hostname.slice(4) : url.hostname;
    return JSON.stringify([record.sourceType, host, url.pathname, url.search,
      norm(record.organizationIdentity), record.applicablePremises]);
  };
  return [...new Map(admitted
    .sort((a, b) => priority(a.sourceType) - priority(b.sourceType)
      || a.sourceUrl.localeCompare(b.sourceUrl))
    .map(x => [sourceKey(x), x])).values()];
}

function buildOfflineSourcePlan(snapshot, receipts) {
  if (sourcePlanSha256(snapshot) !== SNAPSHOT_SHA || snapshot.tenantId !== TENANT
    || snapshot.researchMissionId !== MISSION || !same(snapshot.candidates.map(x => x.id), COHORT_IDS)
    || !Array.isArray(receipts) || !receipts.length || receipts.some(state =>
      state?.receipt?.snapshotSha256 !== SNAPSHOT_SHA || !same(state.receipt.candidates.map(x => x.candidateId), COHORT_IDS)))
    throw Error('offline_source_inputs_invalid');
  const candidates = snapshot.candidates.map(candidate => {
    const observedPages = [...new Set(receipts.flatMap(state =>
      state.receipt.candidates.find(x => x.candidateId === candidate.id).urls))].sort();
    const priorSourceFailures = [...new Set(receipts.flatMap(state =>
      state.receipt.candidates.find(x => x.candidateId === candidate.id).failures))];
    const firstPage = observedPages.find(url => sourceUrl(url));
    const facilityId = candidate.retainedEvidence?.facilityDecision?.procurement?.facilityId;
    const evidence = receipts.flatMap(state => (state.evidenceByCandidate?.[candidate.id] || [])
      .map(fact => ({ ...fact, receiptRef: state.receipt.authorizationRef })))
      .filter(fact => firstPage && sourceUrl(fact.ref)?.hostname === sourceUrl(firstPage).hostname)
      .map(fact => ({ ref: fact.ref, observedAt: fact.observedAt, statement: fact.statement,
        receiptRef: fact.receiptRef }));
    const distinctEvidence = [...new Map(evidence.map(item =>
      [JSON.stringify([item.ref, item.statement]), item])).values()];
    const proposed = firstPage && !isSharedHost(sourceUrl(firstPage).hostname)
      ? [{ candidateId: candidate.id, sourceUrl: firstPage, sourceType: 'facility_website',
        organizationIdentity: candidate.company, applicablePremises: [facilityId],
        relationship: 'candidate_facility', pathPrefix: '/',
        supportingEvidenceRef: distinctEvidence[0]?.ref || null,
        observedAt: distinctEvidence[0]?.observedAt || null,
        supportingEvidence: distinctEvidence.length ? distinctEvidence : null }] : [];
    const relationships = resolveRelationships(candidate, proposed);
    const verified = relationships.some(x => x.verificationStatus === 'verified');
    const segment = candidate.vertical === 'restaurant' || candidate.vertical === 'restaurant_foh'
      ? 'restaurant_hospitality' : candidate.vertical === 'medical'
        ? 'medical_professional' : 'education_childcare';
    return { candidateId: candidate.id, company: candidate.company, segment,
      premises: candidate.location, declaredWebsite: candidate.website_url || null,
      observedPages, priorSourceFailures,
      relationships, verifiedFacilitySource: verified,
      unresolvedSourceIdentity: [...(verified ? [] : [firstPage && isSharedHost(sourceUrl(firstPage).hostname)
        || isSharedHost(String(candidate.domain || '')) ? 'shared_host_facility_path_unverified'
        : firstPage ? 'official_facility_relationship_unverified' : 'official_facility_source_unavailable']),
      'parent_or_district_relationship_unverified', 'procurement_source_unverified',
      ...(observedPages.length === 0 && priorSourceFailures.length ? ['source_inaccessible_or_oversize'] : []),
      ...(priorSourceFailures.some(x => /\.pdf(?:$|:)/i.test(x)) ? ['unsupported_pdf_evidence'] : [])],
      remainingCommercialEvidence: ['facility_suitability', 'purchasing_authority',
        'procurement_relationship', 'service_scope', 'commercial_relevance', 'buying_signal'],
      prioritizedNextResearchPaths: segment === 'restaurant_hospitality'
        ? ['verified_facility_location', 'facility_owner_or_operator', 'front_of_house_cleaning_scope']
        : segment === 'medical_professional'
          ? ['verified_facility_location', 'verified_parent_or_operator', 'facilities_purchasing_source']
          : ['verified_facility_location', 'verified_district_or_parent', 'official_procurement_and_contracts'],
      unresolvedResearchQuestions: [
        ...(!verified ? [`Which official page identifies ${candidate.company} at ${candidate.location}?`] : []),
        `Does ${candidate.company} at ${candidate.location} purchase cleaning locally or through a verified parent or district?`,
        `Which official purchasing or contract source applies to ${candidate.location}?`,
        `What cleaning areas and service terms apply to ${candidate.location}?`],
      conditionalDirectConfirmationQuestions: [
        `Who purchases cleaning for ${candidate.company} at ${candidate.location}?`,
        `Is cleaning purchased externally for these premises, and which areas are in scope?`] };
  });
  return { tenantId: TENANT, researchMissionId: MISSION, snapshotSha256: SNAPSHOT_SHA, candidates };
}

module.exports = { SHARED_HOSTS, isSharedHost, sourceUrl, sourceBoundary, withinSource, premisesProof,
  inspectRelationship, resolveRelationships, reconcileVerifiedDomains, sourcePlanSha256,
  assertBoundSourcePlan, plannedSources,
  buildOfflineSourcePlan };
