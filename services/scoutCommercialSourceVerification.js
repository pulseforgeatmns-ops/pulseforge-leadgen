'use strict';

// Isolated source identity investigation. No commercial extractor, preview,
// database, provider, model, preparation, or outbound dependency.
const crypto = require('node:crypto');
const { TENANT, MISSION, COHORT_IDS } = require('./scoutCommercialQualificationPreview');
const { SNAPSHOT_SHA, LIMITS, resolvePublicHost, httpsTransport } = require('./scoutCommercialEvidenceCollection');
const provenance = require('./scoutCommercialSourceProvenance');
const { textBlocks } = require('./scoutTargetedCommercialEvidence');

const MODE = 'isolated_source_verification';
const PERMISSIONS = ['discovery', 'enrichment', 'persistence', 'preparation', 'outbound',
  'commercialCollection', 'qualification'];
const MAX_LINKS_PER_PAGE = 12;
const normalize = value => String(value || '').toLowerCase().replace(/[^a-z0-9]+/g, ' ').replace(/\s+/g, ' ').trim();
const same = (a, b) => JSON.stringify(a) === JSON.stringify(b);
const sha = value => crypto.createHash('sha256').update(JSON.stringify(value)).digest('hex');
function deny(reason) { throw Error(`source_verification_denied:${reason}`); }
function resolveHref(raw, base) {
  try { return provenance.sourceUrl(new URL(raw, base).toString()); } catch { return null; }
}
function inertHtml(value) {
  return String(value || '').replace(/<(script|style|template|svg)\b[^>]*>[\s\S]*?<\/\1>/gi, ' ')
    .replace(/<!--[\s\S]*?-->/g, ' ');
}

function candidateSeed(candidate, baselineRow, seed) {
  if (seed.candidateId !== candidate.id || seed.sourceType !== 'facility_website') return false;
  if (!baselineRow?.verificationSeed || !same(seed, baselineRow.verificationSeed)) return false;
  const source = provenance.sourceUrl(seed.sourceUrl);
  if (!source || !provenance.sourceBoundary(seed) || /\.pdf$/i.test(source.pathname)) return false;
  const declared = provenance.sourceUrl(String(candidate.website_url || '').startsWith('http')
    ? candidate.website_url : `https://${candidate.website_url || candidate.domain || ''}/`);
  const host = declared?.hostname || String(candidate.domain || '').toLowerCase();
  const equivalentHost = source.hostname === host || source.hostname === `www.${host}`
    || `www.${source.hostname}` === host;
  if (!equivalentHost) return false;
  if (provenance.isSharedHost(source.hostname)) {
    const known = [declared?.toString(), ...(baselineRow?.observedPages || [])];
    if (!known.includes(source.toString()) || source.pathname === '/' || /\/not-found\/?$/i.test(source.pathname))
      return false;
  }
  return true;
}

function prepareVerificationPlan(snapshot, baselinePlan) {
  if (sha(snapshot) !== SNAPSHOT_SHA || baselinePlan?.snapshotSha256 !== SNAPSHOT_SHA
    || !same(snapshot.candidates.map(x => x.id), COHORT_IDS)
    || !same(baselinePlan.candidates?.map(x => x.candidateId), COHORT_IDS))
    deny('offline_plan_inputs');
  const plan = structuredClone(baselinePlan);
  for (const row of plan.candidates) {
    const candidate = snapshot.candidates.find(x => x.id === row.candidateId);
    const declared = String(candidate.website_url || candidate.domain || '');
    const raw = declared.startsWith('http') ? declared : `https://${declared.replace(/\/$/, '')}/`;
    const url = provenance.sourceUrl(raw);
    const shared = url && provenance.isSharedHost(url.hostname);
    const prefix = shared ? url.pathname !== '/' && url.pathname.endsWith('/') ? url.pathname : null : '/';
    const proposal = url && prefix ? { candidateId: candidate.id, sourceType: 'facility_website',
      sourceUrl: url.toString(), pathPrefix: prefix } : null;
    row.verificationSeed = proposal && candidateSeedWithoutPlan(candidate, row, proposal) ? proposal : null;
    row.sourceVerificationBlockers = row.verificationSeed ? [] : [shared
      ? 'facility_specific_shared_host_path_missing' : 'candidate_website_seed_missing'];
    if (!row.observedPages?.length && row.priorSourceFailures?.some(x =>
      !x.startsWith('official_website_unverifiable')))
      row.sourceVerificationBlockers.push('prior_source_access_failure');
    if (row.unresolvedSourceIdentity?.includes('unsupported_pdf_evidence'))
      row.sourceVerificationBlockers.push('unsupported_pdf_source');
  }
  return plan;
}

function candidateSeedWithoutPlan(candidate, baselineRow, seed) {
  const row = { ...baselineRow, verificationSeed: seed };
  return candidateSeed(candidate, row, seed);
}

function assertVerificationAuthority(authority, snapshot, baselinePlan, now) {
  if (!authority || authority.mode !== MODE || authority.tenantId !== TENANT
    || authority.researchMissionId !== MISSION || !same(authority.candidateIds, COHORT_IDS)
    || !authority.authorizationRef || !String(authority.authorizationRef).startsWith('SCOUT-P0-033A:'))
    deny('scope_or_mode');
  if (authority.snapshotSha256 !== SNAPSHOT_SHA || sha(snapshot) !== SNAPSHOT_SHA
    || baselinePlan?.snapshotSha256 !== SNAPSHOT_SHA
    || authority.baselinePlanSha256 !== provenance.sourcePlanSha256(baselinePlan)
    || !same(snapshot.candidates.map(x => x.id), COHORT_IDS)
    || !same(baselinePlan.candidates.map(x => x.candidateId), COHORT_IDS)) deny('snapshot_or_plan');
  const issued = Date.parse(authority.issuedAt), expiry = Date.parse(authority.expiresAt);
  if (!Number.isFinite(issued) || !Number.isFinite(expiry) || now < issued || now >= expiry
    || expiry - issued > 86400000) deny('expiry');
  if (authority.maxRequestsPerCandidate !== LIMITS.perCandidateRequests
    || authority.maxPagesPerCandidate !== LIMITS.perCandidatePages
    || authority.maxTotalRequests !== LIMITS.totalRequests || authority.maxProviderUsd !== 0)
    deny('ceilings');
  if (!authority.permissions || Object.keys(authority.permissions).length !== PERMISSIONS.length
    || PERMISSIONS.some(key => authority.permissions[key] !== false)
    || authority.researchGrantId != null || authority.grantId != null) deny('permissions');
  if (!Array.isArray(authority.permittedSeedSources) || !authority.permittedSeedSources.length
    || authority.permittedSeedSources.some(seed => {
      const candidate = snapshot.candidates.find(row => row.id === seed.candidateId);
      const baseline = baselinePlan.candidates.find(row => row.candidateId === seed.candidateId);
      return !candidate || !candidateSeed(candidate, baseline, seed);
    }) || new Set(authority.permittedSeedSources.map(x => x.candidateId)).size
      !== authority.permittedSeedSources.length) deny('seed_scope');
  if (!Array.isArray(authority.permittedLinkTypes)
    || authority.permittedLinkTypes.some(type => !['parent_website', 'district_website',
      'procurement_portal', 'vendor_registration', 'contract_repository'].includes(type)))
    deny('link_scope');
}

function pageEvidence(candidate, record, page) {
  const name = normalize(candidate.company), org = normalize(record.organizationIdentity);
  return textBlocks(page.body).filter(statement => normalize(statement).includes(name)
    || provenance.premisesProof(statement, candidate) || org && normalize(statement).includes(org))
    .slice(0, 16).map(statement => ({ ref: page.url, observedAt: page.retrievedAt,
      statement: statement.slice(0, 400) }));
}

function addEvidence(record, evidence) {
  const prior = Array.isArray(record.supportingEvidence) ? record.supportingEvidence
    : record.supportingEvidence ? [record.supportingEvidence] : [];
  const distinct = [...new Map([...prior, ...evidence].map(item =>
    [JSON.stringify([item.ref, item.statement]), item])).values()];
  record.supportingEvidence = distinct;
  record.supportingEvidenceRef = distinct[0]?.ref || null;
  record.observedAt = distinct[0]?.observedAt || null;
}

function pageLinks(page, type, organizationIdentity) {
  const candidates = [];
  for (const block of inertHtml(page.body).match(/<(?:p|li)\b[^>]*>[\s\S]*?<\/(?:p|li)>/gi) || []) {
    const statement = textBlocks(block).join(' ').slice(0, 400);
    const anchors = [...block.matchAll(/<a\b[^>]*href=["']([^"']+)["'][^>]*>([\s\S]*?)<\/a>/gi)];
    for (const anchor of anchors) {
      const link = resolveHref(anchor[1], page.url);
      if (!link || /\.pdf$/i.test(link.pathname)) continue;
      const label = textBlocks(anchor[2]).join(' ').trim();
      const sourceType = type === 'organization'
        ? /\bdistrict\b/i.test(statement) ? 'district_website' : 'parent_website'
        : /\bvendor registration\b/i.test(statement) ? 'vendor_registration'
          : /\bcontracts? repository\b/i.test(statement) ? 'contract_repository'
            : 'procurement_portal';
      const trigger = type === 'organization'
        ? /\b(?:operated by|owned by|part of|member of|school district of|district operates)\b/i.test(statement)
        : /\b(?:procurement|purchasing|vendor registration|supplier portal|contracts? repository|bids?)\b/i.test(statement);
      if (!trigger || !label || (type === 'procurement' && !normalize(statement).includes(normalize(organizationIdentity))))
        continue;
      candidates.push({ sourceUrl: link.toString(), sourceType,
        organizationIdentity: type === 'organization' ? label : organizationIdentity,
        relationshipEvidence: { ref: page.url, observedAt: page.retrievedAt,
          linkedSourceUrl: link.toString(), statement } });
    }
  }
  return candidates.slice(0, MAX_LINKS_PER_PAGE);
}

function recordFor(candidate, link, facilityId) {
  const url = provenance.sourceUrl(link.sourceUrl);
  const shared = provenance.isSharedHost(url.hostname);
  const pathPrefix = shared ? url.pathname.endsWith('/') ? url.pathname : null : '/';
  return { candidateId: candidate.id, sourceUrl: link.sourceUrl, sourceType: link.sourceType,
    organizationIdentity: link.organizationIdentity || (link.sourceType === 'facility_website'
      ? candidate.company : null), applicablePremises: [facilityId],
    relationship: ['parent_website', 'district_website'].includes(link.sourceType)
      ? link.sourceType === 'parent_website' ? 'facility_to_parent' : 'facility_to_district'
      : link.sourceType === 'facility_website' ? 'candidate_facility' : 'procurement_for_organization',
    pathPrefix, supportingEvidenceRef: null, observedAt: null, supportingEvidence: [],
    ...(link.relationshipEvidence ? { relationshipEvidence: link.relationshipEvidence } : {}) };
}

function createSourceVerifier({ transport = httpsTransport, resolver, now = () => Date.now(), checkpoint,
  implementationRevision } = {}) {
  let used = false;
  async function run({ authority, snapshot, baselinePlan }) {
    if (used) deny('one_pass_consumed');
    const boundAuthority = structuredClone(authority), boundPlan = structuredClone(baselinePlan);
    assertVerificationAuthority(boundAuthority, snapshot, boundPlan, now());
    if (typeof checkpoint !== 'function' || typeof implementationRevision !== 'string'
      || !implementationRevision.trim()) deny('durable_checkpoint_required');
    used = true;
    const receipt = { authorizationRef: boundAuthority.authorizationRef, mode: MODE,
      implementationRevision,
      snapshotSha256: SNAPSHOT_SHA, baselinePlanSha256: boundAuthority.baselinePlanSha256,
      startedAt: new Date(now()).toISOString(), completedAt: null, failedAt: null,
      status: 'running', stage: 'initializing', requestCount: 0, pageCount: 0,
      redirects: 0, retries: 0, paidProviderUsd: 0, requests: [], candidates: [] };
    const plan = structuredClone(boundPlan);
    let currentItem = null;
    const persist = async stage => { receipt.stage = stage; receipt.updatedAt = new Date(now()).toISOString();
      await checkpoint({ receipt, sourcePlan: plan }); };
    try {
      await persist('verification_start'); // Durable before network.
      for (const candidate of snapshot.candidates) {
        const item = { candidateId: candidate.id, status: 'processing', requestCount: 0,
          pageCount: 0, failures: [], observedPages: [] };
        currentItem = item;
        receipt.candidates.push(item); await persist('candidate_start');
        const row = plan.candidates.find(x => x.candidateId === candidate.id);
        const seed = boundAuthority.permittedSeedSources.find(x => x.candidateId === candidate.id);
        if (!seed) { item.status = 'unresolved'; item.failures.push('permitted_facility_seed_missing');
          await persist('candidate_unresolved'); continue; }
        const facilityId = candidate.retainedEvidence?.facilityDecision?.procurement?.facilityId;
        const records = structuredClone(row.relationships);
        let facility = records.find(x => x.sourceUrl === seed.sourceUrl && x.sourceType === 'facility_website');
        if (!facility) { facility = recordFor(candidate, seed, facilityId); records.push(facility); }
        const queue = [{ url: seed.sourceUrl, record: facility }], requested = new Set();
        const pages = [];
        const queueLink = link => {
          if (!boundAuthority.permittedLinkTypes.includes(link.sourceType)
            || !provenance.sourceBoundary(recordFor(candidate, link, facilityId))) return;
          if (records.some(x => x.sourceUrl === link.sourceUrl)) return;
          const record = recordFor(candidate, link, facilityId);
          records.push(record); queue.unshift({ url: link.sourceUrl, record });
        };
        while (queue.length && item.requestCount < LIMITS.perCandidateRequests
          && item.pageCount < LIMITS.perCandidatePages && receipt.requestCount < LIMITS.totalRequests
          && now() < Date.parse(boundAuthority.expiresAt)) {
          const task = queue.shift();
          if (requested.has(task.url)) continue;
          let url = task.url, redirects = 0, retries = 0, retrying = false;
          while (item.requestCount < LIMITS.perCandidateRequests && receipt.requestCount < LIMITS.totalRequests
            && now() < Date.parse(boundAuthority.expiresAt)) {
            let target, ip;
            try {
              target = provenance.sourceUrl(url);
              if (!target || !provenance.withinSource(url, task.record)
                || /\.pdf$/i.test(target.pathname)) deny('destination_boundary');
              ip = await resolvePublicHost(target.hostname, resolver);
            } catch (error) { item.failures.push(`destination_rejected:${url}:${error.message}`);
              await persist('source_failure'); break; }
            if (requested.has(target.toString()) && !retrying) break;
            retrying = false;
            requested.add(target.toString());
            const request = { candidateId: candidate.id, url: target.toString(),
              startedAt: new Date(now()).toISOString(), status: 'initiated', responseStatus: null };
            item.requestCount++; receipt.requestCount++; receipt.requests.push(request);
            await persist('request_initiated');
            let response;
            try { response = await transport(target, ip, { timeoutMs: LIMITS.timeoutMs,
              responseBytes: LIMITS.responseBytes }); }
            catch (error) { request.status = 'failed'; request.failure = String(error.message || error);
              request.completedAt = new Date(now()).toISOString(); item.failures.push(request.failure);
              await persist('request_failed'); break; }
            request.status = 'responded'; request.responseStatus = Number(response.status);
            request.completedAt = new Date(now()).toISOString(); await persist('request_responded');
            if ([301, 302, 303, 307, 308].includes(request.responseStatus)) {
              if (++redirects > LIMITS.redirects || !response.headers?.location) {
                item.failures.push('redirect_limit'); await persist('redirect_rejected'); break; }
              const next = resolveHref(response.headers.location, target);
              if (!next || !provenance.withinSource(next.toString(), task.record)) {
                item.failures.push('redirect_outside_source_boundary');
                await persist('redirect_rejected'); break; }
              receipt.redirects++; url = next.toString(); await persist('redirect_accepted'); continue;
            }
            if ((request.responseStatus === 429 || request.responseStatus >= 500) && retries++ < 1) {
              receipt.retries++; retrying = true; await persist('retry_scheduled'); continue;
            }
            const contentType = String(response.headers?.['content-type'] || '');
            const isPdf = /^application\/pdf\b/i.test(contentType)
              || String(response.body || '').startsWith('%PDF-');
            if (request.responseStatus !== 200 || isPdf
              || !/^(?:text\/html|text\/plain)/i.test(contentType)
              || Buffer.byteLength(String(response.body || ''), 'utf8') > LIMITS.responseBytes) {
              item.failures.push(isPdf ? 'unsupported_pdf_document'
                : `unusable_response_${request.responseStatus}`);
              await persist('source_failure'); break;
            }
            const page = { url: target.toString(), body: String(response.body),
              retrievedAt: new Date(now()).toISOString(), record: task.record };
            item.pageCount++; receipt.pageCount++; item.observedPages.push(page.url);
            pages.push(page); await persist('page_retrieved');
            addEvidence(task.record, pageEvidence(candidate, task.record, page));
            let resolved = provenance.resolveRelationships(candidate, records);
            row.relationships = resolved;
            row.observedPages = [...new Set([...row.observedPages, page.url])].sort();
            await persist('source_evidence_recorded');
            const verifiedFacility = resolved.some(x => x.sourceType === 'facility_website'
              && x.verificationStatus === 'verified');
            if (task.record.sourceType === 'facility_website') {
              for (const href of [...inertHtml(page.body).matchAll(/<a\b[^>]*href=["']([^"']+)["'][^>]*>/gi)]
                .map(x => resolveHref(x[1], page.url)).filter(Boolean)
                .filter(x => /\b(?:contact|locations?)\b/i.test(x.pathname))) {
                if (provenance.withinSource(href.toString(), facility) && !requested.has(href.toString())
                  && !queue.some(x => x.url === href.toString())) queue.push({ url: href.toString(), record: facility });
              }
              if (verifiedFacility) for (const prior of pages.filter(x => x.record === facility)) {
                for (const link of pageLinks(prior, 'organization')) queueLink(link);
                for (const link of pageLinks(prior, 'procurement', candidate.company)) queueLink(link);
              }
            }
            const verifiedOrg = resolved.find(x => x.sourceUrl === task.record.sourceUrl
              && ['parent_website', 'district_website'].includes(x.sourceType)
              && x.verificationStatus === 'verified');
            if (verifiedOrg) for (const link of pageLinks(page, 'procurement', verifiedOrg.organizationIdentity))
              queueLink(link);
            break;
          }
        }
        row.relationships = provenance.resolveRelationships(candidate, records);
        row.verifiedFacilitySource = row.relationships.some(x => x.sourceType === 'facility_website'
          && x.verificationStatus === 'verified');
        const verifiedOrg = row.relationships.some(x => ['parent_website', 'district_website'].includes(x.sourceType)
          && x.verificationStatus === 'verified');
        const verifiedProcurement = row.relationships.some(x => ['procurement_portal', 'vendor_registration',
          'contract_repository'].includes(x.sourceType) && x.verificationStatus === 'verified');
        row.unresolvedSourceIdentity = [...new Set([...row.unresolvedSourceIdentity.filter(reason =>
          !(row.verifiedFacilitySource && /^(?:official_facility_|shared_host_facility_path_|source_inaccessible)/.test(reason))
          && !(verifiedOrg && reason === 'parent_or_district_relationship_unverified')
          && !(verifiedProcurement && reason === 'procurement_source_unverified')),
          ...row.relationships.filter(x => x.verificationStatus !== 'verified').flatMap(x => x.unresolved)])];
        item.status = 'completed'; await persist('candidate_complete'); currentItem = null;
      }
      if (now() >= Date.parse(boundAuthority.expiresAt)) deny('expired_during_pass');
      plan.sourceVerificationRef = boundAuthority.authorizationRef;
      receipt.sourcePlanSha256 = provenance.sourcePlanSha256(plan);
      receipt.completedAt = new Date(now()).toISOString(); receipt.status = 'completed';
      await persist('completed');
      return { receipt, sourcePlan: plan };
    } catch (error) {
      receipt.status = 'failed'; receipt.failedAt = new Date(now()).toISOString();
      receipt.failureReason = String(error.message || error);
      if (currentItem?.status === 'processing') currentItem.status = 'failed';
      try { await persist('failed'); } catch { /* Preserve last durable checkpoint. */ }
      throw error;
    }
  }
  return { run };
}

module.exports = { MODE, assertVerificationAuthority, candidateSeed, prepareVerificationPlan,
  pageEvidence, pageLinks, createSourceVerifier };
