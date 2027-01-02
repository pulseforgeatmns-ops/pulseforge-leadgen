'use strict';

// SCOUT-P0-031: one isolated pass over the retained cohort. No DB, provider,
// queue, model, persistence, preparation or outbound dependency.
const crypto = require('node:crypto');
const dns = require('node:dns').promises;
const http = require('node:http');
const https = require('node:https');
const net = require('node:net');
const tls = require('node:tls');
const { previewCommercialQualification, RUBRIC_VERSION, TENANT, MISSION, GRANT, COHORT_IDS } =
  require('./scoutCommercialQualificationPreview');
const { resolveEnrichmentDomain } = require('../utils/websiteEnrichmentCrawl');
const sourceProvenance = require('./scoutCommercialSourceProvenance');

const SNAPSHOT_SHA = '89a202cf56cb87af3fcdf3acb8759dcb7dc611f0fe4bd78b7258eed8e3df6d3d';
const LIMITS = Object.freeze({ perCandidateRequests: 8, perCandidatePages: 4, totalRequests: 200,
  paidProviderUsd: 0, timeoutMs: 5000, responseBytes: 512000, redirects: 2 });
const FOCUSED_SOURCE_IDS = Object.freeze([90, 93, 103, 110]);
const SAFE_SOURCES = Object.freeze(['company_website', 'official_parent_website', 'public_procurement', 'tenant_crm']);
const SHARED_HOSTS = new Set(['sites.google.com', 'facebook.com', 'instagram.com', 'linkedin.com', 'cloveronline.com']);
const NOW = () => Date.now();

function fail(code) { throw Object.assign(new Error(`commercial_evidence_denied:${code}`), { code }); }
const clean = value => String(value || '').trim().toLowerCase().replace(/[^a-z0-9]+/g, ' ').replace(/\s+/g, ' ').trim();
const same = (a, b) => JSON.stringify(a) === JSON.stringify(b);

function assertAuthority(authority, snapshot, snapshotSha256, now) {
  if (!authority || authority.tenantId !== TENANT || authority.researchMissionId !== MISSION || authority.rubricVersion !== RUBRIC_VERSION
    || authority.mode !== 'isolated_collection_preview' || typeof authority.authorizationRef !== 'string'
    || !authority.authorizationRef.trim()) fail('authority_scope');
  if (!same(authority.candidateIds, COHORT_IDS) || authority.snapshotSha256 !== SNAPSHOT_SHA || snapshotSha256 !== SNAPSHOT_SHA)
    fail('cohort_or_snapshot');
  const issued = Date.parse(authority.issuedAt), expires = Date.parse(authority.expiresAt);
  if (!Number.isFinite(issued) || !Number.isFinite(expires) || now < issued || now >= expires || expires - issued > 86400000)
    fail('authority_window');
  const focused = authority.eligibleCandidateIds != null;
  if (focused && (!same(authority.eligibleCandidateIds, FOCUSED_SOURCE_IDS)
    || !/^[a-f0-9]{64}$/.test(authority.sourcePlanSha256 || ''))) fail('focused_source_scope');
  if (authority.maxRequestsPerCandidate !== LIMITS.perCandidateRequests || authority.maxPagesPerCandidate !== LIMITS.perCandidatePages
    || authority.maxTotalRequests !== (focused ? 32 : LIMITS.totalRequests)
    || authority.maxProviderUsd !== 0) fail('authority_limits');
  if (!Array.isArray(authority.permittedSources) || authority.permittedSources.some(x => !SAFE_SOURCES.includes(x))
    || !authority.permittedSources.includes('company_website')) fail('authority_sources');
  if (!authority.permissions || Object.keys(authority.permissions).length !== 5
    || ['discovery', 'persistence', 'preparation', 'outbound', 'enrichment'].some(x => authority.permissions[x] !== false)
    || authority.researchGrantId != null || authority.grantId != null) fail('authority_permissions');
  if (!snapshot || snapshot.database !== 'pulseforge_production' || snapshot.transactionReadOnly !== 'on'
    || snapshot.tenantId !== TENANT || snapshot.researchMissionId !== MISSION || snapshot.researchGrantId !== GRANT
    || !Array.isArray(snapshot.candidates) || !same(snapshot.candidates.map(x => x.id), COHORT_IDS)
    || snapshot.candidates.some(x => x.tenant_id !== TENANT || x.research_mission_id !== MISSION || x.grant_id !== GRANT))
    fail('snapshot_identity');
  if (crypto.createHash('sha256').update(JSON.stringify(snapshot)).digest('hex') !== snapshotSha256) fail('snapshot_integrity');
}

function publicIpv4(address) {
  if (net.isIP(address) !== 4) return false;
  const [a, b, c] = address.split('.').map(Number);
  if (a === 0 || a === 10 || a === 127 || a >= 224 || a === 169 && b === 254
    || a === 172 && b >= 16 && b <= 31 || a === 192 && (b === 168 || b === 0 || b === 2)
    || a === 100 && b >= 64 && b <= 127 || a === 198 && (b === 18 || b === 19 || b === 51 && c === 100)
    || a === 203 && b === 0 && c === 113) return false;
  return true;
}

function validatedUrl(raw, officialHost) {
  let url;
  try { url = new URL(raw); } catch { fail('url_invalid'); }
  const host = url.hostname.toLowerCase();
  if (url.protocol !== 'https:' || url.port && url.port !== '443' || url.username || url.password || net.isIP(host)
    || host.startsWith('[')
    || host === 'localhost' || /\.(?:localhost|local|internal|test|example)$/.test(host)
    || ![officialHost, officialHost.startsWith('www.')
      ? officialHost.slice(4) : `www.${officialHost}`].includes(host)) fail('destination_not_official_public_https');
  url.hash = '';
  return url;
}

function pinnedLookup(ip) {
  return (_host, opts, done) => opts.all
    ? done(null, [{ address: ip.address, family: 4 }])
    : done(null, ip.address, 4);
}

async function resolvePublicHost(host, resolver = hostname => dns.lookup(hostname, { all: true, family: 4 })) {
  const records = await resolver(host);
  if (!Array.isArray(records) || !records.length || records.some(x => !publicIpv4(x.address))) fail('destination_not_public');
  return records[0];
}

function pinnedProxyOptions(ip, proxyUrl) {
  if (!publicIpv4(ip.address) || proxyUrl.protocol !== 'http:' || proxyUrl.pathname !== '/'
    || proxyUrl.search || proxyUrl.hash) fail('proxy_or_destination_invalid');
  const headers = { Host: `${ip.address}:443` };
  if (proxyUrl.username || proxyUrl.password) {
    const username = decodeURIComponent(proxyUrl.username), password = decodeURIComponent(proxyUrl.password);
    headers['Proxy-Authorization'] = `Basic ${Buffer.from(`${username}:${password}`).toString('base64')}`;
  }
  return { hostname: proxyUrl.hostname, port: proxyUrl.port || 80, method: 'CONNECT',
    path: `${ip.address}:443`, headers };
}

function openPinnedProxySocket(url, ip, timeoutMs, proxyAddress) {
  let proxyUrl;
  try { proxyUrl = new URL(proxyAddress); } catch { fail('proxy_invalid'); }
  const options = pinnedProxyOptions(ip, proxyUrl);
  return new Promise((resolve, reject) => {
    const req = http.request({ ...options, timeout: timeoutMs });
    req.on('connect', (res, socket) => {
      if (res.statusCode !== 200) { socket.destroy(); reject(Error(`proxy_connect_${res.statusCode}`)); return; }
      const secure = tls.connect({ socket, servername: url.hostname, rejectUnauthorized: true }, () => {
        if (!secure.authorized) { secure.destroy(); reject(Error('tls_certificate_unverified')); return; }
        secure.setTimeout(0);
        resolve(secure);
      });
      secure.setTimeout(timeoutMs, () => secure.destroy(Error('tls_timeout')));
      secure.on('error', reject);
    });
    req.on('timeout', () => req.destroy(Error('proxy_connect_timeout')));
    req.on('error', reject);
    req.end();
  });
}

async function httpsTransport(url, ip, { timeoutMs, responseBytes }) {
  // The managed workspace only offers public HTTPS through its approved proxy.
  // CONNECT targets the already validated public IP, keeping DNS pinning in the
  // runner while TLS verifies the original hostname. No hostname is delegated
  // to the proxy for destination resolution.
  const proxyAddress = process.env.HTTPS_PROXY || process.env.https_proxy;
  const socket = proxyAddress ? await openPinnedProxySocket(url, ip, timeoutMs, proxyAddress) : null;
  const agent = socket ? new https.Agent({ keepAlive: false }) : null;
  if (agent) agent.createConnection = () => socket;
  return new Promise((resolve, reject) => {
    const req = https.request(url, { method: 'GET', timeout: timeoutMs,
      ...(agent ? { agent } : { lookup: pinnedLookup(ip) }),
      headers: { 'User-Agent': 'Scout-Commercial-Evidence-Preview/1.0', Accept: 'text/html,text/plain',
        'Accept-Encoding': 'identity' } }, res => {
      const chunks = []; let bytes = 0;
      if (Number(res.headers['content-length'] || 0) > responseBytes) {
        res.destroy(); reject(Error('response_too_large')); return;
      }
      res.on('data', chunk => {
        bytes += chunk.length;
        if (bytes > responseBytes) { res.destroy(); reject(Error('response_too_large')); return; }
        chunks.push(chunk);
      });
      res.on('end', () => resolve({ status: res.statusCode, headers: res.headers,
        // Node normally discards duplicate Location fields in res.headers.
        ...(res.headersDistinct?.location?.length > 1 ? { ambiguousLocation: true } : {}),
        body: Buffer.concat(chunks).toString('utf8') }));
      res.on('error', reject);
    });
    req.on('timeout', () => req.destroy(Error('request_timeout')));
    req.on('error', error => { if (socket) socket.destroy(); reject(error); });
    req.end();
  });
}

function textFromHtml(html) {
  return String(html).replace(/<(script|style|template|svg)\b[^>]*>[\s\S]*?<\/\1>/gi, ' ')
    .replace(/<[^>]+>/g, ' ').replace(/&nbsp;|&#160;/gi, ' ').replace(/&amp;/gi, '&')
    .replace(/\s+/g, ' ').trim();
}

function extractFindings(candidate, page) {
  // A sentence containing the specific retained identity is required. Generic
  // institutional or marketing copy is only an observation, never buyer proof.
  const identity = clean(candidate.company);
  const text = textFromHtml(page.body);
  const sentences = text.split(/(?<=[.!?])\s+|\n+/).filter(x => x.length >= 20);
  const matching = sentences.find(x => identity.length >= 8 && clean(x).includes(identity));
  if (!matching) return { findings: [], unresolved: ['facility_identity_not_confirmed_on_page'] };
  const facilityId = candidate.retainedEvidence?.facilityDecision?.procurement?.facilityId;
  if (!facilityId) return { findings: [], unresolved: ['facility_identity_missing'] };
  const excerpt = matching.slice(0, 400).trim();
  if (!excerpt) return { findings: [], unresolved: ['source_excerpt_empty'] };
  // The candidate name itself may say "School" or "Childcare". Require a
  // separate descriptive phrase on the page before classifying the facility.
  const companyAt = matching.toLowerCase().indexOf(String(candidate.company).toLowerCase());
  const description = companyAt >= 0
    ? `${matching.slice(0, companyAt)} ${matching.slice(companyAt + String(candidate.company).length)}`
    : matching;
  const base = { subjectId: candidate.id, source: 'company_website', ref: page.url,
    sourceUrl: page.url, observedAt: page.retrievedAt, statement: excerpt, finding: 'affirmed' };
  const findings = [];
  let category = null;
  if (/\b(?:child\s?care|day\s?care|preschool|early learning|early education)\b/i.test(description)) category = 'early_learning';
  else if (/\b(?:cafe|caf[ée]|bakery|restaurant|patisserie)\b/i.test(description)) category = 'restaurant';
  else if (/\b(?:school|academy)\b/i.test(description)) category = 'school';
  else if (/\b(?:medical|primary care|health clinic|physician)\b/i.test(description)) category = 'medical';
  if (category) findings.push({ ...base, kind: 'facility_classification', scope: { facilityId, category,
    geographicScope: 'not_verified_by_this_source', serviceScope: 'not_verified_by_this_source',
    purchasingAuthorityRelationship: 'not_verified_by_this_source' } });
  // Never infer a buyer, contract, service scope or active intent from a name,
  // address, vendor-page label or generic mention of cleaning.
  return { findings, unresolved: findings.length ? [] : ['facility_classification_not_supported'] };
}

function validateGeneratedFinding(fact, candidate, permittedSources, page) {
  const kinds = new Set(['facility_classification', 'geography', 'facility_suitability', 'purchasing_authority',
    'procurement_relationship', 'service_scope', 'buying_signal', 'commercial_relevance']);
  if (!fact || !kinds.has(fact.kind) || !['affirmed', 'refuted', 'unknown'].includes(fact.finding)
    || !permittedSources.includes(fact.source)
    || !['company_website', 'public_procurement', 'tenant_crm'].includes(fact.source)
    || fact.subjectId !== candidate.id
    || typeof fact.ref !== 'string' || !fact.ref.trim() || fact.ref !== fact.ref.trim()
    || fact.sourceUrl !== fact.ref || page && (fact.ref !== page.url || fact.observedAt !== page.retrievedAt)
    || typeof fact.statement !== 'string' || !fact.statement.trim()
    || fact.statement !== fact.statement.trim() || fact.statement.length > 400
    || !Number.isFinite(Date.parse(fact.observedAt)) || !fact.scope || Array.isArray(fact.scope)
    || fact.scope.facilityId !== candidate.retainedEvidence?.facilityDecision?.procurement?.facilityId
    || fact.finding === 'affirmed' && fact.source === 'retained_research'
      && ['purchasing_authority', 'procurement_relationship', 'service_scope', 'buying_signal', 'commercial_relevance'].includes(fact.kind))
    fail('malformed_generated_finding');
  try {
    const url = new URL(fact.ref);
    if (url.protocol !== 'https:' || url.username || url.password) fail('malformed_generated_finding');
  } catch { fail('malformed_generated_finding'); }
  return fact;
}

function previewAuthorityFor(authority) {
  return { tenantId: TENANT, researchMissionId: MISSION, candidateIds: [...COHORT_IDS],
    rubricVersion: RUBRIC_VERSION, mode: 'preview', authorizationRef: `${authority.authorizationRef}:preview`,
    expiresAt: authority.expiresAt, permittedEvidenceSources: ['retained_research',
      ...authority.permittedSources.filter(source => ['company_website', 'public_procurement', 'tenant_crm'].includes(source))],
    maxRequests: 0, maxProviderUsd: 0,
    permissions: { discovery: false, enrichment: false, outbound: false, persistence: false } };
}

function replayCommercialQualification({ previewAuthority, snapshot, snapshotSha256, evidenceByCandidate, now = Date.now() }) {
  if (!snapshot || snapshotSha256 !== SNAPSHOT_SHA
    || crypto.createHash('sha256').update(JSON.stringify(snapshot)).digest('hex') !== SNAPSHOT_SHA)
    fail('snapshot_integrity');
  return previewCommercialQualification({ authority: previewAuthority, candidates: snapshot.candidates,
    evidenceByCandidate, now });
}

function createCommercialEvidenceCollector({ resolver, transport = httpsTransport, now = NOW, checkpoint,
  implementationRevision, extractor, previewEvaluator = replayCommercialQualification } = {}) {
  const targeted = require('./scoutTargetedCommercialEvidence');
  const effectiveExtractor = extractor || targeted.extractCommercialFindings;
  let used = false;
  async function run({ authority, snapshot, snapshotSha256, sourcePlan }) {
    if (used) fail('one_pass_consumed');
    assertAuthority(authority, snapshot, snapshotSha256, now());
    // Detach the reviewed plan from caller mutation before the first await.
    const boundSourcePlan = sourcePlan == null ? null : JSON.parse(JSON.stringify(sourcePlan));
    sourceProvenance.assertBoundSourcePlan(authority, snapshot, boundSourcePlan);
    if (typeof checkpoint !== 'function' || typeof implementationRevision !== 'string' || !implementationRevision.trim())
      fail('durable_checkpoint_required');
    used = true;
    const startedAt = now();
    const receipt = { authorizationRef: authority.authorizationRef, implementationRevision, snapshotSha256,
      sourcePlanSha256: boundSourcePlan ? authority.sourcePlanSha256 : null,
      startedAt: new Date(startedAt).toISOString(), updatedAt: null, collectionCompletedAt: null,
      completedAt: null, failedAt: null, failureReason: null, status: 'running', stage: 'initializing',
      requestCount: 0, pageCount: 0, retries: 0, redirects: 0, paidProviderUsd: 0,
      candidates: [], requests: [], exhausted: false };
    const evidenceByCandidate = {};
    let currentItem = null;
    const persist = async stage => {
      receipt.stage = stage;
      receipt.updatedAt = new Date(now()).toISOString();
      await checkpoint({ receipt, evidenceByCandidate });
    };
    try {
      // This must succeed before any network request is permitted.
      await persist('collection_start');
      const baseline = replayCommercialQualification({ previewAuthority: previewAuthorityFor(authority), snapshot,
        snapshotSha256, evidenceByCandidate, now: now() });
      for (const candidate of snapshot.candidates) {
      const item = { candidateId: candidate.id, requestCount: 0, pageCount: 0, failures: [], unresolved: [], urls: [] };
      currentItem = item;
      item.status = 'processing'; item.evidenceRefs = [];
      receipt.candidates.push(item);
      evidenceByCandidate[candidate.id] = [];
      await persist('candidate_start');
      if (authority.eligibleCandidateIds && !authority.eligibleCandidateIds.includes(candidate.id)) {
        item.status = 'skipped'; item.unresolved.push('focused_source_not_eligible');
        await persist('candidate_skipped'); continue;
      }
      if (now() >= Date.parse(authority.expiresAt)) {
        item.failures.push('authority_expired'); item.status = 'skipped'; receipt.exhausted = true;
        await persist('candidate_skipped'); continue;
      }
      const officialHost = resolveEnrichmentDomain({ website_url: candidate.website_url, domain: candidate.domain });
      const missing = baseline.assessments.find(row => row.candidateId === candidate.id).missingEvidence;
      const relationships = boundSourcePlan?.candidates.find(x => x.candidateId === candidate.id)?.relationships;
      const admittedSources = relationships ? sourceProvenance.plannedSources(candidate, relationships, missing) : [];
      item.sourceRelationships = admittedSources.map(source => ({ sourceUrl: source.sourceUrl,
        sourceType: source.sourceType, organizationId: source.organizationId,
        applicablePremises: source.applicablePremises, pathPrefix: source.pathPrefix,
        supportingEvidenceRef: source.supportingEvidenceRef, verificationStatus: source.verificationStatus }));
      if (boundSourcePlan && !admittedSources.length) {
        item.failures.push('official_source_relationship_unverified'); item.status = 'skipped';
        await persist('candidate_skipped'); continue;
      }
      if (!boundSourcePlan && (!officialHost || SHARED_HOSTS.has(officialHost))) {
        item.failures.push('official_website_unverifiable'); item.status = 'skipped';
        await persist('candidate_skipped'); continue;
      }
      const sourceFor = url => admittedSources.filter(source => sourceProvenance.withinSource(url, source))
        .sort((a, b) => b.pathPrefix?.length - a.pathPrefix?.length)[0];
      const homepage = `https://${officialHost}/`;
      const plan = targeted.planResearch(candidate, missing);
      item.researchPurposes = plan.purposes;
      const queue = boundSourcePlan ? admittedSources.map(source => source.sourceUrl) : [homepage];
      const fallback = boundSourcePlan ? [] : plan.fallbackPaths.map(path => `https://${officialHost}${path}`);
      const visited = new Set();
      const requested = new Set();
      while ((queue.length || fallback.length) && item.requestCount < LIMITS.perCandidateRequests && item.pageCount < LIMITS.perCandidatePages
        && receipt.requestCount < authority.maxTotalRequests && now() < Date.parse(authority.expiresAt)) {
        let url = queue.length ? queue.shift() : fallback.shift();
        if (visited.has(url)) continue;
        visited.add(url);
        const admittedSource = boundSourcePlan ? sourceFor(url) : null;
        if (boundSourcePlan && !admittedSource) {
          item.failures.push(`source_relationship_unverified:${url}`); await persist('source_failure'); continue;
        }
        let redirectCount = 0, retryCount = 0;
        while (true) {
          if (item.requestCount >= LIMITS.perCandidateRequests || receipt.requestCount >= authority.maxTotalRequests) break;
          let target, ip;
          try {
            target = validatedUrl(url, admittedSource ? sourceProvenance.sourceBoundary(admittedSource).host : officialHost);
            if (admittedSource && !sourceProvenance.withinSource(target.toString(), admittedSource))
              fail('source_boundary_rejected');
            ip = await resolvePublicHost(target.hostname, resolver);
          }
          catch (error) { item.failures.push(`${error.code || error.message}:${url}`); await persist('source_failure'); break; }
          if (requested.has(target.toString())) break;
          requested.add(target.toString());
          item.requestCount++; receipt.requestCount++;
          const attempt = { candidateId: candidate.id, url: target.toString(), startedAt: new Date(now()).toISOString(),
            status: 'initiated', responseStatus: null, failure: null };
          receipt.requests.push(attempt);
          // A crash after this checkpoint leaves the attempt consumed.
          await persist('request_initiated');
          let response;
          try { response = await transport(target, ip, { timeoutMs: LIMITS.timeoutMs, responseBytes: LIMITS.responseBytes }); }
          catch (error) {
            attempt.status = 'failed'; attempt.completedAt = new Date(now()).toISOString();
            attempt.failure = String(error.message || error);
            item.failures.push(`${attempt.failure}:${url}`); await persist('request_failed'); break;
          }
          const status = Number(response.status);
          attempt.status = 'responded'; attempt.completedAt = new Date(now()).toISOString();
          attempt.responseStatus = status;
          await persist('request_responded');
          if ([301, 302, 303, 307, 308].includes(status)) {
            const location = response.headers?.location;
            if (!location || redirectCount >= LIMITS.redirects) {
              item.failures.push(`redirect_limit:${url}`); await persist('source_failure'); break;
            }
            try {
              url = validatedUrl(new URL(location, target).toString(),
                admittedSource ? sourceProvenance.sourceBoundary(admittedSource).host : officialHost).toString();
              if (admittedSource && !sourceProvenance.withinSource(url, admittedSource))
                fail('source_boundary_rejected');
            }
            catch (error) { item.failures.push(`redirect_rejected:${url}`); await persist('source_failure'); break; }
            redirectCount++; receipt.redirects++;
            await persist('redirect_accepted');
            continue;
          }
          if ((status === 429 || status >= 500) && retryCount < 1) {
            retryCount++; receipt.retries++; await persist('retry_scheduled'); continue;
          }
          if (status === 200 && (/^application\/pdf\b/i.test(String(response.headers?.['content-type'] || ''))
            || String(response.body || '').startsWith('%PDF-'))) {
            item.failures.push(`unsupported_pdf_document:${url}`); await persist('source_failure'); break;
          }
          if (status !== 200 || !/^(?:text\/html|text\/plain)/i.test(String(response.headers?.['content-type'] || ''))
            || response.headers?.['content-encoding'] && response.headers['content-encoding'] !== 'identity'
            || Buffer.byteLength(String(response.body || ''), 'utf8') > LIMITS.responseBytes) {
            item.failures.push(`unusable_response_${status}:${url}`); await persist('source_failure'); break;
          }
          item.pageCount++; receipt.pageCount++; item.urls.push(url);
          await persist('page_retrieved');
          const page = { url, body: String(response.body), retrievedAt: new Date(now()).toISOString() };
          let extracted;
          try { extracted = await effectiveExtractor(candidate, page); }
          catch (error) {
            item.failures.push(`evidence_extraction_failed:${String(error.message || error)}:${url}`);
            await persist('evidence_extraction_failed'); throw error;
          }
          if (!extracted || !Array.isArray(extracted.findings) || !Array.isArray(extracted.unresolved))
            fail('malformed_extraction_result');
          if (admittedSource) for (const fact of extracted.findings) {
            if (['procurement_portal', 'vendor_registration', 'contract_repository'].includes(admittedSource.sourceType))
              fact.source = 'public_procurement';
            fact.sourceRelationshipRef = admittedSource.supportingEvidenceRef;
            fact.sourceOrganizationIdentity = admittedSource.organizationIdentity;
          }
          const newFindings = targeted.dedupeFindings(evidenceByCandidate[candidate.id], extracted.findings);
          for (const fact of newFindings) {
            try { validateGeneratedFinding(fact, candidate, authority.permittedSources, page); }
            catch (error) { item.failures.push(`${error.message}:${url}`); await persist('evidence_rejected'); throw error; }
          }
          if (newFindings.length) {
            // Use the accepted engine itself as the final contract check before
            // admitting generated facts to the durable evidence set.
            const stagedEvidence = { ...evidenceByCandidate,
              [candidate.id]: [...evidenceByCandidate[candidate.id], ...newFindings] };
            try {
              replayCommercialQualification({ previewAuthority: previewAuthorityFor(authority), snapshot,
                snapshotSha256, evidenceByCandidate: stagedEvidence, now: now() });
            } catch (error) { item.failures.push(`${error.message}:${url}`); await persist('evidence_rejected'); throw error; }
          }
          item.unresolved.push(...extracted.unresolved);
          evidenceByCandidate[candidate.id].push(...newFindings);
          item.evidenceRefs.push(...newFindings.map(fact => ({ kind: fact.kind, ref: fact.ref,
            observedAt: fact.observedAt })));
          await persist('evidence_extracted');
          const currentAssessment = replayCommercialQualification({ previewAuthority: previewAuthorityFor(authority),
            snapshot, snapshotSha256, evidenceByCandidate, now: now() }).assessments.find(row => row.candidateId === candidate.id);
          const discovered = targeted.discoverPlannedLinks(page.body, url,
            admittedSource ? sourceProvenance.sourceBoundary(admittedSource).host : officialHost,
            currentAssessment.missingEvidence).filter(link => (!admittedSource
              || sourceProvenance.withinSource(link, admittedSource))
              && !visited.has(link) && !requested.has(link) && !queue.includes(link));
          queue.unshift(...discovered);
          break;
        }
      }
      if (receipt.requestCount >= authority.maxTotalRequests) receipt.exhausted = true;
      if (!evidenceByCandidate[candidate.id].length) item.unresolved.push('no_verified_commercial_web_evidence');
      item.status = 'completed';
      await persist('candidate_complete');
      currentItem = null;
      }
    receipt.collectionCompletedAt = new Date(now()).toISOString();
    await persist('collection_complete');
    await persist('qualification_preview');
    const completedAt = now();
    if (completedAt >= Date.parse(authority.expiresAt)) fail('authority_expired_during_pass');
    const preview = await previewEvaluator({ previewAuthority: previewAuthorityFor(authority), snapshot,
      snapshotSha256, evidenceByCandidate, now: completedAt });
    for (const item of receipt.candidates) {
      const assessment = preview.assessments.find(x => x.candidateId === item.candidateId);
      item.unresolved = [...new Set([...item.unresolved, ...assessment.missingEvidence])];
    }
    receipt.completedAt = new Date(now()).toISOString();
    receipt.status = 'completed';
    await persist('completed');
    return { receipt, evidenceByCandidate, preview };
    } catch (error) {
      receipt.status = 'failed'; receipt.failedAt = new Date(now()).toISOString();
      receipt.failureReason = String(error.message || error);
      if (currentItem?.status === 'processing') {
        currentItem.status = 'failed';
        if (!currentItem.failures.some(failure => failure.includes(receipt.failureReason)))
          currentItem.failures.push(receipt.failureReason);
      }
      try { await persist(receipt.stage === 'qualification_preview' ? 'qualification_failed' : 'collection_failed'); }
      catch { /* Preserve the last durable checkpoint and original error. */ }
      throw error;
    }
  }
  return { run };
}

module.exports = { SNAPSHOT_SHA, LIMITS, FOCUSED_SOURCE_IDS, assertAuthority, publicIpv4, validatedUrl, pinnedLookup,
  pinnedProxyOptions, resolvePublicHost, httpsTransport, extractFindings,
  validateGeneratedFinding, previewAuthorityFor, replayCommercialQualification, createCommercialEvidenceCollector };
