'use strict';

// Offline read-back only. Max supplies the exact authorized source snapshot
// for each selected output. No provider, journal append or artifact writer.
const { canonical, normalizeTimestamps, sortRefs } = require('./atlasCanonicalContracts');
const { validateDelegation } = require('./atlasPhase1Boundary');
const { digestSnapshot, OPERATIONS } = require('./atlasMeasurementAdapter');
const measurement = require('./atlasMeasurement');

function requireRecord(ok) {
  if (!ok) throw Error('atlas_measurement_review_unavailable');
}
function same(a, b) {
  return canonical(normalizeTimestamps(a)) === canonical(normalizeTimestamps(b));
}
function identity({ tenantId, missionId, physicalId, logicalId, artifactType, version, digest }) {
  return { tenantId, missionId, physicalId, logicalId, artifactType, version, digest };
}
function label(value) {
  return typeof value === 'string' && /^[a-zA-Z0-9_-]{1,80}$/.test(value) ? value : 'restricted';
}
function limitations(items = []) {
  return items.map(item => ['partial_coverage', 'sampled', 'multi_touch', 'consent_gaps',
    'attribution_window', 'source_unavailable', 'conflicting_sources'].includes(item)
    ? item.replaceAll('_', ' ') : 'Additional limitation recorded');
}
function publicUrl(url, allowed) {
  if (typeof url !== 'string' || !Array.isArray(allowed) || !allowed.includes(url)) return null;
  const parsed = new URL(url);
  return ['https:', 'http:'].includes(parsed.protocol) && !parsed.username && !parsed.password
    && !parsed.hash && !parsed.search && !decodeURIComponent(url).includes('@') ? url : null;
}

// Source labels are opaque server references. Raw evidence locations, free
// text, query strings and recursive input graphs never reach the panel.
function validateSource(row, grant, objectiveRef) {
  const { delegation, snapshot } = grant;
  validateDelegation(delegation, { tenantId: row.ref.tenantId, missionId: row.ref.missionId, principalId: 'max' });
  const operation = OPERATIONS[delegation.operation];
  requireRecord(operation?.type === row.ref.artifactType && operation.specialist === row.content.responsibleActor
    && delegation.capability === 'atlas.offline_measurement' && delegation.authority === 'observe'
    && delegation.specialist === operation.specialist && delegation.expectedOutputType === operation.type
    && delegation.id === snapshot.delegationId && same(identity(delegation.objectiveRef), identity(objectiveRef))
    && same(sortRefs(delegation.inputRefs), row.content.dependencies)
    && delegation.constraints.includes('source:' + snapshot.authorizedSourceRef)
    && delegation.constraints.includes('snapshot:' + digestSnapshot(snapshot))
    && row.ref.physicalId === 'atlas_measurement_' + delegation.idempotencyKey.slice(7)
    && row.ref.logicalId === delegation.artifactTarget.logicalId
    && row.ref.version === delegation.artifactTarget.version
    && (row.ref.version === 1 || same(identity(row.ref.parent), identity(delegation.artifactTarget.parentRef))));
  if (operation.specialist === 'rex')
    requireRecord(delegation.operation === 'measure_' + snapshot.kind + '_outcomes');
}

function provenance(row, grant, replay) {
  const { snapshot, sourceId } = grant;
  const { payload: p, evidence } = row.content;
  requireRecord(same(identity(grant.ref), identity(row.ref)) && sourceId && label(sourceId) !== 'restricted'
    && snapshot.tenantId === row.ref.tenantId && snapshot.missionId === row.ref.missionId
    && digestSnapshot(snapshot) === p.suppliedSnapshotDigest);
  const result = replay(snapshot);
  requireRecord(result.artifactType === row.ref.artifactType
    && same({ ...result.payload, suppliedSnapshotDigest: p.suppliedSnapshotDigest }, p)
    && evidence.length === snapshot.evidenceRefs.length);
  const catalog = new Map(evidence.map(e => [e.evidenceId, e]));
  requireRecord(catalog.size === evidence.length);
  function evidenceId(e) {
    requireRecord(catalog.has(e.evidenceId) && same(catalog.get(e.evidenceId), e)
      && e.sourceUrlOrAuthorizedRef === snapshot.authorizedSourceRef
      && Date.parse(e.observedAt) <= Date.parse(e.recordedAt)
      && Date.parse(e.recordedAt) <= Date.parse(p.recordedAt)
      && label(e.evidenceId) !== 'restricted');
    return e.evidenceId;
  }
  requireRecord(new Set(snapshot.evidenceRefs.map(evidenceId)).size === catalog.size);
  const base = { ref: identity(row.ref), specialist: row.content.responsibleActor,
    createdAt: row.content.createdAt, sourceId, observedAt: p.observedAt, recordedAt: p.recordedAt,
    snapshotDigest: p.suppliedSnapshotDigest, limitations: limitations(p.limitations),
    support: evidence.map(e => ({ evidenceId: evidenceId(e), observedAt: e.observedAt,
      recordedAt: e.recordedAt, classification: e.classification, checkProvenance: e.checkProvenance })) };
  return { base, evidenceId };
}

async function dependency(row, ref, type, read) {
  requireRecord(ref.artifactType === type && row.content.dependencies.some(d => same(identity(d), identity(ref))));
  const saved = await read(ref.physicalId);
  requireRecord(same(identity(saved.ref), identity(ref)));
  return saved.content.payload;
}

async function verification(row, grant, read) {
  const p = row.content.payload;
  const organic = row.ref.artifactType === 'atlas.organic_page_verification';
  const { base, evidenceId } = provenance(row, grant, organic ? measurement.verifyOrganic : measurement.verifyLink);
  const subject = organic ? p.articleRef : p.qualificationRef;
  const claimRef = organic ? p.publicationClaimRef : p.placementClaimRef;
  const target = await dependency(row, subject, organic ? 'paige.article_draft' : 'atlas.publication_qualification', read);
  const claim = await dependency(row, claimRef, 'max.external_result_claim', read);
  requireRecord(claim.kind === (organic ? 'organic_publication' : 'earned_placement')
    && same(identity(claim.subjectRef), identity(subject))
    && claim.claimedUrl === (organic ? p.requestedUrl : p.claimedSourceUrl)
    && Date.parse(claim.reportedAt) <= Date.parse(p.observedAt));
  if (!organic) requireRecord(target.targetUrl === p.intendedTargetUrl);
  if (organic && p.indexing.verdict === 'confirmed') requireRecord(grant.indexingAuthorized === true);
  const checks = {};
  for (const key of organic ? ['accessibility','crawlability','indexability','indexing','canonicalCheck']
    : ['sourceCheck','linkPresence','targetCheck']) {
    const check = p[key];
    const supported = check.evidenceRefs.length && check.evidenceRefs.every(e =>
      e.classification === 'observed' && e.checkProvenance === 'independently_checked');
    checks[key] = { verdict: supported ? check.verdict : 'unknown', checkProvenance: check.checkProvenance,
      checkedAt: check.checkedAt, evidenceIds: check.evidenceRefs.map(evidenceId) };
  }
  const url = value => publicUrl(value, grant.publicUrls);
  const placed = checks.linkPresence?.verdict === 'confirmed';
  const observed = base.support.some(e => e.classification === 'observed');
  return { ...base, kind: organic ? 'organic' : 'earned_link', reportedClaimRef: identity(claimRef),
    subjectRef: identity(subject), checks, contradictions: p.contradictions,
    requestedUrl: url(claim.claimedUrl), resolvedUrl: observed ? url(organic ? p.resolvedUrl : p.observedSourceUrl) : null,
    canonical: organic && observed ? url(p.declaredCanonical) : null,
    publication: organic ? null : url(target.publicationUrl),
    intendedTarget: organic ? null : url(p.intendedTargetUrl),
    targetUrl: placed ? url(p.actualTargetUrl) : null,
    relAttributes: placed ? p.relAttributes.filter(rel => ['nofollow','sponsored','ugc','noopener','noreferrer'].includes(rel)) : [] };
}

function series(row, grant, summary, verified) {
  const p = row.content.payload;
  const rex = row.ref.artifactType === 'rex.outcome_observation';
  const { base, evidenceId } = provenance(row, grant, rex ? measurement.outcome : measurement.visibility);
  const subject = rex ? p.subjectRef : p.pageRef;
  const source = verified.get(subject.physicalId);
  requireRecord(source && same(identity(source.ref), identity(subject))
    && row.content.dependencies.some(d => same(identity(d), identity(subject)))
    && Date.parse(p.period.end) <= Date.parse(p.observedAt));
  const organic = source.ref.artifactType === 'atlas.organic_page_verification';
  const page = source.content.payload;
  requireRecord(organic === (!rex || p.kind === 'organic'));
  if (rex && !organic) requireRecord(page.linkPresence.verdict === 'confirmed'
    && page.targetCheck.verdict === 'confirmed' && page.sourceCheck.verdict !== 'contradicted'
    && [...page.linkPresence.evidenceRefs, ...page.targetCheck.evidenceRefs].every(e =>
      e.classification === 'observed' && e.checkProvenance === 'independently_checked'));
  if (rex) requireRecord(p.canonicalPageOrTarget === (organic ? page.intendedCanonical : page.intendedTargetUrl));
  const period = { start: p.period.start, end: p.period.end,
    timezone: /^[A-Za-z_]+(?:\/[A-Za-z_]+){0,2}$/.test(p.period.timezone) ? p.period.timezone : 'restricted' };
  function metric(m, narrow) {
    const evidenceIds = m.sourceRefs.map(evidenceId);
    const unit = label(m.unit);
    if (!m.state.startsWith('measured')) return { state: m.state, unit, evidenceIds };
    requireRecord((!rex || p.completeness !== 'unavailable') && same(m.period, p.period) && m.sourceRefs.every(e => e.classification === 'observed')
      && (!narrow || (narrow.state === m.state && narrow.value === m.value)));
    return { state: m.state, value: m.value, unit, period, evidenceIds };
  }
  const common = { ...base, period, subjectRef: identity(subject) };
  if (!rex) return { ...common, queryOrCluster: 'Recorded scope',
    ...Object.fromEntries(['position','impressions','clicks','ctr'].map(key => [key, metric(p[key], summary[key])])) };
  function attributed(item, key) {
    const value = metric(item[key]);
    const method = item.attributionMethod;
    const supported = ['direct','first_touch','last_touch','last_click','first_click','multi_touch'].includes(method)
      && method === p.attributionMethod && Array.isArray(grant.attributionMethods) && grant.attributionMethods.includes(method);
    if (value.state.startsWith('measured')) {
      if (key === 'count') requireRecord(item.definitionId === item.count.definitionId);
      requireRecord(supported && p.completeness !== 'unavailable');
      if (key === 'value') requireRecord(item.confirmationRef?.classification === 'observed');
    }
    return { [key]: value, attributionMethod: supported ? method : 'unknown',
      limitations: limitations(item.limitations),
      ...(key === 'count' ? { definitionId: label(item.definitionId) } :
        { kind: label(item.kind), confirmationId: item.confirmationRef && evidenceId(item.confirmationRef) }) };
  }
  return { ...common, kind: p.kind, completeness: p.completeness,
    sessions: metric(p.sessions, summary.sessions), qualifiedActivity: metric(p.qualifiedActivity, summary.qualifiedActivity),
    conversions: p.conversions.map(c => attributed(c, 'count')),
    commercialOutcomes: p.commercialOutcomes.map(c => attributed(c, 'value')) };
}

function dateSeries(items, rows, group) {
  const date = value => value.period?.end || value.observedAt;
  const previous = new Map();
  const counts = new Map();
  const keyFor = item => item.subjectRef.physicalId;
  const datedKey = item => canonical([keyFor(item), date(item)]);
  for (const item of items) counts.set(datedKey(item), (counts.get(datedKey(item)) || 0) + 1);
  items.sort((a, b) => date(b).localeCompare(date(a)));
  for (const item of items) {
    const key = keyFor(item);
    const newer = previous.get(key);
    item.history = counts.get(datedKey(item)) > 1 ? 'Same date · review separately'
      : newer ? 'Historical' : 'Latest selected';
    previous.set(key, item);
    if (!newer || group === 'verifications') continue;
    const a = rows.get(newer.ref.physicalId).content.payload;
    const b = rows.get(item.ref.physicalId).content.payload;
    const metric = group === 'visibility' ? 'clicks' : 'sessions';
    const compatible = measurement.comparable(a, b, group === 'visibility' ? 'visibility' : 'outcome');
    newer.comparison = 'No comparable measurement';
    if (counts.get(datedKey(newer)) === 1 && counts.get(datedKey(item)) === 1
        && newer.sourceId === item.sourceId && compatible.directlyComparable && Date.parse(b.period.end) <= Date.parse(a.period.start)
        && [a, b].every(p => p[metric].state.startsWith('measured'))) {
      newer.comparison = { metric, delta: a[metric].value - b[metric].value, prior: item.ref };
    }
  }
}

async function projectMeasurements({ groups, exact, inspect, read, resolveMeasurement, actorId, objectiveRef }) {
  const verified = new Map();
  const rows = new Map();
  for (const group of ['verifications', 'visibility', 'outcomes']) {
    const items = [];
    for (const item of groups[group]) {
      const row = await exact(item.ref.physicalId);
      const summary = await inspect(item.ref.physicalId);
      requireRecord(same(identity(row.ref), summary.ref) && !rows.has(row.ref.physicalId));
      rows.set(row.ref.physicalId, row);
      const grant = structuredClone(await resolveMeasurement({ actorId, ref: identity(row.ref) }));
      requireRecord(grant && grant.actorId === actorId);
      validateSource(row, grant, objectiveRef);
      if (group === 'verifications') {
        items.push(await verification(row, grant, read));
        verified.set(row.ref.physicalId, row);
      } else items.push(series(row, grant, summary, verified));
    }
    dateSeries(items, rows, group);
    groups[group] = items;
  }
}

module.exports = { projectMeasurements };
