'use strict';

const { test, before, after } = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const guard = require('./helpers/denyExternalProviders.cjs');
const { startDisposablePostgres } = require('./helpers/disposablePostgres');
const { createTrackedPostgresPool, closePostgresPool, closePostgresFixture } = require('./helpers/closePostgresPool');
const { credentialTag } = require('../utils/sessionLifecycle');
const { createStore } = require('../services/atlasArtifactStore');
const { createAtlasReadOnlyPilot } = require('../services/atlasReadOnlyPilot');

const at = '2026-12-11T00:00:00.000Z';
const scope = { tenantId: '10', missionId: 'pilot' };
const evidence = { ...scope, evidenceId: 'e', claimId: 'c', sourceType: 'fixture',
  sourceUrlOrAuthorizedRef: 'private@example.test', observedAt: at, recordedAt: at,
  classification: 'observed', checkProvenance: 'independently_checked', limitations: [] };
const period = { start: '2026-12-01T00:00:00.000Z', end: at, timezone: 'UTC', sourceWindowDefinition: 'days' };
const command = (physicalId, action = 'artifact.read', missionId = 'pilot') => ({ action, missionId, physicalId });
const denied = { code: 'atlas_pilot_unavailable' };
let pg, admin, reader, pilot, store, first, second, review, pack, audit;

async function seed(id, type, actor, payload, dependencies = [], extra = {}, context = scope) {
  return (await store.write(context, { physicalId: id, logicalId: id, version: 1, artifactType: type,
    responsibleActor: actor, createdAt: at, payload, dependencies, ...extra })).ref;
}

async function publication() {
  const objective = await seed('goal', 'max.objective', 'max', { objective: 'Grow' });
  const qualification = await seed('opportunity', 'atlas.organic_qualification', 'atlas', {
    objectiveRef: objective, ownedSiteId: 'site', proposedDestination: '/a', topic: 'Guide',
    audience: 'Customers', primaryKeyword: 'guide', supportingKeywords: [], intent: 'informational',
    overlap: 'none', competitiveGap: 'missing guide', readerValue: 'Useful', commercialRationale: 'Relevant',
    decision: 'qualified', reasonCodes: ['audience_fit'], priority: 'normal', evidenceReliability: 'sourced',
    unknowns: [] }, [objective], { evidence: [evidence] });
  const covered = { items: [], coverage: { status: 'complete', reason: 'fixture', evidenceRefs: [evidence] } };
  const brief = await seed('brief', 'atlas.content_brief', 'atlas', {
    objectiveRef: objective, qualificationRef: qualification, audience: 'Customers', topic: 'Guide',
    primaryKeyword: 'guide', supportingKeywords: covered, intent: 'informational', competitiveGaps: covered,
    existingContentOverlap: 'none', editorialAngle: 'Guide', readerValue: 'Useful', internalLinks: covered,
    commercialRationale: 'Relevant', proposedTitle: 'Article', proposedMetadata: { description: 'Guide' },
    intendedSiteId: 'site', intendedPath: '/a', technicalConstraints: [], qualificationRationale: 'Fit',
    uncertainties: [], limitations: [] }, [objective, qualification]);
  const metadata = { title: 'Article', description: 'Guide', canonicalUrl: 'https://example.test/a' };
  const page = { siteId: 'site', publicationPath: '/a', canonicalUrl: metadata.canonicalUrl, title: 'Article', metadata };
  const article = await seed('draft', 'paige.article_draft', 'paige', { ...page, briefRef: brief,
    objectiveRef: objective, body: 'private@example.test', headings: [], sourceRefs: [], internalLinks: [],
    unresolvedClaims: [], editorialLimitations: [], completion: 'complete' }, [brief, objective]);
  review = await seed('review', 'atlas.seo_review', 'atlas', { draftRef: article, briefRef: brief,
    assessment: 'clear', evaluatedDimensions: [], findings: [], limitations: [] }, [article, brief]);
  const dispositions = await seed('dispositions', 'paige.finding_dispositions', 'paige',
    { reviewRef: review, items: [] }, [review]);
  const bindings = [objective, article, review, dispositions].map((ref, i) =>
    ({ ...ref, role: ['objective', 'article', 'atlas_review', 'paige_dispositions'][i] }));
  pack = await seed('package', 'atlas.publication_package', 'max', { ...page,
    packageType: 'atlas.publication_package', objective: 'Grow', bindings, internalLinkPlan: [],
    blockingFindingIds: [], validationEvidenceRefs: [], presentedAt: at }, bindings);
  await seed('approval', 'max.approval_decision', 'max', { kind: 'publication', packageRef: pack,
    expectedPackageDigest: pack.digest, decision: 'approved_for_internal_handoff', approverId: '42',
    decidedAt: at }, [{ ...pack, role: 'package' }]);
  return objective;
}

before(async () => {
  pg = await startDisposablePostgres('atlas-pilot-');
  admin = createTrackedPostgresPool({ connectionString: pg.connectionString });
  for (const file of ['2026-08-19-acquisition-mission-orchestration.sql',
    '2026-12-11-atlas-artifact-versions.sql', '2026-12-12-atlas-review-applicability-upgrade.sql'])
    await admin.query(fs.readFileSync(path.join(__dirname, '..', 'migrations', file), 'utf8'));
  await admin.query(`CREATE TABLE users(id int PRIMARY KEY, role text, client_id int, password_hash text,
      active boolean, email_verified boolean, password_change_required boolean);
    CREATE TABLE "session"(sid text PRIMARY KEY, sess json, expire timestamptz);
    CREATE ROLE pilot_reader LOGIN;
    GRANT SELECT ON users, "session", acquisition_missions, atlas_artifact_versions TO pilot_reader;
    INSERT INTO acquisition_missions(id,tenant_id,stage,status,objective,priority,payload)
    SELECT id, tenant, 'plan','active','Grow','normal','{"runtimeOwner":"amo"}'
      FROM (VALUES ('pilot','10'),('sibling','10'),('foreign','11'),('retired','10')) m(id,tenant)`);
  for (const [id, role, client_id] of [[42,'manager',null],[43,'client',10],[44,'admin',null],[45,'viewer',null]]) {
    await admin.query("INSERT INTO users VALUES ($1,$2,$3,'hash',true,true,false)", [id,role,client_id]);
    await admin.query(`INSERT INTO "session" VALUES ($1,$2,now()+interval '1 hour')`,
      [role, { authenticated: true, user: { id, role, client_id }, credentialTag: credentialTag(id, 'hash'),
        active_client_id: role === 'client' ? 11 : 10 }]);
  }
  store = createStore(admin, (ctx, op) => ({ ...ctx, objective: 'Grow', runtimeOwner: 'amo',
    principalId: '42', approvedBy: '42', authorized: true, permissions: [op] }));
  first = await seed('v1', 'atlas.evidence', 'atlas', { claim: 'private@example.test' });
  second = await seed('v2', 'atlas.evidence', 'atlas', { claim: 'updated' }, [],
    { logicalId: 'v1', parentPhysicalId: 'v1', version: 2, evidence: [evidence] });
  await seed('other', 'atlas.evidence', 'atlas', { claim: 'other' }, [], {}, { tenantId: '11', missionId: 'foreign' });
  const objective = await publication();
  const source = [evidence];
  const qualification = await seed('publication', 'atlas.publication_qualification', 'atlas', {
    objectiveRef: objective, publicationUrl: 'https://example.test', sectionUrl: 'https://example.test/news',
    publicationAudience: 'Readers', topicalFit: 'related', audienceFit: 'relevant', proposedContribution: 'Guide',
    targetUrl: 'https://example.test/a', destinationRationale: 'useful', commercialRationale: 'fit',
    editorialControlEvidence: source, editorialPolicies: [], paymentTerms: 'unpaid_observed', spamChecks: [],
    conflictAssessment: 'clear', decision: 'qualified', priority: 'normal', reasonCodes: ['fit'],
    evidenceReliability: 'sourced', unknowns: [], limitations: [] }, [objective]);
  await seed('contact', 'scout.verified_contact', 'scout', { kind: 'named_person', qualificationRef: qualification,
    name: 'Hidden Editor', role: 'Editor', affiliation: 'Confidential', professionalRouteRef: 'private@example.test',
    identityEvidence: source, roleEvidence: source, affiliationEvidence: source, routeEvidence: source,
    verification: 'verified', verifiedAt: at, investigationCoverage: { status: 'complete', reason: 'fixture',
      evidenceRefs: source }, limitations: ['Hidden Editor'] }, [qualification]);
  const absent = { state: 'unavailable', reason: 'private@example.test', unit: 'count', sourceRefs: [] };
  await seed('metrics', 'atlas.search_visibility_observation', 'atlas', { pageRef: first,
    queryOrCluster: 'private@example.test', source: 'fixture', period, position: absent,
    clicks: { state: 'measured_zero', value: 0, period, unit: 'count', definitionId: 'clicks', sourceRefs: source },
    impressions: absent, ctr: absent, comparabilityKey: 'one', limitations: [] }, [first]);
  await seed('current-audit', 'max.mission_audit_event', 'max', { ...scope, id: 'current', runtimeOwner: 'amo',
    actor: 'max', kind: 'handoff_recorded', at, relatedRefs: [], evidenceRefs: [],
    resultOrDecision: 'private@example.test', reason: 'Hidden Editor' });
  const retired = { ...scope, missionId: 'retired' };
  audit = await seed('audit', 'max.mission_audit_event', 'max', { ...retired, id: 'event', runtimeOwner: 'amo',
    actor: 'max', kind: 'evaluation_recorded', at, relatedRefs: [], evidenceRefs: [],
    resultOrDecision: 'private@example.test', reason: 'Hidden Editor' }, [], {}, retired);
  await admin.query("DELETE FROM acquisition_missions WHERE id='retired'");
  reader = createTrackedPostgresPool({ connectionString: pg.connectionString.replace('postgres@', 'pilot_reader@') });
  pilot = createAtlasReadOnlyPilot(reader);
});

after(async () => {
  if (reader) await closePostgresPool(reader);
  if (admin) await closePostgresFixture(admin, pg);
  assert.equal(guard.attempts(), 0);
});

test('exact historical versions preserve the stored identities and canonical digests', async () => {
  for (const ref of [second, first]) {
    const result = await pilot.read('manager', command(ref.physicalId));
    const { inputRefs, parent, ...expected } = ref;
    assert.deepEqual(result.ref, expected);
    assert.equal(result.evidence, ref.version === 1 ? 'unavailable' : 'recorded');
    assert.doesNotMatch(JSON.stringify(result), /private|example.test/);
    result.ref.digest = 'mutated';
    assert.equal((await pilot.read('manager', command(ref.physicalId))).ref.digest, ref.digest);
  }
});

test('trusted read returns qualification and review summaries without draft content', async () => {
  assert.equal((await pilot.read('manager', command('opportunity'))).decision, 'qualified');
  const row = await pilot.read('admin', command('review'));
  assert.equal(row.ref.digest, review.digest);
  assert.equal(row.assessment, 'clear');
  assert.equal(row.draftRef.physicalId, 'draft');
  assert.doesNotMatch(JSON.stringify(row), /private|inputRefs|body/);
  await assert.rejects(pilot.read('manager', command('draft')), denied);
});

test('client inspection is tenant locked and approval does not establish execution', async () => {
  const inspected = await pilot.read('client', command('package', 'package.inspect'));
  assert.equal(inspected.applicable, true);
  assert.equal(inspected.packageRef.digest, pack.digest);
  assert.equal(inspected.execution, 'unverified');
  assert.equal('inputRefs' in inspected.packageRef, false);
  await assert.rejects(pilot.read('client', command('package')), denied);
  const approval = await pilot.read('manager', command('approval'));
  assert.equal(approval.decision, 'approved_for_internal_handoff');
  assert.equal(approval.packageRef.digest, pack.digest);
  assert.equal(approval.execution, 'unverified');
  assert.equal('approverId' in approval, false);
});

test('unavailable measurements have no value and measured zero remains zero', async () => {
  const row = await pilot.read('manager', command('metrics'));
  assert.deepEqual(row.impressions, { state: 'unavailable' });
  assert.equal(row.clicks.state, 'measured_zero');
  assert.equal(row.clicks.value, 0);
  assert.doesNotMatch(JSON.stringify(row), /private|sourceRefs/);
});

test('no Stage B role receives protected contact detail', async () => {
  for (const sid of ['admin', 'manager']) {
    const row = await pilot.read(sid, command('contact'));
    assert.equal(row.detailRestricted, true);
    assert.equal(row.verification, 'verified');
    assert.doesNotMatch(JSON.stringify(row), /Hidden|Editor|Confidential|private|example.test|routeEvidence/);
  }
  await assert.rejects(pilot.read('client', command('contact')), denied);
});

test('audit summaries require explicit retained access and survive mission deletion', async () => {
  await assert.rejects(pilot.read('manager', command('current-audit')), denied);
  await assert.rejects(pilot.read('manager', command('current-audit', 'audit.read')), denied);
  const request = command('audit', 'audit.read', 'retired');
  const row = await pilot.read('admin', request);
  assert.equal(row.kind, 'evaluation_recorded');
  assert.equal(row.ref.digest, audit.digest);
  assert.doesNotMatch(JSON.stringify(row), /private|Hidden|reason|relatedRefs/);
  await assert.rejects(pilot.read('manager', request), denied);
  await assert.rejects(pilot.read('admin', command('audit', 'artifact.read', 'retired')), denied);
  await assert.rejects(pilot.read('admin', command('audit', 'audit.read')), denied);
  await assert.rejects(pilot.read('admin', command('contact', 'audit.read')), denied);
});

test('missing, sibling, foreign and unauthorized reads fail identically', async () => {
  for (const req of [command('absent'), command('other'), command('other','artifact.read','foreign'),
    command('v1','artifact.read','sibling'), command('other','audit.read','foreign')])
    await assert.rejects(pilot.read('admin', req), denied);
  for (const sid of ['viewer', 'missing', { user: { role: 'admin' } }])
    await assert.rejects(pilot.read(sid, command('v1')), denied);
  await admin.query("UPDATE users SET password_hash='rotated' WHERE id=42");
  try { await assert.rejects(pilot.read('manager', command('v1')), denied); }
  finally { await admin.query("UPDATE users SET password_hash='hash' WHERE id=42"); }
});

test('client authority and every mutation command are rejected before pool access', async () => {
  let connections = 0;
  const isolated = createAtlasReadOnlyPilot({ connect() { connections++; throw new Error('unexpected'); } });
  assert.deepEqual(Object.keys(isolated), ['read']);
  for (const key of ['user','session','tenantId','actor','role','permissions','authorized','authorizationRef',
    'principalId','approvedBy','runtimeOwner','asMax','decision','payload','includeProtected'])
    await assert.rejects(isolated.read('admin', { ...command('v1'), [key]: true }), denied);
  for (const action of ['approval.decide','artifact.write','audit.write','publish','send','research','queue'])
    await assert.rejects(isolated.read('admin', command('v1', action)), denied);
  assert.equal(connections, 0);
});

function inspectQueries(observe) {
  return createAtlasReadOnlyPilot({ async connect() {
    const client = await reader.connect();
    return { async query(sql, params) {
      const result = await client.query(sql, params);
      await observe(client, sql, result);
      return result;
    }, release: discard => client.release(discard) };
  } });
}

test('digest corruption on read-back fails closed', async () => {
  let injected = false;
  const corrupted = inspectQueries((client, sql, result) => {
    if (sql.includes('FROM atlas_artifact_versions')) {
      result.rows[0].content_digest = 'sha256:' + '0'.repeat(64);
      injected = true;
    }
  });
  await assert.rejects(corrupted.read('admin', command('v1')), denied);
  assert.equal(injected, true);
});

test('all pilot operations run in read-only snapshots with SELECT-only access', async () => {
  const permissions = await reader.query(`SELECT current_user AS name,
    has_table_privilege('atlas_artifact_versions','INSERT,UPDATE,DELETE,TRUNCATE') AS writable`);
  assert.deepEqual(permissions.rows[0], { name: 'pilot_reader', writable: false });
  const snapshot = async () => (await admin.query(
    'SELECT physical_id,content_digest,canonical_json FROM atlas_artifact_versions ORDER BY physical_id')).rows;
  const beforeReads = await snapshot();
  const statements = [];
  const observed = inspectQueries(async (client, sql) => {
    statements.push(sql.split(' ')[0]);
    if (sql.startsWith('SELECT')) {
      const result = await client.query('SHOW transaction_read_only');
      assert.equal(result.rows[0].transaction_read_only, 'on');
    }
  });
  await observed.read('admin', command('v1'));
  await observed.read('client', command('package','package.inspect'));
  await observed.read('admin', command('audit','audit.read','retired'));
  await assert.rejects(observed.read('viewer', command('v1')), denied);
  assert.deepEqual(new Set(statements), new Set(['BEGIN','SELECT','COMMIT','ROLLBACK']));
  assert.deepEqual(await snapshot(), beforeReads);
  assert.equal(guard.attempts(), 0);
});

test('reader outage fails closed without exposing connection details or using a fallback', async () => {
  const offline = createAtlasReadOnlyPilot({ async connect() { throw new Error('private host'); } });
  await assert.rejects(offline.read('admin', command('v1')), { ...denied, message: 'atlas_pilot_unavailable' });
});
