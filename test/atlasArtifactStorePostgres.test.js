'use strict';

const { test, before, after } = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const { randomUUID, createHash } = require('node:crypto');
const { execFileSync } = require('node:child_process');
const { Pool } = require('pg');
const { startDisposablePostgres } = require('./helpers/disposablePostgres');
const store = require('../services/atlasArtifactStore');
const contracts = require('../services/atlasCanonicalContracts');

const root = path.join(__dirname, '..');
const migration = fs.readFileSync(path.join(root, 'migrations/2026-12-11-atlas-artifact-versions.sql'), 'utf8');
const rollback = fs.readFileSync(path.join(root, 'migrations/2026-12-11-atlas-artifact-versions.rollback.sql'), 'utf8');
const base = fs.readFileSync(path.join(root, 'migrations/2026-08-19-acquisition-mission-orchestration.sql'), 'utf8');
let server, admin, app, atlas, context, sequence = 0;
const authorizedMissions = new Set(['mission_atlas_main']);
function next() { return `atlas_fixture_${++sequence}`; }
function input(logicalId = next(), overrides = {}) {
  const type = overrides.artifactType || 'atlas.evidence';
  const actor = overrides.responsibleActor || require('../services/atlasArtifactValidators').OWNERS[type]?.[0] || 'atlas';
  return { physicalId: next(), logicalId, artifactType: 'atlas.evidence', version: 1,
    createdAt: '2026-12-11T00:00:00.000Z', responsibleActor: actor, payload: { claim: 'fixture' }, ...overrides };
}
function publicationPayload(bindings, overrides = {}) {
  return { packageType: 'atlas.publication_package', objective: 'Grow', bindings,
    siteId: 'site', publicationPath: '/a', canonicalUrl: 'https://example.test/a',
    title: 'Article', metadata: {title:'Article',description:'Guide',canonicalUrl:'https://example.test/a'},
    internalLinkPlan: [], blockingFindingIds: [],
    validationEvidenceRefs: [], presentedAt: '2026-12-11T00:00:00.000Z', ...overrides };
}
function outreachPayload(bindings, overrides = {}) {
  return { packageType: 'atlas.outreach_package', objective: 'Grow', bindings,
    publicationUrl: 'https://publication.test', recipient: 'editor@example.test',
    sender: 'owner@example.test', targetUrl: 'https://example.test/a',
    assessmentObservedAt: '2026-12-11T00:00:00Z', contactRestrictions: [],
    contactAuthorization: 'authorized_for_preparation', unresolvedBlockers: [],
    presentedAt: '2026-12-11T00:00:00.000Z', ...overrides };
}
const roleTypes = {
  objective: 'max.objective', article: 'paige.article_draft', atlas_review: 'atlas.seo_review',
  paige_dispositions: 'paige.finding_dispositions', qualification: 'atlas.publication_qualification',
  scout_contact: 'scout.verified_contact', paige_pitch: 'paige.outreach_pitch',
  emmett_item: 'emmett.prepared_item', emmett_assessment: 'emmett.safety_assessment',
};
function sourcedEvidence() {
  return { tenantId:'t1', missionId:'mission_atlas_main', evidenceId:next(), claimId:next(),
    sourceType:'fixture', sourceUrlOrAuthorizedRef:'fixture://atlas', observedAt:'2026-12-11T00:00:00.000Z',
    recordedAt:'2026-12-11T00:00:00.000Z', classification:'observed',
    checkProvenance:'independently_checked', limitations:[] };
}
function completeCoverage() { return { status:'complete', reason:'Fixture research checked', evidenceRefs:[sourcedEvidence()] }; }
async function packageRefs(roles) {
  const refs = [];
  for (const role of roles) {
    const result = await atlas.write(context, input(undefined, { artifactType: roleTypes[role],
      payload: role === 'objective' ? { objective: 'Grow' } : { claim: role } }));
    refs.push({ ...result.ref, role });
  }
  return refs;
}
async function publicationBindings() {
  const objective = (await atlas.write(context, input(undefined, { artifactType: 'max.objective', payload: { objective: 'Grow' } }))).ref;
  const qualification = (await atlas.write(context, input(undefined, { artifactType: 'atlas.organic_qualification',
    dependencies:[objective], evidence:[sourcedEvidence()], payload: { objectiveRef:objective, ownedSiteId:'site', proposedDestination:'/a',
      topic:'Guide', audience:'Customers', primaryKeyword:'guide', supportingKeywords:[], intent:'informational',
      overlap:'none observed', competitiveGap:'missing guide', readerValue:'Useful guide', commercialRationale:'Relevant',
      decision:'qualified', reasonCodes:['audience_fit'], priority:'normal', evidenceReliability:'sourced', unknowns:[] } }))).ref;
  const brief = (await atlas.write(context, input(undefined, { artifactType: 'atlas.content_brief',
    dependencies:[objective,qualification], payload: { qualificationRef:qualification, objectiveRef:objective,
      audience:'Customers', topic:'Guide', primaryKeyword:'guide', supportingKeywords:{items:[],coverage:completeCoverage()},
      intent:'informational', competitiveGaps:{items:[],coverage:completeCoverage()},
      existingContentOverlap:'none observed', editorialAngle:'Clear guide', readerValue:'Useful guide',
      commercialRationale:'Relevant', internalLinks:{items:[],coverage:completeCoverage()},
      proposedTitle:'Article', proposedMetadata:{description:'Guide'}, intendedSiteId:'site', intendedPath:'/a',
      technicalConstraints:[], qualificationRationale:'Audience fit', uncertainties:[], limitations:[] } }))).ref;
  const article = (await atlas.write(context, input(undefined, { artifactType: 'paige.article_draft',
    dependencies:[brief,objective], payload: { briefRef:brief, objectiveRef:objective, title:'Article', body:'Guide body',
      headings:[{level:1,text:'Article'}], metadata:{title:'Article',description:'Guide',canonicalUrl:'https://example.test/a'},
      sourceRefs:[], internalLinks:[], unresolvedClaims:[], editorialLimitations:[], completion:'complete',
      siteId:'site', publicationPath:'/a', canonicalUrl:'https://example.test/a' } }))).ref;
  const review = (await atlas.write(context, input(undefined, { artifactType: 'atlas.seo_review',
    dependencies:[article,brief], payload: { draftRef:article, briefRef:brief, assessment:'clear',
      evaluatedDimensions:[], findings:[], limitations:[] } }))).ref;
  const dispositions = (await atlas.write(context, input(undefined, { artifactType: 'paige.finding_dispositions',
    dependencies:[review], payload: { reviewRef:review, items:[] } }))).ref;
  return [objective, article, review, dispositions].map((ref, index) =>
    ({ ...ref, role: ['objective','article','atlas_review','paige_dispositions'][index] }));
}
async function outreachBindings() {
  const objective = (await atlas.write(context, input(undefined, { artifactType: 'max.objective', payload: { objective: 'Grow' } }))).ref;
  const qualification = (await atlas.write(context, input(undefined, { artifactType: 'atlas.publication_qualification',
    dependencies:[objective], payload: { objectiveRef:objective, publicationUrl:'https://publication.test',
      sectionUrl:'https://publication.test/resources', publicationAudience:'Editors', topicalFit:'relevant',
      audienceFit:'relevant', proposedContribution:'Resource', targetUrl:'https://example.test/a',
      destinationRationale:'Useful', commercialRationale:'Relevant', editorialControlEvidence:[sourcedEvidence()],
      editorialPolicies:[], paymentTerms:'unpaid_observed', spamChecks:[], conflictAssessment:'none',
      decision:'qualified', reasonCodes:['legitimate'], priority:'normal', evidenceReliability:'sourced',
      unknowns:[], limitations:[] } }))).ref;
  const contact = (await atlas.write(context, input(undefined, { artifactType: 'scout.verified_contact',
    dependencies:[qualification], payload: { kind:'named_person', qualificationRef:qualification, name:'Editor',
      role:'Editor', affiliation:'Publication', professionalRouteRef:'editor@example.test',
      identityEvidence:[sourcedEvidence()], roleEvidence:[sourcedEvidence()],
      affiliationEvidence:[sourcedEvidence()], routeEvidence:[sourcedEvidence()],
      verification:'verified', verifiedAt:'2026-12-11T00:00:00.000Z',
      investigationCoverage:completeCoverage(), limitations:[], recipient:'editor@example.test' } }))).ref;
  const recipient = (await atlas.write(context, input(undefined, { artifactType: 'max.recipient_identity',
    responsibleActor: 'max', payload: { route: 'editor@example.test' } }))).ref;
  const sender = (await atlas.write(context, input(undefined, { artifactType: 'max.sender_identity',
    responsibleActor: 'max', payload: { route: 'owner@example.test' } }))).ref;
  const authorization = (await atlas.write(context, input(undefined, { artifactType: 'max.contact_authorization',
    responsibleActor: 'max', payload: { status: 'authorized_for_preparation' } }))).ref;
  const pitch = (await atlas.write(context, input(undefined, { artifactType: 'paige.outreach_pitch',
    dependencies:[qualification,contact,recipient], payload: { qualificationRef:qualification, contactRef:contact,
      recipientRef:recipient, publicationUrl:'https://publication.test', recipient:'editor@example.test',
      targetUrl:'https://example.test/a', subject:'Resource', body:'Hello', cta:'Review',
      personalizationRationale:'Relevant resource', claimEvidenceRefs:[], limitations:[] } }))).ref;
  const item = (await atlas.write(context, input(undefined, { artifactType: 'emmett.prepared_item',
    dependencies:[qualification,contact,pitch,recipient,sender,authorization],
    payload: { qualificationRef:qualification, contactRef:contact, pitchRef:pitch, recipientRef:recipient,
      senderRef:sender, exactCopyDigest:pitch.digest, targetUrl:'https://example.test/a',
      authorizationRef:authorization, restrictions:[], status:'prepared',
      recipient:'editor@example.test', sender:'owner@example.test' } }))).ref;
  const assessment = (await atlas.write(context, input(undefined, { artifactType: 'emmett.safety_assessment',
    dependencies:[item], payload: { preparationRef:item, assessedAt:'2026-12-11T00:00:00.000Z',
      infrastructure:'clear', capacity:'clear', pacing:'clear', governorObservation:'proceed',
      restrictions:[], blockingReasons:[], isFutureSendAuthorization:false,
      itemRef:item, status:'clear', observedAt:'2026-12-11T00:00:00Z' } }))).ref;
  return [objective, qualification, contact, recipient, sender, authorization, pitch, item, assessment].map((ref, index) =>
    ({ ...ref, role: ['objective','qualification','scout_contact','recipient','sender','authorization',
      'paige_pitch','emmett_item','emmett_assessment'][index] }));
}
async function createMission(pool, id, tenant = 't1') {
  await pool.query(`INSERT INTO acquisition_missions
    (id,tenant_id,stage,status,objective,priority,payload) VALUES ($1,$2,'plan','active','Grow','normal',$3::jsonb)`,
  [id, tenant, JSON.stringify({ runtimeOwner: 'amo' })]);
}
async function startLocalPostgres() {
  try { return await startDisposablePostgres('atlas-persist-pg-'); }
  catch (error) {
    if (!/initdb and pg_ctl are required/.test(error.message)) throw error;
    // The repository harness is preferred. Docker supplies only a disposable
    // local fallback where PostgreSQL binaries are absent from the executor.
    const name = `atlas-persist-test-${randomUUID()}`;
    execFileSync('docker', ['run', '-d', '--rm', '--name', name, '-e', 'POSTGRES_HOST_AUTH_METHOD=trust',
      '-p', '127.0.0.1::5432', 'postgres:16'], { stdio: 'ignore' });
    const address = execFileSync('docker', ['port', name, '5432'], { encoding: 'utf8' }).trim();
    const port = Number(address.split(':').at(-1));
    const connectionString = `postgresql://postgres@127.0.0.1:${port}/postgres`;
    for (let attempt = 0; attempt < 50; attempt += 1) {
      try {
        const probe = new Pool({ connectionString });
        await probe.query('SELECT 1'); await probe.end();
        return { connectionString, async stop() { execFileSync('docker', ['rm', '-f', name], { stdio: 'ignore' }); } };
      } catch { await new Promise((resolve) => setTimeout(resolve, 100)); }
    }
    execFileSync('docker', ['rm', '-f', name], { stdio: 'ignore' });
    throw new Error('Disposable Docker PostgreSQL did not become ready');
  }
}
before(async () => {
  server = await startLocalPostgres();
  admin = new Pool({ connectionString: server.connectionString });
  await admin.query(base);
  await admin.query(migration);
  await createMission(admin, 'mission_atlas_main');
  await createMission(admin, 'mission_atlas_other', 't2');
  await admin.query('CREATE ROLE atlas_fixture_app LOGIN');
  await admin.query('GRANT SELECT ON acquisition_missions TO atlas_fixture_app');
  await admin.query('GRANT SELECT, INSERT ON atlas_artifact_versions TO atlas_fixture_app');
  app = new Pool({ connectionString: server.connectionString.replace('postgres@', 'atlas_fixture_app@') });
  atlas = store.createStore(app, async (request) => {
    if (request.sessionId !== 'trusted-max' || request.tenantId !== 't1'
        || !authorizedMissions.has(request.missionId) || request.authorized === false) return null;
    return { tenantId:'t1', missionId:request.missionId, runtimeOwner:'amo', objective:'Grow',
      authorized:true, principalId:'max-fixture-service', approvedBy:'operator',
      permissions:['artifact.write','artifact.read','package.inspect','approval.decide'] };
  }, async (request) => request.sessionId === 'trusted-auditor' && request.tenantId === 't1'
      && authorizedMissions.has(request.missionId)
    ? { tenantId:'t1', missionId:request.missionId, auditAuthorized:true,
        principalId:'auditor-fixture-service', permissions:['audit.read'] } : null);
  context = { tenantId: 't1', missionId: 'mission_atlas_main', runtimeOwner: 'amo',
    objective: 'Grow', authorized: true, sessionId:'trusted-max' };
});
after(async () => { await app?.end(); await admin?.end(); await server?.stop(); });

test('01 initial version and exact read-back', async () => {
  const result = await atlas.write(context, input('first'));
  assert.equal(result.ref.version, 1);
  assert.deepEqual((await atlas.read(context, result.ref.physicalId)).ref, result.ref);
});
test('02 version two preserves version one', async () => {
  const first = await atlas.write(context, input('revisions'));
  const second = await atlas.write(context, input('revisions', {
    version: 2, parentPhysicalId: first.ref.physicalId, payload: { claim: 'changed' } }));
  assert.notEqual(first.ref.digest, second.ref.digest);
  assert.equal((await atlas.read(context, first.ref.physicalId)).content.payload.claim, 'fixture');
});
test('03 concurrent version two admits one exact successor', async () => {
  const first = await atlas.write(context, input('concurrent'));
  const a = input('concurrent', { version: 2, parentPhysicalId: first.ref.physicalId });
  const b = input('concurrent', { version: 2, parentPhysicalId: first.ref.physicalId, payload: { claim: 'other' } });
  const outcomes = await Promise.allSettled([atlas.write(context, a), atlas.write(context, b)]);
  assert.deepEqual(outcomes.map((x) => x.status).sort(), ['fulfilled', 'rejected']);
  assert.equal((await app.query("SELECT count(*)::int n FROM atlas_artifact_versions WHERE logical_id='concurrent' AND version=2")).rows[0].n, 1);
});
test('04 identical physical-ID replay returns original', async () => {
  const i = input(); const first = await atlas.write(context, i); const replay = await atlas.write(context, i);
  assert.equal(replay.replay, true); assert.deepEqual(replay.ref, first.ref);
});
test('05 changed physical-ID replay conflicts', async () => {
  const i = input(); await atlas.write(context, i);
  await assert.rejects(atlas.write(context, { ...i, payload: { claim: 'different' } }), /atlas_replay_conflict/);
});
test('06 conflicting logical version with new physical ID rejected', async () => {
  const i = input(); await atlas.write(context, i);
  await assert.rejects(atlas.write(context, input(i.logicalId)), /version|conflict/);
});
test('07-09 normal role cannot update, delete, truncate', async () => {
  const id = (await atlas.write(context, input())).ref.physicalId;
  await assert.rejects(app.query('UPDATE atlas_artifact_versions SET content_digest=$1 WHERE physical_id=$2', ['0'.repeat(64), id]), /permission denied/);
  await assert.rejects(app.query('DELETE FROM atlas_artifact_versions WHERE physical_id=$1', [id]), /permission denied/);
  await assert.rejects(app.query('TRUNCATE atlas_artifact_versions'), /permission denied/);
  assert.equal((await atlas.read(context, id)).ref.physicalId, id);
});
test('append-only triggers reject owner UPDATE, DELETE and TRUNCATE', async () => {
  const saved = await atlas.write(context, input());
  await assert.rejects(admin.query('UPDATE atlas_artifact_versions SET content_digest=$1 WHERE physical_id=$2',
    ['0'.repeat(64), saved.ref.physicalId]), /append only/);
  await assert.rejects(admin.query('DELETE FROM atlas_artifact_versions WHERE physical_id=$1', [saved.ref.physicalId]), /append only/);
  await assert.rejects(admin.query('TRUNCATE atlas_artifact_versions'), /append only/);
  assert.equal((await atlas.read(context, saved.ref.physicalId)).ref.digest, saved.ref.digest);
});
test('10 tenant and mission mismatch fail closed', async () => {
  const i = input(); await atlas.write(context, i);
  await assert.rejects(atlas.read({ ...context, tenantId: 't2' }, i.physicalId), /atlas_authorization_required/);
  await assert.rejects(atlas.read({ ...context, missionId: 'mission_atlas_other' }, i.physicalId), /atlas_authorization_required/);
});
test('11 invalid parent and 12 skipped version rejected', async () => {
  const i = input(); await atlas.write(context, i);
  await assert.rejects(atlas.write(context, input(i.logicalId, { version: 2, parentPhysicalId: 'wrong' })), /preimage binding mismatch|version or parent/);
  await assert.rejects(atlas.write(context, input(i.logicalId, { version: 3, parentPhysicalId: i.physicalId })), /version or parent/);
});
test('13 missing dependency and 14 incorrect dependency digest rejected', async () => {
  const source = await atlas.write(context, input());
  const ref = { ...source.ref, role: 'source' };
  await assert.rejects(atlas.write(context, input(undefined, { dependencies: [{ ...ref, physicalId: 'missing' }] })), /dependency reference invalid/);
  await assert.rejects(atlas.write(context, input(undefined, { dependencies: [{ ...ref, digest: `sha256:${'0'.repeat(64)}` }] })), /dependency reference invalid/);
});
test('15 wrong stored digest rejected by database', async () => {
  const i = input(); const content = { tenantId: context.tenantId, missionId: context.missionId, physicalId: i.physicalId,
    logicalId: i.logicalId, artifactType: i.artifactType, version: 1, parentPhysicalId: null,
    parent: null, createdAt: i.createdAt, dependencies: [], evidence: [], responsibleActor: 'atlas', payload: i.payload };
  await assert.rejects(app.query(`INSERT INTO atlas_artifact_versions
    (physical_id,tenant_id,mission_id,logical_id,artifact_type,version,canonical_json,preimage_json,
     content_digest,digest_profile,responsible_actor,created_at)
    VALUES ($1,$2,$3,$4,$5,1,$6,$7,$8,$9,'atlas',$10)`,
  [i.physicalId, context.tenantId, context.missionId, i.logicalId, i.artifactType,
    store.canonical(content), store.canonical(contracts.preimage(content)), `sha256:${'0'.repeat(64)}`,
    store.PROFILE, i.createdAt]), /digest mismatch/);
  assert.equal((await app.query('SELECT count(*)::int n FROM atlas_artifact_versions WHERE physical_id=$1', [i.physicalId])).rows[0].n, 0);
});
test('16 incorrect package identity and 17 dependency mismatch rejected', async () => {
  const bindings = await publicationBindings();
  const p = publicationPayload(bindings);
  await assert.rejects(atlas.write(context, input(undefined, { artifactType: 'atlas.publication_package',
    dependencies: bindings, payload: { ...p, packageType: 'wrong' } })), /atlas_package_identity_invalid/);
  await assert.rejects(atlas.write(context, input(undefined, { artifactType: 'atlas.publication_package',
    dependencies: bindings, payload: { ...p, bindings: [] } })), /atlas_package_binding_mismatch/);
});
test('18 valid publication and 19 valid outreach packages', async () => {
  const pubBindings = await publicationBindings();
  const pub = await atlas.write(context, input(undefined, { artifactType: 'atlas.publication_package',
    dependencies: pubBindings, payload: publicationPayload(pubBindings) }));
  assert.equal((await atlas.read(context, pub.ref.physicalId)).ref.digest, pub.ref.digest);
  const outBindings = await outreachBindings();
  const out = await atlas.write(context, input(undefined, { artifactType: 'atlas.outreach_package',
    dependencies: outBindings, payload: outreachPayload(outBindings) }));
  assert.equal((await atlas.read(context, out.ref.physicalId)).ref.digest, out.ref.digest);
});
test('review-to-article and Emmett-to-sender mismatches fail package validation', async () => {
  const pubBindings = await publicationBindings();
  const articleRef = pubBindings.find((ref) => ref.role === 'article');
  const oldArticle = (await atlas.read(context, articleRef.physicalId)).content;
  const otherArticle = (await atlas.write(context, input(undefined, { artifactType: 'paige.article_draft',
    dependencies: articleRef.inputRefs, payload: oldArticle.payload }))).ref;
  const wrongArticle = pubBindings.map((ref) => ref.role === 'article' ? { ...otherArticle, role: 'article' } : ref);
  await assert.rejects(atlas.write(context, input(undefined, { artifactType: 'atlas.publication_package',
    dependencies: wrongArticle, payload: publicationPayload(wrongArticle) })), /atlas_publication_package_relation_invalid/);
  const outBindings = await outreachBindings();
  await assert.rejects(atlas.write(context, input(undefined, { artifactType: 'atlas.outreach_package',
    dependencies: outBindings, payload: outreachPayload(outBindings, { sender: 'wrong@example.test' }) })),
  /atlas_outreach_package_relation_invalid/);
});
test('database rejects forged package role types from a direct writer', async () => {
  const forged = await Promise.all(['objective','article','atlas_review','paige_dispositions']
    .map(() => atlas.write(context, input())));
  const bindings = ['objective','article','atlas_review','paige_dispositions']
    .map((role,index) => ({ ...forged[index].ref, role }));
  const i = input(undefined, { artifactType: 'atlas.publication_package' });
  const content = { tenantId: context.tenantId, missionId: context.missionId, physicalId: i.physicalId,
    logicalId: i.logicalId, artifactType: i.artifactType, version: 1, parentPhysicalId: null,
    parent: null, createdAt: i.createdAt, dependencies: contracts.sortRefs(bindings), evidence: [],
    responsibleActor: 'atlas', payload: publicationPayload(contracts.sortRefs(bindings)) };
  await assert.rejects(app.query(`INSERT INTO atlas_artifact_versions
    (physical_id,tenant_id,mission_id,logical_id,artifact_type,version,canonical_json,preimage_json,
     content_digest,digest_profile,dependency_refs,responsible_actor,created_at)
    VALUES ($1,$2,$3,$4,$5,1,$6,$7,$8,$9,$10::jsonb,'atlas',$11)`,
  [i.physicalId, context.tenantId, context.missionId, i.logicalId, i.artifactType,
    store.canonical(content), store.canonical(contracts.preimage(content)), store.digest(content),
    store.PROFILE, JSON.stringify(content.dependencies), i.createdAt]), /dependency type invalid/);
  assert.equal((await app.query('SELECT count(*)::int n FROM atlas_artifact_versions WHERE physical_id=$1', [i.physicalId])).rows[0].n, 0);
});
test('20-21 existing non-Atlas contribution update and delete remain possible', async () => {
  await admin.query(`INSERT INTO acquisition_mission_contributions(id,mission_id,tenant_id,specialist,kind,payload)
    VALUES ('legacy_test','mission_atlas_main','t1','paige','draft','{}')`);
  await admin.query("UPDATE acquisition_mission_contributions SET payload='{\"changed\":true}' WHERE id='legacy_test'");
  assert.equal((await admin.query("SELECT payload FROM acquisition_mission_contributions WHERE id='legacy_test'")).rows[0].payload.changed, true);
  await admin.query("DELETE FROM acquisition_mission_contributions WHERE id='legacy_test'");
  assert.equal((await admin.query("SELECT count(*)::int n FROM acquisition_mission_contributions WHERE id='legacy_test'")).rows[0].n, 0);
});
test('22 transaction rollback leaves no completed artifact', async () => {
  const client = await admin.connect(); const id = next();
  try { await client.query('BEGIN'); await client.query('SAVEPOINT test');
    const i = input(); const content = { tenantId: 't1', missionId: 'mission_atlas_main', physicalId: id,
      logicalId: i.logicalId, artifactType: 'atlas.evidence', version: 1, parentPhysicalId: null,
      parent: null, createdAt: i.createdAt, dependencies: [], evidence: [], responsibleActor: 'atlas', payload: i.payload };
    await client.query(`INSERT INTO atlas_artifact_versions
      (physical_id,tenant_id,mission_id,logical_id,artifact_type,version,canonical_json,preimage_json,
       content_digest,digest_profile,responsible_actor,created_at)
      VALUES ($1,'t1','mission_atlas_main',$2,'atlas.evidence',1,$3,$4,$5,$6,'atlas',$7)`,
    [id, i.logicalId, store.canonical(content), store.canonical(contracts.preimage(content)),
      store.digest(content), store.PROFILE, i.createdAt]);
    await client.query('ROLLBACK');
  } finally { client.release(); }
  assert.equal((await admin.query('SELECT count(*)::int n FROM atlas_artifact_versions WHERE physical_id=$1', [id])).rows[0].n, 0);
});
test('23 empty rollback succeeds and 24 nonempty rollback refuses', async () => {
  await admin.query('CREATE DATABASE atlas_empty_rollback');
  const emptyUrl = new URL(server.connectionString);
  emptyUrl.pathname = '/atlas_empty_rollback';
  const empty = new Pool({ connectionString: emptyUrl.toString() });
  try { await empty.query(base); await empty.query(migration); await empty.query(rollback);
    assert.equal((await empty.query("SELECT to_regclass('atlas_artifact_versions') AS table_name")).rows[0].table_name, null);
  } finally { await empty.end(); }
  await assert.rejects(admin.query(rollback), /history exists/);
  assert.ok((await admin.query('SELECT count(*)::int n FROM atlas_artifact_versions')).rows[0].n > 0);
});
test('25 historical approval package survives newer artifact versions', async () => {
  const bindings = await publicationBindings();
  const package1 = await atlas.write(context, input('package_history', { artifactType: 'atlas.publication_package',
    dependencies: bindings, payload: publicationPayload(bindings) }));
  const decision = await atlas.write(context, input(undefined, { artifactType: 'max.approval_decision',
    responsibleActor: 'max', dependencies: [{ ...package1.ref, role: 'package' }],
    payload: { kind:'publication', packageRef:package1.ref, expectedPackageDigest:package1.ref.digest,
      decision:'approved_for_internal_handoff', approverId:'operator',
      decidedAt:'2026-12-11T00:00:00.000Z' } }));
  const oldArticle = bindings.find((ref) => ref.role === 'article');
  const oldReview = bindings.find((ref) => ref.role === 'atlas_review');
  const oldDispositions = bindings.find((ref) => ref.role === 'paige_dispositions');
  const article2 = (await atlas.write(context, input(oldArticle.logicalId, { artifactType: oldArticle.artifactType,
    version: 2, parentPhysicalId: oldArticle.physicalId, dependencies:oldArticle.inputRefs,
    payload: { ...(await atlas.read(context, oldArticle.physicalId)).content.payload, title: 'New' } }))).ref;
  const review2 = (await atlas.write(context, input(oldReview.logicalId, { artifactType: oldReview.artifactType,
    version: 2, parentPhysicalId: oldReview.physicalId,
    dependencies:[article2,...oldReview.inputRefs.filter((ref)=>ref.artifactType==='atlas.content_brief')],
    payload: { ...(await atlas.read(context, oldReview.physicalId)).content.payload, draftRef:article2 } }))).ref;
  const dispositions2 = (await atlas.write(context, input(oldDispositions.logicalId, { artifactType: oldDispositions.artifactType,
    version: 2, parentPhysicalId: oldDispositions.physicalId, dependencies:[review2],
    payload: { reviewRef: review2, items:[] } }))).ref;
  const newBindings = bindings.map((ref) => ({ ...({ article: article2, atlas_review: review2,
    paige_dispositions: dispositions2 }[ref.role] || ref), role: ref.role }));
  const package2 = await atlas.write(context, input('package_history', { artifactType: 'atlas.publication_package',
    version: 2, parentPhysicalId: package1.ref.physicalId, dependencies: newBindings,
    payload: { ...package1.content.payload, bindings: newBindings, title: 'New' } }));
  assert.equal((await atlas.read(context, package1.ref.physicalId)).content.payload.title, 'Article');
  assert.equal((await atlas.read(context, package2.ref.physicalId)).content.payload.title, 'New');
  assert.equal((await atlas.read(context, decision.ref.physicalId)).content.payload.expectedPackageDigest, package1.ref.digest);
  assert.deepEqual(await atlas.packageApplicability(context, package1.ref.physicalId),
    { applicable: false, reason: 'package_superseded' });
  assert.equal((await atlas.packageApplicability(context, package2.ref.physicalId)).applicable, true);
});
test('approval package becomes inapplicable after bound input revision', async () => {
  const bindings = await publicationBindings();
  const sealed = await atlas.write(context, input(undefined, { artifactType: 'atlas.publication_package',
    dependencies: bindings, payload: publicationPayload(bindings) }));
  assert.equal((await atlas.packageApplicability(context, sealed.ref.physicalId)).applicable, true);
  const article = bindings.find((ref) => ref.role === 'article');
  await atlas.write(context, input(article.logicalId, { artifactType: article.artifactType,
    version: 2, parentPhysicalId: article.physicalId, dependencies:article.inputRefs,
    payload: { ...(await atlas.read(context, article.physicalId)).content.payload, body:'Revised guide body' } }));
  assert.deepEqual(await atlas.packageApplicability(context, sealed.ref.physicalId),
    { applicable: false, reason: 'dependency_changed', role: 'article' });
  assert.equal((await atlas.read(context, sealed.ref.physicalId)).ref.digest, sealed.ref.digest);
});
test('outreach package becomes inapplicable after exact sender revision', async () => {
  const bindings = await outreachBindings();
  const sealed = await atlas.write(context, input(undefined,{artifactType:'atlas.outreach_package',
    dependencies:bindings,payload:outreachPayload(bindings)}));
  assert.equal((await atlas.packageApplicability(context,sealed.ref.physicalId)).applicable,true);
  const sender=bindings.find((ref)=>ref.role==='sender');
  await atlas.write(context,input(sender.logicalId,{artifactType:sender.artifactType,version:2,
    parentPhysicalId:sender.physicalId,payload:{route:'new-sender@example.test'}}));
  assert.deepEqual(await atlas.packageApplicability(context,sealed.ref.physicalId),
    {applicable:false,reason:'dependency_changed',role:'sender'});
  assert.equal((await atlas.read(context,sealed.ref.physicalId)).ref.digest,sealed.ref.digest);
});
test('26 mission deletion retains history; 27 historical read denied without mission authority', async () => {
  const missionId = 'mission_atlas_deleted'; await createMission(admin, missionId);
  authorizedMissions.add(missionId);
  const ctx = { ...context, missionId };
  const saved = await atlas.write(ctx, input());
  await admin.query('DELETE FROM acquisition_missions WHERE id=$1', [missionId]);
  assert.equal((await admin.query('SELECT count(*)::int n FROM atlas_artifact_versions WHERE physical_id=$1', [saved.ref.physicalId])).rows[0].n, 1);
  await assert.rejects(atlas.read(ctx, saved.ref.physicalId), /atlas_mission_scope_invalid/);
  await assert.rejects(atlas.readRetained(ctx, saved.ref.physicalId), /atlas_audit_authorization_required/);
  assert.equal((await atlas.readRetained({ ...ctx, sessionId:'trusted-auditor' }, saved.ref.physicalId)).ref.digest, saved.ref.digest);
  await assert.rejects(atlas.readRetained({ ...ctx, tenantId: 't2', sessionId:'trusted-auditor' }, saved.ref.physicalId), /atlas_audit_authorization_required/);
});
test('28 concurrent identical insert returns verified replay', async () => {
  const i = input(); const outcomes = await Promise.all([atlas.write(context, i), atlas.write(context, i)]);
  assert.deepEqual(outcomes.map((x) => x.replay).sort(), [false, true]);
  assert.deepEqual(outcomes[0].ref, outcomes[1].ref);
});
test('role cannot bypass trigger or alter protected identity', async () => {
  const role = (await admin.query("SELECT rolsuper, rolbypassrls FROM pg_roles WHERE rolname='atlas_fixture_app'")).rows[0];
  assert.deepEqual(role,{rolsuper:false,rolbypassrls:false});
  const ownership = (await admin.query(`SELECT pg_get_userbyid(relowner) AS owner
    FROM pg_class WHERE oid='atlas_artifact_versions'::regclass`)).rows[0];
  assert.notEqual(ownership.owner,'atlas_fixture_app');
  await assert.rejects(app.query('ALTER TABLE atlas_artifact_versions DISABLE TRIGGER ALL'), /must be owner/);
  await assert.rejects(app.query('ALTER TABLE atlas_artifact_versions ADD COLUMN bypass text'), /must be owner/);
  await assert.rejects(app.query("UPDATE atlas_artifact_versions SET tenant_id='t2'"), /permission denied/);
});
test('unauthorized historical and direct write access denied', async () => {
  await admin.query('CREATE ROLE atlas_fixture_viewer LOGIN');
  const url = new URL(server.connectionString); url.username = 'atlas_fixture_viewer';
  const viewer = new Pool({ connectionString: url.toString() });
  try {
    await assert.rejects(viewer.query('SELECT * FROM atlas_artifact_versions'), /permission denied/);
    await assert.rejects(viewer.query(`INSERT INTO atlas_artifact_versions (physical_id) VALUES ('forbidden')`), /permission denied/);
  } finally { await viewer.end(); }
  await assert.rejects(atlas.read({ ...context, authorized: false }, 'missing'), /atlas_authorization_required/);
});
test('canonical digest profile deterministic and invalid Unicode rejected', () => {
  assert.equal(store.canonical({ b: 1, a: [true, null, 'é'] }), '{"a":[true,null,"é"],"b":1}');
  const value = { schema: 'atlas.artifact.v1', tenantId: 't1', missionId: 'm1', logicalId: 'o1',
    artifactType: 'atlas.organic_qualification', version: 1, parent: null, inputRefs: [], evidenceRefs: [],
    createdAt: '2026-12-11T00:00:00.000Z', responsibleSpecialist: 'atlas', payload: { topic: 'Café' } };
  assert.equal(store.digest(value), 'sha256:cc109895d74eda578c097d887e700ea9e680b467746ddeeadc2658a7c75c2ed9');
  assert.throws(() => store.canonical({ bad: '\ud800' }), /atlas_invalid_unicode/);
});
test('trusted resolver ignores caller authority and requires its own scoped grant', async () => {
  const saved = await atlas.write(context, input());
  await assert.rejects(atlas.read({ ...context, sessionId:'forged', principalId:'admin',
    permissions:['artifact.read'], authorized:true }, saved.ref.physicalId), /atlas_authorization_required/);
  await assert.rejects(atlas.read({ ...context, tenantId:'t2' }, saved.ref.physicalId), /atlas_authorization_required/);
  await assert.rejects(atlas.read({ ...context, missionId:'mission_atlas_other' }, saved.ref.physicalId), /atlas_authorization_required/);
  await assert.rejects(atlas.readRetained({ ...context, auditAuthorized:true }, saved.ref.physicalId),
    /atlas_audit_authorization_required/);
});
test('normative source evidence refs remain exact immutable preimage content', async () => {
  const evidence = sourcedEvidence();
  const saved = await atlas.write(context, input(undefined, { evidence:[evidence] }));
  assert.deepEqual((await atlas.read(context, saved.ref.physicalId)).content.evidence, [evidence]);
  const db = (await admin.query('SELECT preimage_json, content_digest FROM atlas_artifact_versions WHERE physical_id=$1',
    [saved.ref.physicalId])).rows[0];
  assert.deepEqual(JSON.parse(db.preimage_json).evidenceRefs, [evidence]);
  assert.equal(contracts.hashPreimage(JSON.parse(db.preimage_json)), db.content_digest);
  await assert.rejects(atlas.write(context, input(undefined, { evidence:[{...evidence, tenantId:'t2'}] })),
    /scope_invalid/);
});
test('approval is a separate trusted exact-package decision and stale approval fails', async () => {
  const bindings = await publicationBindings();
  const sealed = await atlas.write(context, input(undefined, {artifactType:'atlas.publication_package',
    dependencies:bindings, payload:publicationPayload(bindings)}));
  const decision = (overrides={}) => input(undefined, {artifactType:'max.approval_decision',
    responsibleActor:'max', dependencies:[{...sealed.ref,role:'package'}],
    payload:{kind:'publication',packageRef:sealed.ref,expectedPackageDigest:sealed.ref.digest,
      decision:'approved_for_internal_handoff',approverId:'operator',
      decidedAt:'2026-12-11T00:00:00.000Z',...overrides}});
  await assert.rejects(atlas.write(context, decision({approverId:'someone-else'})),/atlas_approval_authority_invalid/);
  await assert.rejects(atlas.write(context, decision({expectedPackageDigest:`sha256:${'0'.repeat(64)}`})),
    /atlas_approval_package_invalid/);
  const article = bindings.find((ref)=>ref.role==='article');
  await atlas.write(context, input(article.logicalId,{artifactType:article.artifactType,version:2,
    parentPhysicalId:article.physicalId,dependencies:article.inputRefs,
    payload:{...(await atlas.read(context,article.physicalId)).content.payload,body:'Changed body'}}));
  await assert.rejects(atlas.write(context,decision()),/atlas_approval_package_invalidated/);
});
test('source timestamps normalize before stored-byte and database digest checks', async () => {
  const source = sourcedEvidence();
  source.observedAt = '2026-12-11T01:00:00+01:00';
  const saved = await atlas.write(context, input(undefined,{evidence:[source]}));
  const row = (await admin.query('SELECT * FROM atlas_artifact_versions WHERE physical_id=$1',
    [saved.ref.physicalId])).rows[0];
  const canonicalSource = JSON.parse(row.preimage_json).evidenceRefs[0];
  assert.equal(canonicalSource.observedAt,'2026-12-11T00:00:00.000Z');
  assert.equal(row.content_digest,contracts.hashPreimage(JSON.parse(row.preimage_json)));
  assert.equal((await atlas.read(context,saved.ref.physicalId)).ref.digest,row.content_digest);
});
test('specialist ownership is checked before persistence', async () => {
  await assert.rejects(atlas.write(context,input(undefined,{artifactType:'paige.article_draft',
    responsibleActor:'atlas'})),/atlas_specialist_owner_invalid/);
});
