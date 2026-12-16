'use strict';
const { test, before, after } = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const { randomUUID } = require('node:crypto');
const guard = require('./helpers/denyExternalProviders.cjs');
const { startDisposablePostgres } = require('./helpers/disposablePostgres');
const {
  createTrackedPostgresPool: connect,
  closePostgresPool,
  closePostgresFixture,
} = require('./helpers/closePostgresPool');
const { createInternalCollaboration, commandDigest } = require('../services/atlasInternalCollaboration');
const { createAtlasReadOnlyPilot } = require('../services/atlasReadOnlyPilot');
const { runWithTaskFence } = require('../services/maxReliability/taskExecutionContext');
const { credentialTag } = require('../utils/sessionLifecycle');
const { createStore } = require('../services/atlasArtifactStore');
const { fingerprint } = require('../services/atlasPhase1Boundary');
const { snapshotDigest } = require('../services/atlasIntelligenceAdapter');
const { REVIEW_DIMENSIONS } = require('../services/atlasOrganicCollaboration');
const { compare } = require('../services/atlasCosmeticDiff');
const AT = '2026-12-11T00:00:00.000Z';
let pg,
  admin,
  pool,
  decisionPool,
  reader,
  objective,
  store,
  seq = 0;
const next = () => 'stage_d_' + ++seq;
const scope = { tenantId: '10', missionId: 'offline' };
const evidenceCatalog = new Map();
async function write(artifactType, responsibleActor, payload, dependencies = [], extra = {}) {
  return (
    await store.write(scope, {
      physicalId: next(),
      logicalId: next(),
      version: 1,
      createdAt: AT,
      artifactType,
      responsibleActor,
      payload,
      dependencies,
      ...extra,
    })
  ).ref;
}
before(async () => {
  pg = await startDisposablePostgres('atlas-internal-');
  const login = (role) => connect({ connectionString: pg.connectionString.replace('postgres@', role + '@') });
  admin = login('postgres');
  for (const name of [
    '2026-08-19-acquisition-mission-orchestration',
    '2026-12-11-atlas-artifact-versions',
    '2026-12-12-atlas-review-applicability-upgrade',
    '2026-11-25-max-p0-003-reliability-core',
    '2026-11-25-max-p0-004-durable-execution-ownership',
  ]) {
    await admin.query(fs.readFileSync(path.join(__dirname, '../migrations', name + '.sql'), 'utf8'));
  }
  await admin.query(`CREATE TABLE users(id int PRIMARY KEY, role text,client_id int,password_hash text,
 active boolean,email_verified boolean,password_change_required boolean);
 CREATE TABLE "session"(sid text PRIMARY KEY,sess json,expire timestamptz);
 CREATE ROLE ordinary LOGIN; CREATE ROLE decisions LOGIN; CREATE ROLE inspection LOGIN;
 GRANT atlas_review_decision_writer TO decisions;
 GRANT SELECT ON acquisition_missions,atlas_artifact_versions,users,"session" TO ordinary,decisions,inspection;
 GRANT INSERT ON atlas_artifact_versions TO ordinary,decisions;
 GRANT SELECT,UPDATE(heartbeat_at) ON max_durable_execution_tasks TO ordinary,decisions;
 INSERT INTO acquisition_missions(id,tenant_id,stage,status,objective,priority,payload)
 SELECT id,tenant,'plan','active','Grow','normal','{"runtimeOwner":"amo"}'
 FROM (VALUES ('offline','10'),('other','10'),('foreign','11')) m(id,tenant)`);
  for (const user of [
    { id: 42, role: 'manager', client_id: null },
    { id: 43, role: 'client', client_id: 10 },
    { id: 44, role: 'admin', client_id: null },
  ]) {
    await admin.query("INSERT INTO users VALUES ($1,$2,$3,'hash',true,true,false)", [
      user.id,
      user.role,
      user.client_id,
    ]);
    await admin.query(`INSERT INTO "session" VALUES ($1,$2,now()+interval '1 hour')`, [
      user.role,
      { authenticated: true, user, credentialTag: credentialTag(user.id, 'hash'), active_client_id: 10 },
    ]);
  }
  pool = login('ordinary');
  decisionPool = login('decisions');
  reader = login('inspection');
  store = createStore(admin, (ctx, op) => ({
    ...ctx,
    objective: 'Grow',
    authorized: true,
    principalId: 'max',
    runtimeOwner: 'amo',
    permissions: [op],
  }));
  objective = await write('max.objective', 'max', { objective: 'Grow' });
});
after(async () => {
  for (const p of [pool, decisionPool, reader]) if (p) await closePostgresPool(p);
  if (admin) await closePostgresFixture(admin, pg);
  assert.equal(guard.attempts(), 0);
});
function internal(overrides = {}) {
  return createInternalCollaboration({
    pool,
    decisionPool,
    resolveEvidence: (id) => evidenceCatalog.get(id),
    checkEvidenceFreshness: () => true,
    checkFreshness: () => true,
    checkSafetyCurrent: () => true,
    checkLinkAndDestination: (article) => ({
      status: 'validated',
      internalLinkPlan: [],
      evidenceRefs: article.sourceRefs,
    }),
    ...overrides,
  });
}
async function grant(command, overrides = {}) {
  const fence = { ...scope, taskId: randomUUID(), ownershipToken: randomUUID(), fenceEpoch: 1 };
  const version = objective.physicalId + '@1:' + objective.digest;
  const policy = {
    contextVersions: { audience: version, owned_site: version },
    ownedSiteId: 'site',
    authorizedPaths: ['/guide'],
    authorizedCanonicalUrls: ['https://example.test/guide'],
    authorizedTargetUrls: ['https://example.test/guide'],
    authorizedPublicationUrls: ['https://journal.test'],
    authorizedSourceRefs: ['fixture://source'],
    allowedContactKinds: ['named_person'],
  };
  const digest = commandDigest(command);
  const operation = ['carry', 'invalidate'].includes(command.action)
    ? 'review.applicability.decide'
    : 'artifact.write';
  const task = {
    kind: 'atlas',
    operation,
    objective: 'Grow',
    objectivePhysicalId: objective.physicalId,
    collaboration: {
      policy,
      at: AT,
      digest,
      actor: command.data.delegation?.specialist || 'max',
      approverId: '42',
      ...overrides,
    },
  };
  await admin.query(
    "UPDATE max_durable_execution_tasks SET state='completed',ownership_token=NULL,lease_expires_at=NULL,completed_at=now() WHERE state='running'",
  );
  await admin.query(
    `INSERT INTO max_durable_execution_tasks(id,tenant_id,mission_id,logical_key,input_fingerprint,specialist,execution_scope,state,ownership_token,fence_epoch,lease_expires_at)
 VALUES ($1,'10','offline',$2,$3,'max',$4,'running',$5,1,now()+interval '1 hour')`,
    [fence.taskId, next(), digest, task, fence.ownershipToken],
  );
  return fence;
}
const invoke = (fence, cmd, sid, options) => runWithTaskFence(fence, () => internal(options).run(cmd, sid));
async function execute(flow, action, data, sid, options) {
  const cmd = { flow, action, data: JSON.parse(JSON.stringify(data)) };
  return invoke(await grant(cmd), cmd, sid, options);
}
function input(logicalId = next()) {
  return { physicalId: next(), logicalId, version: 1, createdAt: AT };
}
function evidence() {
  const value = {
    ...scope,
    evidenceId: next(),
    claimId: next(),
    sourceType: 'fixture',
    sourceUrlOrAuthorizedRef: 'fixture://source',
    observedAt: '2026-12-10T00:00:00.000Z',
    recordedAt: AT,
    classification: 'observed',
    checkProvenance: 'independently_checked',
    contextVersion: `${objective.physicalId}@${objective.version}:${objective.digest}`,
    limitations: [],
  };
  evidenceCatalog.set(value.evidenceId, structuredClone(value));
  return value;
}
const fact = (value) => ({ value, evidenceRefs: [evidence()] });
function snapshot(kind) {
  const common = { ...scope, kind };
  if (kind === 'organic')
    return {
      ...common,
      ownedSiteId: 'site',
      proposedDestination: '/guide',
      topic: 'Guide',
      audience: 'Buyers',
      readerTask: 'choose service',
      commercialRationale: 'Relevant',
      facts: {
        audienceFit: fact('yes'),
        objectiveFit: fact('yes'),
        destinationOwned: fact('yes'),
        searchIntent: fact('informational'),
        primaryKeyword: fact('guide'),
        competitiveGap: fact('differentiated'),
        readerValue: fact('distinct'),
        commercialValue: fact('high'),
        technicalFeasible: fact('yes'),
        overlap: fact('none'),
        inventoryCoverage: fact('complete'),
      },
      supportingKeywords: [
        { term: 'guide', readerTask: 'choose service', value: 'supported', evidenceRefs: [evidence()] },
      ],
      competitorPages: [
        {
          url: 'https://comp.test',
          value: 'observed',
          coverage: 'partial',
          unansweredQuestions: ['How?'],
          evidenceRefs: [evidence()],
        },
      ],
    };
  return {
    ...common,
    publicationUrl: 'https://journal.test',
    sectionUrl: 'https://journal.test/resources',
    publicationAudience: 'Buyers',
    proposedContribution: 'Guide',
    targetUrl: 'https://example.test/guide',
    destinationRationale: 'Reader fit',
    commercialRationale: 'Qualified interest',
    facts: {
      topicalFit: fact('yes'),
      audienceFit: fact('yes'),
      editorialControl: fact('genuine'),
      paymentTerms: fact('unpaid_observed'),
      destinationFit: fact('yes'),
      contributionValue: fact('yes'),
      spamScheme: fact('none'),
      conflictOfInterest: fact('none'),
    },
  };
}
async function qualify(flow) {
  const organic = flow === 'organic',
    s = snapshot(organic ? 'organic' : 'earned_link'),
    id = next();
  const d = {
    id,
    ...scope,
    runtimeOwner: 'amo',
    objectiveRef: objective,
    specialist: 'atlas',
    capability: 'atlas.seo_intelligence',
    operation: organic ? 'qualify_organic_opportunity' : 'qualify_earned_link',
    authority: 'recommend',
    inputRefs: [objective],
    evidenceRefs: [],
    constraints: ['snapshot:' + snapshotDigest(s)],
    expectedOutputType: organic ? 'atlas.organic_qualification' : 'atlas.publication_qualification',
    requestedBy: 'max',
    requestedAt: AT,
    artifactTarget: { logicalId: 'atlas-intelligence-' + id, version: 1 },
  };
  d.idempotencyKey = fingerprint(d);
  await execute(flow, 'recordDelegation', d);
  return (await execute(flow, 'qualify', { delegation: d, snapshot: s })).ref;
}
async function organicDelegation(specialist, operation, authority, output, inputRefs, targetRef) {
  const d = {
    id: next(),
    ...scope,
    runtimeOwner: 'amo',
    objectiveRef: objective,
    specialist,
    capability: 'atlas.organic_collaboration',
    operation,
    authority,
    inputRefs,
    evidenceRefs: [evidence()],
    constraints: ['editorial_standards:fixture', 'source_requirements:fixture'],
    expectedOutputType: output,
    requestedBy: 'max',
    artifactTarget: targetRef
      ? { logicalId: targetRef.logicalId, version: targetRef.version, parentRef: targetRef.parentRef }
      : { logicalId: next(), version: 1 },
  };
  d.idempotencyKey = fingerprint(d);
  await execute('organic', 'recordDelegation', d);
  return d;
}
function cover() {
  return { status: 'complete', reason: 'Checked supplied snapshots', evidenceRefs: [evidence()] };
}
async function organicFixture(advisory = false) {
  const e = evidence(),
    qualification = await qualify('organic');
  const brief = {
    qualificationRef: qualification,
    objectiveRef: objective,
    audience: 'Buyers',
    topic: 'Guide',
    primaryKeyword: 'guide',
    supportingKeywords: { items: [], coverage: cover() },
    intent: 'informational',
    competitiveGaps: { items: [], coverage: cover() },
    existingContentOverlap: 'none',
    editorialAngle: 'Useful guide',
    readerValue: 'reader value',
    commercialRationale: 'relevant',
    internalLinks: { items: [], coverage: cover() },
    proposedTitle: 'A guide',
    proposedMetadata: { description: 'Useful guide' },
    intendedSiteId: 'site',
    intendedPath: '/guide',
    technicalConstraints: [],
    qualificationRationale: 'Evidence supports fit',
    uncertainties: [],
    limitations: [],
  };
  const bdel = await organicDelegation('atlas', 'prepare_paige_brief', 'draft', 'atlas.content_brief', [
    qualification,
  ]);
  const briefSaved = await execute('organic', 'makeBrief', {
    qualificationRef: qualification,
    brief,
    input: input(bdel.artifactTarget.logicalId),
    delegation: bdel,
  });
  const article = {
    briefRef: briefSaved.ref,
    objectiveRef: objective,
    title: 'A guide',
    body: 'The teh guide!!',
    headings: [{ level: 1, text: 'A guide' }],
    metadata: { title: 'A guide', description: 'Useful guide', canonicalUrl: 'https://example.test/guide' },
    sourceRefs: [e],
    internalLinks: [],
    unresolvedClaims: [],
    editorialLimitations: [],
    completion: 'complete',
    siteId: 'site',
    publicationPath: '/guide',
    canonicalUrl: 'https://example.test/guide',
  };
  const pdel = await organicDelegation('paige', 'draft_article', 'draft', 'paige.article_draft', [briefSaved.ref]);
  const draft = await execute('organic', 'recordDraft', {
    briefRef: briefSaved.ref,
    draft: article,
    input: input(pdel.artifactTarget.logicalId),
    delegation: pdel,
  });
  const review = {
    draftRef: draft.ref,
    briefRef: briefSaved.ref,
    assessment: 'clear',
    evaluatedDimensions: REVIEW_DIMENSIONS.map((name) => ({
      name,
      conclusion: 'No issue in supplied fixture',
      evidenceRefs: [e],
      unknowns: [],
    })),
    findings: [],
    limitations: [],
  };
  if (advisory) {
    review.assessment = 'advisory_only';
    review.findings.push({
      id: next(),
      reviewedDraftRef: draft.ref,
      component: 'title',
      requirement: 'Optional phrasing',
      evidenceRefs: [e],
      severity: 'advisory',
      reasonCode: 'wording',
      explanation: 'A variant may help',
      recommendedRemedy: 'Consider alternate wording',
      resolutionCriterion: 'Editorial decision recorded',
    });
  }
  const rdel = await organicDelegation('atlas', 'review_draft', 'recommend', 'atlas.seo_review', [
    draft.ref,
    briefSaved.ref,
  ]);
  const reviewed = await execute('organic', 'recordReview', {
    draftRef: draft.ref,
    briefRef: briefSaved.ref,
    review,
    input: input(rdel.artifactTarget.logicalId),
    delegation: rdel,
  });
  const disposition = { reviewRef: reviewed.ref, items: [] };
  if (advisory)
    disposition.items.push({
      findingId: review.findings[0].id,
      reviewedDraftRef: draft.ref,
      decision: 'declined',
      rationale: 'Retain client voice',
      actor: 'paige',
      decidedAt: AT,
      remainingUncertainty: [],
    });
  const ddel = await organicDelegation('paige', 'resolve_findings', 'draft', 'paige.finding_dispositions', [
    reviewed.ref,
  ]);
  const resolved = await execute('organic', 'recordDispositions', {
    reviewRef: reviewed.ref,
    dispositions: disposition,
    input: input(ddel.artifactTarget.logicalId),
    delegation: ddel,
  });
  return { qualification, briefSaved, draft, article, reviewed, review, resolved, rdel };
}
async function earnedDelegation(specialist, operation, authority, output, inputRefs, targetRef) {
  const d = {
    id: next(),
    ...scope,
    runtimeOwner: 'amo',
    objectiveRef: objective,
    specialist,
    capability: 'atlas.earned_link_collaboration',
    operation,
    authority,
    inputRefs,
    evidenceRefs: [evidence()],
    constraints: [
      'supplied_snapshot_only',
      'source_restrictions:authorized_fixture',
      'verification_standard:current_sourced',
      'investigation_limit:one_publication',
      'client_voice:fixture',
      'editorial_guidelines:supplied',
      'contact_restrictions:checked',
      'preparation_only:no_queue_no_send',
    ],
    expectedOutputType: output,
    requestedBy: 'max',
    artifactTarget: targetRef
      ? { logicalId: targetRef.logicalId, version: targetRef.version, parentRef: targetRef.parentRef }
      : { logicalId: next(), version: 1 },
  };
  d.idempotencyKey = fingerprint(d);
  await execute('earned', 'recordDelegation', d);
  return d;
}
function coverage() {
  return { status: 'complete', reason: 'Sources checked', evidenceRefs: [evidence()] };
}
async function earnedFixture({
  kind = 'named_person',
  withContribution = false,
  governor = 'proceed',
  deliverability = 'supported',
} = {}) {
  const q = await qualify('earned');
  const e = evidence();
  e.sourceType = 'contact_fixture';
  evidenceCatalog.set(e.evidenceId, structuredClone(e));
  const investigation = {
    scope: 'Journal resources section',
    sourceTypesChecked: ['official_site'],
    sourceTypesUnavailable: [],
    completedAt: AT,
    limitations: [],
  };
  const contact =
    kind === 'named_person'
      ? {
          kind,
          qualificationRef: q,
          name: 'Editor',
          role: 'Editor',
          affiliation: 'Journal',
          publicationUrl: 'https://journal.test',
          sectionUrl: 'https://journal.test/resources',
          editorialResponsibility: 'Resources editor',
          professionalRouteRef: 'editor@journal.test',
          recipient: 'editor@journal.test',
          identityEvidence: [e],
          roleEvidence: [e],
          affiliationEvidence: [e],
          routeEvidence: [e],
          verification: 'verified',
          verifiedAt: AT,
          investigationCoverage: coverage(),
          investigation,
          confidence: 'high',
          limitations: [],
        }
      : {
          kind,
          qualificationRef: q,
          publicationUrl: 'https://journal.test',
          sectionUrl: 'https://journal.test/resources',
          editorialPurpose: 'Editorial submissions',
          professionalRouteRef: 'https://journal.test/contact',
          recipient: 'https://journal.test/contact',
          controlEvidence: [e],
          purposeEvidence: [e],
          routeEvidence: [e],
          verification: 'verified',
          verifiedAt: AT,
          investigationCoverage: coverage(),
          investigation,
          confidence: 'moderate',
          limitations: ['No named editor verified'],
        };
  const sdel = await earnedDelegation(
    'scout',
    'investigate_publication_contact',
    'observe',
    'scout.verified_contact',
    [q],
  );
  const savedContact = await execute('earned', 'recordContact', {
    qualificationRef: q,
    contact,
    input: input(sdel.artifactTarget.logicalId),
    delegation: sdel,
  });

  const recipient = await write('max.recipient_identity', 'max', { route: contact.recipient });
  const sender = await write('max.sender_identity', 'max', { route: 'owner@example.test' });
  const authorization = await write('max.contact_authorization', 'max', {
    status: 'authorized_for_preparation',
    allowedContactKinds: [kind],
    recipient: contact.recipient,
    restrictions: [],
  });
  let contribution = null;
  if (withContribution) {
    const c = {
      qualificationRef: q,
      kind: 'resource',
      audience: 'Editors',
      readerValue: 'Useful checklist',
      fullContentOrResourceRef: 'fixture://content',
      claimEvidenceRefs: [evidence()],
      limitations: [],
      unresolvedClaims: [],
      completion: 'complete',
    };
    const cdel = await earnedDelegation(
      'paige',
      'draft_editorial_contribution',
      'draft',
      'paige.editorial_contribution',
      [q],
    );
    contribution = await execute('earned', 'recordContribution', {
      qualificationRef: q,
      contribution: c,
      input: input(cdel.artifactTarget.logicalId),
      delegation: cdel,
    });
  }
  const p = {
    qualificationRef: q,
    contactRef: savedContact.ref,
    recipientRef: recipient,
    publicationUrl: 'https://journal.test',
    recipient: contact.recipient,
    targetUrl: 'https://example.test/guide',
    subject: 'Resource for readers',
    body: 'Hello, this resource may help your readers.',
    cta: 'Would you consider it?',
    personalizationRationale: 'Relevant resources section',
    claimEvidenceRefs: [evidence()],
    personalizationEvidenceRefs: [evidence()],
    limitations: [],
    unresolvedClaims: [],
    completion: 'complete',
    ...(contribution ? { contributionRef: contribution.ref } : {}),
  };
  const pdel = await earnedDelegation('paige', 'draft_outreach_pitch', 'draft', 'paige.outreach_pitch', [
    q,
    savedContact.ref,
    recipient,
    authorization,
    ...(contribution ? [contribution.ref] : []),
  ]);
  const pitch = await execute('earned', 'recordPitch', {
    qualificationRef: q,
    contactRef: savedContact.ref,
    recipientRef: recipient,
    authorizationRef: authorization,
    contributionRef: contribution?.ref,
    pitch: p,
    input: input(pdel.artifactTarget.logicalId),
    delegation: pdel,
  });
  const item = {
    qualificationRef: q,
    contactRef: savedContact.ref,
    pitchRef: pitch.ref,
    recipientRef: recipient,
    senderRef: sender,
    authorizationRef: authorization,
    exactCopyDigest: pitch.ref.digest,
    targetUrl: 'https://example.test/guide',
    restrictions: [],
    status: 'prepared',
    recipient: contact.recipient,
    sender: 'owner@example.test',
    ...(contribution ? { contributionRef: contribution.ref } : {}),
  };
  const assessed = {
    assessedAt: AT,
    infrastructure: 'clear',
    capacity: 'clear',
    pacing: 'clear',
    queueSuitability: 'not queued',
    deliverabilityStatus: deliverability,
    governorObservation: governor,
    restrictions: [],
    blockingReasons: ['pause', 'emergency'].includes(governor) ? ['governor halt'] : [],
    isFutureSendAuthorization: false,
    status: ['pause', 'emergency'].includes(governor) ? 'blocked' : 'clear',
    observedAt: AT,
    evidenceRefs: [evidence()],
  };
  const edel = await earnedDelegation('emmett', 'prepare_outreach', 'draft', 'emmett.safety_assessment', [
    q,
    savedContact.ref,
    recipient,
    authorization,
    pitch.ref,
    sender,
    ...(contribution ? [contribution.ref] : []),
  ]);
  const prepared = await execute('earned', 'recordPreparation', {
    qualificationRef: q,
    contactRef: savedContact.ref,
    recipientRef: recipient,
    senderRef: sender,
    authorizationRef: authorization,
    pitchRef: pitch.ref,
    contributionRef: contribution?.ref,
    item,
    assessment: assessed,
    itemInput: input(),
    assessmentInput: input(edel.artifactTarget.logicalId),
    delegation: edel,
  });
  const refs = {
    qualificationRef: q,
    contactRef: savedContact.ref,
    recipientRef: recipient,
    senderRef: sender,
    authorizationRef: authorization,
    pitchRef: pitch.ref,
    contributionRef: contribution?.ref,
    preparedItemRef: prepared.prepared.ref,
    assessmentRef: prepared.assessment.ref,
  };
  return {
    q,
    contact: savedContact,
    recipient,
    sender,
    authorization,
    pitch,
    contribution,
    prepared,
    refs,
    sdel,
    edel,
  };
}
async function approve(flow, ref) {
  const data = { packageRef: ref, decision: 'approved_for_internal_handoff', input: input() };
  const approved = await execute(flow, 'decide', data, 'manager');
  const handoff = await execute(flow, 'handoff', { packageRef: ref, approvalRef: approved.ref });
  const pilot = createAtlasReadOnlyPilot(reader);
  const history = await pilot.read('admin', {
    action: 'audit.read',
    missionId: scope.missionId,
    physicalId: handoff.ref.physicalId,
  });
  assert.equal(history.kind, 'handoff_recorded');
  const proof = (await store.read(scope, handoff.ref.physicalId)).content.payload.internalGrant;
  assert.match(proof.authorizationRef, /^max:[a-f0-9-]+:1$/);
  assert.equal(proof.objectiveDigest, objective.digest);
  assert.equal(proof.actor, 'max');
  assert.equal(
    proof.digest,
    commandDigest({ flow, action: 'handoff', data: { packageRef: ref, approvalRef: approved.ref } }),
  );
  const approval = await pilot.read('manager', {
    action: 'artifact.read',
    missionId: scope.missionId,
    physicalId: approved.ref.physicalId,
  });
  assert.equal(approval.packageRef.digest, ref.digest);
  assert.equal(approval.execution, 'unverified');
  return approved.ref;
}
test('organic exact brief, article, review, dispositions and approval without publishing', async () => {
  const f = await organicFixture(true);
  const row = await store.read(scope, f.resolved.ref.physicalId);
  assert.equal(row.content.payload.items[0].actor, 'paige');
  assert.equal(row.content.payload.items[0].reviewedDraftRef.digest, f.draft.ref.digest);
  const pkg = await execute('organic', 'sealPackage', {
    articleRef: f.draft.ref,
    reviewRef: f.reviewed.ref,
    dispositionsRef: f.resolved.ref,
    input: input(),
  });
  await approve('organic', pkg.ref);
});
test('earned collaboration includes optional contribution and no send', async () => {
  const f = await earnedFixture({ withContribution: true });
  const pkg = await execute('earned', 'sealPackage', { refs: f.refs, input: input() });
  await approve('earned', pkg.ref);
});

test('missing, stale, foreign, altered and wrong specialist authority cannot append', async () => {
  const qualification = await qualify('organic');
  const cmd = {
    flow: 'organic',
    action: 'recordDelegation',
    data: await organicDelegation('atlas', 'prepare_paige_brief', 'draft', 'atlas.content_brief', [qualification]),
  };
  const fence = await grant(cmd);
  await assert.rejects(internal().run(cmd), /denied/);
  for (const change of [
    { tenantId: '11' },
    { missionId: 'other' },
    { fenceEpoch: 2 },
    { ownershipToken: 'expired' },
  ])
    await assert.rejects(invoke({ ...fence, ...change }, cmd), (e) =>
      ['durable_task_fenced', 'atlas_authorization_required'].includes(e.code),
    );
  await assert.rejects(invoke(fence, { ...cmd, data: { ...cmd.data, id: next() } }), /denied/);
  await assert.rejects(invoke(await grant(cmd, { actor: 'paige' }), cmd), /denied/);
  for (const change of [
    { tenantId: '11' },
    { missionId: 'other' },
    { digest: 'sha256:' + '1'.repeat(64) },
    { version: 2 },
  ]) {
    const d = { ...cmd.data, id: next(), inputRefs: [{ ...objective, ...change }] };
    d.idempotencyKey = fingerprint(d);
    await assert.rejects(execute('organic', 'recordDelegation', d), /denied/);
  }
  for (const action of ['publish', 'send', 'queue', 'spend', 'grant', 'execute', 'prospect', 'reviewModel'])
    await assert.rejects(execute('organic', action, {}), /denied/);
});

test('failed audit rolls back output, retry recovers, changed replay is denied', async () => {
  const f = await organicFixture();
  const d = await organicDelegation('paige', 'draft_article', 'draft', 'paige.article_draft', [f.briefSaved.ref]);
  const data = {
    briefRef: f.briefSaved.ref,
    draft: f.article,
    delegation: d,
    input: { ...input(), logicalId: d.artifactTarget.logicalId },
  };
  const count = async () =>
    Number((await admin.query('SELECT count(*) FROM atlas_artifact_versions')).rows[0].count);
  const before = await count();
  await admin.query(`CREATE FUNCTION fail_audit() RETURNS trigger LANGUAGE plpgsql AS $$
 BEGIN RAISE EXCEPTION 'simulated interruption'; END $$;
 CREATE TRIGGER interrupt BEFORE INSERT ON atlas_artifact_versions FOR EACH ROW
 WHEN (NEW.artifact_type='max.mission_audit_event') EXECUTE FUNCTION fail_audit()`);
  try {
    await assert.rejects(execute('organic', 'recordDraft', data), /simulated interruption/);
  } finally {
    await admin.query('DROP TRIGGER interrupt ON atlas_artifact_versions');
  }
  assert.equal(await count(), before);
  const saved = await execute('organic', 'recordDraft', data);
  assert.deepEqual(await execute('organic', 'recordDraft', data), saved);
  assert.equal(await count(), before + 2);
  await assert.rejects(
    execute('organic', 'recordDraft', { ...data, draft: { ...f.article, body: 'changed' } }),
    /replay_conflict/,
  );
  assert.equal(await count(), before + 2);
});

test('exact approval needs a current server session and later decline prevents handoff', async () => {
  const f = await organicFixture();
  const pkg = await execute('organic', 'sealPackage', {
    articleRef: f.draft.ref,
    reviewRef: f.reviewed.ref,
    dispositionsRef: f.resolved.ref,
    input: input(),
  });
  const data = { packageRef: pkg.ref, decision: 'approved_for_internal_handoff', input: input() };
  const cmd = { flow: 'organic', action: 'decide', data };
  await assert.rejects(invoke(await grant(cmd, { approverId: '43' }), cmd, 'client'), /authorization_required/);
  await admin.query('UPDATE users SET active=false WHERE id=42');
  try {
    await assert.rejects(execute('organic', 'decide', data, 'manager'), /authorization_required/);
  } finally {
    await admin.query('UPDATE users SET active=true WHERE id=42');
  }
  const approval = await execute('organic', 'decide', data, 'manager');
  assert.deepEqual(await execute('organic', 'decide', data, 'manager'), approval);
  await execute('organic', 'decide', { ...data, decision: 'declined', input: input() }, 'manager');
  await assert.rejects(
    execute('organic', 'handoff', { packageRef: pkg.ref, approvalRef: approval.ref }),
    /denied/,
  );
});

test('two cosmetic decisions, cumulative validity, invalidation and immutable history', async () => {
  const f = await organicFixture();
  let previous = f.draft.ref,
    previousBody = f.article,
    first,
    prior;
  async function revision(body) {
    const draft = { ...f.article, body };
    const target = { logicalId: previous.logicalId, version: previous.version + 1, parentRef: previous };
    const delegation = await organicDelegation(
      'paige',
      'draft_article',
      'draft',
      'paige.article_draft',
      [f.briefSaved.ref],
      target,
    );
    const revised = (
      await execute('organic', 'recordDraft', {
        draft,
        briefRef: f.briefSaved.ref,
        delegation,
        input: {
          ...input(),
          logicalId: target.logicalId,
          version: target.version,
          parentPhysicalId: previous.physicalId,
        },
      })
    ).ref;
    const data = {
      originalDraftRef: f.draft.ref,
      previousDraftRef: previous,
      revisedDraftRef: revised,
      reviewRef: f.reviewed.ref,
      classification: 'cosmetic',
      decisionId: next(),
      nonmaterialRationale: 'Spelling or punctuation',
      decidedAt: AT,
      evidenceRefs: [evidence()],
      ...(prior ? { previousDecisionRef: prior } : {}),
    };
    if (target.version > 3) {
      await assert.rejects(execute('organic', 'carry', data), /chain_limit/);
      return;
    }
    await assert.rejects(
      execute('organic', 'carry', { ...data, classification: 'uncertain' }),
      /classification_invalid/,
    );
    prior = (
      await execute('organic', 'carry', {
        ...data,
        stepDiff: compare(previousBody, draft, previous.digest, revised.digest),
        cumulativeDiff: compare(f.article, draft, f.draft.ref.digest, revised.digest),
      })
    ).ref;
    previous = revised;
    previousBody = draft;
  }
  await revision('The the guide!!');
  first = prior;
  await revision('The the guide!');
  const pkg = await execute('organic', 'sealPackage', {
    articleRef: previous,
    reviewRef: f.reviewed.ref,
    dispositionsRef: f.resolved.ref,
    applicabilityRef: prior,
    input: input(),
  });
  const embedded = require('../services/atlasMissionReview').createMissionReview({
    reader,
    resolveSelection: ({ actorId }) => ({
      ...scope, actorId, objectiveRef: objective,
      selection: { drafts: [f.draft.ref, previous], reviews: [f.reviewed.ref],
        dispositions: [f.resolved.ref], publicationPackages: [pkg.ref] },
      permissions: ['atlas.mission.read', 'atlas.evidence.read', 'atlas.paige.read'],
    }),
  }).open('manager', scope);
  const current = (await embedded.load()).packages[0];
  assert.equal(current.reviewBasis, 'cosmetic carry-forward');
  assert.deepEqual(current.blockers, []);
  const approvalRef = await approve('organic', pkg.ref);
  await execute('organic', 'invalidate', {
    decisionRef: first,
    invalidationId: next(),
    reason: 'Earlier proof withdrawn',
    at: AT,
  });
  const pilot = createAtlasReadOnlyPilot(reader);
  const inspection = await pilot.read('client', {
    missionId: scope.missionId,
    physicalId: pkg.ref.physicalId,
    action: 'package.inspect',
  });
  assert.equal(inspection.reason, 'review_applicability_invalidated');
  const withdrawn = (await embedded.load()).packages[0];
  assert.equal(withdrawn.approvalStatus, 'invalidated');
  assert.equal(withdrawn.approvalReady, false);
  await assert.rejects(execute('organic', 'handoff', { packageRef: pkg.ref, approvalRef }), /invalidated/);
  assert.equal(
    (
      await pilot.read('admin', {
        missionId: scope.missionId,
        physicalId: approvalRef.physicalId,
        action: 'artifact.read',
      })
    ).ref.digest,
    approvalRef.digest,
  );
  await revision('The the guide.');
});

test('protected contacts never authorize outreach and stale or blocked assessments cannot seal', async () => {
  const f = await earnedFixture({ governor: 'pause' });
  const summary = await createAtlasReadOnlyPilot(reader).read('manager', {
    action: 'artifact.read',
    missionId: scope.missionId,
    physicalId: f.contact.ref.physicalId,
  });
  assert.equal(summary.detailRestricted, true);
  assert.doesNotMatch(JSON.stringify([summary, f.contact]), /editor@|Hidden|professionalRouteRef/);
  await assert.rejects(
    execute('earned', 'sealPackage', { refs: f.refs, input: input() }),
    /safety_assessment_blocked/,
  );
  const clear = await earnedFixture();
  await assert.rejects(
    execute('earned', 'sealPackage', { refs: clear.refs, input: input() }, null, {
      checkSafetyCurrent: () => false,
    }),
    /safety_assessment_stale/,
  );
  await assert.rejects(
    execute('earned', 'sealPackage', {
      refs: { ...clear.refs, authorizationRef: clear.contact.ref },
      input: input(),
    }),
    /scope|mismatch|invalid/,
  );
  assert.equal(guard.attempts(), 0);
});

// Reuse actual Stage D commands, fenced grants and the same isolated SELECT-only reader.
require('./atlasMissionReviewAcceptance')({
  getFixture: () => ({reader, admin, objective, scope, store}),
  organicFixture, earnedFixture, input, execute, grant, invoke, write, evidence, guard,
});

require('./atlasMeasurementReviewAcceptance')({
  getFixture: () => ({ reader, admin, objective, scope, store }),
  organicFixture, qualify, write, evidence, guard,
});
