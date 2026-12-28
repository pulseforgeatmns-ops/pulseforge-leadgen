'use strict';

// Internal persistence facade only. No route, Max session, provider, or send path
// imports this module. Identity and CRM evidence are trusted server inputs.
const { randomUUID, createHash } = require('node:crypto');
const { assertAuthorizedClientSwitch } = require('../utils/tenantAuthorization');
const { governedContactReason } = require('../utils/governedContactEligibility');
const { canonicalOutboundEmailIneligibilityReason } = require('../utils/canonicalEmailEligibility');
const contract = require('../packages/living-workspace/GovernedDraftContract');

const WRITE_ROLES = new Set(['admin', 'manager']);
const READ_ROLES = new Set(['admin', 'manager']);
const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[1-8][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i;
const KEY = /^[A-Za-z0-9][A-Za-z0-9._:-]{0,159}$/;
const HEX = /^[a-f0-9]{64}$/;
const hash = value => createHash('sha256').update(contract.canonicalJson(value), 'utf8').digest('hex');
const evidenceDigest = evidence => hash({ domain: 'living_workspace_recipient_evidence.v1', evidence });
const error = code => Object.assign(new Error(code), { domainCode: code });
const fail = code => ({ ok: false, code });
const iso = value => new Date(value).toISOString();

function authorize(context, mode) {
  const user = context?.user;
  if (context?.source !== 'server_session' || context?.authenticated !== true || !user?.id)
    throw error('unauthenticated');
  if (user.active === false || context.impersonation?.active === true) throw error('forbidden');
  const tenantId = String(context.activeTenantId ?? '');
  if (!/^[1-9]\d*$/.test(tenantId) || !Number.isSafeInteger(Number(tenantId))
    || !Number.isSafeInteger(Number(user.id)) || Number(user.id) < 1
    || !assertAuthorizedClientSwitch(user, tenantId).ok) throw error('forbidden');
  const roles = mode === 'write' ? WRITE_ROLES : READ_ROLES;
  if (!roles.has(user.role)) throw error('forbidden');
  if (user.role !== 'admin' && String(user.client_id ?? '') !== tenantId)
    throw error('forbidden');
  return { tenantId, actorId: String(user.id), role: user.role };
}

function artifactFromRow(row) {
  if (!row) return null;
  return { kind: contract.ARTIFACT_KIND, id: row.id, tenantId: String(row.tenant_id),
    originActorId: String(row.origin_actor_id), missionRef: row.mission_ref,
    recipientRef: row.recipient_ref, currentRevisionId: row.current_revision_id,
    createdAt: iso(row.created_at), updatedAt: iso(row.updated_at), provenance: row.provenance };
}
function revisionFromRow(row) {
  if (!row) return null;
  return { kind: contract.REVISION_KIND, id: row.id, artifactId: row.artifact_id,
    tenantId: String(row.tenant_id), number: row.revision_number,
    previousRevisionId: row.previous_revision_id, contentDigest: row.content_digest,
    content: row.content, recipientEvidence: row.recipient_evidence,
    authorActorId: String(row.author_actor_id), createdAt: iso(row.created_at),
    provenance: row.provenance };
}
function receiptFromRow(row) {
  if (!row) return null;
  return { kind: contract.RECEIPT_KIND, id: row.id, tenantId: String(row.tenant_id),
    artifactId: row.artifact_id, revisionId: row.revision_id,
    contentDigest: row.content_digest, recipientRef: row.recipient_ref,
    recipientEvidenceVersion: row.recipient_evidence_version,
    recipientEvidenceDigest: row.recipient_evidence_digest,
    reviewerActorId: String(row.reviewer_actor_id), reviewerRole: row.reviewer_role,
    decision: row.decision, reviewedAt: iso(row.reviewed_at),
    authorityScope: row.authority_scope, sendAuthority: row.send_authority };
}

function missingEvidence(tenantId) {
  return { tenantId, crmProspectId: null, address: null, verification: 'missing',
    eligibility: 'unknown', eligibilityReason: null, evidenceVersion: null,
    source: 'canonical_crm_read' };
}

// The default reader uses only canonical CRM rows and no enrichment/provider.
// An injected reader can be used in isolated tests; it must honor the same
// scoped, locked snapshot contract.
async function readCanonicalCrmEvidence({ db, tenantId, recipientRef, lock = false,
  snapshotReader = null }) {
  if (recipientRef == null) return missingEvidence(tenantId);
  if (!UUID.test(String(recipientRef))) throw error('invalid_recipient');
  const lockSql = lock ? ' FOR SHARE' : '';
  const snapshot = snapshotReader
    ? await snapshotReader({ db, tenantId, recipientRef, lock }) : null;
  const result = snapshot ? null : await db.query(`SELECT to_jsonb(p) AS record FROM prospects p
    WHERE p.client_id=$1 AND p.id=$2::uuid${lockSql}`, [Number(tenantId), recipientRef]);
  const row = snapshot ? snapshot.row : result.rows[0]?.record;
  if (!row) throw error('recipient_unavailable');
  let company = null;
  if (row.company_id) {
    const related = snapshot ? null : await db.query(`SELECT to_jsonb(c) AS record FROM companies c
      WHERE c.client_id=$1 AND c.id=$2::uuid${lockSql}`, [Number(tenantId), row.company_id]);
    company = snapshot ? snapshot.company : related.rows[0]?.record || null;
    if (!company) throw error('recipient_unavailable');
  }
  const crm = { ...row, company_domain: company?.domain || null,
    company_website: company?.website || null };
  const verified = row.email_verified === true
    && ['valid', 'verified'].includes(String(row.email_status || '').toLowerCase());
  let reason = canonicalOutboundEmailIneligibilityReason(crm);
  if (!reason) {
    try { reason = governedContactReason(crm, { tenantId }); }
    catch { reason = 'tenant_policy_unavailable'; }
  }
  const eligibility = !row.email ? 'unknown' : reason ? 'blocked' : verified ? 'eligible' : 'unknown';
  const version = hash({ domain: 'living_workspace_crm_evidence.v1', tenantId,
    eligibilityPolicy: 'canonical_outbound_email+governed_contact.v1',
    row, company, eligibility, reason });
  const evidence = { tenantId, crmProspectId: String(row.id),
    address: row.email ? String(row.email) : null,
    verification: verified ? 'verified' : 'unverified', eligibility,
    eligibilityReason: reason || null, evidenceVersion: version,
    source: 'canonical_crm_read' };
  if (!contract.validRecipientEvidence(evidence, tenantId)) throw error('crm_evidence_unavailable');
  return evidence;
}

async function audit(db, { scope, artifactId, event, revision = null,
  receipt = null, requestKey = null, reasonCode = null }) {
  await db.query(`INSERT INTO living_workspace_email_audit
    (tenant_id,artifact_id,revision_id,content_digest,recipient_ref,
      recipient_evidence_version,recipient_evidence_digest,actor_id,event,
      decision,receipt_id,request_key,reason_code)
    VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13)`, [
    Number(scope.tenantId), artifactId, revision?.id || receipt?.revisionId || null,
    revision?.contentDigest || receipt?.contentDigest || null,
    receipt?.recipientRef || revision?.recipientEvidence.crmProspectId || null,
    receipt?.recipientEvidenceVersion || revision?.recipientEvidence.evidenceVersion || null,
    receipt?.recipientEvidenceDigest || (revision ? evidenceDigest(revision.recipientEvidence) : null),
    Number(scope.actorId), event, receipt?.decision || null, receipt?.id || null,
    requestKey, reasonCode,
  ]);
}

function createGovernedDraftService({ pool, evidenceReader = readCanonicalCrmEvidence,
  clock = () => new Date(), uuid = randomUUID, transactionRunner = null } = {}) {
  if (!pool || typeof pool.connect !== 'function' || typeof pool.query !== 'function')
    throw new Error('An injected PostgreSQL pool is required');
  if (transactionRunner !== null && typeof transactionRunner !== 'function')
    throw new Error('transactionRunner must be a function');

  async function transaction(fn) {
    // A trusted gateway may pin every service query to its already-open outer
    // transaction. The gateway owns nonce, domain and audit commit together.
    if (transactionRunner) return transactionRunner(fn);
    const db = await pool.connect();
    let open = false;
    try {
      await db.query('BEGIN ISOLATION LEVEL READ COMMITTED'); open = true;
      await db.query("SET LOCAL lock_timeout='5s'");
      await db.query("SET LOCAL statement_timeout='10s'");
      const result = await fn(db);
      await db.query('COMMIT'); open = false;
      return result;
    } catch (cause) {
      if (open) await db.query('ROLLBACK');
      throw cause;
    } finally { db.release(); }
  }
  async function run(fn) {
    try { return await fn(); }
    catch (cause) {
      if (cause.domainCode) return fail(cause.domainCode);
      if (cause.code === '23505') return fail('idempotency_conflict');
      if (cause.code === '23503' || cause.code === '23514') return fail('invalid_reference');
      return fail('storage_unavailable');
    }
  }
  async function assertTenant(db, scope) {
    const result = await db.query(`SELECT id FROM clients WHERE id=$1 AND active=true
      AND COALESCE(operator_switchable,true)=true`, [Number(scope.tenantId)]);
    if (!result.rows.length) throw error('forbidden');
    const actor = await db.query(`SELECT id,client_id,role,active FROM users WHERE id=$1`,
      [Number(scope.actorId)]);
    const current = actor.rows[0];
    if (!current || current.active !== true || current.role !== scope.role
      || (current.role !== 'admin' && String(current.client_id ?? '') !== scope.tenantId)
      || !assertAuthorizedClientSwitch(current, scope.tenantId).ok)
      throw error('forbidden');
  }
  async function artifactRow(db, scope, artifactId, lock = false) {
    const found = await db.query(`SELECT * FROM living_workspace_email_drafts
      WHERE tenant_id=$1 AND id=$2${lock ? ' FOR UPDATE' : ''}`,
    [Number(scope.tenantId), artifactId]);
    if (!found.rows.length) throw error('unavailable');
    const artifact = artifactFromRow(found.rows[0]);
    if (!contract.validArtifact(artifact)) throw error('invalid_stored_artifact');
    return { row: found.rows[0], artifact };
  }
  async function revisionRow(db, scope, artifact, revisionId) {
    if (!revisionId) return null;
    const found = await db.query(`SELECT * FROM living_workspace_email_revisions
      WHERE tenant_id=$1 AND artifact_id=$2 AND id=$3`,
    [Number(scope.tenantId), artifact.id, revisionId]);
    const revision = revisionFromRow(found.rows[0]);
    if (!contract.validRevision(revision, artifact)) throw error('invalid_stored_revision');
    return revision;
  }
  async function currentEvidence(db, scope, recipientRef, lock = false) {
    let evidence;
    try { evidence = await evidenceReader({ db, tenantId: scope.tenantId, recipientRef, lock }); }
    catch (cause) {
      if (cause.domainCode) throw cause;
      throw error('crm_evidence_unavailable');
    }
    if (!contract.validRecipientEvidence(evidence, scope.tenantId)
      || evidence.crmProspectId !== recipientRef)
      throw error('crm_evidence_unavailable');
    return evidence;
  }
  function scopeFor(context, mode) { return authorize(context, mode); }
  function requireKey(value) { if (!KEY.test(String(value || ''))) throw error('invalid_request'); return String(value); }

  async function createDraft({ context, missionRef = null, provenance,
    idempotencyKey } = {}) { return run(async () => {
    const scope = scopeFor(context, 'write');
    const key = requireKey(idempotencyKey);
    if (missionRef != null && (typeof missionRef !== 'string'
      || !missionRef.startsWith(`${scope.tenantId}:executable_mission:`))) throw error('invalid_request');
    const source = provenance || { kind: 'operator_authored', sourceRef: null };
    const requestDigest = hash({ domain: 'lw_create.v1', tenantId: scope.tenantId,
      actorId: scope.actorId, missionRef, provenance: source });
    return transaction(async db => {
      await assertTenant(db, scope);
      const existing = await db.query(`SELECT * FROM living_workspace_email_drafts
        WHERE tenant_id=$1 AND origin_actor_id=$2 AND create_request_key=$3`,
      [Number(scope.tenantId), Number(scope.actorId), key]);
      if (existing.rows.length) return existing.rows[0].create_request_digest === requestDigest
        ? { ok: true, replayed: true, artifact: artifactFromRow(existing.rows[0]) }
        : fail('idempotency_conflict');
      if (missionRef) {
        const missionId = missionRef.slice(`${scope.tenantId}:executable_mission:`.length);
        const mission = await db.query(`SELECT id FROM acquisition_missions
          WHERE id=$1 AND tenant_id=$2`, [missionId, scope.tenantId]);
        if (!mission.rows.length) throw error('unavailable_reference');
      }
      const at = iso(clock());
      const artifact = contract.createDraftArtifact({ id: `lwd:${uuid()}`,
        tenantId: scope.tenantId, originActorId: scope.actorId,
        missionRef, createdAt: at, provenance: source });
      if (!artifact) throw error('invalid_request');
      const inserted = await db.query(`INSERT INTO living_workspace_email_drafts
        (tenant_id,id,origin_actor_id,mission_ref,recipient_ref,current_revision_id,
          created_at,updated_at,provenance,create_request_key,create_request_digest)
        VALUES ($1,$2,$3,$4,NULL,NULL,$5,$5,$6::jsonb,$7,$8)
        ON CONFLICT (tenant_id,origin_actor_id,create_request_key) DO NOTHING RETURNING *`,
      [Number(scope.tenantId), artifact.id, Number(scope.actorId), missionRef,
        at, JSON.stringify(source), key, requestDigest]);
      if (!inserted.rows.length) {
        const prior = await db.query(`SELECT * FROM living_workspace_email_drafts
          WHERE tenant_id=$1 AND origin_actor_id=$2 AND create_request_key=$3`,
        [Number(scope.tenantId), Number(scope.actorId), key]);
        return prior.rows[0]?.create_request_digest === requestDigest
          ? { ok: true, replayed: true, artifact: artifactFromRow(prior.rows[0]) }
          : fail('idempotency_conflict');
      }
      await audit(db, { scope, artifactId: artifact.id, event: 'created', requestKey: key });
      return { ok: true, artifact };
    });
  }); }

  async function appendInside(db, { scope, artifact, previousRevision, content,
    recipientRef, provenance, key, requestDigest, event }) {
    const evidence = await currentEvidence(db, scope, recipientRef, true);
    const result = contract.appendDraftRevision({ artifact, previousRevision,
      content, recipientEvidence: evidence, authorActorId: scope.actorId,
      createdAt: iso(clock()), provenance });
    if (!result) throw error('invalid_revision');
    const { revision, artifact: next } = result;
    await db.query(`INSERT INTO living_workspace_email_revisions
      (tenant_id,artifact_id,id,revision_number,previous_revision_id,content,
        content_digest,recipient_evidence,author_actor_id,created_at,provenance,
        mutation_key,mutation_digest)
      VALUES ($1,$2,$3,$4,$5,$6::jsonb,$7,$8::jsonb,$9,$10,$11::jsonb,$12,$13)`,
    [Number(scope.tenantId), artifact.id, revision.id, revision.number,
      revision.previousRevisionId, JSON.stringify(revision.content), revision.contentDigest,
      JSON.stringify(evidence), Number(scope.actorId), revision.createdAt,
      JSON.stringify(provenance), key, requestDigest]);
    const changed = await db.query(`UPDATE living_workspace_email_drafts
      SET current_revision_id=$3,recipient_ref=$4::uuid,updated_at=$5
      WHERE tenant_id=$1 AND id=$2
        AND current_revision_id IS NOT DISTINCT FROM $6 RETURNING id`,
    [Number(scope.tenantId), artifact.id, revision.id, recipientRef,
      revision.createdAt, artifact.currentRevisionId]);
    if (changed.rows.length !== 1) throw error('stale_revision');
    await audit(db, { scope, artifactId: artifact.id, revision, event, requestKey: key });
    return { ok: true, artifact: next, revision };
  }

  async function appendRevision({ context, artifactId, expectedRevisionId,
    content, recipientRef = undefined, provenance, idempotencyKey } = {}) {
    return run(async () => {
      const scope = scopeFor(context, 'write');
      const key = requireKey(idempotencyKey);
      if (!(expectedRevisionId === null || (typeof expectedRevisionId === 'string' && HEX.test(expectedRevisionId)))
        || (recipientRef !== undefined && recipientRef !== null && !UUID.test(String(recipientRef)))
        || !contract.contentDigest(content)) throw error('invalid_request');
      if (recipientRef !== undefined && recipientRef !== null)
        recipientRef = String(recipientRef).toLowerCase();
      const source = provenance || { kind: 'operator_authored', sourceRef: null };
      const requestDigest = hash({ domain: 'lw_append.v1', artifactId,
        expectedRevisionId, content,
        recipientRef: recipientRef === undefined ? 'unchanged' : recipientRef,
        provenance: source });
      return transaction(async db => {
        await assertTenant(db, scope);
        const { artifact } = await artifactRow(db, scope, artifactId, true);
        const priorKey = await db.query(`SELECT * FROM living_workspace_email_revisions
          WHERE tenant_id=$1 AND artifact_id=$2 AND mutation_key=$3`,
        [Number(scope.tenantId), artifact.id, key]);
        if (priorKey.rows.length) return priorKey.rows[0].mutation_digest === requestDigest
          ? { ok: true, replayed: true, artifact, revision: revisionFromRow(priorKey.rows[0]) }
          : fail('idempotency_conflict');
        if (artifact.currentRevisionId !== expectedRevisionId) return fail('stale_revision');
        const prior = await revisionRow(db, scope, artifact, expectedRevisionId);
        const effectiveRecipientRef = recipientRef === undefined ? artifact.recipientRef : recipientRef;
        return appendInside(db, { scope, artifact, previousRevision: prior, content,
          recipientRef: effectiveRecipientRef, provenance: source, key, requestDigest,
          event: 'revision_created' });
      });
    });
  }

  async function refreshRecipientEvidence({ context, artifactId, expectedRevisionId,
    idempotencyKey } = {}) { return run(async () => {
    const scope = scopeFor(context, 'write'); const key = requireKey(idempotencyKey);
    if (typeof expectedRevisionId !== 'string' || !HEX.test(expectedRevisionId))
      throw error('invalid_request');
    const requestDigest = hash({ domain: 'lw_refresh.v1', artifactId,
      expectedRevisionId });
    return transaction(async db => {
      await assertTenant(db, scope);
      const { artifact } = await artifactRow(db, scope, artifactId, true);
      const priorKey = await db.query(`SELECT * FROM living_workspace_email_revisions
        WHERE tenant_id=$1 AND artifact_id=$2 AND mutation_key=$3`,
      [Number(scope.tenantId), artifact.id, key]);
      if (priorKey.rows.length) return priorKey.rows[0].mutation_digest === requestDigest
        ? { ok: true, replayed: true, artifact,
          revision: revisionFromRow(priorKey.rows[0]) }
        : fail('idempotency_conflict');
      if (!artifact.currentRevisionId || artifact.currentRevisionId !== expectedRevisionId)
        return fail('stale_revision');
      const prior = await revisionRow(db, scope, artifact, expectedRevisionId);
      const evidence = await currentEvidence(db, scope, artifact.recipientRef, true);
      if (evidenceDigest(evidence) === evidenceDigest(prior.recipientEvidence))
        return { ok: true, unchanged: true, artifact, revision: prior };
      return appendInside(db, { scope, artifact, previousRevision: prior,
        content: prior.content, recipientRef: artifact.recipientRef,
        provenance: { kind: 'operator_authored', sourceRef: null },
        key, requestDigest, event: 'evidence_refreshed' });
    });
  }); }

  async function getDraft({ context, artifactId } = {}) { return run(async () => {
    const scope = scopeFor(context, 'read');
    await assertTenant(pool, scope);
    const { artifact } = await artifactRow(pool, scope, artifactId);
    const revision = await revisionRow(pool, scope, artifact, artifact.currentRevisionId);
    return { ok: true, artifact, revision };
  }); }
  async function listDrafts({ context, limit = 25, before = null } = {}) { return run(async () => {
    const scope = scopeFor(context, 'read');
    await assertTenant(pool, scope);
    if (!Number.isInteger(limit) || limit < 1 || limit > 100) throw error('invalid_request');
    const cursor = before && typeof before.id === 'string' && !Number.isNaN(Date.parse(before.updatedAt))
      ? { id: before.id, at: before.updatedAt } : null;
    if (before && !cursor) throw error('invalid_request');
    const result = await pool.query(`SELECT * FROM living_workspace_email_drafts
      WHERE tenant_id=$1 AND ($2::timestamptz IS NULL
        OR (updated_at,id) < ($2::timestamptz,$3::text))
      ORDER BY updated_at DESC,id DESC LIMIT $4`,
    [Number(scope.tenantId), cursor?.at || null, cursor?.id || null, limit]);
    return { ok: true, artifacts: result.rows.map(artifactFromRow) };
  }); }
  async function listRevisions({ context, artifactId, limit = 50,
    beforeNumber = null } = {}) { return run(async () => {
    const scope = scopeFor(context, 'read');
    await assertTenant(pool, scope);
    if (!Number.isInteger(limit) || limit < 1 || limit > 100
      || (beforeNumber !== null && (!Number.isInteger(beforeNumber) || beforeNumber < 1)))
      throw error('invalid_request');
    await artifactRow(pool, scope, artifactId);
    const result = await pool.query(`SELECT * FROM living_workspace_email_revisions
      WHERE tenant_id=$1 AND artifact_id=$2
        AND ($3::integer IS NULL OR revision_number < $3)
      ORDER BY revision_number DESC LIMIT $4`,
    [Number(scope.tenantId), artifactId, beforeNumber, limit]);
    return { ok: true, revisions: result.rows.map(revisionFromRow) };
  }); }
  async function listContentReviews({ context, artifactId, limit = 50,
    before = null } = {}) { return run(async () => {
    const scope = scopeFor(context, 'read');
    await assertTenant(pool, scope);
    if (!Number.isInteger(limit) || limit < 1 || limit > 100) throw error('invalid_request');
    const cursor = before && typeof before.id === 'string' && HEX.test(before.id)
      && !Number.isNaN(Date.parse(before.reviewedAt))
      ? { id: before.id, at: before.reviewedAt } : null;
    if (before && !cursor) throw error('invalid_request');
    await artifactRow(pool, scope, artifactId);
    const result = await pool.query(`SELECT * FROM living_workspace_email_content_reviews
      WHERE tenant_id=$1 AND artifact_id=$2 AND ($3::timestamptz IS NULL
        OR (reviewed_at,id) < ($3::timestamptz,$4::char(64)))
      ORDER BY reviewed_at DESC,id DESC LIMIT $5`,
    [Number(scope.tenantId), artifactId, cursor?.at || null, cursor?.id || null, limit]);
    return { ok: true, reviews: result.rows.map(receiptFromRow) };
  }); }
  async function getReadiness({ context, artifactId } = {}) { return run(async () => {
    const scope = scopeFor(context, 'read');
    await assertTenant(pool, scope);
    const { artifact } = await artifactRow(pool, scope, artifactId);
    const revision = await revisionRow(pool, scope, artifact, artifact.currentRevisionId);
    if (!revision) return { ok: true, readiness: { state: 'missing_information', blockers: ['revision_required'] } };
    const evidence = await currentEvidence(pool, scope, artifact.recipientRef);
    const rows = await pool.query(`SELECT * FROM living_workspace_email_content_reviews
      WHERE tenant_id=$1 AND artifact_id=$2 AND revision_id=$3`,
    [Number(scope.tenantId), artifact.id, revision.id]);
    const readiness = contract.deriveDraftReadiness({ artifact, revision,
      currentEvidence: evidence, receipts: rows.rows.map(receiptFromRow) });
    return { ok: true, readiness, revisionId: revision.id,
      evidenceVersion: evidence.evidenceVersion };
  }); }

  async function submitContentReview({ context, artifactId, expectedRevisionId,
    expectedContentDigest, expectedRecipientRef, expectedEvidenceVersion,
    expectedEvidenceDigest, decision, action, idempotencyKey } = {}) {
    return run(async () => {
      const scope = scopeFor(context, 'write');
      if (context.humanControl !== true || action !== 'approve_content_review'
        || decision !== 'approved') throw error('unauthorized_review');
      const key = requireKey(idempotencyKey);
      return transaction(async db => {
        await assertTenant(db, scope);
        const { artifact } = await artifactRow(db, scope, artifactId, true);
        const existing = await db.query(`SELECT * FROM living_workspace_email_content_reviews
          WHERE tenant_id=$1 AND artifact_id=$2 AND
            (revision_id=$3 OR review_request_key=$4)`,
        [Number(scope.tenantId), artifact.id, expectedRevisionId, key]);
        if (existing.rows.length) return refuse(db, scope, artifact.id,
          'duplicate_review', key);
        if (!expectedRevisionId || artifact.currentRevisionId !== expectedRevisionId)
          return refuse(db, scope, artifact.id, 'stale_review', key);
        const revision = await revisionRow(db, scope, artifact, expectedRevisionId);
        const evidence = await currentEvidence(db, scope, artifact.recipientRef, true);
        if (revision.contentDigest !== expectedContentDigest
          || artifact.recipientRef !== expectedRecipientRef
          || evidence.evidenceVersion !== expectedEvidenceVersion
          || evidenceDigest(evidence) !== expectedEvidenceDigest)
          return refuse(db, scope, artifact.id, 'stale_review', key, revision);
        const outcome = contract.createContentReviewReceipt({ artifact, revision,
          currentEvidence: evidence, reviewer: { tenantId: scope.tenantId,
            actorId: scope.actorId, role: scope.role, authorized: true,
            source: 'authenticated_human_control' }, reviewedAt: iso(clock()),
          existingReceipts: [], action });
        if (!outcome.ok) return refuse(db, scope, artifact.id,
          'stale_review', key, revision);
        const receipt = outcome.receipt;
        await db.query(`INSERT INTO living_workspace_email_content_reviews
          (tenant_id,artifact_id,id,revision_id,content_digest,recipient_ref,
            recipient_evidence_version,recipient_evidence_digest,reviewer_actor_id,
            reviewer_role,decision,reviewed_at,authority_scope,send_authority,
            review_request_key)
          VALUES ($1,$2,$3,$4,$5,$6::uuid,$7,$8,$9,$10,$11,$12,$13,$14,$15)`,
        [Number(scope.tenantId), artifact.id, receipt.id, receipt.revisionId,
          receipt.contentDigest, receipt.recipientRef, receipt.recipientEvidenceVersion,
          receipt.recipientEvidenceDigest, Number(scope.actorId), receipt.reviewerRole,
          receipt.decision, receipt.reviewedAt, receipt.authorityScope,
          receipt.sendAuthority, key]);
        await audit(db, { scope, artifactId: artifact.id, revision,
          receipt, event: 'review_approved', requestKey: key });
        return { ok: true, receipt };
      });
    });
  }
  async function refuse(db, scope, artifactId, code, key, revision = null) {
    await audit(db, { scope, artifactId, event: 'review_refused',
      revision, requestKey: key, reasonCode: code });
    return fail(code);
  }

  return Object.freeze({ createDraft, getDraft, listDrafts, appendRevision,
    refreshRecipientEvidence, getReadiness, submitContentReview,
    listRevisions, listContentReviews });
}

module.exports = { createGovernedDraftService, readCanonicalCrmEvidence,
  artifactFromRow, revisionFromRow, receiptFromRow };
