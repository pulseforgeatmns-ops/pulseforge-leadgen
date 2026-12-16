'use strict';

// Inactive, separately hosted gateway. The caller proof and session facts must
// come from independent trusted adapters, never from HTTP request fields.
const { createHash } = require('node:crypto');
const { createGovernedDraftService, readCanonicalCrmEvidence } = require('../../services/livingWorkspaceGovernedDraftService');
const draft = require('../../packages/living-workspace/GovernedDraftContract');
const evidence = require('../../packages/living-workspace/GovernedDraftIssuerEvidenceContract');

const hash = value => createHash('sha256').update(draft.canonicalJson(value)).digest('hex');
const evidenceHash = value => hash({ domain: 'living_workspace_recipient_evidence.v1', evidence: value });
const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[1-8][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i;

function exact(value, keys) {
  return value && typeof value === 'object' && !Array.isArray(value)
    && Object.keys(value).sort().join('|') === keys.slice().sort().join('|');
}
function cursor(value, type) {
  if (value === null) return null;
  try {
    const bytes = Buffer.from(value, 'base64url');
    if (bytes.toString('base64url') !== value) return undefined;
    const parsed = JSON.parse(bytes.toString('utf8'));
    if (type === 'number') return Number.isInteger(parsed) && parsed > 0 ? parsed : undefined;
    return exact(parsed, type === 'draft' ? ['id', 'updatedAt'] : ['id', 'reviewedAt'])
      ? parsed : undefined;
  } catch { return undefined; }
}
function pinnedPool(db) {
  return { query: (...args) => db.query(...args), connect: async () => ({
    query: (...args) => db.query(...args), release() {},
  }) };
}
async function lockedSnapshot({ db, tenantId, recipientRef }) {
  const result = await db.query(`SELECT living_workspace_gateway_crm_snapshot($1,$2::uuid) AS snapshot`,
    [Number(tenantId), recipientRef]);
  return result.rows[0]?.snapshot || { row: null, company: null };
}
const gatewayEvidenceReader = params => readCanonicalCrmEvidence({
  ...params, snapshotReader: lockedSnapshot });
function contextFrom(claim) {
  return { source: 'server_session', authenticated: true,
    user: { id: Number(claim.actorId), role: claim.role,
      client_id: claim.role === 'admin' ? null : Number(claim.tenantId), active: true },
    activeTenantId: claim.tenantId, humanControl: claim.operation === 'submitContentReview' };
}
function keyFrom(row) {
  return { state: row.state, publicKey: row.public_key_pem,
    notBefore: Number(row.not_before), signingNotAfter: Number(row.signing_not_after),
    notAfter: Number(row.not_after) };
}
async function boundedSessionResolve(sessionAuthority, claim, sessionRef, db) {
  let timer;
  try {
    return await Promise.race([
      sessionAuthority.resolve({ claim, sessionRef, db }),
      new Promise((_, reject) => {
        timer = setTimeout(() => reject(refused('session_unavailable')), 3000);
      }),
    ]);
  } finally { clearTimeout(timer); }
}

function createGovernedDraftGateway({ pool, callerAuthority, sessionAuthority,
  clock = () => Date.now(), enabled = false } = {}) {
  if (!pool?.connect || !callerAuthority?.consume || !sessionAuthority?.resolve)
    throw new Error('gateway_trust_dependencies_required');
  if (!Number.isInteger(pool.options?.connectionTimeoutMillis)
    || pool.options.connectionTimeoutMillis < 1
    || pool.options.connectionTimeoutMillis > 5000)
    throw new Error('gateway_bounded_pool_required');
  if (typeof clock !== 'function') throw new Error('gateway_clock_required');
  async function execute({ callerProof, envelope, args = {}, sessionRef = null } = {}) {
    if (!enabled) return { ok: false, code: 'gateway_disabled' };
    if (!callerAuthority.consume(callerProof)) return { ok: false, code: 'unauthenticated_caller' };
    const claim = evidence.decodeCanonical(envelope?.payload);
    if (!claim || !evidence.validClaim(claim, clock()) || !exact(args, expectedArgs(claim.operation)))
      return { ok: false, code: 'authorization_refused' };
    const db = await pool.connect();
    let open = false;
    try {
      await db.query('BEGIN ISOLATION LEVEL READ COMMITTED'); open = true;
      await db.query("SET LOCAL lock_timeout='5s'");
      await db.query("SET LOCAL statement_timeout='10s'");
      await db.query("SET LOCAL transaction_timeout='15s'");
      const identity = await db.query('SELECT current_user AS role');
      if (identity.rows[0]?.role !== 'lw_gateway_runtime') throw refused('gateway_role_mismatch');
      const keyRows = await db.query(`SELECT * FROM living_workspace_gateway_public_keys WHERE kid=$1`, [claim.kid]);
      const facts = await boundedSessionResolve(sessionAuthority, claim, sessionRef, db);
      if (!facts || facts.requestId !== claim.requestId || !evidence.verifyEnvelope(envelope, {
        keys: { [claim.kid]: keyRows.rows[0] ? keyFrom(keyRows.rows[0]) : null },
        expected: { ...facts, operation: claim.operation, scope: claim.scope }, now: clock(),
      })) throw refused();
      // The issuer is trusted only for the signed session correlation. The
      // session adapter must independently attest current session and actor.
      const actor = await db.query('SELECT id,client_id,role,active FROM users WHERE id=$1',
        [Number(claim.actorId)]);
      const tenant = await db.query(`SELECT id FROM clients WHERE id=$1 AND active=true
        AND COALESCE(operator_switchable,true)=true`, [Number(claim.tenantId)]);
      if (!tenant.rows.length || !actor.rows.length || actor.rows[0].active !== true
        || actor.rows[0].role !== claim.role
        || (claim.role === 'manager' && String(actor.rows[0].client_id) !== claim.tenantId))
        throw refused();
      if (!await scopeMatches(db, claim, args)) throw refused();
      const consumed = await db.query(`INSERT INTO living_workspace_gateway_claims
        (issuer,kid,nonce,tenant_id,actor_id,operation,artifact_id,request_id,human_event_id)
        VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9) ON CONFLICT DO NOTHING RETURNING nonce`,
      [claim.issuer, claim.kid, claim.nonce, Number(claim.tenantId), Number(claim.actorId),
        claim.operation, claim.scope.artifactId, claim.requestId, claim.humanEventId]);
      if (consumed.rowCount !== 1) throw refused('replayed_claim');
      if (claim.operation === 'submitContentReview') {
        const human = await db.query(`INSERT INTO living_workspace_gateway_human_events
          (event_id,issuer,kid,nonce,tenant_id,actor_id,artifact_id)
          VALUES ($1,$2,$3,$4,$5,$6,$7) ON CONFLICT DO NOTHING RETURNING event_id`,
        [claim.humanEventId, claim.issuer, claim.kid, claim.nonce,
          Number(claim.tenantId), Number(claim.actorId), claim.scope.artifactId]);
        if (human.rowCount !== 1) throw refused('replayed_human_event');
      }
      const service = createGovernedDraftService({ pool: pinnedPool(db),
        transactionRunner: fn => fn(db),
        evidenceReader: gatewayEvidenceReader,
        uuid: () => claim.scope.artifactId?.slice(4),
        clock: () => new Date(clock()) });
      const result = await invoke(service, claim, args);
      // A database failure can leave the transaction aborted. Never commit a
      // nonce/audit independently of an uncertain domain operation.
      if (result.code === 'storage_unavailable' || result.code === 'invalid_reference')
        throw refused('operation_failed');
      if (!result.ok) throw refused(result.code || 'operation_refused');
      await db.query(`INSERT INTO living_workspace_gateway_audit
        (issuer,kid,nonce,tenant_id,actor_id,operation,artifact_id,request_id,outcome)
        VALUES ($1,$2,$3,$4,$5,$6,$7,$8,'committed')`,
      [claim.issuer, claim.kid, claim.nonce, Number(claim.tenantId), Number(claim.actorId),
        claim.operation, claim.scope.artifactId, claim.requestId]);
      await db.query('COMMIT'); open = false;
      return result;
    } catch (cause) {
      if (open) { try { await db.query('ROLLBACK'); } catch {} }
      return { ok: false, code: cause.gatewayCode || 'gateway_unavailable' };
    } finally { db.release(); }
  }
  return Object.freeze({ execute });
}
function refused(code = 'authorization_refused') {
  return Object.assign(new Error(code), { gatewayCode: code });
}
function expectedArgs(op) {
  switch (op) {
    case 'createDraft': return [];
    case 'appendRevision': return ['content'];
    default: return [];
  }
}
async function scopeMatches(db, claim, args) {
  const s = claim.scope;
  if (['listDrafts','listRevisions','listContentReviews'].includes(claim.operation)
    && cursor(s.pageBefore, claim.operation === 'listDrafts' ? 'draft'
      : claim.operation === 'listRevisions' ? 'number' : 'review') === undefined) return false;
  if (claim.operation === 'createDraft') return /^lwd:[0-9a-f-]{36}$/i.test(s.artifactId)
    && UUID.test(s.artifactId.slice(4));
  if (claim.operation === 'appendRevision') {
    if (draft.contentDigest(args.content) !== s.contentDigest
      || (s.recipientEvidenceVersion === null) !== (s.recipientEvidenceDigest === null))
      return false;
    if (s.recipientEvidenceVersion !== null) {
      const current = await gatewayEvidenceReader({ db, tenantId: claim.tenantId,
        recipientRef: s.recipientRef, lock: true });
      return current.evidenceVersion === s.recipientEvidenceVersion
        && evidenceHash(current) === s.recipientEvidenceDigest;
    }
    return true;
  }
  if (claim.operation === 'refreshRecipientEvidence' || claim.operation === 'submitContentReview') {
    const found = await db.query(`SELECT d.current_revision_id,d.recipient_ref,
      r.content_digest FROM living_workspace_email_drafts d
      JOIN living_workspace_email_revisions r ON r.tenant_id=d.tenant_id
        AND r.artifact_id=d.id AND r.id=d.current_revision_id
      WHERE d.tenant_id=$1 AND d.id=$2`, [Number(claim.tenantId), s.artifactId]);
    const row = found.rows[0];
    if (!row || row.current_revision_id !== s.revisionId
      || String(row.recipient_ref) !== s.recipientRef) return false;
    if (claim.operation === 'submitContentReview' && row.content_digest !== s.contentDigest)
      return false;
    const current = await gatewayEvidenceReader({ db, tenantId: claim.tenantId,
      recipientRef: s.recipientRef, lock: true });
    return current.evidenceVersion === s.recipientEvidenceVersion
      && evidenceHash(current) === s.recipientEvidenceDigest;
  }
  return true;
}
async function invoke(service, claim, args) {
  const s = claim.scope; const context = contextFrom(claim);
  const common = { context, artifactId: s.artifactId };
  switch (claim.operation) {
    case 'createDraft': return service.createDraft({ context, missionRef: s.missionRef,
      idempotencyKey: s.idempotencyKey });
    case 'getDraft': return service.getDraft(common);
    case 'getReadiness': return service.getReadiness(common);
    case 'listDrafts': return service.listDrafts({ context, limit: s.pageLimit,
      before: cursor(s.pageBefore, 'draft') });
    case 'appendRevision': return service.appendRevision({ ...common,
      expectedRevisionId: s.revisionId, content: args.content,
      recipientRef: s.recipientRef, idempotencyKey: s.idempotencyKey });
    case 'refreshRecipientEvidence': return service.refreshRecipientEvidence({ ...common,
      expectedRevisionId: s.revisionId, idempotencyKey: s.idempotencyKey });
    case 'listRevisions': return service.listRevisions({ ...common, limit: s.pageLimit,
      beforeNumber: cursor(s.pageBefore, 'number') });
    case 'listContentReviews': return service.listContentReviews({ ...common,
      limit: s.pageLimit, before: cursor(s.pageBefore, 'review') });
    case 'submitContentReview': return service.submitContentReview({ ...common,
      expectedRevisionId: s.revisionId, expectedContentDigest: s.contentDigest,
      expectedRecipientRef: s.recipientRef,
      expectedEvidenceVersion: s.recipientEvidenceVersion,
      expectedEvidenceDigest: s.recipientEvidenceDigest,
      decision: 'approved', action: 'approve_content_review',
      idempotencyKey: s.idempotencyKey });
    default: return { ok: false, code: 'unsupported_operation' };
  }
}
module.exports = Object.freeze({ createGovernedDraftGateway });
