#!/usr/bin/env node
'use strict';
/**
 * PAIGE-P0-004: case-level provenance investigation. STANDALONE: needs only the
 * deployed service's own `pg` module and DATABASE_URL, no repository files, so it
 * can be pasted into a Render shell as `node - [flags] <<'EOF' ... EOF`.
 *
 * READ ONLY. One BEGIN READ ONLY transaction, SELECT-only, statement timeout.
 * Communication bodies are read into memory solely to compute sha256 copy hashes
 * and are never printed; before output the report is checked against every
 * fetched body and the run fails closed if any body text would be shown.
 *
 * PROVISIONAL CLASSIFICATION: the original PAIGE-P0-002 v2 diagnostic predicates
 * (10 missing-variant, 5 copy-mismatch, 2 unclassified) could not be recovered in
 * this environment. Section `rawFacts` is classification-free; `cases` use this
 * script's own predicates and are labelled provisional. Nothing is forced to 15/5/2.
 *
 *   flags: --tenant N  --include-clean  --expect-copy-mismatch 5  --expect-unclassified 2  --expect-exceptions 15
 */
process.env.DOTENV_CONFIG_QUIET = 'true';
const { createHash } = require('node:crypto');
const { Pool } = require('pg');
const pool = new Pool({ connectionString: process.env.DATABASE_URL, ssl: String(process.env.DATABASE_SSL || '').toLowerCase() === 'false' ? false : { rejectUnauthorized: false } });

// --- approval content hash: byte-identical to packages/capabilities/contentPublication/approvalBinding.js ---
function stable(value) {
  if (Array.isArray(value)) return value.map(stable);
  if (value && typeof value === 'object') return Object.fromEntries(Object.keys(value).sort().map((k) => [k, stable(value[k])]));
  return value;
}
const hashOf = (value) => createHash('sha256').update(JSON.stringify(stable(value))).digest('hex');
const contentHash = (a) => hashOf({ id: a.id, tenantId: a.tenantId, clientId: a.clientId, platform: a.platform, body: a.body, label: a.label, mediaRefs: a.mediaRefs, meta: a.meta,
  missionId: a.missionId, contentObjective: a.contentObjective, businessId: a.businessId, companyName: a.companyName, contentType: a.contentType, provenance: a.provenance });

// --- provisional classification (was services/paigeProvenance.js) ---
const REASONS = Object.freeze({
  MIRROR_MISSING: 'mirror_missing',                 // pending artifact with no pending_comments row behind it
  MIRROR_STATE_MISMATCH: 'mirror_state_mismatch',   // artifact and mirror disagree on the decision state
  MIRROR_COPY_MISMATCH: 'mirror_copy_mismatch',     // artifact body hash differs from the mirrored copy hash
  STALE_PENDING: 'stale_pending',                   // pending beyond the review window
  APPROVED_WITHOUT_BINDING: 'approved_without_binding',
  APPROVED_BINDING_CONTENT_DRIFT: 'approved_binding_content_drift',
  PUBLISH_STATE_WITHOUT_APPROVAL: 'publish_state_without_approval',
  LEGACY_PUBLISHED_APPROVAL_STATE: 'legacy_published_approval_state',
  DUPLICATE_COPY: 'duplicate_copy_in_queue',
  ORPHAN_PENDING_COMMENT: 'pending_comment_without_artifact',
  BACKLOG_ARTIFACT_MISSING: 'backlog_points_to_missing_artifact',
});

const STALE_PENDING_DAYS = 14;
const STUCK_PUBLISHING_MS = 60 * 60 * 1000;

function queueExceptionReasons(a, ctx = {}) {
  const now = ctx.now || new Date();
  const reasons = [];
  const pending = a.approval_state === 'PENDING_APPROVAL';
  const mirror = ctx.mirror || null;
  if (pending) {
    if (!a.pending_comment_id || !mirror) reasons.push(REASONS.MIRROR_MISSING);
    else if (mirror.status !== 'pending') reasons.push(REASONS.MIRROR_STATE_MISMATCH);
    if (now - new Date(a.created_at) > STALE_PENDING_DAYS * 86_400_000) reasons.push(REASONS.STALE_PENDING);
  }
  if (mirror && a.body_sha256 && mirror.copy_sha256 && a.body_sha256 !== mirror.copy_sha256) reasons.push(REASONS.MIRROR_COPY_MISMATCH);
  if (a.approval_state === 'APPROVED') {
    if (!a.approval_binding) reasons.push(REASONS.APPROVED_WITHOUT_BINDING);
    else if (a.approval_binding.contentHash && ctx.currentContentHash && a.approval_binding.contentHash !== ctx.currentContentHash) reasons.push(REASONS.APPROVED_BINDING_CONTENT_DRIFT);
  }
  if (a.approval_state !== 'APPROVED' && a.approval_state !== 'PUBLISHED' && ['PUBLISHING', 'PUBLISHED', 'VERIFYING', 'UNKNOWN'].includes(a.publish_state)) reasons.push(REASONS.PUBLISH_STATE_WITHOUT_APPROVAL);
  if (a.approval_state === 'PUBLISHED') reasons.push(REASONS.LEGACY_PUBLISHED_APPROVAL_STATE);
  if (ctx.duplicateOf && ctx.duplicateOf.length) reasons.push(REASONS.DUPLICATE_COPY);
  return reasons;
}

/**
 * Publication classes. Only `verified_published` is a clean terminal state.
 * `unclassified_*` means the stored evidence cannot establish what happened.
 */
function classifyPublication(a, ctx = {}) {
  const now = ctx.now || new Date();
  const pub = a.publication && typeof a.publication === 'object' ? a.publication : {};
  const receipt = pub.receipt || null;
  const postId = pub.providerPostId || (receipt && receipt.externalPostId) || null;
  const touched = a.publish_state !== 'NOT_PUBLISHED' || a.published_at || a.published_url || a.approval_state === 'PUBLISHED' || Object.keys(pub).length > 0;
  if (!touched) return { relevant: false };
  const base = { relevant: true, hasReceipt: !!postId, hasUrl: !!a.published_url, hasBinding: !!a.approval_binding, verified: !!pub.verificationContentHash };
  if (a.publish_state === 'PUBLISHED' && postId && a.published_url && base.verified && base.hasBinding) return { ...base, class: 'verified_published' };
  if (a.publish_state === 'PUBLISHED' && !postId && !Object.keys(pub).length) return { ...base, class: 'unclassified_legacy_published_no_evidence' };
  if (a.publish_state === 'PUBLISHED') return { ...base, class: 'unclassified_published_incomplete_evidence' };
  if (a.publish_state === 'VERIFYING' && postId) return { ...base, class: 'accepted_unverified' };
  if (a.publish_state === 'UNKNOWN') return { ...base, class: 'outcome_unknown' };
  if (a.publish_state === 'PUBLISHING') return { ...base, class: now - new Date(a.updated_at) > STUCK_PUBLISHING_MS ? 'outcome_unknown' : 'in_flight' };
  if (a.publish_state === 'FAILED') return { ...base, class: 'failed' };
  return { ...base, class: 'unclassified_residue_on_unpublished' }; // e.g. NOT_PUBLISHED but url/timestamp/legacy state present
}

function actionableStatus(a, reasons, pubClass) {
  if (a.approval_state === 'REJECTED') return { status: 'terminal', why: 'rejected' };
  if (pubClass && pubClass.class === 'verified_published') return { status: 'terminal', why: 'verified_published' };
  if (pubClass && (pubClass.class === 'outcome_unknown' || pubClass.class === 'accepted_unverified')) return { status: 'blocked', why: `reconcile_before_any_new_post:${pubClass.class}` };
  const hard = reasons.filter((r) => [REASONS.MIRROR_MISSING, REASONS.MIRROR_STATE_MISMATCH, REASONS.MIRROR_COPY_MISMATCH, REASONS.APPROVED_BINDING_CONTENT_DRIFT, REASONS.APPROVED_WITHOUT_BINDING, REASONS.PUBLISH_STATE_WITHOUT_APPROVAL].includes(r));
  if (hard.length) return { status: 'blocked', why: hard.join(',') };
  if (a.approval_state === 'PENDING_APPROVAL') return { status: 'actionable_now', why: 'awaiting_operator_decision' };
  if (a.approval_state === 'APPROVED' && a.publish_state === 'NOT_PUBLISHED') return { status: 'actionable_now', why: 'approved_awaiting_publication' };
  return { status: 'review', why: 'no_rule_matched' };
}

// Only identifier-like lineage keys are surfaced; values must be short id-shaped scalars (never prose).
const LINEAGE_KEY = /(revis|supersed|parent|origin|lineage|delegation|mission|backlog|artifact|source_?id|previous|replace)/i;
const ID_VALUE = /^[A-Za-z0-9_.:-]{1,80}$/;
function lineageRefs(...objs) {
  const out = {};
  const walk = (o, prefix, depth) => {
    if (!o || typeof o !== 'object' || depth > 3) return;
    for (const [k, v] of Object.entries(o)) {
      const key = prefix ? `${prefix}.${k}` : k;
      if (LINEAGE_KEY.test(k) && (typeof v === 'string' || typeof v === 'number') && ID_VALUE.test(String(v))) out[key] = v;
      else if (v && typeof v === 'object' && !Array.isArray(v)) walk(v, key, depth + 1);
    }
  };
  objs.forEach((o, i) => walk(o, ['meta', 'provenance', 'publication'][i] || `o${i}`, 0));
  return out;
}


const P = { REASONS, queueExceptionReasons, classifyPublication, actionableStatus, lineageRefs };
const arg = (n, d = null) => { const i = process.argv.indexOf(n); return i > -1 ? process.argv[i + 1] : d; };
const sha = (s) => (s == null ? null : createHash('sha256').update(String(s)).digest('hex'));
const camel = (r) => ({ id: r.id, tenantId: r.tenant_id, clientId: r.client_id, platform: r.platform, missionId: r.mission_id, label: r.label, body: r.body, meta: r.meta, provenance: r.provenance,
  mediaRefs: r.media_refs, approvalBinding: r.approval_binding, businessId: r.business_id, companyName: r.company_name, contentType: r.content_type, contentObjective: r.content_objective });

// Classification-free tallies of the stored states, so any predicate can be checked against them.
function rawFacts(arts, mirrors) {
  const tally = {};
  for (const a of arts) {
    const m = a.pending_comment_id ? mirrors.get(String(a.pending_comment_id)) : null;
    const k = [`approval=${a.approval_state}`, `publish=${a.publish_state}`, `mirror=${m ? m.status : (a.pending_comment_id ? 'row_missing' : 'no_pointer')}`,
      `binding=${a.approval_binding ? 'yes' : 'no'}`, `publication_json=${Object.keys(a.publication || {}).length ? 'present' : 'empty'}`, `url=${a.published_url ? 'yes' : 'no'}`,
      `mirror_copy_equal=${m ? String(sha(a.body) === sha(m.comment)) : 'n/a'}`].join(' | ');
    tally[k] = (tally[k] || 0) + 1;
  }
  return { artifactStateCombinations: Object.entries(tally).sort((x, y) => y[1] - x[1]).map(([state, count]) => ({ state, count })) };
}

async function main() {
  const tenant = arg('--tenant') ? Number(arg('--tenant')) : null;
  const expectEx = Number(arg('--expect-exceptions', 15)); const expectUn = Number(arg('--expect-unclassified', 2)); const expectCopy = Number(arg('--expect-copy-mismatch', 5));
  const now = new Date();
  const c = await pool.connect();
  const bodies = [];
  try {
    await c.query('BEGIN READ ONLY'); await c.query("SET LOCAL statement_timeout = '30s'");
    // Optional sources (a table may not exist yet) must not poison the transaction: savepoint each one.
    const optional = async (sql, p) => { await c.query('SAVEPOINT s'); try { const r = await c.query(sql, p); await c.query('RELEASE SAVEPOINT s'); return r; } catch (e) { await c.query('ROLLBACK TO SAVEPOINT s'); return { rows: [], unavailable: e.code || 'error' }; } };
    const where = tenant ? 'WHERE a.client_id = $1' : '';
    const params = tenant ? [tenant] : [];
    const arts = (await c.query(`SELECT a.* FROM paige_social_content_artifacts a ${where} ORDER BY a.created_at`, params)).rows;
    const mirrorIds = arts.map((a) => a.pending_comment_id).filter(Boolean);
    const mirrors = new Map((await c.query(`SELECT id, status, created_at, client_id, channel, comment, post_content FROM pending_comments WHERE id::text = ANY($1::text[])`, [mirrorIds.map(String)])).rows.map((m) => [String(m.id), m]));
    const orphanPending = (await c.query(`SELECT pc.id, pc.client_id, pc.channel, pc.status, pc.created_at, pc.comment, pc.post_content FROM pending_comments pc
        WHERE pc.status = 'pending' ${tenant ? 'AND pc.client_id = $1' : ''}
          AND NOT EXISTS (SELECT 1 FROM paige_social_content_artifacts a WHERE a.pending_comment_id::text = pc.id::text)
          AND pc.channel IN ('blog','google_business','facebook_page','linkedin_page','linkedin_personal')`, params)).rows;
    const backlogRes = await optional(`SELECT b.id, b.client_id, b.approval_state, b.artifact_id, b.created_at, b.updated_at FROM paige_content_backlog b
        WHERE b.artifact_id IS NOT NULL ${tenant ? 'AND b.client_id = $1' : ''}`, params);
    const backlog = backlogRes.rows;
    const deleg = new Map();
    const missionIds = [...new Set(arts.map((a) => a.mission_id).filter((m) => /^[0-9a-f-]{36}$/i.test(String(m || ''))))];
    if (missionIds.length) for (const d of (await optional(`SELECT id, status, authority, capability, created_at, updated_at FROM specialist_delegations WHERE id::text = ANY($1::text[])`, [missionIds])).rows) deleg.set(String(d.id), d);

    // Copy hashes + duplicate map (hash only).
    const hashById = new Map(); const byHash = new Map();
    for (const a of arts) { bodies.push(a.body); const h = sha(a.body); hashById.set(a.id, h); const k = `${a.client_id}|${a.platform}|${h}`; (byHash.get(k) || byHash.set(k, []).get(k)).push(a.id); }

    const cases = [];
    for (const a of arts) {
      const m = a.pending_comment_id ? mirrors.get(String(a.pending_comment_id)) : null;
      if (m) { bodies.push(m.comment, m.post_content); }
      const bodySha = hashById.get(a.id);
      const mirror = m ? { status: m.status, copy_sha256: sha(m.comment) } : null;
      const art = { ...a, body_sha256: bodySha };
      const dupIds = (byHash.get(`${a.client_id}|${a.platform}|${bodySha}`) || []).filter((i) => i !== a.id);
      const reasons = P.queueExceptionReasons(art, { mirror, now, currentContentHash: a.approval_binding ? contentHash(camel(a)) : null, duplicateOf: a.approval_state === 'PENDING_APPROVAL' ? dupIds : [] });
      const pubClass = P.classifyPublication(a, { now });
      const actionable = P.actionableStatus(a, reasons, pubClass.relevant ? pubClass : null);
      const isUnclassified = pubClass.relevant && String(pubClass.class).startsWith('unclassified');
      if (!reasons.length && !isUnclassified && !process.argv.includes('--include-clean')) continue;
      const log = (await optional(`SELECT id, action, status, ran_at, client_id FROM agent_log WHERE agent_name = 'paige' AND ran_at > NOW() - INTERVAL '120 days'
          AND payload::text LIKE '%' || $1 || '%' ORDER BY ran_at LIMIT 40`, [a.id])).rows;
      const dlg = a.mission_id ? deleg.get(String(a.mission_id)) : null;
      const bl = backlog.filter((b) => String(b.artifact_id) === String(a.id));
      cases.push({
        artifactId: a.id, tenantId: a.tenant_id, clientId: a.client_id, platform: a.platform, label: a.label, sourceType: a.source_type,
        exceptionReasons: reasons, publicationClass: pubClass.relevant ? pubClass.class : null,
        actionable,
        chronology: [
          { at: a.created_at, event: 'artifact_created' },
          ...(m ? [{ at: m.created_at, event: 'mirror_created', mirrorId: m.id }] : []),
          ...(a.approved_at ? [{ at: a.approved_at, event: 'approved' }] : []), ...(a.rejected_at ? [{ at: a.rejected_at, event: 'rejected' }] : []),
          ...(a.published_at ? [{ at: a.published_at, event: 'published_at_recorded' }] : []), { at: a.updated_at, event: 'artifact_last_updated' },
          ...log.map((l) => ({ at: l.ran_at, event: `agent_log:${l.action}:${l.status}`, agentLogId: l.id })),
          ...bl.map((b) => ({ at: b.updated_at, event: `backlog:${b.approval_state}`, backlogId: b.id })),
          ...(dlg ? [{ at: dlg.created_at, event: `delegation_created:${dlg.status}`, delegationId: dlg.id }] : []),
        ].sort((x, y) => new Date(x.at) - new Date(y.at)),
        lineage: { missionId: a.mission_id, delegationId: dlg ? dlg.id : null, delegationStatus: dlg ? dlg.status : null, backlogIds: bl.map((b) => b.id), duplicateArtifactIds: dupIds, refs: P.lineageRefs(a.meta, a.provenance, a.publication) },
        approval: { state: a.approval_state, approvedAt: a.approved_at, rejectedAt: a.rejected_at, bindingPresent: !!a.approval_binding, bindingHash: a.approval_binding ? a.approval_binding.hash : null,
          bindingContentHash: a.approval_binding ? a.approval_binding.contentHash : null, bindingAccountExternalId: a.approval_binding && a.approval_binding.account ? a.approval_binding.account.externalAccountId : null,
          mirrorId: m ? m.id : a.pending_comment_id, mirrorStatus: m ? m.status : null },
        publish: { state: a.publish_state, publishedAt: a.published_at, hasUrl: !!a.published_url, providerPostId: (a.publication && (a.publication.providerPostId || (a.publication.receipt && a.publication.receipt.externalPostId))) || null,
          verificationContentHash: a.publication ? a.publication.verificationContentHash || null : null, attemptCount: Array.isArray(a.publication && a.publication.attempts) ? a.publication.attempts.length : 0, error: a.publish_error ? '[present]' : null },
        copyHashes: { artifactBodySha256: bodySha, mirrorCopySha256: mirror ? mirror.copy_sha256 : null, artifactMatchesMirror: mirror ? mirror.copy_sha256 === bodySha : null, bodyLength: String(a.body || '').length },
      });
    }
    const orphans = orphanPending.map((o) => { bodies.push(o.comment, o.post_content); return { pendingCommentId: o.id, clientId: o.client_id, channel: o.channel, createdAt: o.created_at, copySha256: sha(o.comment),
      exceptionReasons: [P.REASONS.ORPHAN_PENDING_COMMENT], actionable: { status: 'review', why: 'legacy_queue_row_without_canonical_artifact' } }; });
    await c.query('ROLLBACK');

    const exCases = cases.filter((x) => x.exceptionReasons.length); const unclassified = cases.filter((x) => x.publicationClass && x.publicationClass.startsWith('unclassified'));
    const byReason = {}; for (const x of [...exCases, ...orphans]) for (const r of x.exceptionReasons) byReason[r] = (byReason[r] || 0) + 1;
    const report = { spec: 'PAIGE-P0-004', generatedAt: now.toISOString(), readOnly: true, scope: tenant ? { clientId: tenant } : 'all_tenants',
      totals: { artifactsScanned: arts.length, queueExceptionCases: exCases.length + orphans.length, ofWhichArtifactCases: exCases.length, ofWhichOrphanPendingComments: orphans.length, unclassifiedPublicationRecords: unclassified.length },
      reasonCounts: byReason,
      provisional: true, originalP0002PredicatesRecovered: false,
      rawFacts: rawFacts(arts, mirrors),
      reconciliation: {
        original: { queueExceptions: expectEx, missingVariant: expectEx - expectCopy, copyMismatch: expectCopy, unclassifiedPublications: expectUn },
        thisScript: { copyMismatchCases: byReason[P.REASONS.MIRROR_COPY_MISMATCH] || 0, unclassifiedPublications: unclassified.length, allQueueExceptionCases: exCases.length + orphans.length,
          missingVariantCases: 'not computable: the P0-002 definition of "missing variant" was not recovered' },
        copyMismatchMatches: (byReason[P.REASONS.MIRROR_COPY_MISMATCH] || 0) === expectCopy, unclassifiedMatches: unclassified.length === expectUn,
        note: 'Provisional. Send the original PAIGE-P0-002 v2 SQL and these predicates are replaced by it; a mismatch is reported, never forced.' },
      optionalSources: { backlog: backlogRes.unavailable || 'ok' },
      cases, orphanPendingComments: orphans };
    const text = JSON.stringify(report, null, 2);
    const leaked = bodies.filter((b) => typeof b === 'string' && b.length >= 20 && text.includes(JSON.stringify(b).slice(1, -1)));
    if (leaked.length) { console.error('ABORTED: report would expose communication body text; nothing printed.'); process.exitCode = 3; return; }
    console.log(text);
  } finally { try { await c.query('ROLLBACK'); } catch (_) { /* already ended */ } c.release(); await pool.end(); }
}

if (!process.env.PAIGE_PROVENANCE_NO_MAIN) main().catch((e) => { console.error('provenance investigation failed:', e.code || e.message); process.exitCode = 1; });
else module.exports = P;
