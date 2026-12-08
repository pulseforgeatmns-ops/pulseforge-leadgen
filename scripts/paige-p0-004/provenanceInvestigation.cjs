#!/usr/bin/env node
'use strict';
/**
 * PAIGE-P0-004 Workstream A: case-level provenance investigation.
 *
 * READ ONLY. One BEGIN READ ONLY transaction, SELECT-only, statement timeout.
 * Communication bodies are read into memory solely to compute sha256 copy
 * hashes and are never printed; before output the report is checked against
 * every fetched body and the run fails closed if any body text would be shown.
 *
 *   node scripts/paige-p0-004/provenanceInvestigation.cjs [--tenant N]
 *        [--expect-exceptions 15] [--expect-unclassified 2] [--include-clean]
 */
process.env.DOTENV_CONFIG_QUIET = 'true'; // dotenv's banner must not pollute the JSON on stdout
const { createHash } = require('node:crypto');
const path = require('node:path');
const root = path.join(__dirname, '..', '..');
const pool = require(path.join(root, 'db'));
const { contentHash } = require(path.join(root, 'packages/capabilities/contentPublication/approvalBinding'));
const P = require(path.join(root, 'services/paigeProvenance'));

const arg = (n, d = null) => { const i = process.argv.indexOf(n); return i > -1 ? process.argv[i + 1] : d; };
const sha = (s) => (s == null ? null : createHash('sha256').update(String(s)).digest('hex'));
const camel = (r) => ({ id: r.id, tenantId: r.tenant_id, clientId: r.client_id, platform: r.platform, missionId: r.mission_id, label: r.label, body: r.body, meta: r.meta, provenance: r.provenance,
  mediaRefs: r.media_refs, approvalBinding: r.approval_binding, businessId: r.business_id, companyName: r.company_name, contentType: r.content_type, contentObjective: r.content_objective });

async function main() {
  const tenant = arg('--tenant') ? Number(arg('--tenant')) : null;
  const expectEx = Number(arg('--expect-exceptions', 15)); const expectUn = Number(arg('--expect-unclassified', 2));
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
      reconciliation: { reportedQueueExceptions: expectEx, found: exCases.length + orphans.length, queueExceptionsMatch: exCases.length + orphans.length === expectEx,
        reportedUnclassifiedPublications: expectUn, foundUnclassified: unclassified.length, unclassifiedMatch: unclassified.length === expectUn,
        note: 'Case predicates are defined in services/paigeProvenance.js. If counts differ from the PAIGE-P0-003 report, the PAIGE-P0-003 selection rule differs from these predicates: send that rule and the case ids it named, do not force a match.' },
      optionalSources: { backlog: backlogRes.unavailable || 'ok' },
      cases, orphanPendingComments: orphans };
    const text = JSON.stringify(report, null, 2);
    const leaked = bodies.filter((b) => typeof b === 'string' && b.length >= 20 && text.includes(JSON.stringify(b).slice(1, -1)));
    if (leaked.length) { console.error('ABORTED: report would expose communication body text; nothing printed.'); process.exitCode = 3; return; }
    console.log(text);
  } finally { try { await c.query('ROLLBACK'); } catch (_) { /* already ended */ } c.release(); await pool.end(); }
}
main().catch((e) => { console.error('provenance investigation failed:', e.code || e.message); process.exitCode = 1; });
