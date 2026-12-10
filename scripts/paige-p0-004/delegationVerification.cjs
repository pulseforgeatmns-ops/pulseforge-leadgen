#!/usr/bin/env node
'use strict';
process.env.DOTENV_CONFIG_QUIET = 'true';
/**
 * PAIGE-P0-004: READ ONLY verification of one bounded Max -> Paige delegation.
 *   node scripts/paige-p0-004/delegationVerification.cjs --delegation <uuid>
 *   node scripts/paige-p0-004/delegationVerification.cjs --tenant <id> --latest [N<=20]
 * Exit 0 only when every invariant of every inspected delegation holds. Never prints copy.
 */
const { createHash } = require('node:crypto');
const path = require('node:path');
const root = path.join(__dirname, '..', '..');
const pool = require(path.join(root, 'db'));
const { evaluate } = require(path.join(root, 'services/paigeDelegationVerification'));
const arg = (n, d = null) => { const i = process.argv.indexOf(n); return i > -1 ? process.argv[i + 1] : d; };
const sha = (s) => (s == null ? null : createHash('sha256').update(String(s)).digest('hex'));

async function main() {
  const one = arg('--delegation'); const tenant = arg('--tenant');
  const limit = Math.min(Math.max(Number(arg('--latest', 1)) || 1, 1), 20);
  if (!one && !tenant) throw new Error('give --delegation <uuid> or --tenant <id> --latest [N]');
  const c = await pool.connect();
  try {
    await c.query('BEGIN READ ONLY'); await c.query("SET LOCAL statement_timeout = '20s'");
    const dels = one
      ? (await c.query(`SELECT * FROM specialist_delegations WHERE id::text = $1`, [one])).rows
      : (await c.query(`SELECT * FROM specialist_delegations WHERE tenant_id = $1 AND specialist = 'paige' ORDER BY created_at DESC LIMIT $2`, [String(tenant), limit])).rows;
    const reports = [];
    for (const d of dels) {
      const results = (await c.query(`SELECT * FROM specialist_results WHERE delegation_id = $1 ORDER BY created_at`, [d.id])).rows;
      const refIds = results.flatMap((r) => (Array.isArray(r.artifact_refs) ? r.artifact_refs : []).map((x) => x && x.id)).filter(Boolean);
      const byMission = (await c.query(`SELECT * FROM paige_social_content_artifacts WHERE mission_id = $1`, [String(d.id)])).rows;
      const arts = (await c.query(`SELECT * FROM paige_social_content_artifacts WHERE id::text = ANY($1::text[])`, [refIds.map(String)])).rows;
      const mids = [...arts, ...byMission].map((a) => a.pending_comment_id).filter(Boolean).map(String);
      const mirrors = Object.fromEntries((await c.query(`SELECT id, status, comment FROM pending_comments WHERE id::text = ANY($1::text[])`, [mids])).rows.map((m) => [String(m.id), { status: m.status, copy_sha256: sha(m.comment) }]));
      const evals = (await c.query(`SELECT id, result_id, delegation_id, accepted_as_ground_truth, objective_satisfied, created_at FROM specialist_evaluations WHERE delegation_id = $1`, [d.id])).rows;
      const strip = (a) => ({ ...a, body_sha256: sha(a.body), body: undefined });
      const verdict = evaluate({ delegation: { ...d, tenant_id: d.tenant_id }, results, artifacts: arts.map(strip), artifactsByMission: byMission.map(strip), mirrors, evaluations: evals });
      reports.push({ delegationId: d.id, tenantId: d.tenant_id, status: d.status, createdAt: d.created_at, resultIds: results.map((r) => r.id), artifactIds: arts.map((a) => a.id), evaluationIds: evals.map((e) => e.id), ...verdict });
    }
    await c.query('ROLLBACK');
    console.log(JSON.stringify({ spec: 'PAIGE-P0-004', readOnly: true, inspected: reports.length, allPass: reports.length > 0 && reports.every((r) => r.pass), reports }, null, 2));
    process.exitCode = reports.length > 0 && reports.every((r) => r.pass) ? 0 : 1;
  } finally { try { await c.query('ROLLBACK'); } catch (_) { /* done */ } c.release(); await pool.end(); }
}
main().catch((e) => { console.error('delegation verification failed:', e.code || e.message); process.exitCode = 2; });
