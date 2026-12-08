'use strict';

// Runs the read-only provenance script against a THROWAWAY PostgreSQL. Never point
// PAIGE_PROVENANCE_TEST_DATABASE_URL at a real database: the test creates tables.
const { describe, it, before, after } = require('node:test');
const assert = require('node:assert/strict');
const { execFileSync } = require('node:child_process');
const path = require('node:path');
const { Pool } = require('pg');
const { createHash, randomUUID } = require('node:crypto');
process.env.PAIGE_PROVENANCE_NO_MAIN = '1';
const P = require('../scripts/paige-p0-004/provenanceInvestigation.cjs');
delete process.env.PAIGE_PROVENANCE_NO_MAIN;
const { ensureSocialContentArtifactsTable } = require('../packages/capabilities/contentGeneration/SocialContentStore');

const url = process.env.PAIGE_PROVENANCE_TEST_DATABASE_URL;
const sha = (s) => createHash('sha256').update(s).digest('hex');
const SECRET = 'UNIQUE-BODY-TEXT-must-never-appear-in-output-0001';

describe('PAIGE-P0-004 provenance classification (pure)', () => {
  const now = new Date('2026-12-08T00:00:00Z');
  it('reasons are exact and independent', () => {
    const base = { approval_state: 'PENDING_APPROVAL', publish_state: 'NOT_PUBLISHED', created_at: '2026-12-07T00:00:00Z', pending_comment_id: 'x', body_sha256: 'a' };
    assert.deepEqual(P.queueExceptionReasons(base, { now, mirror: { status: 'pending', copy_sha256: 'a' } }), []);
    assert.deepEqual(P.queueExceptionReasons(base, { now, mirror: { status: 'approved', copy_sha256: 'b' } }), ['mirror_state_mismatch', 'mirror_copy_mismatch']);
    assert.ok(P.queueExceptionReasons({ ...base, pending_comment_id: null }, { now }).includes('mirror_missing'));
    assert.ok(P.queueExceptionReasons({ ...base, created_at: '2026-11-01T00:00:00Z' }, { now, mirror: { status: 'pending', copy_sha256: 'a' } }).includes('stale_pending'));
    assert.ok(P.queueExceptionReasons({ ...base, approval_state: 'APPROVED', approval_binding: null }, { now }).includes('approved_without_binding'));
  });
  it('only a fully evidenced publication is verified; thin evidence is unclassified', () => {
    const full = { publish_state: 'PUBLISHED', published_url: 'https://x', approval_binding: { hash: 'h' }, publication: { providerPostId: 'p', verificationContentHash: 'v' } };
    assert.equal(P.classifyPublication(full).class, 'verified_published');
    assert.equal(P.classifyPublication({ ...full, publication: {} }).class, 'unclassified_legacy_published_no_evidence');
    assert.equal(P.classifyPublication({ ...full, publication: { providerPostId: 'p' } }).class, 'unclassified_published_incomplete_evidence');
    assert.equal(P.classifyPublication({ publish_state: 'NOT_PUBLISHED', publication: {} }).relevant, false);
    assert.equal(P.classifyPublication({ publish_state: 'NOT_PUBLISHED', published_url: 'https://x', publication: {} }).class, 'unclassified_residue_on_unpublished');
  });
  it('lineage surfaces id-shaped refs only, never prose', () => {
    const refs = P.lineageRefs({ revisionOf: 'abc-123', note: 'long prose here', parentArtifactId: 'x y z because' }, { mission_id: 'm1' });
    assert.deepEqual(refs, { 'meta.revisionOf': 'abc-123', 'provenance.mission_id': 'm1' });
  });
});

(url ? describe : describe.skip)('PAIGE-P0-004 provenance script on disposable PostgreSQL', () => {
  let pool;
  before(async () => {
    pool = new Pool({ connectionString: url });
    await pool.query('DROP TABLE IF EXISTS paige_social_content_artifacts, pending_comments, agent_log, specialist_delegations CASCADE');
    await pool.query(`CREATE TABLE pending_comments (id UUID PRIMARY KEY DEFAULT gen_random_uuid(), author_name TEXT, post_content TEXT, comment TEXT, channel TEXT, status TEXT DEFAULT 'pending', client_id INT, created_at TIMESTAMPTZ DEFAULT NOW())`);
    await pool.query(`CREATE TABLE agent_log (id SERIAL PRIMARY KEY, agent_name TEXT, action TEXT, payload JSONB, status TEXT, ran_at TIMESTAMPTZ DEFAULT NOW(), client_id INT)`);
    await ensureSocialContentArtifactsTable(pool);
    const art = async (o) => {
      const id = randomUUID(); const body = o.body || `${SECRET} ${id}`;
      let mirrorId = null;
      if (o.mirror) { mirrorId = randomUUID(); await pool.query('INSERT INTO pending_comments (id, comment, post_content, channel, status, client_id) VALUES ($1,$2,$3,$4,$5,10)', [mirrorId, o.mirrorBody || body, 'label', 'facebook_page', o.mirror]); }
      await pool.query(`INSERT INTO paige_social_content_artifacts (id, tenant_id, client_id, platform, label, body, approval_state, publish_state, pending_comment_id, approval_binding, publication, published_url, created_at, updated_at, mission_id, meta)
        VALUES ($1,'10',10,'facebook_page',$2,$3,$4,$5,$6,$7,$8,$9,NOW() - ($10 || ' days')::interval, NOW(), $11, $12)`,
        [id, o.label || 'L', body, o.approval || 'PENDING_APPROVAL', o.publish || 'NOT_PUBLISHED', mirrorId, o.binding || null, JSON.stringify(o.publication || {}), o.url || null, String(o.ageDays || 1), o.mission || null, JSON.stringify(o.meta || {})]);
      return id;
    };
    global.__ids = {
      clean: await art({ mirror: 'pending' }),
      noMirror: await art({}),
      stateMismatch: await art({ mirror: 'approved' }),
      stale: await art({ mirror: 'pending', ageDays: 30 }),
      unbound: await art({ approval: 'APPROVED', mirror: 'approved' }),
      copyMismatch: await art({ mirror: 'pending', mirrorBody: 'different mirrored copy text that is long enough' }),
      legacyPublished: await art({ approval: 'APPROVED', publish: 'PUBLISHED', mirror: 'approved', binding: { hash: 'h' }, url: 'https://x' }),
      verified: await art({ approval: 'APPROVED', publish: 'PUBLISHED', mirror: 'approved', binding: { hash: 'h' }, url: 'https://x', publication: { providerPostId: 'p1', verificationContentHash: 'v' } }),
    };
    await pool.query(`INSERT INTO pending_comments (comment, post_content, channel, status, client_id) VALUES ($1,'orphan','facebook_page','pending',10)`, [`${SECRET} orphan`]);
  });
  after(async () => { await pool.end(); });

  it('reports every exception and unclassified record by id, hashes copy, and never prints a body', () => {
    const stdout = execFileSync('node', [path.join(__dirname, '..', 'scripts/paige-p0-004/provenanceInvestigation.cjs')], { env: { ...process.env, DATABASE_URL: url, DATABASE_SSL: 'false' }, encoding: 'utf8' });
    assert.ok(!stdout.includes(SECRET), 'body text leaked');
    const r = JSON.parse(stdout); const ids = global.__ids; const by = Object.fromEntries(r.cases.map((c) => [c.artifactId, c]));
    assert.equal(r.readOnly, true);
    assert.ok(by[ids.noMirror].exceptionReasons.includes('mirror_missing'));
    assert.ok(by[ids.stateMismatch].exceptionReasons.includes('mirror_state_mismatch'));
    assert.ok(by[ids.stale].exceptionReasons.includes('stale_pending'));
    assert.ok(by[ids.unbound].exceptionReasons.includes('approved_without_binding'));
    assert.ok(by[ids.copyMismatch].exceptionReasons.includes('mirror_copy_mismatch'));
    assert.equal(by[ids.copyMismatch].copyHashes.artifactMatchesMirror, false);
    assert.equal(by[ids.legacyPublished].publicationClass, 'unclassified_legacy_published_no_evidence');
    assert.equal(by[ids.clean], undefined); assert.equal(by[ids.verified], undefined);
    assert.equal(r.orphanPendingComments.length, 1);
    assert.equal(r.cases.find((c) => c.artifactId === ids.clean), undefined);
    assert.match(by[ids.noMirror].copyHashes.artifactBodySha256, /^[0-9a-f]{64}$/);
    assert.equal(r.provisional, true); assert.equal(r.originalP0002PredicatesRecovered, false);
    assert.equal(r.reconciliation.copyMismatchMatches, false); // 5 expected; the synthetic set differs and must be reported, not forced
    assert.match(String(r.reconciliation.thisScript.missingVariantCases), /not computable/);
    assert.ok(r.rawFacts.artifactStateCombinations.length >= 5);
    assert.ok(by[ids.noMirror].chronology.length >= 2);
  });

  it('cannot write: the transaction is READ ONLY', async () => {
    const c = await pool.connect();
    try { await c.query('BEGIN READ ONLY'); await assert.rejects(c.query("UPDATE pending_comments SET status='x'"), /read-only transaction/); } finally { await c.query('ROLLBACK'); c.release(); }
  });
});

describe('standalone: runnable from stdin with only pg, no repository files', () => {
  it('has no relative or repository requires', () => {
    const src = require('node:fs').readFileSync(path.join(__dirname, '..', 'scripts/paige-p0-004/provenanceInvestigation.cjs'), 'utf8');
    const reqs = [...src.matchAll(/require\(['"]([^'"]+)['"]\)/g)].map((m) => m[1]);
    assert.deepEqual([...new Set(reqs)].sort(), ['node:crypto', 'pg']);
  });
  (url ? it : it.skip)('executes via `node -` with a heredoc-style stdin from an unrelated directory', () => {
    const src = require('node:fs').readFileSync(path.join(__dirname, '..', 'scripts/paige-p0-004/provenanceInvestigation.cjs'), 'utf8');
    const out = execFileSync('node', ['-', '--tenant', '10'], { input: src, cwd: path.join(__dirname, '..'), env: { ...process.env, DATABASE_URL: url, DATABASE_SSL: 'false' }, encoding: 'utf8' });
    assert.equal(JSON.parse(out).readOnly, true);
  });
});

describe('the pasted command in the doc is the file', () => {
  it('docs/PAIGE-P0-004-WORKSTREAM-A.md embeds the script byte for byte', () => {
    const fs = require('node:fs');
    const doc = fs.readFileSync(path.join(__dirname, '..', 'docs/PAIGE-P0-004-WORKSTREAM-A.md'), 'utf8');
    const src = fs.readFileSync(path.join(__dirname, '..', 'scripts/paige-p0-004/provenanceInvestigation.cjs'), 'utf8');
    assert.ok(doc.includes(`node - > /tmp/paige-provenance.json <<'EOF'\n${src}EOF\n`));
  });
});
