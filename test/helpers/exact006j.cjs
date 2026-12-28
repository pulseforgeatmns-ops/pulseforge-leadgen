'use strict';
// Exercise exported boundaries only. No canary command, request override or transport.
const assert = require('node:assert/strict');
const { execFileSync } = require('node:child_process');
const path = require('node:path');
const { createTrackedPostgresPool, closePostgresPool } = require('./closePostgresPool');
const { startDisposablePostgres } = require('./disposablePostgres');
const { hash } = require('../../packages/acquisition-mission/DailyOutboundPolicy');
const { SPECIALISTS: S, CONTRIBUTION_KINDS: K } = require('../../packages/acquisition-mission/types');
const approval = require('../../packages/acquisition-mission/ExecutionApproval');
const { contentDigest, validateExact } = require('../../services/paigeExactCopy');
const { consume, assertSnapshot, checkRequest, assertCommand } = require('../../services/emmettExactCanary');
const { messageLifecycle } = require('../../services/emmettOutboundSnapshot');
const footer =
  'Advertisement from Local Services\n123 Example Lane, Example, NH 03000\nTo stop receiving emails, reply “unsubscribe.”';

const content = {
  subject: 'Cleaning for your showroom',
  greeting: 'Hi Grace,',
  bodyBlocks: [{ id: 'one', text: 'Would you like a quote for cleaning your showroom?' }],
  signature: { closing: 'Best,', senderName: 'Local Services' + '\n\n' + footer },
};
async function exercise(t, { reviewed: { receipt, revision }, ids, subject, verification }) {
  const scout = JSON.parse(require('node:fs').readFileSync('../admission.json', 'utf8'));
  assert.equal(scout.tenantId, '10');
  assert.equal(scout.approvedBy, '71');
  assert.equal(verification.status, 'verified');
  assert.equal(receipt.sendAuthority, false);
  assert.equal(receipt.authorityScope, 'content_review_only');
  assert.equal(
    receipt.contentDigest,
    require('../../packages/living-workspace/GovernedDraftContract').contentDigest(content),
  );
  assert.equal(revision.recipientEvidence.address, subject.email);
  assert.equal(revision.recipientEvidence.crmProspectId, ids.prospectId);
  assert.deepEqual(revision.content, content);
  const copy = {
    subject: content.subject,
    body: [
      content.greeting,
      content.bodyBlocks[0].text,
      content.signature.closing + '\n' + content.signature.senderName,
    ].join('\n\n'),
  };
  const missionId = 'synthetic',
    email = subject.email;
  const scope = {
    ...ids,
    missionId,
    email,
    senderEmail: 'owner@example.test',
    senderName: 'Owner',
    decisionHash: 'verified',
    contentDigest: contentDigest(copy),
  };
  assert.equal(validateExact(copy, {}).digest, scope.contentDigest);
  assert.throws(() => checkRequest({ ...scope, copy }), { code: 'emmett_exact_approval' });
  assert.throws(() => assertCommand({}, {}, {}, {}, {}), { code: 'emmett_exact_controls' });
  const message = {
    ...copy,
    candidateId: scope.candidateId,
    qualificationDisposition: 'pursue',
    qualificationRecordHash: scope.decisionHash,
    attributableIntelligence: true,
  };
  const prepared = [
    { missionId, id: 'paige', specialist: S.PAIGE, kind: K.VARIANTS, payload: { variants: [message] } },
    {
      missionId,
      id: 'emmett',
      specialist: S.EMMETT,
      kind: K.CAPACITY,
      payload: { queue: { items: [{ ...ids, email, paige: message }] }, governor: { outcome: 'proceed' } },
    },
  ];
  const payload = approval.buildExecutionApprovalPayload({ id: missionId }, prepared, { approvedBy: '71' });
  assert.equal(payload.queueCount, 1);
  assert.equal(payload.paigeContributionId, 'paige');
  const approved = { missionId, id: 'execution', kind: K.APPROVAL, specialist: S.OPERATOR, payload };
  const valid = (rows, base = prepared) => approval.findValidExecutionApproval([...base, ...rows], missionId);
  const snapshot = {
    ...ids,
    email,
    sender: { senderEmail: scope.senderEmail, senderName: scope.senderName },
    revision: payload.preparedArtifactRevision,
    message,
  };
  assertSnapshot(scope, snapshot, snapshot.revision);
  for (const patch of [
    { prospectId: 'missing' },
    { revision: 'other' },
    { email: 'other@example.test' },
    { sender: {} },
    { message: { ...message, qualificationRecordHash: 'old' } },
    { message: { ...message, body: copy.body + ' ' } },
  ])
    assert.throws(() => assertSnapshot(scope, { ...snapshot, ...patch }, snapshot.revision), {
      code: 'emmett_exact_snapshot',
    });
  const drift = structuredClone(prepared);
  drift[0].payload.variants[0].subject += ' ';
  assert.equal(valid([approved], drift), null);
  assert.equal(valid([{ ...approved, payload: { ...payload, preparedArtifactRevision: 'stale' } }]), null);
  const instance = await startDisposablePostgres('exact-claim-');
  const url = new URL(instance.connectionString);
  assert.equal(url.hostname, '127.0.0.1');
  const owner = createTrackedPostgresPool({ connectionString: url.href });
  url.username = 'exact_runtime';
  const pool = createTrackedPostgresPool({ connectionString: url.href });
  t.after(async () => {
    await closePostgresPool(pool);
    await closePostgresPool(owner);
    await instance.stop();
  });
  await owner.query(`CREATE ROLE exact_runtime LOGIN;
 CREATE TABLE acquisition_outbound_programs(id text PRIMARY KEY,tenant_id text,mode text,policy_hash text,policy jsonb);
 CREATE TABLE acquisition_outbound_envelopes(id text PRIMARY KEY,tenant_id text,program_id text,manifest_hash text,approval_id text,status text);
 CREATE TABLE acquisition_outbound_items(id text PRIMARY KEY,tenant_id text,envelope_id text,status text,attempted_at timestamptz,snapshot jsonb);
 CREATE TABLE acquisition_outbound_events(id text PRIMARY KEY,tenant_id text,program_id text,envelope_id text,item_id text,event_type text,payload jsonb);
 CREATE TABLE email_events(client_id int,brevo_message_id text,recipient_email text,event_type text,sender_identity_status text,raw_payload jsonb);
 GRANT SELECT ON ALL TABLES IN SCHEMA public TO exact_runtime;
 GRANT UPDATE(mode) ON acquisition_outbound_programs TO exact_runtime;
 GRANT INSERT ON acquisition_outbound_events TO exact_runtime`);
  const policy = {
    dailyCap: 1,
    totalCap: 1,
    startsAt: new Date(Date.now() - 60000).toISOString(),
    expiresAt: new Date(Date.now() + 600000).toISOString(),
  };
  const p = { id: 'pr', policy_hash: hash(policy), policy };
  const e = {
    id: 'en',
    manifest_hash: hash([snapshot]),
    approval_id: approved.id,
    revision: snapshot.revision,
  };
  const i = { id: 'it', snapshot };
  await owner.query("INSERT INTO acquisition_outbound_programs VALUES('pr','10','shadow',$1,$2)", [
    p.policy_hash,
    policy,
  ]);
  await owner.query("INSERT INTO acquisition_outbound_envelopes VALUES('en','10','pr',$1,$2,'authorized')", [
    e.manifest_hash,
    e.approval_id,
  ]);
  await owner.query("INSERT INTO acquisition_outbound_items VALUES('it','10','en','pending',NULL,$1)", [
    snapshot,
  ]);
  const state = async () =>
    (
      await owner.query(
        'SELECT mode,(SELECT count(*)::int FROM acquisition_outbound_events) n FROM acquisition_outbound_programs',
      )
    ).rows[0];
  let attempts = 0;
  const claim = async (rows, envelope = e, item = i) => {
    if (!valid(rows)) throw Error('no execution approval');
    attempts++;
    const db = await pool.connect();
    try {
      await db.query('BEGIN');
      await consume(db, p, envelope, item, hash(scope));
      await db.query('COMMIT');
    } catch (err) {
      await db.query('ROLLBACK');
      throw err;
    } finally {
      db.release();
    }
  };
  for (const substitutes of [[receipt], [scout], [verification], [receipt, scout, verification]]) {
    await assert.rejects(
      claim(substitutes.map((payload) => ({ ...approved, payload }))),
      /no execution approval/,
    );
  }
  assert.equal(attempts, 0);
  assert.deepEqual(await state(), { mode: 'shadow', n: 0 });
  for (const patch of [{ id: 'absent' }, { approval_id: 'wrong' }, { manifest_hash: 'drift' }])
    await assert.rejects(claim([approved], { ...e, ...patch }), { code: 'emmett_exact_not_available' });
  await assert.rejects(
    claim([approved], e, { ...i, snapshot: { ...snapshot, email: 'changed@example.test' } }),
    { code: 'emmett_exact_not_available' },
  );
  assert.deepEqual(await state(), { mode: 'shadow', n: 0 });
  let dispatches = 0;
  // Stop at a synthetic handoff. Independent observer must see COMMIT
  // before the first call, even if the process loses its acknowledgement.
  const stub = async (frozen) => {
    assert.deepEqual(await state(), { mode: 'active', n: 1 });
    assert.equal(contentDigest(frozen.message), scope.contentDigest);
    assert.equal(frozen.email, subject.email);
    dispatches++;
    throw Error('fixture_interrupted');
  };
  const attempt = async () => {
    await claim([approved]);
    await stub(snapshot);
  };
  const race = await Promise.allSettled([attempt(), attempt()]);
  assert.equal(dispatches, 1);
  assert.equal(race.filter((r) => r.reason?.message === 'fixture_interrupted').length, 1);
  assert.equal(race.find((r) => r.reason?.code).reason.code, 'emmett_exact_not_available');
  assert.deepEqual(await state(), { mode: 'active', n: 1 });
  const events = async () => (await owner.query('SELECT * FROM acquisition_outbound_events')).rows;
  const before = await events();
  assert.equal(before[0].event_type, 'emmett_exact_consumed');
  assert.deepEqual(before[0].payload, { binding: hash(scope), revision: e.revision, retryAllowed: false });
  // Crash after COMMIT: even restoring shadow eligibility cannot undo the claim.
  await owner.query("UPDATE acquisition_outbound_programs SET mode='shadow'");
  const root = path.resolve(__dirname, '../..');
  const builds = process.env.PF_006I_ROUND === '1' ? [root, path.resolve(root, '../F'), root] : [root];
  for (const cwd of builds) {
    execFileSync(
      process.execPath,
      [
        '-e',
        `
    const db=new(require('pg').Client)({connectionString:process.env.DATABASE_URL});
    const {consume}=require('./services/emmettExactCanary');
    const args=JSON.parse(require('fs').readFileSync(0,'utf8'));
    (async()=>{await db.connect();try{
      await db.query('BEGIN');
      await require('assert/strict').rejects(consume(db,...args),{code:'23505'});
      await db.query('ROLLBACK');
    }finally{await db.end()}})();
  `,
      ],
      {
        cwd,
        input: JSON.stringify([p, e, i, hash(scope)]),
        env: {
          PATH: process.env.PATH,
          NODE_OPTIONS: process.env.NODE_OPTIONS || '',
          DATABASE_URL: url.href,
          NODE_ENV: 'test',
          PF_DISABLE_BACKGROUND_WORKERS: '1',
        },
      },
    );
    assert.deepEqual(await events(), before);
    assert.deepEqual(await state(), { mode: 'shadow', n: 1 });
  }
  // Separate simulated observation stream, never an effect of the interrupted claim.
  const observe = async (tenant, address, signal) =>
    owner.query("INSERT INTO email_events VALUES($1,'<fiction>',$2,$3,'match','{}')", [
      tenant,
      address,
      signal,
    ]);
  const lifecycle = () => messageLifecycle(pool, 10, email, 'fiction');
  await observe(10, email, 'sent');
  await observe(11, email, 'delivered');
  await observe(10, 'other@example.test', 'delivered');
  assert.equal((await lifecycle()).accepted, 1);
  assert.equal((await lifecycle()).delivered, 0);
  await observe(10, email, 'delivered');
  await observe(10, ' ' + email.toUpperCase(), 'delivered');
  const result = await lifecycle();
  assert.deepEqual([result.sends, result.accepted, result.delivered], [1, 1, 1]);
  if (builds.length === 3) t.diagnostic('PASS exact C-F-C consumed once');
}
module.exports = { content, exercise };
