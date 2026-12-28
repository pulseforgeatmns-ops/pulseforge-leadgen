'use strict';

const { test } = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const http = require('node:http');
const express = require('express');
const session = require('express-session');
const PgStore = require('connect-pg-simple')(session);
const { createTrackedPostgresPool, closePostgresPool } = require('./helpers/closePostgresPool');
const { execFileSync } = require('node:child_process');
const { generateKeyPairSync, sign, X509Certificate, randomUUID } = require('node:crypto');
const { startDisposablePostgres } = require('./helpers/disposablePostgres');
const { credentialTag, createSessionAccountGuard } = require('../utils/sessionLifecycle');
const { requireAuth } = require('../middleware/auth');
const { createExpressSessionAuthority } = require('../services/livingWorkspaceExpressSessionAuthority');
const { createGatewayClient } = require('../services/livingWorkspaceGatewayClient');
const {
  createAuthenticatedGatewayIntegration,
  emptyScope,
} = require('../services/livingWorkspaceAuthenticatedGateway');
const {
  createDurableReviewChallengeStore,
} = require('../services/livingWorkspaceDurableReviewChallengeStore');
const { createChallengeLifecycle } = require('../services/livingWorkspaceChallengeLifecycle');
const { createLivingWorkspaceGatewayIsolatedRouter } = require('../routes/livingWorkspaceGatewayIsolated');
const { createGatewayServer } = require('../standalone/living-workspace-authorization-gateway/server');
const { readCanonicalCrmEvidence } = require('../services/livingWorkspaceGovernedDraftService');
const draft = require('../packages/living-workspace/GovernedDraftContract');
const { findValidExecutionApproval } = require('../packages/acquisition-mission/ExecutionApproval');

const root = path.join(__dirname, '..');
const qualifyExact = process.env.PF_006J_ROUND === '1';
const content = qualifyExact ? require('./helpers/exact006j.cjs').content : {
  subject: 'Operator introduction',
  greeting: 'Hello Mara,',
  bodyBlocks: [{ id: 'one', text: 'An exact authored paragraph.' }],
  signature: { closing: 'Best,', senderName: 'Alex' },
};
const evidenceDigest = (value) =>
  require('node:crypto')
    .createHash('sha256')
    .update(draft.canonicalJson({ domain: 'living_workspace_recipient_evidence.v1', evidence: value }))
    .digest('hex');

function certs(t) {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'lw-004s-certs-'));
  t.after(() => fs.rmSync(dir, { recursive: true, force: true }));
  const run = (...args) => execFileSync('openssl', args, { cwd: dir, stdio: 'ignore' });
  run(
    'req',
    '-x509',
    '-newkey',
    'rsa:2048',
    '-nodes',
    '-keyout',
    'ca.key',
    '-out',
    'ca.crt',
    '-days',
    '1',
    '-subj',
    '/CN=synthetic-ca',
  );
  for (const name of ['server', 'caller', 'other']) {
    run(
      'req',
      '-newkey',
      'rsa:2048',
      '-nodes',
      '-keyout',
      `${name}.key`,
      '-out',
      `${name}.csr`,
      '-subj',
      `/CN=${name === 'server' ? 'localhost' : name}`,
    );
    run(
      'x509',
      '-req',
      '-in',
      `${name}.csr`,
      '-CA',
      'ca.crt',
      '-CAkey',
      'ca.key',
      '-CAcreateserial',
      '-out',
      `${name}.crt`,
      '-days',
      '1',
    );
  }
  const file = (name) => fs.readFileSync(path.join(dir, name));
  return {
    ca: file('ca.crt'),
    serverKey: file('server.key'),
    serverCert: file('server.crt'),
    clientKey: file('caller.key'),
    clientCert: file('caller.crt'),
    otherKey: file('other.key'),
    otherCert: file('other.crt'),
    fingerprint: new X509Certificate(file('caller.crt')).fingerprint256,
  };
}

async function post(base, pathName, body, cookie, headers = {}) {
  const url = new URL(pathName, base);
  const payload = JSON.stringify(body);
  return new Promise((resolve, reject) => {
    const req = http.request(
      url,
      {
        method: 'POST',
        headers: {
          cookie: cookie || '',
          'content-type': 'application/json',
          'content-length': Buffer.byteLength(payload),
          accept: 'application/json',
          origin: 'https://pulseforge.example',
          host: 'pulseforge.example',
          'sec-fetch-site': 'same-origin',
          ...headers,
        },
      },
      (res) => {
        let text = '';
        res.on('data', (chunk) => (text += chunk));
        res.on('end', () => {
          try {
            resolve({
              status: res.statusCode,
              body: JSON.parse(text),
              cookie: res.headers['set-cookie']?.[0]?.split(';')[0],
            });
          } catch (error) {
            reject(error);
          }
        });
      },
    );
    req.on('error', reject);
    req.end(payload);
  });
}
const { seedScopedResume } = require('./helpers/anchorScopedResumePostgresFixture');
const retirement = require('../services/anchorEmailRecoveryRetirement');
const { applyFacilityBuyerQualification } = require('../services/acquisitionFacilityBuyerQualification');
const { evaluateEmailVerificationFreshness } = require('../utils/emailVerificationFreshness');
const { plan, execute } = require('../services/emmettContactVerification');
const variable = 'EMMETT_CONTACT_VERIFICATION_AUTHORITY';
const iso = (ms) => new Date(Date.now() + ms).toISOString();

// Same synthetic retirement, qualification and grants as the release Emmett fixture.
// Every outcome gets its own new cluster. No claim or usage record is ever reset.
async function scenario(t, mode) {
  const instance = await startDisposablePostgres('emmett-shared-');
  const admin = createTrackedPostgresPool({ connectionString: instance.connectionString, max: 8 });
  assert.match((await admin.query('SHOW server_version')).rows[0].server_version, /^18\.7/);

  const server = instance;
  const poolEnv = { ...process.env };
  const originalFetch = globalThis.fetch;
  let pool;
  const cleanup = [];
  t.after(async () => {
    for (const close of cleanup) await close();
    globalThis.fetch = originalFetch;
    for (const key of Object.keys(process.env)) if (!(key in poolEnv)) delete process.env[key];
    Object.assign(process.env, poolEnv);
    if (pool) await closePostgresPool(pool);
    await closePostgresPool(admin);
    await instance.stop();
  });
  Object.assign(process.env, {
    DATABASE_URL: server.connectionString,
    ANCHOR_RESEARCH_PROVIDERS_PAUSED: 'true',
    PF_DISABLE_BACKGROUND_WORKERS: '1',
    RENDER_GIT_COMMIT: 'a'.repeat(40),
    MAX_OBJECTIVE_AUTHORITY_USER_IDS: '33',
    BOUNCER_ENABLED: 'true',
    BOUNCER_API_KEY: 'offline-only',
    ANCHOR_EMAIL_RECOVERY_MAINTENANCE: 'false',
  });
  delete process.env[variable];
  for (const key of [
    'SCOUT_P0_QUEUE_ENABLED',
    'ANCHOR_GOVERNED_OUTBOUND_ENABLED',
    'EMMETT_AUTOSEND_ENABLED',
    'ANCHOR_GOVERNED_OUTBOUND_SCHEDULER_ENABLED',
    'GOVERNED_OUTBOUND_EXECUTION_CLOCK_ENABLED',
    'ANCHOR_MAX_OUTBOUND_CONTROL_ENABLED',
    'ANCHOR_GOVERNED_PREPARATION_ENABLED',
  ])
    process.env[key] = 'false';
  const f = await seedScopedResume(admin, { schemaInstalled: false });
  const subject = {
    tenantId: '10',
    firstName: 'Grace',
    lastName: 'Test',
    company: f.companies[0].name,
    email: f.item.email,
  };
  const ids = {
    tenantId: '10',
    prospectId: f.prospect.id,
    companyId: f.prospect.company_id,
    candidateId: f.item.candidate_id,
  };
  const prep = await retirement.planRetirement(admin);
  await retirement.applyRetirement(admin, {
    confirm: prep.planHash,
    operatorId: '33',
    operatorRole: 'admin',
    approvalRef: 'test-retirement',
  });
  for (const file of [
    '2026-10-14-api-usage-control',
    '2026-12-03-bouncer-api-spend',
    '2026-12-02-anchor-acquisition-candidate-decisions',
  ]) {
    await admin.query(fs.readFileSync(require.resolve('../migrations/' + file + '.sql'), 'utf8'));
  }
  await admin.query(`ALTER TABLE prospects ADD first_name text, ADD last_name text, ADD verified_at timestamptz,
    ADD verifier_checked_at timestamptz, ADD email_verification_method text, ADD verifier_response jsonb;
    UPDATE prospects SET first_name='Grace', last_name='Test',email_verification_method='bouncer',
      verified_at=now()-interval '50 days',verifier_checked_at=now()-interval '50 days' WHERE ao_outreach_review_required=false;
    UPDATE users SET id='33',role='manager';
    CREATE TABLE knowledge_evidence(id text PRIMARY KEY,tenant_id text,body jsonb,metadata jsonb);
    CREATE TABLE verifier_call_log(id bigserial PRIMARY KEY, vendor text,email text,status text,response_payload jsonb,prospect_id uuid,called_at timestamptz);
    CREATE ROLE emmett_runtime LOGIN;
    GRANT USAGE ON SCHEMA public TO emmett_runtime;
    GRANT USAGE ON SEQUENCE verifier_call_log_id_seq TO emmett_runtime;`);
  // The gateway requires physical UUIDs, integer user IDs and an authenticated session.
  await admin.query(`ALTER TABLE prospects ALTER id TYPE uuid USING id::uuid,
    ALTER company_id TYPE uuid USING company_id::uuid;
    ALTER TABLE ao_leads ALTER crm_prospect_id TYPE uuid USING crm_prospect_id::uuid;
    ALTER TABLE ao_prospect_tasks ALTER prospect_id TYPE uuid USING prospect_id::uuid;
    ALTER TABLE touchpoints ALTER prospect_id TYPE uuid USING prospect_id::uuid;
    ALTER TABLE companies ALTER id TYPE uuid USING id::uuid;
    ALTER TABLE users ALTER id TYPE integer USING id::integer,
      ADD email_verified boolean DEFAULT true, ADD password_change_required boolean DEFAULT false,
      ADD password_hash text DEFAULT 'fictional-hash';
    ALTER TABLE clients ADD operator_switchable boolean DEFAULT true;
    CREATE TABLE "session"(sid varchar PRIMARY KEY,sess json NOT NULL,expire timestamp NOT NULL);
    INSERT INTO clients(id,active,autosend_enabled) VALUES(11,true,false);
    INSERT INTO prospects(id,client_id,email,do_not_contact) VALUES(gen_random_uuid(),11,'other@example.test',true);
    CREATE TABLE email_events(id bigint GENERATED ALWAYS AS IDENTITY);`);
  const rights = require('../scripts/database/runtime-grants.json');
  for (const { tablename } of (await admin.query("SELECT tablename FROM pg_tables WHERE schemaname='public'"))
    .rows) {
    for (const [acl, tables] of Object.entries(rights)) {
      if (Array.isArray(tables) && tables.includes(tablename))
        await admin.query('GRANT ' + acl + ' ON ' + tablename + ' TO emmett_runtime');
    }
  }
  const url = new URL(server.connectionString);
  url.username = 'emmett_runtime';
  const open = () => createTrackedPostgresPool({ connectionString: url.href });
  assert.equal(url.hostname, '127.0.0.1');
  pool = open();
  process.env.DATABASE_URL = url.href;
  // Observe the last database clock reading before fetch. Never set the clock.
  let observedClock, dispatchClock;
  pool.on('connect', (client) => {
    const query = client.query.bind(client);
    client.query = (sql, ...args) => {
      const response = query(sql, ...args);
      if (sql !== 'SELECT clock_timestamp() AS at') return response;
      return response.then((r) => {
        observedClock = r.rows[0].at;
        return r;
      });
    };
  });
  assert.equal((await pool.query('SELECT current_user')).rows[0].current_user, 'emmett_runtime');
  const evidence = [
    'The facility team manages cleaning contracts for its premises.',
    'This building has a public showroom and a service office.',
  ].map((statement, i) => ({
    id: 'src' + i,
    tenantId: '10',
    candidateId: ids.candidateId,
    statement,
    source: 'original',
    kind: 'facility_buyer',
  }));
  for (const item of evidence)
    await admin.query('INSERT INTO knowledge_evidence VALUES($1,$2,$3,$4)', [
      item.id,
      '10',
      item,
      {
        verifiedBy: 'fixture-reviewer',
        verifiedAt: iso(-2000),
        sourceSystem: 'fixture',
        sourceRecordId: item.id,
        paigeEvidenceStatus: 'verified',
      },
    ]);
  await applyFacilityBuyerQualification(
    {
      priorities: [
        {
          ...ids,
          name: subject.company,
          vertical: 'warehouse',
          targetingAlignment: { facilityBuyer: true },
          evidence,
          rationale: evidence[0].statement,
        },
      ],
    },
    { pool: admin, mission: f.sourceMission, programId: f.program.id },
  );
  const read = async (sql, params) => (await admin.query(sql, params)).rows;
  const target = async () => (await read('SELECT * FROM prospects WHERE id=$1', [ids.prospectId]))[0];
  const all = async (table) =>
    read('SELECT xmin::text, to_jsonb(x)::text data FROM ' + table + ' x ORDER BY 2');
  const snapshot = async (tables) => Promise.all(tables.map(all));
  const crm = ['prospects', 'companies', 'acquisition_candidate_decisions', 'knowledge_evidence'];
  const protectedState = [
    'acquisition_outbound_items',
    'acquisition_mission_contributions',
    'acquisition_mission_outbound_executions',
    'acquisition_outbound_envelopes',
    'email_events',
  ];
  const accounting = ['acquisition_outbound_events', 'api_usage_events', 'verifier_call_log'];
  const baseline = await snapshot(protectedState);
  const original = await target();
  const before = await snapshot(crm);
  const noActivity = async () => assert.deepEqual(await snapshot(accounting), [[], [], []]);
  let calls = 0;
  globalThis.fetch = async () => {
    calls++;
    throw Error('transport forbidden');
  };
  assert.equal(evaluateEmailVerificationFreshness(original).code, 'verification_stale');
  const proposal = await plan(pool, subject);
  assert.deepEqual(await snapshot(protectedState), baseline);
  assert.equal(proposal.maxCredits, 1);
  assert.equal(proposal.applied, false);
  assert.deepEqual(await snapshot(crm), before);
  await noActivity();
  assert.equal(calls, 0);
  const grant = {
    ...proposal,
    approvalRef: 'fixture-approval',
    operatorId: 33,
    release: process.env.RENDER_GIT_COMMIT,
    validFrom: iso(-60000),
    expiresAt: iso(300000),
  };
  delete grant.applied;
  process.env[variable] = JSON.stringify(grant);
  const run = () => execute(pool, subject, proposal.binding);
  if (mode === 'prior' || mode === 'quarantine') {
    if (mode === 'prior') {
      await admin.query(
        "INSERT INTO acquisition_mission_outbound_executions(id,tenant_id,prospect_id,status) VALUES('previous','10',$1,'attempted')",
        [ids.prospectId],
      );
    } else {
      const { oldDecision, quarantine } =
        require('./helpers/anchorRecoveryManifestFixture').recoveryFixture();
      const data = {
        ...oldDecision,
        itemId: 'held-synthetic-item',
        recipientEmail: subject.email,
        prospectId: ids.prospectId,
        companyId: ids.companyId,
        candidateId: ids.candidateId,
        ...require('../services/anchorEmailQuarantine').companyIdentity(f.companies[0]),
      };
      const digest = require('../services/anchorEmailQuarantine').decisionHash(data);
      await require('./helpers/anchorRecoveryPostgresFixture').insert(admin, 'anchor_email_quarantines', {
        ...quarantine,
        item_id: data.itemId,
        recipient_email: subject.email,
        prospect_id: ids.prospectId,
        company_id: ids.companyId,
        candidate_id: ids.candidateId,
        company_domain: data.companyDomain,
        company_name_key: data.companyNameKey,
        id: 'quarantine_' + digest,
        decision_hash: digest,
      });
    }
    await assert.rejects(run, mode === 'prior' ? /prior_attempt/ : /suppression/);
    await noActivity();
    assert.equal(calls, 0);
    return;
  }
  const good = ids.prospectId;
  const current = () => readCanonicalCrmEvidence({ db: admin, tenantId: '10', recipientRef: good });
  const prior = await current();
  assert.equal(prior.eligibility, 'eligible');
  let reviews;
  if (mode === 'verified' || mode === 'rejected') {
    const api = await gateway(t, admin, instance, good, cleanup);
    reviews = await prepareReviews(api, read, good);
    assert.deepEqual(await snapshot(crm), before);
    await noActivity();
    assert.equal(calls, 0);
  }
  if (mode === 'interrupted')
    await admin.query(`
    CREATE FUNCTION stop_settlement() RETURNS trigger LANGUAGE plpgsql AS $$
    BEGIN RAISE EXCEPTION 'settlement_interrupted'; END $$;
    CREATE TRIGGER fail_log BEFORE INSERT ON verifier_call_log FOR EACH ROW EXECUTE FUNCTION stop_settlement()`);
  const events = async () =>
    read("SELECT * FROM acquisition_outbound_events WHERE tenant_id='10' ORDER BY event_type");
  let dispatch;
  globalThis.fetch = async (endpoint, opts) => {
    calls++;
    dispatchClock = observedClock;
    const address = new URL(endpoint);
    assert.equal(address.origin + address.pathname, require('../utils/bouncerSpend').BOUNCER_VERIFY_URL);
    assert.equal(address.searchParams.get('email'), subject.email);
    assert.equal(opts.redirect, 'error');
    // Independent connection sees a committed claim before transport.
    const claims = await events(),
      usage = await read('SELECT * FROM api_usage_events');
    assert.equal(claims.length, 1);
    assert.equal(usage.length, 1);
    assert.equal(claims[0].event_type, 'emmett_verification_claim');
    assert.deepEqual(claims[0].payload.approval, grant);
    assert.equal(usage[0].status, 'reserved');
    assert.equal(usage[0].id, claims[0].payload.reservationId);
    assert.equal(usage[0].usage.cycleId, claims[0].id);
    assert.equal(usage[0].usage.creditsReserved, 1);
    assert.equal(usage[0].usage.targetingHash, proposal.binding);
    dispatch = usage[0].id;
    if (mode === 'revoked') delete process.env[variable];
    if (mode === 'uncertain') throw Error('synthetic lost transport');
    return {
      ok: true,
      status: 200,
      json: async () => ({
        email: mode === 'mismatch' ? 'different@example.test' : subject.email,
        status: mode === 'rejected' ? 'undeliverable' : 'deliverable',
      }),
    };
  };
  const attempts = await Promise.allSettled([run(), run(), run()]);
  assert.equal(calls, 1);
  assert.ok(dispatch);
  const denied = attempts.filter((x) => x.reason?.message.includes('already_reserved'));
  assert.equal(denied.length, 2, JSON.stringify(attempts));
  const primary = attempts.find((x) => !denied.includes(x));
  const usage = await read('SELECT * FROM api_usage_events');
  const log = await read('SELECT * FROM verifier_call_log');
  const receipts = await events();
  assert.equal(usage.length, 1);
  assert.equal(usage[0].id, dispatch);
  assert.equal(receipts[0].payload.reservationId, dispatch);
  if (mode === 'interrupted' || mode === 'revoked') {
    assert.match(primary.reason.message, mode === 'interrupted' ? /settlement_interrupted/ : /authority/);
    assert.equal(usage[0].status, 'reserved');
    assert.equal(receipts.length, 1);
  } else {
    const status = mode === 'mismatch' ? 'uncertain' : mode;
    assert.deepEqual(primary.value, { status, reservationId: dispatch, retryAllowed: false });
    assert.equal(usage[0].status, status === 'uncertain' ? 'uncertain' : 'ok');
    assert.equal(receipts.length, 2);
    assert.equal(receipts[1].event_type, 'emmett_verification_outcome');
    assert.deepEqual(receipts[1].payload, primary.value);
  }
  assert.equal(log.length, ['verified', 'rejected'].includes(mode) ? 1 : 0);
  const after = await snapshot(crm);
  const settled = await snapshot(accounting);
  const next = await current();
  globalThis.fetch = async () => {
    calls++;
    throw Error('review transport forbidden');
  };
  if (mode === 'verified') {
    assert.notEqual(next.evidenceVersion, prior.evidenceVersion);
    assert.equal(next.address, prior.address);
    assert.equal(next.crmProspectId, good);
    const row = await target();
    const at = log[0].called_at.getTime();
    assert.equal(dispatchClock.getTime(), at);
    assert.equal(log[0].prospect_id, good);
    assert.equal(log[0].email, subject.email);
    assert.equal(log[0].vendor, 'bouncer');
    assert.equal(row.verified_at.getTime(), at);
    assert.equal(row.verifier_checked_at.getTime(), at);
    assert.equal(Date.parse(row.acquisition_metadata.bouncer_verified_at), at);
    assert.equal(evaluateEmailVerificationFreshness(row, { now: at + 30 * 86400000 }).eligible, true);
    assert.equal(
      evaluateEmailVerificationFreshness(row, { now: at + 30 * 86400000 + 1 }).code,
      'verification_stale',
    );
    const others = (rows) => rows.filter((x) => JSON.parse(x.data).id !== good);
    assert.deepEqual(others(after[0]), others(before[0]));
    assert.deepEqual(after.slice(1), before.slice(1));
    for (const field of [
      'id',
      'email',
      'first_name',
      'last_name',
      'company_id',
      'client_id',
      'do_not_contact',
    ])
      assert.equal(row[field], original[field]);
    const reviewed = await reviews.refresh(next);
    if (qualifyExact) {
      await require('./helpers/exact006j.cjs').exercise(t, { reviewed, ids, subject, verification: receipts[1].payload });
    }
  } else {
    assert.deepEqual(after, before);
    assert.deepEqual(next, prior);
    assert.equal(evaluateEmailVerificationFreshness(await target()).code, 'verification_stale');
    if (reviews) await reviews.unchanged();
  }
  assert.equal(calls, 1);
  const fallback = process.env.PF_006I_ROUND === '1' ? path.resolve(root, '../F') : null;
  const builds = mode === 'verified' && fallback ? [root, fallback, root] : [root];
  for (const cwd of builds) {
    const release = cwd === root ? 'b'.repeat(40) : 'c'.repeat(40);
    const renewed = { ...grant, approvalRef: randomUUID(), release };
    // Real new process and restricted login. No credential or subject in stdout.
    execFileSync(
      process.execPath,
      [
        '-e',
        `
      const assert=require('node:assert/strict');
      const db=new (require('pg').Pool)({connectionString:process.env.DATABASE_URL});
      const {plan,execute}=require('./services/emmettContactVerification');
      const s=${JSON.stringify(subject)};
      let calls=0;
      global.fetch=async()=>{calls++;throw Error('unexpected replay')};
      (async()=>{try{
        await assert.rejects(plan(db,s),/already_reserved/);
        await assert.rejects(execute(db,s,'${proposal.binding}'),/already_reserved/);
        assert.equal(calls,0);
      }finally{await db.end()}})();
    `,
      ],
      {
        cwd,
        env: {
          ...process.env,
          DATABASE_URL: url.href,
          RENDER_GIT_COMMIT: release,
          [variable]: JSON.stringify(renewed),
        },
      },
    );
    assert.deepEqual(await snapshot(accounting), settled);
  }
  assert.deepEqual(await snapshot(crm), after);
  assert.deepEqual(await snapshot(protectedState), baseline);
  if (builds.length === 3) t.diagnostic('PASS Emmett C-F-C one dispatch');
}

async function gateway(t, admin, instance, GOOD, cleanup) {
  let runtime, gatewayPool, challengePool, appServer, gatewayServer, store;
  cleanup.push(async () => {
    if (appServer) await new Promise((resolve) => appServer.close(resolve));
    if (gatewayServer) await new Promise((resolve) => gatewayServer.close(resolve));
    store?.close();
    await Promise.all([
      ...[runtime, gatewayPool, challengePool].filter(Boolean).map((x) => closePostgresPool(x)),
    ]);
  });
  await admin.query(
    fs.readFileSync(path.join(root, 'migrations/2026-12-14-living-workspace-governed-drafts.sql'), 'utf8'),
  );
  await admin.query(`CREATE ROLE lw_migration_owner NOLOGIN; CREATE ROLE lw_gateway_runtime LOGIN;
    CREATE ROLE lw_app_runtime LOGIN; CREATE ROLE lw_gateway_key_admin LOGIN;
    CREATE ROLE lw_challenge_runtime LOGIN;
    GRANT USAGE ON SCHEMA public TO lw_migration_owner,lw_gateway_runtime,lw_app_runtime,lw_gateway_key_admin,lw_challenge_runtime;
    GRANT lw_migration_owner TO postgres;
    GRANT CREATE ON SCHEMA public TO lw_migration_owner;
    GRANT SELECT ON clients,users,companies,prospects,acquisition_missions
      TO lw_migration_owner WITH GRANT OPTION;
    GRANT UPDATE ON companies,prospects,"session" TO lw_migration_owner;
    GRANT SELECT ON "session" TO lw_migration_owner;
    ALTER TABLE living_workspace_email_drafts OWNER TO lw_migration_owner;
    ALTER TABLE living_workspace_email_revisions OWNER TO lw_migration_owner;
    ALTER TABLE living_workspace_email_content_reviews OWNER TO lw_migration_owner;
    ALTER TABLE living_workspace_email_audit OWNER TO lw_migration_owner;`);
  const owner = await admin.connect();
  try {
    await owner.query('SET ROLE lw_migration_owner');
    for (const filename of [
      '2026-12-15-living-workspace-gateway-authority.sql',
      '2026-12-16-living-workspace-gateway-session-snapshot.sql',
      '2026-12-17-living-workspace-review-challenges.sql',
    ])
      await owner.query(fs.readFileSync(path.join(root, 'migrations', filename), 'utf8'));
    await owner.query('RESET ROLE');
  } finally {
    owner.release();
  }
  runtime = createTrackedPostgresPool({
    connectionString: instance.connectionString.replace('postgres@', 'lw_app_runtime@'),
  });
  gatewayPool = createTrackedPostgresPool({
    connectionString: instance.connectionString.replace('postgres@', 'lw_gateway_runtime@'),
    connectionTimeoutMillis: 5000,
    max: 8,
  });
  challengePool = createTrackedPostgresPool({
    connectionString: instance.connectionString.replace('postgres@', 'lw_challenge_runtime@'),
    connectionTimeoutMillis: 5000,
    max: 8,
  });
  const pair = generateKeyPairSync('ed25519');
  let signingPair = pair;
  let activeKid = 'ephemeral-004s';
  let signingNotAfter = 4102444800000;
  const pub = pair.publicKey.export({ type: 'spki', format: 'pem' });
  const keyAdmin = createTrackedPostgresPool({
    connectionString: instance.connectionString.replace('postgres@', 'lw_gateway_key_admin@'),
  });
  await keyAdmin.query(
    `INSERT INTO living_workspace_gateway_public_keys
    (kid,public_key_pem,state,not_before,signing_not_after,not_after)
    VALUES('ephemeral-004s',$1,'active',0,4102444800000,4102444800000)`,
    [pub],
  );
  await closePostgresPool(keyAdmin);
  store = new PgStore({
    pool: admin,
    tableName: 'session',
    pruneSessionInterval: false,
    createTableIfMissing: false,
  });
  const authority = createExpressSessionAuthority({ sessionStore: store, identityPool: admin });
  const keys = certs(t);
  gatewayServer = createGatewayServer({
    tls: { key: keys.serverKey, cert: keys.serverCert, ca: keys.ca },
    pool: gatewayPool,
    fingerprints: [keys.fingerprint],
    sessionAuthority: authority,
    enabled: true,
  });
  await new Promise((resolve) => gatewayServer.listen(0, '127.0.0.1', resolve));
  const endpoint = `https://127.0.0.1:${gatewayServer.address().port}/v1/governed-draft-operation`;
  const client = createGatewayClient({
    enabled: true,
    url: endpoint,
    allowLoopbackForIsolatedTests: true,
    tls: { key: keys.clientKey, cert: keys.clientCert, ca: keys.ca, servername: 'localhost' },
  });
  let signerAvailable = true;
  const signer = {
    currentKey: async () =>
      signerAvailable
        ? { kid: activeKid, state: 'active', notBefore: 0, signingNotAfter, notAfter: 4102444800000 }
        : null,
    sign: async ({ message }) => {
      if (!signerAvailable) throw new Error('unavailable');
      return sign(null, message, signingPair.privateKey);
    },
  };
  const challengeStore = createDurableReviewChallengeStore({ pool: challengePool });
  const challengeLifecycle = createChallengeLifecycle({ store: challengeStore });
  let now = Date.now();
  const integration = createAuthenticatedGatewayIntegration({
    authority,
    gatewayClient: client,
    signer,
    challengeStore,
    canonicalOrigin: 'https://pulseforge.example',
    clock: () => now,
  });
  const app = express();
  app.use(express.json({ limit: '16kb' }));
  app.locals.livingWorkspaceChallengeLifecycle = challengeLifecycle;
  app.use(
    session({
      store,
      secret: 'synthetic-session-secret',
      resave: false,
      saveUninitialized: false,
      cookie: { maxAge: 86400000 },
    }),
  );
  app.use(createSessionAccountGuard({ pool: admin, intervalMs: 0 }));
  app.post('/test-login/:id', async (req, res) => {
    const row = (await admin.query('SELECT * FROM users WHERE id=$1', [Number(req.params.id)])).rows[0];
    if (!row) return res.status(404).json({ ok: false });
    req.session.regenerate((error) => {
      if (error) return res.status(500).json({ ok: false });
      req.session.user = {
        id: row.id,
        role: row.role,
        client_id: row.client_id,
        email_verified: row.email_verified,
        password_change_required: false,
      };
      req.session.authenticated = true;
      req.session.active_client_id = row.client_id || 10;
      req.session.credentialTag = credentialTag(row.id, row.password_hash);
      req.session.save((error) => res.status(error ? 500 : 200).json({ ok: !error }));
    });
  });
  app.use(
    '/isolated-lw',
    createLivingWorkspaceGatewayIsolatedRouter({ Router: express.Router, requireAuth, integration }),
  );
  appServer = app.listen(0, '127.0.0.1');
  await new Promise((resolve) => appServer.once('listening', resolve));
  const base = `http://127.0.0.1:${appServer.address().port}`;
  const login = async (id) => {
    const response = await post(base, `/test-login/${id}`, {}, '');
    assert.equal(response.status, 200, JSON.stringify(response.body));
    return response.cookie;
  };
  let manager = await login(33);
  const send = (cookie, operation, scope, args) =>
    post(base, '/isolated-lw/operation', { operation, scope, ...(args ? { args } : {}) }, cookie);
  async function readyDraft(cookie, tag) {
    const artifactId = `lwd:${randomUUID()}`;
    assert.equal(
      (await send(cookie, 'createDraft', emptyScope({ artifactId, idempotencyKey: `create-${tag}` }))).body
        .ok,
      true,
    );
    const appended = await send(
      cookie,
      'appendRevision',
      emptyScope({
        artifactId,
        contentDigest: draft.contentDigest(content),
        recipientRef: GOOD,
        idempotencyKey: `append-${tag}`,
      }),
      { content },
    );
    assert.equal(appended.body.ok, true, JSON.stringify(appended.body));
    return { artifactId, revision: appended.body.revision };
  }

  return { base, manager, send, readyDraft };
}

async function prepareReviews({ base, manager, send, readyDraft }, read, good) {
  const op = async (d, operation, extra = {}) =>
    (await send(manager, operation, emptyScope({ artifactId: d.artifactId, ...extra }))).body;
  const challenge = async (d) => {
    const res = await post(base, '/isolated-lw/review-challenge', { artifactId: d.artifactId }, manager);
    assert.ok(res.body.challengeId);
    return res.body;
  };
  const confirm = async ({ challengeId, csrfToken }) =>
    (
      await post(
        base,
        '/isolated-lw/review-confirm',
        { challengeId, csrfToken, action: 'approve_content_review' },
        manager,
      )
    ).body;
  const history = () =>
    read('SELECT xmin::text,to_jsonb(r)::text AS bytes FROM living_workspace_email_content_reviews r');
  const approve = async (d) => {
    const token = await challenge(d);
    const { receipt } = await confirm(token);
    assert.equal(receipt.revisionId, d.revision.id);
    assert.equal(receipt.authorityScope, 'content_review_only');
    assert.equal(receipt.sendAuthority, false);
    assert.equal(findValidExecutionApproval([{ kind: 'content_review', payload: receipt }], 'm10'), null);
    assert.equal((await confirm(token)).ok, false);
    assert.equal((await op(d, 'getReadiness')).readiness.state, 'content_review_approved');
    return receipt;
  };
  const pending = await readyDraft(manager, 'pending');
  const reviewed = await readyDraft(manager, 'reviewed');
  const outstanding = await challenge(pending);
  await approve(reviewed);
  const original = await history();
  assert.equal(original.length, 1);
  return {
    async unchanged() {
      assert.deepEqual(await history(), original);
      assert.equal((await op(reviewed, 'getReadiness')).readiness.state, 'content_review_approved');
      assert.equal((await op(pending, 'getReadiness')).readiness.state, 'ready_for_content_review');
    },
    async refresh(next) {
      assert.equal((await confirm(outstanding)).ok, false);
      assert.deepEqual(await history(), original);
      let currentReview;
      for (const d of [pending, reviewed]) {
        const current = await op(d, 'getReadiness');
        assert.deepEqual(current.readiness.blockers, ['recipient_evidence_changed_revision_required']);
        const updated = await op(d, 'refreshRecipientEvidence', {
          revisionId: d.revision.id,
          recipientRef: good,
          recipientEvidenceDigest: evidenceDigest(next),
          recipientEvidenceVersion: next.evidenceVersion,
          idempotencyKey: randomUUID(),
        });
        assert.equal(updated.ok, true);
        const { revision } = await op(d, 'getDraft');
        assert.notEqual(revision.id, d.revision.id);
        assert.equal(revision.contentDigest, d.revision.contentDigest);
        assert.equal(revision.recipientEvidence.evidenceVersion, next.evidenceVersion);
        assert.equal((await op(d, 'getReadiness')).readiness.state, 'ready_for_content_review');
        currentReview = { revision, receipt: await approve({ ...d, revision }) };
      }
      const rows = await history();
      assert.equal(rows.length, 3);
      assert.deepEqual(
        rows.filter((row) => row.bytes === original[0].bytes),
        original,
      );
      return currentReview;
    },
  };
}

for (const mode of [
  'verified',
  'rejected',
  'mismatch',
  'uncertain',
  'interrupted',
  'revoked',
  'prior',
  'quarantine',
])
  test('Emmett restricted single-use verification: ' + mode, (t) => scenario(t, mode));
