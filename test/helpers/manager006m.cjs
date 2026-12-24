'use strict';
const assert = require('node:assert/strict');
const { randomUUID } = require('node:crypto');
const http = require('node:http');
const express = require('express');
const session = require('express-session');
const PgStore = require('connect-pg-simple')(session);
const { createTrackedPostgresPool, closePostgresPool } = require('./closePostgresPool');
const { createScoutResearchApprovalRouter } = require('../../routes/scoutResearchApproval');
const { hash } = require('../../services/scoutBoundedAcquisitionBudget');
const P = require('../../services/scoutQueueRecoveryPolicy');

// Run against the committed successor, with a separate restricted HTTP login.
module.exports = async (t, { q, local }) => {
  const crypto = require('node:crypto'),
    fs = require('node:fs');
  const sql = (file) => fs.readFileSync(require.resolve('../../migrations/' + file), 'utf8');
  let time = '2026-12-16T22:00:00Z';
  const queueHash = hash;
  const { statementHash } = require('../../services/paigeGovernancePolicy');
  const { operation } = require('../../services/scoutQueueAdmission');
  const specs = require('../../config/scoutQueueReview.json');
  const B = require('../../services/scoutFacilityBuyerEvidenceCompletion');

  await q(`ALTER TABLE companies ADD domain text,ADD website text, ADD location text, ADD industry text;
ALTER TABLE prospects ADD service_area_match text, ADD discovery_method text, ADD phone text, ADD email_verified boolean, ADD source text, ADD website_url text,ADD email_verification_method text,ADD verified_at timestamptz,ADD email_status text,ADD verifier_response jsonb,ADD verifier_checked_at timestamptz,ADD enrichment_provenance jsonb, ADD acquisition_metadata jsonb,ADD assigned_ao_id int,ADD last_contacted_at timestamptz,ADD closer_id int,ADD last_reply_at timestamptz,ADD ao_outreach_review_required boolean DEFAULT false;
CREATE TABLE acquisition_outbound_lifecycle(tenant_id text,company_id text,suppressed boolean,state text,email text);
CREATE TABLE ao_leads(id int,client_id int,business_name text,crm_prospect_id uuid);
CREATE TABLE ao_contacts(lead_id int,email text);
CREATE TABLE ao_prospect_tasks(client_id int,prospect_id uuid);
CREATE TABLE "session"(sid text primary key,expire timestamptz,sess json);
CREATE TABLE scout_unenriched(id uuid primary key default gen_random_uuid(),client_id integer,company text,website_url text,domain text,
  vertical text,location text,source text,enrichment_attempts integer,last_attempt_at timestamptz,notes text);
`);
  await q('ALTER TABLE acquisition_outbound_events ADD created_at timestamptz DEFAULT now()');
  for (const f of [
    '2026-10-14-api-usage-control.sql',
    '2026-12-03-bouncer-api-spend.sql',
    '2026-12-07-serpapi-api-spend-provider.sql',
  ])
    await q(sql(f));
  await q(
    "INSERT INTO api_spend_policies(provider,paused,daily_request_limit,monthly_request_limit,updated_by) VALUES ('hunter',false,20,200,'test') ON CONFLICT(provider) DO UPDATE SET paused=false,daily_request_limit=20,monthly_request_limit=200",
  );
  const graph = sql('2026-07-26-knowledge-graph-persistent.sql');
  await q(
    graph.slice(
      graph.indexOf('CREATE TABLE IF NOT EXISTS knowledge_evidence'),
      graph.indexOf('CREATE TABLE IF NOT EXISTS knowledge_claims'),
    ),
  );
  const decisions = sql('2026-12-02-anchor-acquisition-candidate-decisions.sql');
  await q(decisions.slice(decisions.indexOf('CREATE TABLE'), decisions.indexOf('COMMIT;')));
  const reviewed = (row) => {
    const sourceUrl = 'https://' + row.domain + '/';
    const statements = [
      row.company + ' operates commercial office facilities in Manchester.',
      'The facilities director purchases cleaning services for ' + row.company + '.',
    ];
    const text = '<html><body><p>' + statements.join(' ') + '</p></body></html>';
    const review = {
      tenantId: '10',
      candidateId: row.id,
      queueHash: queueHash(row),
      verifiedAt: '2026-12-16T20:00:00Z',
      pages: [
        {
          sourceSystem: 'company_website',
          sourceRecordId: 'snapshot-' + row.id,
          sourceUrl,
          snapshotSha256: crypto.createHash('sha256').update(text).digest('hex'),
          capturedAt: '2026-12-16T19:30:00Z',
          statements: statements.map(statementHash),
        },
      ],
    };
    return { operation, expiresAt: '2026-12-23T00:00:00Z', review, captures: [text] };
  };

  const names = ['BGB Warehousing', 'The Rugged Axe', 'TEMCO Tool'];
  for (const [i, name] of names.entries()) {
    const domain = 'plant' + i + '.example';
    const [row] = await q(
      `INSERT INTO scout_unenriched (id,client_id,company,website_url,domain,vertical,location,source,enrichment_attempts,notes)
    VALUES($1,10,$2,$3,$4,'commercial_office','Manchester, NH','max_buffer_replenishment',0,'ordinary') RETURNING *`,
      ['00000000-0000-4000-8000-00000000000' + (3 - i), name, 'https://' + domain + '/', domain],
    );
    t.mock.timers.enable({ apis: ['Date'], now: Date.parse('2026-12-15T15:00:00Z') });
    try {
      const result = await B.attemptBuyerEvidenceCompletionBeforeBouncer(
        { query: async (sql, args) => ({ rows: await q(sql, args) }) },
        row,
        {
          fetchPage: async (url) => ({ url, ok: true, status: 200, text: reviewed(row).captures[0] }),
        },
      );
      assert.equal(result.deferral, null);
      await q('UPDATE scout_unenriched SET notes=$1 WHERE id=$2', [result.notes, row.id]);
    } finally {
      t.mock.timers.reset();
    }
  }
  const rows = await q('SELECT * FROM scout_unenriched ORDER BY id DESC');
  const keys = rows.map((x) => P.subjectKey(x.id));
  const captures = new Map();
  for (const [i, item] of rows.slice(0, 2).entries()) {
    const [row] = await q('UPDATE scout_unenriched SET vertical=$2 WHERE id=$1 RETURNING *', [
      item.id,
      i ? 'restaurant' : 'warehouse',
    ]);
    const packet = reviewed(row);
    const { pages, verifiedAt, queueHash } = packet.review;
    specs[keys[i]] = {
      expiresAt: packet.expiresAt,
      pages,
      verifiedAt,
      queueHash,
      cohortDay: i ? null : 1,
      classification: i ? 'entertainment_venue' : 'warehouse',
    };
    captures.set(pages[0].sourceUrl, packet.captures[0]);
  }
  const [plant] = await q(
    "UPDATE scout_unenriched SET vertical='manufacturer',notes=$1 WHERE id=$2 RETURNING *",
    [
      'ordinary | business_evidence: ' +
        JSON.stringify({
          source: 'company_website',
          quote:
            'We offer CNC machining, EDM, assembly and special processes for jobs ranging from prototype to high-volume production.',
          observed_at: '2026-12-15T01:00:00Z',
        }),
      rows[2].id,
    ],
  );
  const H = require('../../utils/scoutUnenrichedQueueHygiene');
  assert.equal(H.deferPaidVerificationBeforeBouncer(plant).reason, 'qualification_evidence_deferred');
  const statement = Object.values(specs).find((x) => x.name === 'TEMCO Tool').supplement.statement;
  const urls = ['https://' + plant.domain + '/', 'https://' + plant.domain + '/about.htm'];
  const pages = [H.extractQualificationEvidenceFromNotes(plant.notes)[0].statement, statement].map((s, i) => {
    const text = '<html><body><p>' + s + '</p><a data-cfemail="abcd"></a></body></html>';
    captures.set(urls[i], text.replace('abcd', '1234'));
    return {
      sourceUrl: urls[i],
      sourceSystem: 'company_website',
      sourceRecordId: 'plant-' + i,
      capturedAt: '2026-12-16T19:30:00Z',
      snapshotSha256: crypto.createHash('sha256').update(text).digest('hex'),
      statements: [statementHash(s)],
    };
  });
  specs[keys[2]] = {
    expiresAt: specs[keys[0]].expiresAt,
    cohortDay: 2,
    classification: 'manufacturer',
    queueHash: queueHash(plant),
    pages,
    verifiedAt: '2026-12-16T20:00:00Z',
    archiveFields: [['abcd'], ['abcd']],
    supplement: {
      statement,
      source: 'company_website',
      kind: 'facility_operator',
      source_url: urls[1],
      sourceRecordId: pages[1].sourceRecordId,
      observed_at: pages[1].capturedAt,
    },
  };
  t.mock.method(globalThis, 'fetch', async (url, opts) => {
    assert.equal(opts.redirect, 'error');
    assert.ok(captures.has(url));
    return new Response(captures.get(url));
  });

  t.after(() => keys.forEach((k) => delete specs[k]));
  const unchanged = () => q('SELECT xmin::text,* FROM scout_unenriched ORDER BY id');
  const original = await unchanged();
  assert.equal(local.hostname, '127.0.0.1');
  const password = randomUUID();
  await q(`ALTER TABLE users ADD COLUMN password_hash text;
 GRANT SELECT ON ALL TABLES IN SCHEMA public TO pulseforge_runtime;
 GRANT INSERT, UPDATE, DELETE ON "session" TO pulseforge_runtime;
 GRANT UPDATE(notes) ON scout_unenriched TO pulseforge_runtime;
 GRANT INSERT,UPDATE ON api_usage_events TO pulseforge_runtime;
 GRANT INSERT ON acquisition_candidate_decisions,knowledge_evidence,acquisition_outbound_events TO pulseforge_runtime`);
  await q('UPDATE users SET password_hash=$1 WHERE id=33', [
    await require('../../middleware/auth').bcrypt.hash(password, 4),
  ]);
  local.username = 'pulseforge_runtime';
  const pool = createTrackedPostgresPool({ connectionString: local.href });
  t.after(() => closePostgresPool(pool));
  const clock = (db) => async (sql, params) => {
    try {
      sql = sql.replace("current_database()='pulseforge_production'", "current_database()='postgres'");
      return await (sql.includes('FROM clock_timestamp() t')
        ? db.query(sql.replace('FROM clock_timestamp() t', 'FROM (SELECT $1::timestamptz AS t) fixture'), [
            time,
          ])
        : db.query(sql, params));
    } catch (e) {
      t.diagnostic('SQL ' + e.code + ' ' + e.message);
      throw e;
    }
  };
  const db = {
    query: clock(pool),
    async connect() {
      const client = await pool.connect();
      return { query: clock(client), release: (b) => client.release(b) };
    },
  };
  assert.equal(
    (await pool.query("SELECT has_table_privilege(current_user,'scout_unenriched','delete') allowed")).rows[0]
      .allowed,
    false,
  );
  const app = express(),
    env = {};
  app.use(
    session({
      secret: randomUUID(),
      resave: false,
      saveUninitialized: false,
      store: new PgStore({ pool, pruneSessionInterval: false, disableTouch: true }),
    }),
  );
  app.post('/fixture/:tenant', (req, res) => {
    Object.assign(req.session, {
      authenticated: true,
      user: { id: 33, role: 'manager', client_id: 10, email_verified: true, name: 'Fictional' },
      active_client_id: Number(req.params.tenant),
    });
    res.json({});
  });
  app.post('/logout', (req, res) => req.session.destroy(() => res.json({})));
  app.use(createScoutResearchApprovalRouter({ pool: db, env }));
  const server = app.listen(0, '127.0.0.1');
  await require('node:events').once(server, 'listening');
  t.after(() => new Promise((resolve) => server.close(resolve)));
  env.APP_URL = 'http://127.0.0.1:' + server.address().port;
  const post = (path, cookie = '', body = {}) =>
    new Promise((resolve, reject) => {
      const req = http.request(
        env.APP_URL + path,
        { method: 'POST', headers: { cookie, origin: env.APP_URL, 'content-type': 'application/json' } },
        (res) => {
          let data = '';
          res
            .on('data', (b) => (data += b))
            .on('end', () => {
              try {
                resolve({
                  status: res.statusCode,
                  cookie: res.headers['set-cookie']?.[0].split(';')[0],
                  ...(data.startsWith('{') ? JSON.parse(data) : {}),
                });
              } catch (e) {
                reject(e);
              }
            });
        },
      );
      req.on('error', reject).end(JSON.stringify(body));
    });
  const login = async (id) => (await post('/fixture/' + id)).cookie;
  const a = await login(10),
    b = await login(10),
    foreign = await login(11);
  const route = '/api/v1/scout/queue-admission/';
  const preview = (i, c = a) => post(route + 'preview', c, { key: keys[i] });
  assert.equal((await preview(0, foreign)).status, 403);
  const first = await preview(0);
  assert.equal(first.status, 200, first.error);
  const held = await preview(1);
  assert.ok(held.plan.hold);
  assert.equal(held.packet, null);
  const plantReview = await preview(2);
  assert.equal(plantReview.status, 200, plantReview.error);
  assert.equal(plantReview.plan.sources[1].statement, statement);
  assert.equal(plantReview.plan.sources.length, 2);
  const raw = captures.get(urls[1]);
  captures.set(urls[1], raw + '!');
  assert.equal((await preview(2)).error, 'scout_queue_source_changed');
  captures.set(urls[1], raw);
  const confirm = async (review = first, c = a, pw = password) =>
    post(route + 'confirm', c, {
      purpose: 'scout_queue_admission',
      password: pw,
      planHash: review.plan.planHash,
    });
  const step = async (...args) => {
    const r = await confirm(...args);
    assert.equal(r.status, 200, r.error);
    assert.equal(r.validForSeconds, 120);
    assert.equal(r.singleUse, true);
  };
  const approve = (r = first, c = a) =>
    post(route + 'approve', c, { packet: r.packet, planHash: r.plan.planHash });
  assert.equal((await confirm(first, a, 'wrong')).status, 401);
  await step();
  assert.equal((await approve(first, b)).error, 'scout_queue_confirmation');
  assert.equal((await approve(plantReview)).error, 'scout_queue_confirmation');
  await step(first, b);
  await post('/logout', b);
  assert.ok([302, 401, 403].includes((await approve(first, b)).status));
  for (const change of ["role='viewer'", 'active=false', 'client_id=11']) {
    await step();
    await q('UPDATE users SET ' + change + ' WHERE id=33');
    assert.equal((await approve()).status, 403);
    await q("UPDATE users SET active=true,role='manager',client_id=10 WHERE id=33");
  }
  await step();
  await q(
    `UPDATE "session" SET sess=jsonb_set(sess::jsonb,'{freshConfirmation,expiresAt}','0') WHERE sess::jsonb ? 'freshConfirmation'`,
  );
  assert.equal((await approve()).error, 'scout_queue_confirmation');
  for (const mutate of [
    (p) => (p.captures[0] += '!'),
    (p) => (p.review.pages[0].sourceUrl = 'https://other.example/'),
    (p) => (p.review.pages[0].statements[0] = '0'.repeat(64)),
    (p) => (p.review.queueHash = '0'.repeat(64)),
  ]) {
    const alt = structuredClone(plantReview);
    mutate(alt.packet);
    await step(plantReview);
    assert.equal((await approve(alt)).status, 409);
  }
  assert.equal((await q('SELECT * FROM acquisition_candidate_decisions')).length, 0);
  await step();
  const results = await Promise.all([approve(), approve()]);
  assert.deepEqual(
    results.map((x) => x.status).sort(),
    [200, 409],
    JSON.stringify(results.map((x) => x.error)),
  );
  assert.equal((await approve()).error, 'scout_queue_confirmation');
  assert.equal((await approve(plantReview)).error, 'scout_queue_confirmation');
  await step(plantReview);
  const approved = await approve(plantReview);
  assert.equal(approved.applied, true, approved.error);
  assert.equal((await approve(plantReview)).error, 'scout_queue_confirmation');
  assert.deepEqual(await unchanged(), original);
  assert.equal(
    (
      await q(
        "SELECT * FROM acquisition_outbound_events WHERE event_type='scout_admission_approved' AND payload->>'approvedBy'='33'",
      )
    ).length,
    2,
  );
  assert.equal(
    (await q("SELECT * FROM acquisition_outbound_events WHERE event_type='scout_queue_claim'")).length,
    0,
  );
  assert.equal(process.env.SCOUT_P0_QUEUE_ENABLED, 'false');
  for (const subjects of [[keys[2]], [keys[2], keys[0]], keys, [keys[1]]])
    assert.equal((await P.inspect(db, { subjects })).proposal, null);
  for (const subjects of [[keys[0]], [keys[0], keys[2]]])
    assert.equal((await P.inspect(db, { subjects })).proposal.slots.length, subjects.length);
  const schedule = require('../../services/scoutQueueRecovery');
  const run = () => schedule.runScheduled(db);
  await assert.rejects(run(), { code: 'scout_queue_controls' });
  assert.equal((await q('SELECT * FROM api_usage_events')).length, 0);
  const { proposal } = await P.inspect(db, { subjects: [keys[0], keys[2]] });
  const quote = {
    verified: true,
    reference: 'offline',
    verifiedAt: '2026-12-01T12:00:00Z',
    validUntil: '2026-12-24T12:00:00Z',
  };
  const auth = {
    ...proposal,
    release: process.env.RENDER_GIT_COMMIT,
    approvalRef: 'synthetic',
    internalHandoff: true,
    start: '2026-12-16',
    prices: { hunter: { ...quote, maxMicros: 24500 }, bouncer: { ...quote, maxMicros: 7000 } },
  };
  Object.assign(process.env, {
    SCOUT_P0_QUEUE_ENABLED: 'true',
    BOUNCER_ENABLED: 'true',
    BOUNCER_API_KEY: randomUUID(),
    HUNTER_API_KEY: randomUUID(),
  });
  const arm = (a) => {
    process.env.SCOUT_P0_QUEUE_AUTHORITY = JSON.stringify(a);
  };
  arm({ ...auth, release: 'b'.repeat(40) });
  await assert.rejects(run(), { code: 'scout_queue_authority' });
  for (const provider of ['hunter', 'bouncer']) {
    const bad = structuredClone(auth);
    bad.prices[provider].maxMicros++;
    arm(bad);
    await assert.rejects(run(), { code: 'scout_queue_reviewed_limits' });
  }
  arm(auth);
  let calls = 0;
  t.mock.method(require('axios'), 'get', async (url, opts) => {
    assert.equal(url, 'https://api.hunter.io/v2/domain-search');
    assert.equal(opts.maxRedirects, 0);
    calls++;
    return { status: 200, data: { data: { emails: [] } } };
  });
  const days = P.authority().days;
  assert.deepEqual(days, ['2026-12-16', '2026-12-17', '2026-12-18', '2026-12-21', '2026-12-22']);
  if (process.env.PF_006M_CAP) {
    // Separate fresh databases. No resetting a claim or reusing a slot.
    const daily = process.env.PF_006M_CAP === 'day';
    const count = daily ? 2 : 4;
    const day = daily ? days[0] : '2026-12-15';
    await q(
      `INSERT INTO api_usage_events(id,provider,agent_name,tenant_id,mission_id,operation,status,reserved_usd,pricing_basis,usage)
        SELECT gen_random_uuid(),'bouncer','fixture',10,$2,'test','ok',0.2,'test',$3 FROM generate_series(1,$1::int)`,
      [count, auth.missionId, { budgetScope: 'scout_p0_queue_v1', day }],
    );
    await assert.rejects(run(), { code: 'scout_queue_spend_limit' });
    assert.deepEqual(await run(), { status: 'already_claimed' });
    assert.equal(calls, 0);
    assert.equal((await q('SELECT * FROM api_usage_events')).length, count);
    return;
  }
  for (const day of days) {
    time = day + 'T22:15:00Z';
    await assert.rejects(run(), { code: 'scout_queue_outside_window' });
    time = day + 'T22:00:00Z';
    const pair = await Promise.all([run(), run()]);
    assert.deepEqual(
      pair.map((x) => x.status).sort(),
      days.indexOf(day) < 2 ? ['already_claimed', 'zero_yield'] : ['observation_only', 'observation_only'],
    );
  }
  time = '2026-12-23T22:00:00Z';
  await assert.rejects(run(), { code: 'scout_queue_outside_window' });
  assert.equal(calls, 2);
  assert.equal(
    (await q("SELECT * FROM acquisition_outbound_events WHERE event_type='scout_queue_observation'")).length,
    3,
  );
  assert.equal(
    (await q("SELECT * FROM acquisition_outbound_events WHERE event_type='scout_queue_claim'")).length,
    2,
  );
  assert.equal(
    (
      await q(
        "SELECT * FROM acquisition_outbound_events WHERE event_type='scout_queue_outcome' AND payload->>'netCleanInventoryDelta'='0' AND payload->>'reason'='email_unresolved'",
      )
    ).length,
    2,
  );
  assert.deepEqual(
    await q('SELECT provider,status,(reserved_usd*1000000)::int micros FROM api_usage_events'),
    Array(2).fill({ provider: 'hunter', status: 'ok', micros: 24500 }),
  );
  assert.deepEqual(await unchanged(), original);
};
