'use strict';
const M = require('module'),
  fs = require('fs'),
  path = require('path'),
  assert = require('assert/strict');
const test = fs.realpathSync(__dirname + '/C/test/livingWorkspaceAuthenticatedGatewayPg18.test.js');
const source = fs.readFileSync(test, 'utf8');
// Run the pinned 004S HTTP ceremony against this database in place of its standalone bootstrap.
for (const marker of [
  'async function seed',
  'async function post',
  "test('004S/",
  '  const admin=new Pool',
  '  await seed(admin)',
  '  runtime=new Pool',
  "  await t.test('durable challenge",
  'confirmed.body.receipt.sendAuthority,false',
  'findValidExecutionApproval([{kind:',
])
  assert(source.includes(marker), marker);
const m = new M(test);
m.filename = test;
m.paths = M._nodeModulePaths(path.dirname(test));
m._compile(
  source.slice(0, source.indexOf('async function seed')) +
    source.slice(source.indexOf('async function post'), source.indexOf("test('004S/")) +
    'module.exports=async function(instance,t){' +
    source.slice(source.indexOf('  const admin=new Pool'), source.indexOf('  await seed(admin)')) +
    source.slice(source.indexOf('  runtime=new Pool'), source.indexOf("  await t.test('durable challenge")) +
    `for(const u of [3,4,5]){const res=await send(await login(u),'getDraft',emptyScope({artifactId:id}));assert.equal(res.body.ok,false)}
}`,
  test,
);
exports.seed = async (db, report) => {
  console.log(
    'tenant status',
    (await db.query('select id,active,operator_switchable from clients where id in (1,10)')).rows,
  );
  await db.query(`INSERT INTO users(id,name,email,role,client_id,password_hash,active,email_verified,password_change_required)
SELECT uid,'Synthetic','local'||uid||'@example.test',r,tid,'synthetic-hash',true,true,false FROM (values (2,'manager',10),(3,'viewer',10),(4,'client',10),(5,'manager',1)) as t(uid,r,tid);
INSERT INTO companies(id,client_id,name,website) VALUES('10000000-0000-4000-8000-000000000001',10,'Synthetic','https://northgatebakery.com');
INSERT INTO prospects(id,client_id,company_id,email,email_verified,email_status,do_not_contact,is_synthetic,acquisition_metadata,ao_outreach_review_required${['C', 'fault'].includes(process.argv[2]) ? ',enrichment_provenance' : ''})
VALUES('20000000-0000-4000-8000-000000000001',10,'10000000-0000-4000-8000-000000000001','mara@northgatebakery.com',true,'verified',false,false,
'{"contactResolution":{"finalState":"VERIFIED_FOUNDER_EMAIL","bestEmail":"mara@northgatebakery.com"}}'::jsonb,false${['C', 'fault'].includes(process.argv[2]) ? `,'{"email":{"source":"existing_crm"}}'::jsonb` : ''})`);
  const ev = await require('./C/services/livingWorkspaceGovernedDraftService').readCanonicalCrmEvidence({
    db,
    tenantId: '10',
    recipientRef: '20000000-0000-4000-8000-000000000001',
  });
  const contract = require('./C/packages/living-workspace/GovernedDraftContract');
  const provenance = { kind: 'operator_authored', sourceRef: null };
  const artifact = contract.createDraftArtifact({
    id: 'lwd:fixture',
    tenantId: '10',
    originActorId: 'operator-1',
    createdAt: '2026-12-14T00:00:00.000Z',
    provenance,
  });
  const pair = contract.appendDraftRevision({
    artifact,
    previousRevision: null,
    recipientEvidence: ev,
    authorActorId: 'operator-1',
    createdAt: '2026-12-14T00:01:00.000Z',
    provenance,
    content: {
      subject: 'Fixture',
      greeting: 'Hello',
      bodyBlocks: [{ id: 'block', text: 'Test' }],
      signature: { closing: 'Best', senderName: 'Tester' },
    },
  });
  assert(pair);
  const readiness = contract.deriveDraftReadiness({ ...pair, currentEvidence: ev });
  assert.deepEqual(
    readiness,
    process.argv[2] === 'missing'
      ? { state: 'missing_information', blockers: ['verified_eligible_recipient_required'] }
      : { state: 'ready_for_content_review', blockers: [] },
  );
  report.crm = [ev.verification, ev.eligibility, ev.eligibilityReason];
  assert.equal(ev.eligibility, process.argv[2] === 'missing' ? 'blocked' : 'eligible');
  assert.equal(
    ev.eligibilityReason,
    ['C', 'fault'].includes(process.argv[2]) ? null : 'missing_email_provenance',
  );
};
exports.run = async (c, url, report) => {
  const clean = [];
  try {
    await m.exports(
      { connectionString: url, stop: async () => {} },
      { after: (f) => clean.push(f), test: async (n, f) => f() },
    );
  } finally {
    for (const f of clean.reverse()) await f();
  }
  const hist = async () => {
    const data = {};
    for (const { relname: n } of report['201'].tables.filter(
      (t) => t.relkind === 'r' && t.relname.startsWith('living_workspace_'),
    )) {
      data[n] = (
        await c.query(
          "select count(*)::int n,encode(sha256(convert_to(string_agg(to_jsonb(t)::text,chr(10) order by to_jsonb(t)::text),'UTF8')),'hex') sha from " +
            n +
            ' t',
        )
      ).rows[0];
      assert(data[n].n > 0, n);
    }
    return data;
  };
  report.recheck = hist;
  report.history = await hist();
  report.audit = (await c.query(fs.readFileSync(__dirname + '/audit.sql', 'utf8'))).rows[0];
  console.log(report.audit);
  assert.deepEqual(report.audit, {
    matched: report.history.living_workspace_gateway_claims.n,
    human: 1,
    exact: 1,
  });
  assert.equal(report.history.living_workspace_gateway_claims.n, 15);
  assert.equal(report.history.living_workspace_gateway_audit.n, 15);
  for (const t of [
    'email_content_reviews',
    'email_drafts',
    'email_revisions',
    'gateway_human_events',
    'review_challenges',
  ])
    assert.equal(report.history['living_workspace_' + t].n, 1);
  report.refusals = [];
  for (const name of fs
    .readdirSync(__dirname + '/C/migrations')
    .filter((n) => n.includes('living-workspace') && n.endsWith('rollback.sql'))
    .sort()
    .reverse()) {
    await c.query('SET ROLE lw_migration_owner');
    try {
      await assert.rejects(c.query(fs.readFileSync(__dirname + '/C/migrations/' + name, 'utf8')), (e) => {
        report.refusals.push([name, e.message]);
        return (
          e.message ===
          'living_workspace_' +
            (name.includes('challenges') ? 'challenge_' : name.includes('gateway') ? 'gateway_' : '') +
            'history_exists'
        );
      });
    } finally {
      await c.query('ROLLBACK');
      await c.query('RESET ROLE');
    }
    assert.deepEqual(await hist(), report.history);
  }
  assert.equal(report.refusals.length, 4);
};
