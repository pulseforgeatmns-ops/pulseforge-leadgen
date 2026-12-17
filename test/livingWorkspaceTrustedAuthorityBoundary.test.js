'use strict';

// 004M: conditional boundary harness only. It does not install a migration,
// mount the governed draft service, or grant the application role new rights.
const { test } = require('node:test');
const assert = require('node:assert/strict');
const { createHmac, randomBytes } = require('node:crypto');
const { Client } = require('pg');
const { startDisposablePostgres } = require('./helpers/disposablePostgres');
const { findValidExecutionApproval } = require('../packages/acquisition-mission/ExecutionApproval');

const tenant = 10;
const artifact = 'synthetic-draft';
const revision = 'a'.repeat(64);
const evidence = 'b'.repeat(64);
const secret = randomBytes(32).toString('hex');
let nonce = 0;

function claim(overrides = {}) {
  return { v: 1, iss: 'isolated-session-issuer', sid: 'synthetic-session',
    actor: 2, tenant, role: 'manager', op: 'read', artifact, revision,
    evidence, human: false, humanEventId: null, iat: Date.now() - 1000,
    exp: Date.now() + 30000, nonce: `synthetic-${++nonce}`, ...overrides };
}
function signed(payload) {
  const body = JSON.stringify(payload);
  return [body, createHmac('sha256', secret).update(body).digest('hex')];
}

const schema = `
  CREATE SCHEMA lw004m;
  CREATE EXTENSION pgcrypto WITH SCHEMA lw004m;
  CREATE ROLE lw004m_owner NOLOGIN;
  CREATE ROLE lw004m_runtime LOGIN;
  REVOKE CREATE ON SCHEMA public FROM PUBLIC;
  ALTER SCHEMA lw004m OWNER TO lw004m_owner;
  CREATE TABLE lw004m.issuer_key (id integer PRIMARY KEY, secret text NOT NULL);
  CREATE TABLE lw004m.session_snapshot (sid text PRIMARY KEY, actor integer NOT NULL,
    tenant integer NOT NULL, expires_at timestamptz NOT NULL, active boolean NOT NULL);
  CREATE TABLE lw004m.actor (id integer PRIMARY KEY, role text NOT NULL,
    tenant integer, active boolean NOT NULL);
  CREATE TABLE lw004m.tenant (id integer PRIMARY KEY, active boolean NOT NULL);
  CREATE TABLE lw004m.used_nonce (nonce text PRIMARY KEY, used_at timestamptz NOT NULL DEFAULT clock_timestamp());
  CREATE TABLE lw004m.draft (tenant integer NOT NULL, id text NOT NULL,
    revision text NOT NULL, evidence text NOT NULL, body text NOT NULL,
    PRIMARY KEY (tenant,id));
  CREATE TABLE lw004m.review (tenant integer NOT NULL, artifact text NOT NULL,
    revision text NOT NULL, evidence text NOT NULL, actor integer NOT NULL,
    send_authority boolean NOT NULL DEFAULT false CHECK (send_authority = false),
    PRIMARY KEY (tenant,artifact,revision));
  CREATE TABLE lw004m.audit (nonce text PRIMARY KEY, tenant integer NOT NULL,
    actor integer NOT NULL, op text NOT NULL, artifact text NOT NULL,
    at timestamptz NOT NULL DEFAULT clock_timestamp());
  INSERT INTO lw004m.issuer_key VALUES (1,'${secret}');
  INSERT INTO lw004m.session_snapshot VALUES
    ('synthetic-session',2,10,clock_timestamp()+interval '10 minutes',true);
  INSERT INTO lw004m.actor VALUES (1,'admin',NULL,true),(2,'manager',10,true),
    (3,'viewer',10,true),(4,'client',10,true),(5,'manager',11,true),
    (6,'other',10,true);
  INSERT INTO lw004m.tenant VALUES (10,true),(11,true);
  INSERT INTO lw004m.draft VALUES (10,'synthetic-draft',repeat('a',64),repeat('b',64),'operator copy');
  CREATE FUNCTION lw004m.reject_history() RETURNS trigger LANGUAGE plpgsql AS $$
  BEGIN RAISE EXCEPTION 'immutable_history'; END $$;
  CREATE TRIGGER review_immutable BEFORE UPDATE OR DELETE ON lw004m.review
    FOR EACH ROW EXECUTE FUNCTION lw004m.reject_history();
  CREATE TRIGGER audit_immutable BEFORE UPDATE OR DELETE ON lw004m.audit
    FOR EACH ROW EXECUTE FUNCTION lw004m.reject_history();
  ALTER TABLE lw004m.issuer_key OWNER TO lw004m_owner;
  ALTER TABLE lw004m.session_snapshot OWNER TO lw004m_owner;
  ALTER TABLE lw004m.actor OWNER TO lw004m_owner;
  ALTER TABLE lw004m.tenant OWNER TO lw004m_owner;
  ALTER TABLE lw004m.used_nonce OWNER TO lw004m_owner;
  ALTER TABLE lw004m.draft OWNER TO lw004m_owner;
  ALTER TABLE lw004m.review OWNER TO lw004m_owner;
  ALTER TABLE lw004m.audit OWNER TO lw004m_owner;
  ALTER FUNCTION lw004m.reject_history() OWNER TO lw004m_owner;
  REVOKE ALL ON SCHEMA lw004m FROM PUBLIC;
  REVOKE ALL ON ALL TABLES IN SCHEMA lw004m FROM PUBLIC;
  REVOKE ALL ON ALL FUNCTIONS IN SCHEMA lw004m FROM PUBLIC;
  GRANT EXECUTE ON FUNCTION lw004m.hmac(bytea,bytea,text) TO lw004m_owner;
  GRANT USAGE ON SCHEMA lw004m TO lw004m_runtime;
`;

const gate = `
CREATE FUNCTION lw004m.gate(payload text, signature text, requested_op text,
  requested_tenant integer, requested_artifact text, requested_revision text,
  requested_evidence text) RETURNS text
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, lw004m AS $$
DECLARE c jsonb; k text; current_draft record; actor_row record;
BEGIN
  IF payload IS NULL OR length(payload)>4096 OR signature !~ '^[a-f0-9]{64}$' THEN
    RAISE EXCEPTION 'invalid_authorization'; END IF;
  SELECT secret INTO k FROM lw004m.issuer_key WHERE id=1;
  IF signature IS DISTINCT FROM encode(lw004m.hmac(convert_to(payload,'utf8'),
    convert_to(k,'utf8'),'sha256'),'hex') THEN RAISE EXCEPTION 'invalid_authorization'; END IF;
  c := payload::jsonb;
  IF c->>'v' <> '1' OR c->>'iss' <> 'isolated-session-issuer'
    OR c->>'op' IS DISTINCT FROM requested_op
    OR (c->>'tenant')::integer IS DISTINCT FROM requested_tenant
    OR c->>'artifact' IS DISTINCT FROM requested_artifact
    OR c->>'revision' IS DISTINCT FROM requested_revision
    OR c->>'evidence' IS DISTINCT FROM requested_evidence
    OR c->>'nonce' IS NULL OR length(c->>'nonce')>160
    OR (c->>'iat')::bigint > floor(extract(epoch from clock_timestamp())*1000)::bigint
    OR (c->>'exp')::bigint <= floor(extract(epoch from clock_timestamp())*1000)::bigint
    OR (c->>'exp')::bigint - (c->>'iat')::bigint > 60000
    OR requested_op NOT IN ('read','create','revise','refresh','review','history')
    OR requested_tenant IS NULL OR requested_artifact IS NULL
  THEN RAISE EXCEPTION 'invalid_authorization'; END IF;
  IF NOT EXISTS (SELECT 1 FROM lw004m.session_snapshot s
    WHERE s.sid=c->>'sid' AND s.actor=(c->>'actor')::integer
      AND s.tenant=requested_tenant AND s.active AND s.expires_at>clock_timestamp())
    OR NOT EXISTS (SELECT 1 FROM lw004m.tenant t
      WHERE t.id=requested_tenant AND t.active)
  THEN RAISE EXCEPTION 'session_or_tenant_unavailable'; END IF;
  SELECT * INTO actor_row FROM lw004m.actor a WHERE a.id=(c->>'actor')::integer;
  IF actor_row.id IS NULL OR NOT actor_row.active
    OR actor_row.role NOT IN ('admin','manager')
    OR actor_row.role IS DISTINCT FROM c->>'role'
    OR (actor_row.role='manager' AND actor_row.tenant IS DISTINCT FROM requested_tenant)
  THEN RAISE EXCEPTION 'role_denied'; END IF;
  IF requested_op='review' AND (c->>'human' IS DISTINCT FROM 'true'
    OR nullif(c->>'humanEventId','') IS NULL)
  THEN RAISE EXCEPTION 'human_control_required'; END IF;
  IF requested_op IN ('read','revise','refresh','review','history') THEN
    SELECT * INTO current_draft FROM lw004m.draft d
      WHERE d.tenant=requested_tenant AND d.id=requested_artifact FOR UPDATE;
    IF current_draft.id IS NULL THEN RAISE EXCEPTION 'artifact_unavailable'; END IF;
  END IF;
  IF requested_op IN ('revise','refresh','review') AND
    (current_draft.revision IS DISTINCT FROM requested_revision
      OR current_draft.evidence IS DISTINCT FROM requested_evidence)
  THEN RAISE EXCEPTION 'stale_binding'; END IF;
  INSERT INTO lw004m.used_nonce(nonce) VALUES (c->>'nonce');
  IF requested_op='create' THEN
    INSERT INTO lw004m.draft VALUES (requested_tenant,requested_artifact,
      requested_revision,requested_evidence,'operator copy');
  ELSIF requested_op='review' THEN
    INSERT INTO lw004m.review(tenant,artifact,revision,evidence,actor)
      VALUES(requested_tenant,requested_artifact,requested_revision,
        requested_evidence,actor_row.id);
  END IF;
  INSERT INTO lw004m.audit(nonce,tenant,actor,op,artifact)
    VALUES(c->>'nonce',requested_tenant,actor_row.id,requested_op,requested_artifact);
  RETURN 'ok';
END $$;
ALTER FUNCTION lw004m.gate(text,text,text,integer,text,text,text) OWNER TO lw004m_owner;
REVOKE ALL ON FUNCTION lw004m.gate(text,text,text,integer,text,text,text) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION lw004m.gate(text,text,text,integer,text,text,text) TO lw004m_runtime;
`;

test('004M conditional trusted authorization boundary on disposable PostgreSQL 18.7', async t => {
  const pg = await startDisposablePostgres('lw-004m-');
  assert.match(pg.serverVersion, /^18\.7\b/);
  const owner = new Client({ connectionString: pg.connectionString });
  const runtime = new Client({ connectionString: pg.connectionString.replace('postgres@','lw004m_runtime@') });
  t.after(async () => { await runtime.end(); await owner.end(); await pg.stop(); });
  await owner.connect();
  await owner.query(schema);
  await owner.query(gate);
  await runtime.connect();
  const invoke = async (c, sig) => {
    const [payload, signature] = sig ? [JSON.stringify(c), sig] : signed(c);
    return runtime.query('SELECT lw004m.gate($1,$2,$3,$4,$5,$6,$7) AS result',
      [payload, signature, c.op, c.tenant, c.artifact, c.revision, c.evidence]);
  };
  const denied = async (c, pattern, sig) => assert.rejects(invoke(c,sig), pattern);

  await t.test('valid actor, tenant, admin, manager, reads and history', async () => {
    assert.equal((await invoke(claim())).rows[0].result,'ok');
    assert.equal((await invoke(claim({ op:'history' }))).rows[0].result,'ok');
    assert.equal((await invoke(claim({ op:'revise' }))).rows[0].result,'ok');
    assert.equal((await invoke(claim({ op:'refresh' }))).rows[0].result,'ok');
    assert.equal((await invoke(claim({ op:'create',artifact:'synthetic-new' }))).rows[0].result,'ok');
    await owner.query("UPDATE lw004m.session_snapshot SET actor=1 WHERE sid='synthetic-session'");
    assert.equal((await invoke(claim({ actor:1, role:'admin' }))).rows[0].result,'ok');
    await owner.query("UPDATE lw004m.session_snapshot SET actor=2 WHERE sid='synthetic-session'");
  });
  await t.test('missing, unknown and foreign tenants fail closed', async () => {
    await denied(claim({ tenant:null }),/invalid_authorization|session_or_tenant_unavailable/);
    await denied(claim({ tenant:999 }),/session_or_tenant_unavailable/);
    await denied(claim({ tenant:11 }),/session_or_tenant_unavailable/);
    await denied(claim({ artifact:'foreign-draft' }),/artifact_unavailable/);
  });
  await t.test('viewer, client, other role and mismatched manager deny', async () => {
    for (const [id,role] of [[3,'viewer'],[4,'client'],[6,'other'],[5,'manager']]) {
      await owner.query('UPDATE lw004m.session_snapshot SET actor=$1 WHERE sid=$2',[id,'synthetic-session']);
      await denied(claim({ actor:id, role }),/role_denied/);
    }
    await owner.query("UPDATE lw004m.session_snapshot SET actor=2 WHERE sid='synthetic-session'");
  });
  await t.test('human event, exact revision, evidence, expiry and replay', async () => {
    await denied(claim({ op:'review' }),/human_control_required/);
    await denied(claim({ op:'review',human:true }),/human_control_required/);
    await denied(claim({ op:'review',human:true,humanEventId:'synthetic-confirm',revision:'c'.repeat(64) }),/stale_binding/);
    await denied(claim({ op:'review',human:true,humanEventId:'synthetic-confirm',evidence:'d'.repeat(64) }),/stale_binding/);
    await denied(claim({ exp:Date.now()-1 }),/invalid_authorization/);
    const altered=claim(); const [payload, signature]=signed(altered);
    assert.ok(payload.includes('synthetic-draft'));
    await denied({ ...altered, tenant:11 },/invalid_authorization/,signature);
    const c=claim({ op:'review',human:true,humanEventId:'synthetic-confirm' });
    assert.equal((await invoke(c)).rows[0].result,'ok');
    await denied(c,/duplicate key/);
    assert.equal((await owner.query('SELECT send_authority FROM lw004m.review')).rows[0].send_authority,false);
    assert.equal(findValidExecutionApproval([{kind:'content_review',artifactId:artifact,
      revisionId:revision,decision:'approved',sendAuthority:false}],artifact),null);
  });
  await t.test('session and role revocation fail closed', async () => {
    await owner.query("UPDATE lw004m.session_snapshot SET active=false WHERE sid='synthetic-session'");
    await denied(claim(),/session_or_tenant_unavailable/);
    await owner.query("UPDATE lw004m.session_snapshot SET active=true WHERE sid='synthetic-session'");
    await owner.query('UPDATE lw004m.actor SET active=false WHERE id=2');
    await denied(claim(),/role_denied/);
    await owner.query('UPDATE lw004m.actor SET active=true WHERE id=2');
  });
  await t.test('unsigned and direct runtime access have no authority', async () => {
    await denied(claim(),/invalid_authorization/,'0'.repeat(64));
    const rights=await runtime.query(`SELECT
      has_table_privilege(current_user,'lw004m.issuer_key','SELECT') AS key_read,
      has_table_privilege(current_user,'lw004m.draft','SELECT') AS draft_read,
      has_table_privilege(current_user,'lw004m.draft','INSERT') AS draft_insert,
      has_table_privilege(current_user,'lw004m.review','INSERT') AS review_insert,
      has_table_privilege(current_user,'lw004m.audit','UPDATE') AS audit_update,
      has_schema_privilege(current_user,'lw004m','CREATE') AS schema_create,
      pg_has_role(current_user,'lw004m_owner','MEMBER') AS owner_member`);
    assert.deepEqual(Object.values(rights.rows[0]),[false,false,false,false,false,false,false]);
  });
  await t.test('audit identity, immutable history and no execution imports', async () => {
    const rows=await owner.query(`SELECT a.actor,a.tenant,a.op,r.actor AS reviewer
      FROM lw004m.audit a LEFT JOIN lw004m.review r
      ON r.tenant=a.tenant AND r.artifact=a.artifact AND a.op='review'
      WHERE a.op='review'`);
    assert.deepEqual(rows.rows,[{actor:2,tenant:10,op:'review',reviewer:2}]);
    const triggers=await owner.query(`SELECT tgname,tgenabled FROM pg_trigger WHERE NOT tgisinternal
      AND tgname IN ('review_immutable','audit_immutable') ORDER BY tgname`);
    assert.deepEqual(triggers.rows,[{tgname:'audit_immutable',tgenabled:'O'},
      {tgname:'review_immutable',tgenabled:'O'}]);
    assert.equal(require.cache[require.resolve('../packages/acquisition-mission/OutboundExecution')],undefined);
  });
});
