'use strict';

// Only the offline database owner installs these fixed SQL operations. No
// identifiers, query text, role or search path can be supplied by the caller.
const { deduplicate } = require('../../utils/scoutQueueSchema');
const spreadsheetTables = [
  'users','prospects','companies','ao_leads','ao_contacts','ao_follow_up_tasks',
  'ao_prospect_activity','touchpoints','ao_prospect_tasks','max_ao_follow_up_tasks',
  'tenant_outreach_suppressions','prospect_notes','prospect_lifecycle_events',
  'max_spreadsheet_contacts','max_spreadsheet_suppressions','max_spreadsheet_relationships',
];

const quarantineLock = {
  signature: 'pf_runtime_lock_quarantine(text)', result: 'boolean',
  body: `SELECT EXISTS (SELECT 1 FROM public.anchor_email_quarantines
    WHERE tenant_id='10' AND decision_hash=$1 AND id='quarantine_' || $1
      AND $1 ~ '^[0-9a-f]{64}$' FOR SHARE)`,
};

const emmettMarker = {
  signature: 'pf_runtime_emmett_autosend_marker_present()', result: 'boolean',
  body: `SELECT EXISTS (
  SELECT 1 FROM ONLY public.emmett_schema_migrations
  WHERE name = '2026-07-02-enable-anchor-autosend'
)`,
};

async function assertEmmettMarkerRelation(db, role) {
  const { rows: [relation] } = await db.query(`
    SELECT c.relkind='r' AND c.relowner=d.datdba AND NOT (
      c.relrowsecurity OR c.relforcerowsecurity OR c.relhassubclass OR c.relhasrules
      OR EXISTS (SELECT FROM pg_inherits WHERE inhrelid=c.oid)
    ) AND (
      SELECT count(*)=2 AND count(*) FILTER (WHERE a.attnotnull AND
        ((a.attname='name' AND a.atttypid='text'::regtype
          AND a.attcollation=(SELECT typcollation FROM pg_type WHERE oid='text'::regtype))
         OR (a.attname='applied_at' AND a.atttypid='timestamptz'::regtype)))=2
      FROM pg_attribute a WHERE a.attrelid=c.oid AND a.attnum>0 AND NOT a.attisdropped
    ) AND EXISTS (
      SELECT FROM pg_constraint k JOIN pg_attribute a ON a.attrelid=k.conrelid
      WHERE k.conrelid=c.oid AND k.contype='p' AND k.convalidated
        AND a.attname='name' AND k.conkey=ARRAY[a.attnum]
    ) AND NOT has_table_privilege($1,c.oid,'SELECT,INSERT,UPDATE,DELETE,TRUNCATE,REFERENCES,TRIGGER,MAINTAIN')
      AND NOT has_any_column_privilege($1,c.oid,'SELECT,INSERT,UPDATE,REFERENCES') AS valid
    FROM pg_class c JOIN pg_database d ON d.datname=current_database()
    WHERE c.oid=to_regclass('public.emmett_schema_migrations')`, [role]);
  if (!relation?.valid) throw Error('Untrusted Emmett marker relation');
}

async function requireEmmettMarker(db) {
  const { rows } = await db.query(
    'SELECT public.pf_runtime_emmett_autosend_marker_present() AS present');
  if (rows.length !== 1 || rows[0]?.present !== true) {
    throw Error('prepared_schema_missing: emmett_schema_migrations.autosend');
  }
}

const operations = [
  quarantineLock,
  {
    signature: 'pf_runtime_lock_spreadsheet()', result: 'void',
    // Same statement, order and mode as the original importer. Locks remain
    // held by the calling transaction through verification and COMMIT.
    body: 'LOCK TABLE ' + spreadsheetTables.map(n => 'public.' + n).join(', ') + ' IN SHARE ROW EXCLUSIVE MODE',
  }, {
    signature: 'pf_runtime_backfill_activity_client()', result: 'void',
    body: 'UPDATE public.activity_log SET client_id=1 WHERE client_id IS NULL',
  }, {
    signature: 'pf_runtime_deduplicate_scout()', result: 'void',
    body: deduplicate.trim(),
  }, {
    signature: 'pf_runtime_finish_merge(text,text,text)', result: 'boolean',
    // A surviving record in this transaction must name the secondary as
    // its last merge and already have every subject link. No general DELETE.
    body: `WITH removed AS (
      DELETE FROM public.knowledge_evidence AS s
      USING public.knowledge_evidence AS p
      WHERE p.tenant_id=$1 AND s.tenant_id=$1 AND p.id=$2 AND s.id=$3 AND $2<>$3
        AND p.xmin=pg_current_xact_id()::xid
        AND jsonb_typeof(p.body #> '{payload,mergedFrom}')='array'
        AND (p.body #> '{payload,mergedFrom}') ->> -1 = $3
        AND p.metadata->>'mergedAt' IS NOT NULL
        AND NOT EXISTS (
          SELECT FROM public.knowledge_edges src
          WHERE src.tenant_id=$1 AND src.from_id=$3 AND src.type='ABOUT'
            AND NOT EXISTS (SELECT FROM public.knowledge_edges dst
              WHERE dst.tenant_id=$1 AND dst.from_id=$2 AND dst.to_id=src.to_id AND dst.type='ABOUT'))
      RETURNING s.tenant_id, s.id
    ), cleaned AS (
      DELETE FROM public.knowledge_edges e USING removed r
      WHERE e.tenant_id=r.tenant_id AND (e.from_id=r.id OR e.to_id=r.id)
    ) SELECT EXISTS (SELECT FROM removed)`,
  },
];

async function inspectOperations(db, role) {
  const missing = [], approved = [];
  let markerPresent = false;
  const guarded = ['knowledge_evidence', 'knowledge_edges', 'scout_queue', 'activity_log', 'anchor_email_quarantines'];
  const { rows: unsafe } = await db.query(`SELECT relname FROM pg_class
    WHERE relnamespace='public'::regnamespace AND relname=ANY($1::text[])
      AND (relkind<>'r' OR relrowsecurity OR relforcerowsecurity OR relhassubclass OR relhasrules
        OR relowner<>(SELECT datdba FROM pg_database WHERE datname=current_database()))`,[guarded]);
  if (unsafe.length) throw Error('Owner operation requires owner-controlled ordinary tables without RLS, inheritance or rules');
  for (const op of [...operations, emmettMarker]) {
    const { rows: [fn] } = await db.query(`
      SELECT p.oid, p.prosecdef AND p.proowner=d.datdba AND p.prokind='f'
        AND p.prolang=(SELECT oid FROM pg_language WHERE lanname='sql')
        AND p.prorettype=$2::regtype AND NOT p.proretset AND p.provolatile='v'
        AND p.proconfig=ARRAY['search_path=pg_catalog, pg_temp']
        AND NOT p.proisstrict AND p.proparallel='u' AND p.prosqlbody IS NULL AND p.prosrc=$3 AND p.pronargdefaults=0
        AND NOT EXISTS (SELECT FROM aclexplode(coalesce(p.proacl,acldefault('f',p.proowner))) x
          WHERE x.grantee<>p.proowner AND (x.grantee IS DISTINCT FROM r.oid OR x.is_grantable))
        AND has_function_privilege(r.oid,p.oid,'EXECUTE')
        AND (NOT $5::boolean OR (
          NOT p.proleakproof AND p.proargnames IS NULL AND p.prosupport=0
          AND p.procost=100 AND p.prorows=0 AND p.pronargs=0
          AND EXISTS (SELECT FROM aclexplode(p.proacl) x
            WHERE x.grantee=r.oid AND x.grantor=d.datdba AND x.privilege_type='EXECUTE')
        )) AS valid
      FROM pg_proc p JOIN pg_database d ON d.datname=current_database()
      LEFT JOIN pg_roles r ON r.rolname=$4
      WHERE p.oid=to_regprocedure($1)`, ['public.'+op.signature, op.result, op.body, role, op === emmettMarker]);
    if (!fn) {
      if (op !== emmettMarker) missing.push(op.signature);
      continue;
    }
    if (!fn.valid) throw Error('Untrusted runtime operation: ' + op.signature);
    if (op === emmettMarker) {
      await assertEmmettMarkerRelation(db, role);
      markerPresent = true;
    }
    approved.push(fn.oid);
  }
  return { missing, approved, markerPresent };
}

// The existing workers-off API can serve operator reads without Scout's
// locking capability. Prepared deployments and offline verification stay strict.
// inspectOperations rejects malformed installed operations before this decision.
function allowsMissingScoutLock(missing, env) {
  return env?.PF_DB_RUNTIME_ROLE === 'pulseforge_runtime'
    && env.PF_DISABLE_BACKGROUND_WORKERS === '1'
    && [undefined, '', '0', 'false'].includes(env.PF_PREPARED_RUNTIME_SCHEMA)
    && missing.length === 1 && missing[0] === quarantineLock.signature;
}

async function lockResearchQuarantine(db, decisionHash) {
  // Check the actual transaction, including CLI and already-running callers.
  // Never fall back to an unlocked existence check or a different identity.
  const { missing } = await inspectOperations(db, 'pulseforge_runtime');
  if (missing.length) return false;
  const { rows: [binding] } = await db.query(
    'SELECT public.pf_runtime_lock_quarantine($1) AS locked', [decisionHash]);
  return binding?.locked === true;
}

async function installOperations(db, role, { quarantineOnly = false, emmettMarkerOnly = false } = {}) {
  if (emmettMarkerOnly) {
    if (quarantineOnly || role !== 'pulseforge_runtime') throw Error('Invalid Emmett marker installation');
    const { rows: [owner] } = await db.query(`
      SELECT datdba=current_user::regrole::oid AND current_user=session_user AS valid
      FROM pg_database WHERE datname=current_database()`);
    if (!owner?.valid) throw Error('Database owner required for Emmett marker installation');
    // Requires the offline caller's transaction and serializes owner installs.
    await db.query('LOCK TABLE ONLY public.emmett_schema_migrations IN SHARE ROW EXCLUSIVE MODE');
    await assertEmmettMarkerRelation(db, role);
  }
  const { missing, markerPresent } = await inspectOperations(db, role);
  const selected = emmettMarkerOnly ? [emmettMarker] : quarantineOnly ? [quarantineLock] : operations;
  if (emmettMarkerOnly && !markerPresent) missing.push(emmettMarker.signature);
  for (const {signature, result, body} of selected) {
    if (!missing.includes(signature)) continue;
    // Called inside the grant transaction. No replacement of existing
    // functions and no externally visible PUBLIC execution interval.
    await db.query(`CREATE FUNCTION public.${signature} RETURNS ${result}
      LANGUAGE sql SECURITY DEFINER SET search_path=pg_catalog, pg_temp AS $op$${body}$op$;
      REVOKE ALL ON FUNCTION public.${signature} FROM PUBLIC;
      GRANT EXECUTE ON FUNCTION public.${signature} TO ${require('pg').escapeIdentifier(role)}`);
  }
}
module.exports = { allowsMissingScoutLock, lockResearchQuarantine, inspectOperations, installOperations, requireEmmettMarker, spreadsheetTables };
