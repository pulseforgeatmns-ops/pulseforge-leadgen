'use strict';

// Reviewed object names only. Do not infer access from table prefixes or grant
// on all tables, future objects, extension members or administrative routines.
const { columns: columnGrants, ...grants } = require('./runtime-grants.json');
const { allowsMissingScoutLock, inspectOperations, requireEmmettMarker, spreadsheetTables } = require('./runtime-operations.cjs');
const ROLE = 'pulseforge_runtime';
const required = [...new Set([
  ...spreadsheetTables, 'max_spreadsheet_proposals', 'max_spreadsheet_effects', 'max_spreadsheet_commit_requests',
  'daily_anchors', 'ao_max_sessions', 'max_conversation_memory', 'scout_queue', 'knowledge_claims', 'knowledge_nodes', 'knowledge_edges',
  'knowledge_evidence', 'knowledge_sync_ledger', 'knowledge_outbox', 'knowledge_flight_stages', 'verifier_call_log',
  'users', 'session', 'clients', 'prospects', 'agent_actions', 'capture_inbox',
  'operator_objectives', 'max_durable_execution_tasks', 'max_durable_execution_task_events',
  'max_durable_execution_task_dependencies', 'max_external_action_claims',
  'scout_research_only_cycles', 'scout_research_google_spend', 'api_usage_events',
  'anchor_email_recovery_control', 'anchor_email_recovery_retirements', 'anchor_email_quarantines',
  'anchor_portal_visits', 'anchor_portal_issues', 'anchor_portal_evidence',
  'agent_log', 'touchpoints', 'companies', 'pending_comments', 'activity_log', 'post_analytics',
  'places_api_requests', 'api_spend_policies', 'api_spend_policy_changes', 'scout_lock', 'scout_unenriched', 'cal_queue',
  'ao_leads', 'ao_contacts', 'ao_prospect_activity', 'commissions', 'signal_tokens',
  'account_verification_tokens', 'tenant_workspaces',
])];
// PostgreSQL row locks need UPDATE on at least one column. Dependencies
// stay immutable under the original BEFORE UPDATE trigger.
const lockColumns = {
  // The permanent CHECK and NOT NULL below force this key to true.
  // FOR SHARE must never require UPDATE on either control value.
  anchor_email_recovery_control: 'singleton',
  anchor_email_recovery_retirements: 'tenant_id',
  max_durable_execution_task_dependencies: 'task_id',
  canonical_interpretation_batches: 'created_at',
  scout_candidate_memberships: 'created_at',
  scout_query_coverage_allocations: 'created_at',
  scout_query_coverage_grant_pages: 'created_at',
  scout_query_coverage_grants: 'created_at',
  scout_research_missions: 'id',
  signal_opportunity_decisions: 'known_at',
  sketch_artifacts: 'created_at',
  sketch_cer_admission_identities: 'created_at',
  sketch_context_grants: 'created_at',
  sketch_role_grants: 'created_at',
};
// PostgreSQL reads the explicit conflict target even for DO NOTHING.
// An append-only writer needs no visibility into the submitted payload.
const conflictKeys = {
  acquisition_knowledge_decisions: ['id'],
  emmett_governor_acks: ['id'],
  emmett_outbound_outcomes: ['id'],
  max_ingestion_claims: ['ingestion_id', 'claim_fingerprint'],
  mira_warm_capture_log: ['warm_trigger_fire_id'],
};
// Only functions invoked directly. A trigger fires under the installed trigger
// definition without an application EXECUTE grant on its implementation.
const routines = [
  'max_p005_effective_task_id(text,uuid)',
  'acquisition_outbound_suppress(text,text,text,text,text,text,jsonb)',
];
// Same prerequisites during owner planning and restricted startup. Never
// execute application routines or inspect user data while deriving the plan.
const prerequisites = {
  users: 'id role email_verified last_login_at password_change_required',
  session: 'sid sess expire',
  prospects: 'source setter_status setter_updated_at ao_call_suppressed',
  activity_log: 'client_id',
  daily_anchors: 'client_id',
  ao_max_sessions: 'status completed',
  max_conversation_memory: 'id client_id conversation_id actor_id actor_role entity_type entity_id semantic_type payload source_input_id source_situation_model_id record_fingerprint confidence occurred_at created_at last_referenced_at expires_at superseded_at',
  scout_queue: 'id client_id vertical location threshold updated_at parked_at',
  knowledge_claims: 'tenant_id id created_at updated_at metadata body',
  knowledge_evidence: 'tenant_id id created_at updated_at metadata body',
  knowledge_edges: 'tenant_id id type from_id to_id',
  max_spreadsheet_suppressions: 'id client_id prospect_id contact_id channel data',
};
const permissions = new Map();
for (const [rights, relations] of Object.entries(grants)) {
  for (const name of relations) {
    if (permissions.has(name) || !/^[a-z_][a-z_0-9]*$/.test(name)
        || !rights.split(',').every(p => ['SELECT', 'INSERT', 'UPDATE', 'DELETE'].includes(p))) {
      throw Error('Invalid runtime grant manifest');
    }
    permissions.set(name, rights.split(','));
  }
}

async function assertRole(db, { connected = false, requireMarker = false, startupEnv } = {}) {
  const { approved, missing, markerPresent } = await inspectOperations(db, ROLE);
  if (requireMarker && !markerPresent) throw Error('Missing required Emmett marker operation');
  if (missing.length && connected && (requireMarker || !allowsMissingScoutLock(missing, startupEnv))) {
    throw Error('Missing required runtime operations');
  }
  const { rows: [role] } = await db.query(`
    SELECT r.rolname = current_user AND r.rolname = session_user AS active,
      shobj_description(r.oid,'pg_authid') IS DISTINCT FROM 'Pulseforge runtime for database ' || d.oid::text
      OR r.rolinherit OR r.rolsuper OR r.rolcreatedb OR r.rolcreaterole OR r.rolreplication OR r.rolbypassrls
      OR EXISTS (SELECT FROM pg_auth_members m WHERE m.member=r.oid)
      OR EXISTS (SELECT FROM pg_database WHERE datdba=r.oid)
      OR EXISTS (SELECT FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
         WHERE n.nspname <> 'public' AND n.nspname !~ '^(pg_|information_schema$)'
           AND has_schema_privilege(r.oid,n.oid,'USAGE') AND c.relkind IN ('r','p','m','v','f')
           AND has_table_privilege(r.oid,c.oid,'SELECT,INSERT,UPDATE,DELETE,REFERENCES,TRUNCATE,TRIGGER,MAINTAIN'))
      OR EXISTS (SELECT FROM pg_default_acl a CROSS JOIN LATERAL aclexplode(a.defaclacl) x
         WHERE x.grantee=r.oid)
      OR EXISTS (SELECT FROM pg_shdepend WHERE refclassid='pg_authid'::regclass
        AND refobjid=r.oid AND deptype='o' AND dbid IN (0,d.oid))
      OR has_database_privilege(r.oid,d.oid,'CREATE,CONNECT WITH GRANT OPTION,TEMP WITH GRANT OPTION')
      OR has_schema_privilege(r.oid,'public','USAGE WITH GRANT OPTION')
      OR EXISTS (SELECT FROM pg_namespace n WHERE n.nspname !~ '^pg_'
        AND has_schema_privilege(r.oid,n.oid,'CREATE')) AS elevated,
      EXISTS (SELECT FROM pg_proc p JOIN pg_namespace n ON n.oid=p.pronamespace
        WHERE p.prosecdef AND NOT p.oid=ANY($2::oid[]) AND n.nspname !~ '^(pg_|information_schema$)'
          AND has_schema_privilege(r.oid,n.oid,'USAGE')
          AND has_function_privilege(r.oid,p.oid,'EXECUTE')) AS privileged_function
    FROM pg_roles r JOIN pg_database d ON d.datname=current_database()
    WHERE r.rolname=$1`, [ROLE,approved]);
  if (!role || (connected && !role.active) || role.elevated || role.privileged_function) {
    throw Error('Runtime login missing, mismatched or privileged');
  }
}

// Inspect effective privileges (including PUBLIC), never just ACL entries.
// Identity/serial sequences are scoped to listed INSERT targets via dependencies.
async function inventory(db, findings = null) {
  // Dry runs accumulate every finding even before the schema is ready.
  // Boot and provisioning must fail at the first unmet prerequisite.
  function block(message) {
    if (!findings) throw Error(message);
    findings.push(message);
  }
  const { rows } = await db.query(`
    SELECT c.relname AS name,c.relkind AS kind, c.relrowsecurity AS rls, parent.relname AS parent,
      CASE WHEN c.relkind='S' THEN
        ARRAY(SELECT x FROM unnest(ARRAY['USAGE','SELECT','UPDATE']) x
          WHERE coalesce(has_sequence_privilege(r.oid,c.oid,x),
            EXISTS(SELECT FROM aclexplode(c.relacl) a WHERE a.grantee=0 AND a.privilege_type=x)))
      ELSE ARRAY(SELECT x FROM unnest(ARRAY['SELECT','INSERT','UPDATE','DELETE','TRUNCATE','REFERENCES','TRIGGER','MAINTAIN']) x
          WHERE coalesce(has_table_privilege(r.oid,c.oid,x),
            EXISTS(SELECT FROM aclexplode(c.relacl) a WHERE a.grantee=0 AND a.privilege_type=x))) END AS rights,
      ARRAY(SELECT a.attname || ':' || z.privilege_type FROM pg_attribute a
        CROSS JOIN LATERAL aclexplode(a.attacl) z
        WHERE a.attrelid=c.oid AND a.attnum>0 AND NOT a.attisdropped AND z.grantee IN (0,r.oid)
          AND NOT z.is_grantable) AS columns,
      EXISTS (SELECT FROM pg_attribute a CROSS JOIN LATERAL aclexplode(a.attacl) z
        WHERE a.attrelid=c.oid AND z.grantee IN (0,r.oid) AND z.is_grantable) AS column_grant,
      EXISTS (SELECT FROM aclexplode(c.relacl) z WHERE z.grantee IN (0,r.oid) AND z.is_grantable) AS can_grant
    FROM pg_class c LEFT JOIN pg_roles r ON r.rolname=$1
    LEFT JOIN pg_depend dep ON c.relkind='S' AND dep.classid='pg_class'::regclass
      AND dep.objid=c.oid AND dep.refclassid='pg_class'::regclass AND dep.deptype IN ('a','i')
    LEFT JOIN pg_class parent ON parent.oid=dep.refobjid AND parent.relnamespace=c.relnamespace
    WHERE c.relnamespace='public'::regnamespace AND c.relkind IN ('r','p','v','m','f','S')
    ORDER BY c.relname`, [ROLE]);
  const missing = required.filter(n => !rows.some(r => r.name === n && ['r','p'].includes(r.kind)));
  if (missing.length) block('Missing required relations: ' + missing.join(', '));
  const { rowCount } = await db.query(`
    SELECT FROM pg_constraint c JOIN pg_attribute a ON a.attrelid=c.conrelid
    WHERE c.conrelid=to_regclass('public.anchor_email_recovery_control')
      AND c.contype='c' AND c.convalidated AND c.conenforced
      AND a.attname='singleton' AND a.attnotnull AND a.atttypid='boolean'::regtype
      AND pg_get_expr(c.conbin,c.conrelid)='singleton'`);
  if (!rowCount) block('Recovery singleton must be constrained before permitting row locks');
  // Reject missing or disabled BEFORE UPDATE guards before allowing key locks.
  const guards = await db.query(`
    SELECT FROM pg_trigger t WHERE t.tgenabled IN ('O','A')
      AND (t.tgtype & 18)=18 AND t.tgqual IS NULL AND cardinality(t.tgattr)=0 AND (
        (t.tgrelid=to_regclass('public.anchor_email_recovery_retirements')
         AND t.tgname='anchor_retirement_permanent'
         AND t.tgfoid=to_regprocedure('public.anchor_recovery_immutable()'))
        OR (t.tgrelid=to_regclass('public.max_durable_execution_task_dependencies')
         AND t.tgname='max_durable_execution_task_dependencies_no_update'
         AND t.tgfoid=to_regprocedure('public.max_durable_execution_task_dependency_immutable()')))`);
  if (guards.rowCount !== 2) block('Required immutable row guards unavailable');
  const { rows: [verifier] } = await db.query(`SELECT attnotnull FROM pg_attribute
    WHERE attrelid=to_regclass('public.verifier_call_log') AND attname='status' AND NOT attisdropped`);
  if (!verifier?.attnotnull) block('Verifier status requires owner backfill and NOT NULL');
  const { rows: lockColumnsPresent } = await db.query(`
    SELECT c.relname,a.attname FROM pg_class c JOIN pg_attribute a ON a.attrelid=c.oid
    WHERE c.relnamespace='public'::regnamespace AND a.attnum>0 AND NOT a.attisdropped
      AND c.relname=ANY($1::text[])`, [[...Object.keys(lockColumns),...Object.keys(conflictKeys),...Object.keys(columnGrants),...Object.keys(prerequisites)]]);
  const namesPresent = new Set(lockColumnsPresent.map(a => a.relname+'.'+a.attname));
  for (const [table, columns] of Object.entries(prerequisites)) {
    if (missing.includes(table)) continue;
    const absent = columns.split(' ').filter(n => !namesPresent.has(table+'.'+n));
    if (absent.length) block('Missing columns on '+table+': '+absent.join(', '));
  }
  const changes = [];
  for (const row of rows) {
    const sequence = row.kind === 'S';
    const expected = sequence
      ? (permissions.get(row.parent)?.includes('INSERT') ? ['USAGE'] : [])
      : permissions.get(row.name) || [];
    const lock = Object.hasOwn(lockColumns, row.name) ? lockColumns[row.name] : null;
    const keys = Object.hasOwn(conflictKeys, row.name) ? conflictKeys[row.name] : [];
    const columns = new Set(keys.map(k => k + ':SELECT'));
    if (lock) columns.add(lock + ':UPDATE');
    const scoped = Object.hasOwn(columnGrants,row.name) ? columnGrants[row.name] : {};
    for (const [right, names] of Object.entries(scoped)) {
      if (!['UPDATE','INSERT'].includes(right) || !names.every(n=>/^[a-z_][a-z_0-9]*$/.test(n))) {
        block('Invalid column privilege');
      }
      for (const n of names) columns.add(n+':'+right);
    }
    for (const k of columns) {
      if (!namesPresent.has(row.name+'.'+k.split(':')[0])) block('Missing grant column on '+row.name);
    }
    if (row.columns.some(k => !columns.has(k))) block('Unexpected column privilege on ' + row.name);
    if (row.can_grant || row.column_grant || row.rights.some(p => !expected.includes(p))) {
      block('Unexpected existing privilege on public.' + row.name);
    }
    const add = expected.filter(p => !row.rights.includes(p));
    if (lock && !row.columns.includes(lock + ':UPDATE')) add.push('UPDATE (' + lock + ')');
    const missingKeys = keys.filter(k => !row.columns.includes(k + ':SELECT'));
    if (missingKeys.length) add.push('SELECT (' + missingKeys.join(', ') + ')');
    for (const [right, names] of Object.entries(scoped)) {
      const absent = names.filter(n=>!row.columns.includes(n+':'+right));
      if (absent.length) add.push(right+' ('+absent.join(', ')+')');
    }
    if (add.length) changes.push({ name: row.name, type: sequence ? 'SEQUENCE' : 'TABLE', rights: add });
  }
  for (const name of routines) {
    const { rows: [fn] } = await db.query(`
      SELECT p.prosecdef, coalesce(has_function_privilege(r.oid,p.oid,'EXECUTE'),
        EXISTS(SELECT FROM aclexplode(coalesce(p.proacl,acldefault('f',p.proowner))) a
          WHERE a.grantee=0 AND a.privilege_type='EXECUTE')) AS allowed
      FROM pg_proc p LEFT JOIN pg_roles r ON r.rolname=$1
      WHERE p.oid=to_regprocedure($2)`, [ROLE, 'public.' + name]);
    if (!fn && name.startsWith('max_')) block('Missing Max effective-task resolver');
    if (fn?.prosecdef) block('Expected invoker routine: ' + name);
    if (fn && !fn.prosecdef && !fn.allowed) changes.push({ type: 'FUNCTION', name, rights: ['EXECUTE'] });
  }
  const installed = new Set(rows.filter(r => r.kind !== 'S').map(r => r.name));
  return {
    objects: rows.length,
    changes,
    rowSecurity: rows.filter(r => r.rls && permissions.has(r.name)).map(r => r.name),
    unmapped: [...installed].filter(name => !permissions.has(name)),
    optionalAbsent: [...permissions.keys()].filter(name => !installed.has(name) && !required.includes(name)),
  };
}

async function verify(db, connected = true, requireMarker = false, startupEnv) {
  await assertRole(db, { connected, requireMarker, startupEnv });
  const { rows: [base] } = await db.query(`
    SELECT has_database_privilege($1,current_database(),'CONNECT') AND
      has_schema_privilege($1,'public','USAGE') AND current_schema()='public' AS ok`, [ROLE]);
  if (!base.ok) throw Error('Runtime CONNECT, public schema resolution or USAGE missing');
  const result = await inventory(db);
  if (result.changes.length) throw Error('Unprovisioned runtime access: ' + result.changes.map(r => r.name).join(', '));
  return result;
}

async function verifyRuntime(pool, env = process.env) {
  let url;
  try { url = new URL(env.DATABASE_URL); } catch { throw Error('Expected a dedicated connection URL'); }
  if (env.PF_DB_RUNTIME_ROLE !== ROLE || url.username !== ROLE || !url.hostname ||
      !['postgresql:', 'postgres:'].includes(url.protocol) || !url.pathname.slice(1) ||
      ['user','password','options','service','passfile'].some(name => url.searchParams.has(name)) ||
      env.PF_MIGRATION_RECEIVER === '1' || env.PF_MIGRATION_STAGING === '1' ||
      ['ADMIN_DATABASE_URL','DATABASE_ADMIN_URL','MIGRATION_DATABASE_URL','DATABASE_OWNER_URL',
       'PHASE3F_ADMIN_DATABASE_URL','AUDIT_DATABASE_URL','PGUSER','PGPASSWORD','PGPASSFILE','PGSERVICE','PGSERVICEFILE','PGOPTIONS'].some(name => env[name])) {
    throw Error('Expected only the dedicated application database credential');
  }
  const db = await pool.connect();
  try {
    await db.query('BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY');
    await db.query("SET LOCAL statement_timeout='15s'");
    const requireMarker = env.PF_PREPARED_RUNTIME_SCHEMA === '1';
    const { objects } = await verify(db, true, requireMarker, env);
    if (requireMarker) await requireEmmettMarker(db);
    const { rows: [identity] } = await db.query(`
      SELECT current_database() AS database, current_user AS login,
        current_setting('transaction_read_only') AS read_only, now() AS observed`);
    if (identity.database !== decodeURIComponent(url.pathname.slice(1)) || identity.read_only !== 'on') {
      throw Error('Runtime database binding differs from URL');
    }
    const portal = require('../../utils/anchorPortalSchema').createPortalSchema(pool);
    await portal.verifyAnchorPortalUpgrade(db);
    await require('../../utils/apiSpendControl').assertApiUsageSchema(db);
    for (const [table, columns] of Object.entries(prerequisites)) {
      // Constant, reviewed table and column names only.
      await db.query(`SELECT ${columns.split(' ').join(',')} FROM public.${table} LIMIT 0`);
    }
    return { ...identity, objects };
  } finally {
    try { await db.query('ROLLBACK'); } finally { db.release(); }
  }
}
module.exports = { ROLE, required, permissions, assertRole, inventory, verify, verifyRuntime };
