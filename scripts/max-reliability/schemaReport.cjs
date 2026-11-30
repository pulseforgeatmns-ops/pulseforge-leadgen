#!/usr/bin/env node
'use strict';

/**
 * MAX-P0-003/P0-004 — read-only database schema and migration report.
 *
 * Run IN-NETWORK only (Render Shell on the API service, which already holds
 * DATABASE_URL on the private network). Never open the database to the
 * internet to run this.
 *
 *   node scripts/max-reliability/schemaReport.cjs > /tmp/schema-report.json
 *
 * Guarantees: one READ ONLY transaction (the server rejects any write), a
 * statement timeout, SELECTs against catalogs plus count/max aggregates only.
 * Output holds no row content: table names, counts, tenant ids/names, and
 * timestamps.
 */

const fs = require('fs');
const path = require('path');
const { Client } = require('pg');

const REPO = path.join(__dirname, '..', '..');

/** Tables created by repository migrations (CREATE TABLE … in migrations/*.sql). */
function expectedFromMigrations() {
  const dir = path.join(REPO, 'migrations');
  const out = new Map();
  for (const file of fs.readdirSync(dir).filter((f) => f.endsWith('.sql')).sort()) {
    const sql = fs.readFileSync(path.join(dir, file), 'utf8');
    for (const m of sql.matchAll(/CREATE\s+TABLE\s+(?:IF\s+NOT\s+EXISTS\s+)?(?:public\.)?"?([a-z_][a-z0-9_]*)"?/gi)) {
      if (!out.has(m[1].toLowerCase())) out.set(m[1].toLowerCase(), file);
    }
  }
  return out;
}

/** Tables Max/AMO and MAX-P0-003 need at runtime. */
const MAX_CORE_TABLES = [
  'clients', 'users', 'session', 'prospects', 'companies', 'agent_log', 'agent_actions',
  'acquisition_missions', 'acquisition_mission_events', 'acquisition_mission_contributions',
  'acquisition_mission_observations', 'acquisition_mission_outcomes', 'acquisition_mission_execution_audit',
  'acquisition_mission_outbound_executions', 'max_conversation_context',
  'max_external_action_claims', 'max_request_receipts', 'max_reliability_audit',
  'max_durable_execution_tasks', 'max_durable_execution_task_events',
];

async function main() {
  if (!process.env.DATABASE_URL) throw new Error('DATABASE_URL is not set (run inside the service shell).');
  const ssl = /sslmode=require|render\.com/.test(process.env.DATABASE_URL) ? { rejectUnauthorized: false } : undefined;
  const client = new Client({ connectionString: process.env.DATABASE_URL, ssl, application_name: 'max-p0-003-schema-report' });
  await client.connect();
  const q = async (sql, params) => (await client.query(sql, params)).rows;
  try {
    await client.query('BEGIN TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY');
    await client.query("SET LOCAL statement_timeout = '20s'");
    const [server] = await q(`SELECT current_database() AS database, current_user AS role, version() AS version,
      pg_database_size(current_database()) AS bytes, now() AS observed_at,
      current_setting('transaction_read_only') AS read_only`);
    const catalog = (await q(`SELECT
        (SELECT count(*) FROM pg_tables WHERE schemaname = 'public')::int AS tables,
        (SELECT count(*) FROM pg_views WHERE schemaname = 'public')::int AS views,
        (SELECT count(*) FROM pg_indexes WHERE schemaname = 'public')::int AS indexes,
        (SELECT count(*) FROM pg_trigger t JOIN pg_class c ON c.oid = t.tgrelid JOIN pg_namespace n ON n.oid = c.relnamespace
           WHERE n.nspname = 'public' AND NOT t.tgisinternal)::int AS triggers,
        (SELECT count(*) FROM information_schema.table_constraints WHERE table_schema = 'public')::int AS constraints,
        (SELECT count(*) FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace WHERE n.nspname = 'public')::int AS functions,
        (SELECT count(*) FROM pg_sequences WHERE schemaname = 'public')::int AS sequences`))[0];
    const tables = await q(`SELECT c.relname AS name, c.reltuples::bigint AS estimated_rows
      FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
      WHERE n.nspname = 'public' AND c.relkind IN ('r','p') ORDER BY c.relname`);
    const present = new Set(tables.map((t) => t.name));
    const expected = expectedFromMigrations();
    const missingFromMigrations = [...expected.entries()].filter(([t]) => !present.has(t)).map(([table, file]) => ({ table, file }));
    const maxCore = MAX_CORE_TABLES.map((t) => ({ table: t, present: present.has(t) }));
    const otherSchemas = await q(`SELECT nspname AS schema FROM pg_namespace
      WHERE nspname NOT IN ('public','information_schema') AND nspname NOT LIKE 'pg\\_%' ORDER BY 1`);
    const signalTables = tables.filter((t) => /^signal_/.test(t.name)).map((t) => t.name);
    const packageATablesPresent = present.has('max_durable_execution_tasks') && present.has('max_durable_execution_task_events');
    const packageAInvariants = packageATablesPresent ? (await q(`WITH attrs AS (
      SELECT (SELECT attnum FROM pg_attribute WHERE attrelid='max_durable_execution_tasks'::regclass AND attname='tenant_id' AND NOT attisdropped) AS root_tenant,
        (SELECT attnum FROM pg_attribute WHERE attrelid='max_durable_execution_tasks'::regclass AND attname='objective_id' AND NOT attisdropped) AS root_objective,
        (SELECT attnum FROM pg_attribute WHERE attrelid='max_durable_execution_task_events'::regclass AND attname='tenant_id' AND NOT attisdropped) AS wake_tenant,
        (SELECT attnum FROM pg_attribute WHERE attrelid='max_durable_execution_task_events'::regclass AND attname='task_id' AND NOT attisdropped) AS wake_task
    ), idx AS (
      SELECT c.relname, i.indisunique, i.indisvalid, i.indisready, i.indnkeyatts::int AS key_arity, i.indkey::text AS key_vector,
        pg_get_expr(i.indexprs, i.indrelid) AS expressions, pg_get_expr(i.indpred, i.indrelid) AS predicate
      FROM pg_index i JOIN pg_class c ON c.oid=i.indexrelid
      WHERE c.relname IN ('max_durable_execution_tasks_one_objective_root','max_durable_execution_task_events_one_objective_wake')
    ) SELECT
      coalesce((SELECT indisunique AND indisvalid AND indisready AND key_arity=2 AND key_vector=format('%s %s', root_tenant, root_objective)
        AND regexp_replace(regexp_replace(lower(predicate), '::[a-z_ ]+', '', 'g'), '[^a-z0-9_]', '', 'g')='mission_idisnullandobjective_idisnotnullandspecialistmax_objectiveorexecution_scoperoleroot'
        FROM idx, attrs WHERE relname='max_durable_execution_tasks_one_objective_root'), false) AS canonical_root,
      coalesce((SELECT indisunique AND indisvalid AND indisready AND key_arity=3 AND key_vector=format('%s %s 0', wake_tenant, wake_task)
        AND regexp_replace(regexp_replace(lower(expressions), '::[a-z_ ]+', '', 'g'), '[^a-z0-9_]', '', 'g')='detailwakeidentity'
        AND regexp_replace(regexp_replace(lower(predicate), '::[a-z_ ]+', '', 'g'), '[^a-z0-9_]', '', 'g')='eventobjective_wakeanddetailwakeidentity'
        FROM idx, attrs WHERE relname='max_durable_execution_task_events_one_objective_wake'), false) AS wake_deduplication,
      coalesce((SELECT jsonb_build_object('unique', indisunique, 'valid', indisvalid, 'ready', indisready, 'keyArity', key_arity, 'keyVector', key_vector, 'expressions', expressions, 'predicate', predicate)
        FROM idx WHERE relname='max_durable_execution_tasks_one_objective_root'), '{}'::jsonb) AS canonical_root_evidence,
      coalesce((SELECT jsonb_build_object('unique', indisunique, 'valid', indisvalid, 'ready', indisready, 'keyArity', key_arity, 'keyVector', key_vector, 'expressions', expressions, 'predicate', predicate)
        FROM idx WHERE relname='max_durable_execution_task_events_one_objective_wake'), '{}'::jsonb) AS wake_deduplication_evidence`))[0]
      : { canonical_root: false, wake_deduplication: false, canonical_root_evidence: {}, wake_deduplication_evidence: {} };
    const packageAMigrationPreflight = packageATablesPresent ? (await q(`SELECT
      (SELECT count(*)::int FROM (SELECT 1 FROM max_durable_execution_tasks
        WHERE mission_id IS NULL AND objective_id IS NOT NULL AND (specialist='max_objective' OR execution_scope->>'role'='root')
        GROUP BY tenant_id, objective_id HAVING count(*) > 1) roots) AS duplicate_canonical_roots,
      (SELECT count(*)::int FROM (SELECT 1 FROM max_durable_execution_task_events
        WHERE event='objective_wake' AND detail ? 'wakeIdentity'
        GROUP BY tenant_id, task_id, detail->>'wakeIdentity' HAVING count(*) > 1) wakes) AS duplicate_objective_wakes`))[0]
      : { duplicate_canonical_roots: null, duplicate_objective_wakes: null };

    // MAX-P0-005 Package B2 invariants, by catalog definition (independent of the runtime
    // inspectObjectivePlanInvariant in services/maxReliability; both must agree).
    const canon = (v) => String(v || '').toLowerCase().replace(/::[a-z_ ]+/g, '').replace(/[^a-z0-9_]/g, '');
    const B_INDEXES = [
      ['max_durable_execution_task_events_one_objective_plan', 'max_durable_execution_task_events', ['tenant_id', 'task_id'], '', 'eventobjective_plan_admitted'],
      ['max_durable_execution_task_events_plan_identity', 'max_durable_execution_task_events', ['tenant_id', 'task_id'], 'detailplanidentity', 'eventobjective_plan_admittedanddetailplanidentity'],
      ['max_durable_execution_task_events_intervention_identity', 'max_durable_execution_task_events', ['tenant_id', 'task_id'], 'detailinterventionidentity', 'eventobjective_interventionanddetailinterventionidentity'],
      ['max_durable_execution_tasks_objective_step_delegation', 'max_durable_execution_tasks', ['tenant_id'], 'immutable_inputdelegationid', 'parent_task_idisnotnullandimmutable_inputdelegationid'],
    ];
    const B_TRIGGERS = [
      ['max_p005_objective_child_guard', 'max_durable_execution_tasks', 7, 'r3'],
      ['max_p005_objective_dispatch_guard', 'max_external_action_claims', 23, 'r1'],
      ['max_p005_delegation_marker_guard', 'specialist_delegations', 23, 'r1'],
    ];
    const packageB = { installed: packageATablesPresent, problems: [], indexes: [], triggers: [], migrationPreflight: null };
    if (!packageATablesPresent) packageB.problems.push('package_a_tables_missing');
    else {
      const idx = await q(`SELECT n.name, (SELECT relname FROM pg_class WHERE oid=i.indrelid) AS tbl, i.indisunique, i.indisvalid, i.indisready, i.indnkeyatts::int AS arity,
          coalesce((SELECT array_agg(a.attname::text ORDER BY k.ord) FROM unnest(i.indkey::int2[]) WITH ORDINALITY k(attnum, ord)
            JOIN pg_attribute a ON a.attrelid=i.indrelid AND a.attnum=k.attnum WHERE k.attnum > 0), ARRAY[]::text[]) AS cols,
          pg_get_expr(i.indexprs, i.indrelid) AS exprs, pg_get_expr(i.indpred, i.indrelid) AS pred
        FROM unnest($1::text[]) AS n(name) LEFT JOIN pg_index i ON i.indexrelid = to_regclass(n.name)`, [B_INDEXES.map((x) => x[0])]);
      for (const [name, table, cols, expr, pred] of B_INDEXES) {
        const g = idx.find((r) => r.name === name);
        const found = Boolean(g && g.tbl);
        const ok = found && g.indisunique && g.indisvalid && g.indisready && g.tbl === table && Number(g.arity) === cols.length + (expr ? 1 : 0)
          && JSON.stringify(g.cols) === JSON.stringify(cols) && canon(g.exprs) === expr && canon(g.pred) === pred;
        packageB.indexes.push({ name, present: found, ok });
        if (!found) packageB.problems.push(`index_missing:${name}`); else if (!ok) packageB.problems.push(`index_invalid:${name}`);
      }
      const trg = await q(`SELECT t.tgname, c.relname AS tbl, t.tgenabled, t.tgtype::int AS tgtype, p.prosrc AS prosrc
        FROM pg_trigger t JOIN pg_class c ON c.oid=t.tgrelid JOIN pg_proc p ON p.oid=t.tgfoid
        WHERE NOT t.tgisinternal AND t.tgname = ANY($1::text[])`, [B_TRIGGERS.map((x) => x[0])]);
      for (const [name, table, type, version] of B_TRIGGERS) {
        const g = trg.filter((r) => r.tgname === name && r.tbl === table);
        const ok = g.length === 1 && g[0].tgenabled === 'O' && Number(g[0].tgtype) === type && String(g[0].prosrc).includes(`guard-version: ${version}`);
        packageB.triggers.push({ name, present: g.length === 1, ok });
        if (g.length !== 1) packageB.problems.push(`trigger_missing:${name}`);
        else if (g[0].tgenabled !== 'O') packageB.problems.push(`trigger_disabled:${name}`);
        else if (!ok) packageB.problems.push(Number(g[0].tgtype) !== type ? `trigger_invalid:${name}` : `trigger_stale:${name}`);
      }
      for (const [table, label] of [['max_external_action_claims', 'max_external_action_claims'], ['specialist_delegations', 'specialist_delegations'], ['operator_objectives', 'operator_objectives']]) {
        if (!present.has(table)) packageB.problems.push(`prerequisite_missing:${label}`);
      }
      if (present.has('max_external_action_claims')) {
        const col = await q("SELECT 1 FROM information_schema.columns WHERE table_name='max_external_action_claims' AND column_name='task_id'");
        if (!col.length) packageB.problems.push('prerequisite_missing:max_external_action_claims.task_id');
      }
      const pf = (await q(`SELECT
        (SELECT count(*)::int FROM (SELECT 1 FROM max_durable_execution_task_events WHERE event='objective_plan_admitted' GROUP BY tenant_id, task_id HAVING count(*) > 1) x) AS duplicate_plans,
        (SELECT count(*)::int FROM (SELECT 1 FROM max_durable_execution_task_events WHERE event='objective_intervention' AND detail ? 'interventionIdentity'
          GROUP BY tenant_id, task_id, detail->>'interventionIdentity' HAVING count(*) > 1) x) AS duplicate_interventions,
        (SELECT count(*)::int FROM (SELECT 1 FROM max_durable_execution_tasks WHERE parent_task_id IS NOT NULL AND immutable_input ? 'delegationId'
          GROUP BY tenant_id, immutable_input->>'delegationId' HAVING count(*) > 1) x) AS duplicate_delegation_bindings,
        (SELECT count(*)::int FROM max_durable_execution_tasks c JOIN max_durable_execution_tasks p ON p.id=c.parent_task_id AND p.tenant_id=c.tenant_id
          WHERE p.mission_id IS NULL AND p.objective_id IS NOT NULL AND (p.specialist='max_objective' OR p.execution_scope->>'role'='root')
            AND c.execution_scope->>'kind' IS DISTINCT FROM 'objective_orchestration') AS rogue_children`))[0];
      packageB.migrationPreflight = { duplicatePlans: pf.duplicate_plans, duplicateInterventions: pf.duplicate_interventions,
        duplicateDelegationBindings: pf.duplicate_delegation_bindings, rogueChildren: pf.rogue_children,
        ready: Number(pf.duplicate_plans) === 0 && Number(pf.duplicate_interventions) === 0 && Number(pf.duplicate_delegation_bindings) === 0 && Number(pf.rogue_children) === 0 };
    }
    packageB.planInvariantsOk = packageB.installed && packageB.problems.length === 0;

    // MAX-P0-005 Package C invariants (graph progression), by catalog definition.
    const C_INDEXES = [
      ['max_durable_execution_task_events_one_correction_decision', 'max_durable_execution_task_events', ['tenant_id', 'task_id'], 'eventobjective_correction_decision'],
      ['max_durable_execution_task_events_one_verdict', 'max_durable_execution_task_events', ['tenant_id', 'task_id'], 'eventobjective_verdict_applied'],
    ];
    const C_TRIGGERS = [
      ['max_p005_objective_progression_guard', 'max_durable_execution_tasks', 23, 'c1'],
      ['max_p005_supersession_guard', 'max_p005_objective_supersessions', 7, 'c1'],
      ['max_p005_edge_requirement_guard', 'max_p005_objective_edge_requirements', 7, 'c1'],
      ['max_p005_edge_requirements_no_update', 'max_p005_objective_edge_requirements', 27, null],
      ['max_p005_edge_requirements_no_truncate', 'max_p005_objective_edge_requirements', 34, null],
      ['max_p005_supersessions_no_update', 'max_p005_objective_supersessions', 27, null],
      ['max_p005_supersessions_no_truncate', 'max_p005_objective_supersessions', 34, null],
    ];
    const packageC = { installed: false, problems: [], indexes: [], triggers: [], migrationPreflight: null };
    const cTables = packageATablesPresent ? (await q(`SELECT to_regclass('max_p005_objective_supersessions') IS NOT NULL AS sup,
        to_regclass('max_p005_objective_edge_requirements') IS NOT NULL AS req, to_regprocedure('max_p005_effective_task_id(text,uuid)') IS NOT NULL AS fn`))[0] : { sup: false, req: false, fn: false };
    packageC.installed = Boolean(cTables.sup && cTables.req && cTables.fn);
    if (!packageATablesPresent) packageC.problems.push('package_a_tables_missing');
    else {
      if (!cTables.sup) packageC.problems.push('table_missing:max_p005_objective_supersessions');
      if (!cTables.req) packageC.problems.push('table_missing:max_p005_objective_edge_requirements');
      if (!cTables.fn) packageC.problems.push('function_missing:max_p005_effective_task_id');
      else {
        const f = (await q(`SELECT position('guard-version: c1' in prosrc) > 0 AS cur FROM pg_proc WHERE oid = to_regprocedure('max_p005_effective_task_id(text,uuid)')`))[0];
        if (f.cur !== true) packageC.problems.push('function_stale:max_p005_effective_task_id');
      }
      const cidx = await q(`SELECT n.name, (SELECT relname FROM pg_class WHERE oid=i.indrelid) AS tbl, i.indisunique, i.indisvalid, i.indisready,
          coalesce((SELECT array_agg(a.attname::text ORDER BY k.ord) FROM unnest(i.indkey::int2[]) WITH ORDINALITY k(attnum, ord)
            JOIN pg_attribute a ON a.attrelid=i.indrelid AND a.attnum=k.attnum WHERE k.attnum > 0), ARRAY[]::text[]) AS cols,
          pg_get_expr(i.indpred, i.indrelid) AS pred
        FROM unnest($1::text[]) AS n(name) LEFT JOIN pg_index i ON i.indexrelid = to_regclass(n.name)`, [C_INDEXES.map((x) => x[0])]);
      for (const [name, table, cols, pred] of C_INDEXES) {
        const g = cidx.find((r) => r.name === name);
        const found = Boolean(g && g.tbl);
        const ok = found && g.indisunique && g.indisvalid && g.indisready && g.tbl === table && JSON.stringify(g.cols) === JSON.stringify(cols) && canon(g.pred) === pred;
        packageC.indexes.push({ name, present: found, ok });
        if (!found) packageC.problems.push(`index_missing:${name}`); else if (!ok) packageC.problems.push(`index_invalid:${name}`);
      }
      if (cTables.sup && cTables.req) {
        const cons = await q(`SELECT c.conrelid::regclass::text AS tbl, c.contype,
            (SELECT array_agg(a.attname::text ORDER BY k.ord) FROM unnest(c.conkey) WITH ORDINALITY k(attnum, ord) JOIN pg_attribute a ON a.attrelid=c.conrelid AND a.attnum=k.attnum) AS cols
          FROM pg_constraint c WHERE c.conrelid = ANY(ARRAY['max_p005_objective_supersessions'::regclass, 'max_p005_objective_edge_requirements'::regclass]) AND c.contype IN ('p','u','f')`);
        for (const [table, type, cols] of [
          ['max_p005_objective_supersessions', 'p', ['tenant_id', 'replacement_task_id']],
          ['max_p005_objective_supersessions', 'u', ['tenant_id', 'superseded_task_id']],
          ['max_p005_objective_supersessions', 'u', ['tenant_id', 'root_task_id', 'step_id', 'ordinal']],
          ['max_p005_objective_edge_requirements', 'p', ['tenant_id', 'task_id', 'depends_on_task_id']],
          ['max_p005_objective_edge_requirements', 'f', ['tenant_id', 'task_id', 'depends_on_task_id']],
        ]) {
          if (!cons.some((r) => r.tbl === table && r.contype === type && JSON.stringify(r.cols) === JSON.stringify(cols))) packageC.problems.push(`constraint_missing:${table}:${type}:${cols.join('+')}`);
        }
      }
      const ctrg = await q(`SELECT t.tgname, c.relname AS tbl, t.tgenabled, t.tgtype::int AS tgtype, p.prosrc
        FROM pg_trigger t JOIN pg_class c ON c.oid=t.tgrelid JOIN pg_proc p ON p.oid=t.tgfoid
        WHERE NOT t.tgisinternal AND t.tgname = ANY($1::text[])`, [C_TRIGGERS.map((x) => x[0])]);
      for (const [name, table, type, version] of C_TRIGGERS) {
        const g = ctrg.filter((r) => r.tgname === name && r.tbl === table);
        const ok = g.length === 1 && g[0].tgenabled === 'O' && Number(g[0].tgtype) === type && (!version || String(g[0].prosrc).includes(`guard-version: ${version}`));
        packageC.triggers.push({ name, present: g.length === 1, ok });
        if (g.length !== 1) packageC.problems.push(`trigger_missing:${name}`);
        else if (g[0].tgenabled !== 'O') packageC.problems.push(`trigger_disabled:${name}`);
        else if (!ok) packageC.problems.push(Number(g[0].tgtype) !== type ? `trigger_invalid:${name}` : `trigger_stale:${name}`);
      }
      const cpf = (await q(`SELECT
        (SELECT count(*)::int FROM (SELECT 1 FROM max_durable_execution_task_events WHERE event='objective_verdict_applied' GROUP BY tenant_id, task_id HAVING count(*) > 1) x) AS duplicate_verdicts,
        (SELECT count(*)::int FROM (SELECT 1 FROM max_durable_execution_task_events WHERE event='objective_correction_decision' GROUP BY tenant_id, task_id HAVING count(*) > 1) x) AS duplicate_correction_decisions`))[0];
      packageC.migrationPreflight = { duplicateVerdicts: cpf.duplicate_verdicts, duplicateCorrectionDecisions: cpf.duplicate_correction_decisions,
        ready: Number(cpf.duplicate_verdicts) === 0 && Number(cpf.duplicate_correction_decisions) === 0 };
    }
    packageC.graphInvariantsOk = packageC.installed && packageC.problems.length === 0;

    // Package D (D1): verification lifecycle indexes + deadline guard trigger (read-only report; the operator applies the migration).
    const packageD = { installed: false, problems: [], indexes: [], trigger: null, migrationPreflight: null };
    {
      const dIdx = await q(`SELECT n.name, (SELECT relname FROM pg_class WHERE oid=i.indrelid) AS tbl, i.indisunique, i.indisvalid, i.indisready, pg_get_expr(i.indpred, i.indrelid) AS pred
        FROM unnest($1::text[]) AS n(name) LEFT JOIN pg_index i ON i.indexrelid = to_regclass(n.name)`, [['max_p005_d_one_attempt_key', 'max_p005_d_one_deadline_decision', 'max_p005_d_one_exhaustion_decision']]);
      const frag = { max_p005_d_one_attempt_key: ['objective_verification_pending', 'attemptKey'], max_p005_d_one_deadline_decision: ['objective_verification_deadline_exceeded'], max_p005_d_one_exhaustion_decision: ['objective_verification_exhausted'] };
      for (const r of dIdx) {
        const found = r.tbl !== null && r.tbl !== undefined;
        const ok = found && r.indisunique === true && r.indisvalid === true && r.indisready === true && r.tbl === 'max_durable_execution_task_events' && frag[r.name].every((f) => String(r.pred || '').includes(f));
        packageD.indexes.push({ name: r.name, present: found, ok });
        if (!found) packageD.problems.push(`index_missing:${r.name}`); else if (!ok) packageD.problems.push(`index_invalid:${r.name}`);
      }
      const dTrg = await q(`SELECT t.tgenabled, t.tgtype::int AS tgtype, p.prosrc FROM pg_trigger t JOIN pg_class c ON c.oid=t.tgrelid JOIN pg_proc p ON p.oid=t.tgfoid
        WHERE NOT t.tgisinternal AND t.tgname='max_p005_objective_verification_guard' AND c.relname='max_durable_execution_tasks'`);
      const tOk = dTrg.length === 1 && dTrg[0].tgenabled === 'O' && (Number(dTrg[0].tgtype) & 18) === 18 && String(dTrg[0].prosrc).includes('guard-version: d1');
      packageD.trigger = { present: dTrg.length === 1, ok: tOk };
      if (dTrg.length !== 1) packageD.problems.push('trigger_missing:max_p005_objective_verification_guard');
      else if (!tOk) packageD.problems.push('trigger_invalid_or_stale:max_p005_objective_verification_guard');
      const cg = await q("SELECT prosrc FROM pg_proc WHERE proname='max_p005_objective_child_guard'");
      if (cg.length !== 1) packageD.problems.push('child_guard_missing:max_p005_objective_child_guard');
      else if (!String(cg[0].prosrc).includes('guard-version: r3')) packageD.problems.push('child_guard_not_r3:max_p005_objective_child_guard');
      packageD.installed = packageD.indexes.every((i) => i.present) && packageD.trigger.present;
      if (present.has('max_durable_execution_task_events')) {
        const dpf = (await q(`SELECT
          (SELECT count(*)::int FROM (SELECT 1 FROM max_durable_execution_task_events WHERE event IN ('objective_verification_error','objective_verification_pending','objective_verifier_refresh') AND (detail->>'attemptKey') IS NOT NULL GROUP BY tenant_id, task_id, (detail->>'attemptKey') HAVING count(*) > 1) x) AS duplicate_attempt_keys,
          (SELECT count(*)::int FROM (SELECT 1 FROM max_durable_execution_task_events WHERE event IN ('objective_verification_deadline_exceeded','objective_verification_exhausted') GROUP BY tenant_id, task_id, event HAVING count(*) > 1) x) AS duplicate_decisions`))[0];
        packageD.migrationPreflight = { duplicateAttemptKeys: dpf.duplicate_attempt_keys, duplicateDecisions: dpf.duplicate_decisions, ready: Number(dpf.duplicate_attempt_keys) === 0 && Number(dpf.duplicate_decisions) === 0 };
      }
    }
    packageD.verificationInvariantsOk = packageD.installed && packageD.problems.length === 0;

    // Tenant and operational continuity (counts and timestamps only).
    const tenants = present.has('clients')
      ? await q(`SELECT c.id, c.name, c.active,
          (SELECT count(*) FROM prospects p WHERE p.client_id = c.id)::int AS prospects,
          (SELECT max(p.created_at) FROM prospects p WHERE p.client_id = c.id) AS last_prospect_at
        FROM clients c ORDER BY c.id`).catch((err) => [{ error: err.code || err.message }])
      : [];
    const missions = present.has('acquisition_missions')
      ? await q(`SELECT tenant_id, count(*)::int AS missions, max(updated_at) AS last_updated
          FROM acquisition_missions GROUP BY tenant_id ORDER BY tenant_id`)
      : [];
    const freshness = {};
    for (const [table, column] of [['agent_log', 'created_at'], ['touchpoints', 'created_at'], ['session', 'expire'],
      ['acquisition_mission_events', 'at'], ['acquisition_mission_outbound_executions', 'updated_at']]) {
      if (!present.has(table)) { freshness[table] = 'absent'; continue; }
      try {
        freshness[table] = (await q(`SELECT max(${column}) AS latest FROM ${table}`))[0].latest;
      } catch (err) {
        freshness[table] = `unreadable:${err.code || 'error'}`;
      }
    }
    await client.query('ROLLBACK');
    process.stdout.write(`${JSON.stringify({
      kind: 'max_reliability_schema_report',
      server,
      catalog,
      tableCount: tables.length,
      expectedFromMigrations: expected.size,
      missingFromMigrations,
      maxCore,
      reliabilityCoreInstalled: ['max_external_action_claims', 'max_request_receipts', 'max_reliability_audit'].every((t) => present.has(t)),
      durableExecutionOwnershipInstalled: ['max_durable_execution_tasks', 'max_durable_execution_task_events'].every((t) => present.has(t)),
      packageA: {
        canonicalRootInvariant: packageAInvariants.canonical_root === true,
        wakeDeduplicationInvariant: packageAInvariants.wake_deduplication === true,
        canonicalRootEvidence: packageAInvariants.canonical_root_evidence,
        wakeDeduplicationEvidence: packageAInvariants.wake_deduplication_evidence,
        migrationPreflight: {
          duplicateCanonicalRoots: packageAMigrationPreflight.duplicate_canonical_roots,
          duplicateObjectiveWakes: packageAMigrationPreflight.duplicate_objective_wakes,
          ready: packageATablesPresent && Number(packageAMigrationPreflight.duplicate_canonical_roots) === 0
            && Number(packageAMigrationPreflight.duplicate_objective_wakes) === 0,
        },
      },
      packageB,
      packageC,
      packageD,
      otherSchemas: otherSchemas.map((r) => r.schema),
      signalTables,
      tenants,
      missionsByTenant: missions,
      freshness,
      tables,
    }, null, 2)}\n`);
  } finally {
    await client.end().catch(() => {});
  }
}

main().catch((err) => {
  console.error(`[schema-report] ${err.code || 'error'}: ${err.message}`);
  process.exit(1);
});
