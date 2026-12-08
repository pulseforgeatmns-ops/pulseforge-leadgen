'use strict';

/**
 * PAIGE-P0-004: single schema ownership for Paige organic-social and canonical
 * social-content storage.
 *
 *   OWNER:   the versioned SQL files in CANONICAL_MIGRATIONS (applied in order).
 *   DERIVED: the contract below is parsed FROM those files; it is never written
 *            by hand, so it cannot disagree with them.
 *   RUNTIME: ensureSchema() may either run its legacy DDL (PAIGE_SCHEMA_MODE
 *            unset or 'legacy', the pre-cutover default) or only VERIFY the
 *            database against the contract ('verify', the post-cutover mode).
 *   GUARD:   test/paigeSchemaOwnership.test.js fails when the legacy runtime DDL
 *            and the migrations describe different tables, columns, types,
 *            nullability, indexes or constraints, so the two cannot drift.
 */

const fs = require('node:fs');
const path = require('node:path');

const MIGRATIONS_DIR = path.join(__dirname, '..', 'migrations');
const CANONICAL_MIGRATIONS = Object.freeze([
  '2026-09-18-paige-social-content-publish-state.sql', // ALTER only: base table is created by the migration below
  '2026-09-24-paige-governed-social.sql',
  '2026-10-07-paige-anchor-organic-social-002.sql',
  '2026-12-09-paige-social-artifacts-canonical-schema.sql',
]);

const stripComments = (sql) => sql.replace(/--[^\n]*/g, '').replace(/\/\*[\s\S]*?\*\//g, '');
const normType = (t) => t.trim().replace(/\s+/g, ' ').toLowerCase().replace(/\bnow\(\)/g, 'now()');

function parseColumnLine(line) {
  const m = /^\s*([a-z_][a-z0-9_]*)\s+((?:[a-z_]+(?:\s+with(?:out)?\s+time\s+zone)?)(?:\[\])?)\s*(.*)$/i.exec(line.trim().replace(/,$/, ''));
  if (!m) return null;
  if (/^(primary|unique|constraint|check|foreign|exclude)$/i.test(m[1])) return null;
  const rest = m[3] || '';
  return { name: m[1].toLowerCase(), type: normType(m[2]), notNull: /\bnot\s+null\b/i.test(rest) || /\bprimary\s+key\b/i.test(rest) };
}

/** Parse CREATE TABLE / ALTER ... ADD COLUMN / CREATE INDEX / named CHECK constraints out of SQL text. */
function parseSchemaSql(sqlText) {
  const sql = stripComments(sqlText);
  const tables = {}; const indexes = {}; const checks = {};
  const ensureTable = (n) => (tables[n] ||= {});
  for (const m of sql.matchAll(/create\s+table\s+if\s+not\s+exists\s+([a-z_][a-z0-9_]*)\s*\(([\s\S]*?)\n?\)\s*;/gi)) {
    const t = ensureTable(m[1].toLowerCase());
    // split on commas that are not inside parentheses
    let depth = 0; let cur = ''; const parts = [];
    for (const ch of m[2]) { if (ch === '(') depth++; if (ch === ')') depth--; if (ch === ',' && depth === 0) { parts.push(cur); cur = ''; } else cur += ch; }
    if (cur.trim()) parts.push(cur);
    for (const p of parts) {
      const cn = /constraint\s+([a-z_][a-z0-9_]*)\s+check\s*\(([\s\S]*)\)\s*$/i.exec(p.trim());
      if (cn) { checks[`${m[1].toLowerCase()}.${cn[1].toLowerCase()}`] = cn[2].replace(/\s+/g, ' ').trim().toLowerCase(); continue; }
      const col = parseColumnLine(p); if (col) t[col.name] = { type: col.type, notNull: col.notNull };
    }
  }
  for (const a of sql.matchAll(/alter\s+table\s+([a-z_][a-z0-9_]*)\s+([\s\S]*?);/gi)) {
    const table = a[1].toLowerCase();
    for (const c of a[2].matchAll(/add\s+column\s+if\s+not\s+exists\s+([a-z_][a-z0-9_]*)\s+([a-z_]+(?:\[\])?)([^,]*)/gi)) {
      ensureTable(table)[c[1].toLowerCase()] = { type: normType(c[2]), notNull: /\bnot\s+null\b/i.test(c[3]) };
    }
  }
  for (const i of sql.matchAll(/create\s+(unique\s+)?index\s+if\s+not\s+exists\s+([a-z_][a-z0-9_]*)\s+on\s+([a-z_][a-z0-9_]*)\s*\(([^)]*)\)/gi)) {
    indexes[i[2].toLowerCase()] = { table: i[3].toLowerCase(), unique: !!i[1], columns: i[4].replace(/\s+/g, ' ').trim().toLowerCase() };
  }
  return { tables, indexes, checks };
}

function mergeSchemas(parts) {
  const out = { tables: {}, indexes: {}, checks: {} };
  for (const p of parts) {
    for (const [t, cols] of Object.entries(p.tables)) out.tables[t] = { ...(out.tables[t] || {}), ...cols };
    Object.assign(out.indexes, p.indexes); Object.assign(out.checks, p.checks);
  }
  return out;
}

function loadContract() {
  return mergeSchemas(CANONICAL_MIGRATIONS.map((f) => parseSchemaSql(fs.readFileSync(path.join(MIGRATIONS_DIR, f), 'utf8'))));
}

/** Parse the DDL a runtime ensure function would send, by running it against a recording db. */
async function captureRuntimeDdl(ensureFn) {
  const sent = [];
  await ensureFn({ query: async (sql) => { sent.push(String(sql)); return { rows: [] }; } });
  return mergeSchemas([parseSchemaSql(sent.join(';\n') + ';')]);
}

function diffSchemas(canonical, runtime, { tables }) {
  const problems = [];
  for (const t of tables) {
    const a = canonical.tables[t] || {}; const b = runtime.tables[t] || {};
    for (const c of new Set([...Object.keys(a), ...Object.keys(b)])) {
      if (!a[c]) problems.push(`${t}.${c}: in runtime DDL but not in migrations`);
      else if (!b[c]) problems.push(`${t}.${c}: in migrations but not in runtime DDL`);
      else if (a[c].type !== b[c].type) problems.push(`${t}.${c}: type ${a[c].type} (migration) vs ${b[c].type} (runtime)`);
      else if (a[c].notNull !== b[c].notNull) problems.push(`${t}.${c}: nullability differs`);
    }
  }
  for (const [n, i] of Object.entries(runtime.indexes)) if (tables.includes(i.table) && JSON.stringify(canonical.indexes[n]) !== JSON.stringify(i)) problems.push(`index ${n}: missing or different in migrations`);
  for (const [n, i] of Object.entries(canonical.indexes)) if (tables.includes(i.table) && !runtime.indexes[n]) problems.push(`index ${n}: in migrations but not in runtime DDL`);
  for (const [n, c] of Object.entries(runtime.checks)) if (tables.includes(n.split('.')[0]) && canonical.checks[n] !== c) problems.push(`check ${n}: missing or different in migrations`);
  return problems;
}

const mode = (env = process.env) => (String(env.PAIGE_SCHEMA_MODE || 'legacy').toLowerCase() === 'verify' ? 'verify' : 'legacy');

/** Read-only comparison of a live database with the contract (information_schema / pg_indexes / pg_constraint). */
async function verifyPaigeSchema(db, { tables } = {}) {
  const contract = loadContract();
  const want = tables || Object.keys(contract.tables);
  const missing = [];
  const cols = (await db.query(`SELECT table_name, column_name, udt_name, is_nullable FROM information_schema.columns WHERE table_schema = current_schema() AND table_name = ANY($1::text[])`, [want])).rows;
  const have = {}; for (const r of cols) (have[r.table_name] ||= {})[r.column_name] = r;
  const udt = { uuid: 'uuid', text: 'text', jsonb: 'jsonb', integer: 'int4', bigint: 'int8', smallint: 'int2', boolean: 'bool', numeric: 'numeric', 'timestamptz': 'timestamptz', 'uuid[]': '_uuid' };
  for (const t of want) {
    if (!have[t]) { missing.push(`table ${t}`); continue; }
    for (const [c, def] of Object.entries(contract.tables[t])) {
      const live = have[t][c];
      if (!live) missing.push(`column ${t}.${c}`);
      else if (udt[def.type] && live.udt_name !== udt[def.type]) missing.push(`column ${t}.${c} type ${live.udt_name} != ${def.type}`);
    }
  }
  const idx = (await db.query(`SELECT indexname FROM pg_indexes WHERE schemaname = current_schema() AND tablename = ANY($1::text[])`, [want])).rows.map((r) => r.indexname);
  for (const [n, i] of Object.entries(contract.indexes)) if (want.includes(i.table) && !idx.includes(n)) missing.push(`index ${n}`);
  const cons = (await db.query(`SELECT conname FROM pg_constraint WHERE conrelid = ANY(SELECT to_regclass(x) FROM unnest($1::text[]) x WHERE to_regclass(x) IS NOT NULL)`, [want])).rows.map((r) => r.conname);
  for (const n of Object.keys(contract.checks)) if (want.includes(n.split('.')[0]) && !cons.includes(n.split('.')[1])) missing.push(`constraint ${n}`);
  return { ok: missing.length === 0, missing };
}

class PaigeSchemaNotMigratedError extends Error {
  constructor(missing) { super('paige_schema_not_migrated'); this.code = 'paige_schema_not_migrated'; this.missing = missing; }
}

let warned = false;

/** What an ensureSchema() does in each mode. `legacy` runs the supplied DDL; `verify` never writes. */
async function ensureOrVerify(db, tables, legacyDdl, env = process.env) {
  if (mode(env) === 'verify') {
    const v = await verifyPaigeSchema(db, { tables });
    if (!v.ok) throw new PaigeSchemaNotMigratedError(v.missing);
    return { mode: 'verify', ok: true };
  }
  if (!warned) { warned = true; console.warn('[paige-schema] legacy runtime DDL is active; set PAIGE_SCHEMA_MODE=verify once the canonical migrations are applied (docs/PAIGE-P0-004-SCHEMA-REVIEW.md).'); }
  await legacyDdl();
  return { mode: 'legacy', ok: true };
}

module.exports = { CANONICAL_MIGRATIONS, parseSchemaSql, mergeSchemas, loadContract, captureRuntimeDdl, diffSchemas, verifyPaigeSchema, ensureOrVerify, PaigeSchemaNotMigratedError, mode };
