'use strict';

// Opt-in for an independently prepared schema. The ordinary release path is
// unchanged until an operator verifies the complete runtime SQL inventory.
const enabled = () => process.env.PF_PREPARED_RUNTIME_SCHEMA === '1';

async function requireColumns(db, table, columns) {
  const { rows } = await db.query(`
    SELECT a.attname FROM pg_attribute a
    WHERE a.attrelid = to_regclass($1) AND a.attnum > 0 AND NOT a.attisdropped
  `, [`public.${table}`]);
  const present = new Set(rows.map(row => row.attname));
  const missing = columns.filter(name => !present.has(name));
  if (missing.length) throw new Error(`prepared_schema_missing: ${table}.${missing.join(',')}`);
}

async function requireConstraint(db, table, name) {
  const { rows } = await db.query(`
    SELECT 1 FROM pg_constraint
    WHERE conrelid = to_regclass($1) AND conname = $2 LIMIT 1
  `, [`public.${table}`, name]);
  if (!rows.length) throw new Error(`prepared_schema_missing: ${table}.${name}`);
}

async function requireIndex(db, table, name) {
  const { rows } = await db.query(`
    SELECT 1 FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid
    WHERE i.indrelid = to_regclass($1) AND c.relname = $2
      AND i.indisvalid AND i.indisready LIMIT 1
  `, [`public.${table}`, name]);
  if (!rows.length) throw new Error(`prepared_schema_missing: ${table}.${name}`);
}

async function requireNotNull(db, table, column) {
  const { rows } = await db.query(`
    SELECT 1 FROM pg_attribute
    WHERE attrelid = to_regclass($1) AND attname = $2
      AND attnotnull AND NOT attisdropped LIMIT 1
  `, [`public.${table}`, column]);
  if (!rows.length) throw new Error(`prepared_schema_missing: ${table}.${column}.not_null`);
}

async function requireTable(db, table) {
  const { rows } = await db.query(`
    SELECT 1 FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
    WHERE n.nspname='public' AND c.relname=$1 AND c.relkind IN ('r','p') LIMIT 1
  `, [table]);
  if (!rows.length) throw new Error(`prepared_schema_missing: ${table}`);
}

async function requireNamedIndex(db, name) {
  const { rows } = await db.query(`
    SELECT 1 FROM pg_index i JOIN pg_class c ON c.oid=i.indexrelid
      JOIN pg_namespace n ON n.oid=c.relnamespace
    WHERE n.nspname='public' AND c.relname=$1
      AND i.indisvalid AND i.indisready LIMIT 1
  `, [name]);
  if (!rows.length) throw new Error(`prepared_schema_missing: ${name}`);
}

async function requireUniqueIndexColumns(db, table, name, columns) {
  const { rows } = await db.query(`SELECT i.indisunique, i.indisvalid, i.indisready,
    ARRAY(SELECT pg_get_indexdef(i.indexrelid, k.n, true)
      FROM generate_series(1,i.indnkeyatts) AS k(n)
      ORDER BY k.n) AS key_columns
    FROM pg_index i JOIN pg_class c ON c.oid=i.indexrelid
    WHERE i.indrelid=to_regclass($1) AND c.relname=$2`,
  [`public.${table}`, name]);
  const row = rows[0];
  if (!row?.indisunique || !row.indisvalid || !row.indisready
      || JSON.stringify(row.key_columns) !== JSON.stringify(columns)) {
    throw new Error(`prepared_schema_missing: ${table}.${name}.unique_columns`);
  }
}

module.exports = { enabled, requireColumns, requireConstraint, requireIndex,
  requireNotNull, requireTable, requireNamedIndex, requireUniqueIndexColumns };
