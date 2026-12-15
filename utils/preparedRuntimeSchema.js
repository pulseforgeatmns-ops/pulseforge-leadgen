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

module.exports = { enabled, requireColumns, requireConstraint };
