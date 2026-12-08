#!/usr/bin/env node
'use strict';
process.env.DOTENV_CONFIG_QUIET = 'true';
/** PAIGE-P0-004: READ ONLY comparison of the live database with the canonical Paige schema contract. Exit 0 = conforms. */
const path = require('node:path');
const root = path.join(__dirname, '..', '..');
const pool = require(path.join(root, 'db'));
const { verifyPaigeSchema } = require(path.join(root, 'services/paigeSchemaContract'));
(async () => {
  const c = await pool.connect();
  try {
    await c.query('BEGIN READ ONLY'); await c.query("SET LOCAL statement_timeout = '15s'");
    const v = await verifyPaigeSchema(c); await c.query('ROLLBACK');
    console.log(JSON.stringify({ spec: 'PAIGE-P0-004', readOnly: true, conforms: v.ok, missing: v.missing }, null, 2));
    process.exitCode = v.ok ? 0 : 1;
  } finally { try { await c.query('ROLLBACK'); } catch (_) { /* done */ } c.release(); await pool.end(); }
})().catch((e) => { console.error('schema verification failed:', e.code || e.message); process.exitCode = 2; });
