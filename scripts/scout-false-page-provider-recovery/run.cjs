#!/usr/bin/env node
'use strict';
// Operator CLI for false page_provider_failure historical recovery (Tenant 10).
// Default: read-only dry-run JSON plan. --apply performs additive recovery.
// Usage:
//   node scripts/scout-false-page-provider-recovery/run.cjs
//   node scripts/scout-false-page-provider-recovery/run.cjs --apply
//   node scripts/scout-false-page-provider-recovery/run.cjs --root-query-key <sha256> --page-index 0

require('dotenv').config({ quiet: true });
const recovery = require('../../services/scoutFalsePageProviderRecovery');

function parseArgs(argv) {
  const opts = { apply: false };
  for (let i = 0; i < argv.length; i++) {
    const arg = argv[i];
    if (arg === '--apply') opts.apply = true;
    else if (arg === '--tenant' && argv[i + 1]) opts.tenantId = argv[++i];
    else if (arg === '--root-query-key' && argv[i + 1]) opts.rootQueryKey = argv[++i];
    else if (arg === '--query-key' && argv[i + 1]) opts.queryKey = argv[++i];
    else if (arg === '--page-index' && argv[i + 1]) opts.pageIndex = Number(argv[++i]);
    else if (arg === '--help' || arg === '-h') opts.help = true;
    else throw Object.assign(Error('false_page_recovery_explicit_invocation_required'), { code: 'false_page_recovery_explicit_invocation_required' });
  }
  return opts;
}

async function main() {
  const opts = parseArgs(process.argv.slice(2));
  if (opts.help) {
    process.stdout.write(`Scout false page_provider_failure recovery (tenant 10)\n\nDry-run (default):\n  node scripts/scout-false-page-provider-recovery/run.cjs\n\nApply (operator shell only):\n  node scripts/scout-false-page-provider-recovery/run.cjs --apply\n`);
    return;
  }
  if (!process.env.DATABASE_URL) throw Object.assign(Error('false_page_recovery_database_required'), { code: 'false_page_recovery_database_required' });
  const { Pool } = require('pg');
  const pool = new Pool({
    connectionString: process.env.DATABASE_URL,
    ssl: String(process.env.DATABASE_SSL || '').toLowerCase() === 'false' ? false : { rejectUnauthorized: false },
    max: 6,
    connectionTimeoutMillis: 2000,
    statement_timeout: 30000,
    query_timeout: 30000,
    lock_timeout: 2000,
  });
  try {
    const result = opts.apply
      ? await recovery.applyRecovery(pool, opts)
      : await recovery.planRecovery(pool, opts);
    process.stdout.write(`${JSON.stringify(result, null, 2)}\n`);
  } finally {
    await pool.end();
  }
}

if (require.main === module) {
  main().catch(error => {
    const code = error?.code || 'false_page_recovery_failed';
    process.stderr.write(`${code}\n`);
    process.exitCode = 1;
  });
}

module.exports = { main, parseArgs };