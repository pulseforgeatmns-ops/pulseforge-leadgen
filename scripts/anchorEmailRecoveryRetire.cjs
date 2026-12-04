'use strict';

// Operator CLI for services/anchorEmailRecoveryRetirement.js.
//   node scripts/anchorEmailRecoveryRetire.cjs plan
//   node scripts/anchorEmailRecoveryRetire.cjs apply --operator <userId> --approval-ref <ref> --confirm <planHash>
// plan is read-only (READ ONLY transaction). apply is one locked transaction that adds the immutable retirement record;
// it never modifies or deletes the recovery latch, quarantines or reservations.
function parse(argv) {
  const [command, ...rest] = argv;
  const options = {};
  for (let i = 0; i < rest.length; i += 2) {
    if (!rest[i].startsWith('--') || rest[i + 1] === undefined) throw new Error('invalid_arguments');
    options[rest[i].slice(2)] = rest[i + 1];
  }
  return { command, options };
}

async function run(argv = process.argv.slice(2), { pool = require('../db') } = {}) {
  const { command, options } = parse(argv);
  const retirement = require('../services/anchorEmailRecoveryRetirement');
  try {
    if (command === 'plan') {
      const db = await pool.connect();
      try {
        await db.query('BEGIN READ ONLY');
        try { return await retirement.planRetirement(db); } finally { await db.query('ROLLBACK'); }
      } finally { db.release(); }
    }
    if (command === 'apply') {
      return await retirement.applyRetirement(pool, {
        operatorId: options.operator, operatorRole: options.role || 'admin', approvalRef: options['approval-ref'], confirm: options.confirm,
      });
    }
    throw new Error('usage: plan | apply --operator <id> --approval-ref <ref> --confirm <planHash>');
  } finally { if (pool.end) await pool.end().catch(() => {}); }
}

if (require.main === module) {
  process.env.DOTENV_CONFIG_QUIET = 'true';
  require('dotenv').config({ quiet: true });
  run().then((r) => { console.log(JSON.stringify(r, null, 2)); if (r.blockers && r.blockers.length) process.exitCode = 3; })
    .catch((e) => { console.error(JSON.stringify({ error: e.code || e.message, reason: e.reason || undefined })); process.exitCode = 1; });
}
module.exports = { parse, run };
