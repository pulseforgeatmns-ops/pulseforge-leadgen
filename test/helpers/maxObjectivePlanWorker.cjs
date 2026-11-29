'use strict';

/**
 * Test-only child process for MAX-P0-005 Package B2 kill-injection. It runs ONE
 * admission through the real store against the disposable database named by
 * DATABASE_URL, with a fixed fixture authorization decision. The parent blocks
 * it inside its transaction and SIGKILLs it; nothing here is production code.
 */
const fs = require('node:fs');
const { Pool } = require('pg');
const { createDurableExecutionOwnership } = require('../../services/maxReliability/durableExecutionOwnership');

(async () => {
  const tenantId = process.env.B2_TENANT;
  const pool = new Pool({ connectionString: process.env.DATABASE_URL, max: 2 });
  const store = createDurableExecutionOwnership(pool);
  const plan = JSON.parse(fs.readFileSync(process.env.B2_PLAN_FILE, 'utf8'));
  process.stdout.write('started\n');
  const out = await store.admitObjectivePlan({
    tenantId, rootTaskId: process.env.B2_ROOT, plan, actor: { id: 'worker', authorizedTenantId: tenantId },
    authorization: { authorized: true, policy: 'isolated_postgres_objective_admission_fixture', tenantId },
  });
  process.stdout.write(`${JSON.stringify({ admitted: out.admitted, replay: out.replay })}\n`);
  await pool.end();
})().catch((error) => { process.stderr.write(`${error.code || ''} ${error.message}\n`); process.exit(2); });
