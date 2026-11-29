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
const policy = require('../../services/maxReliability/objectiveAdmissionAuthorization');

// Fixture-only positive authorization (the production policy is default-deny); the flags arrive in the child environment.
policy.authorizeObjectiveAdmission = async (p, candidate, tenantId) => (
  p && candidate && candidate.id && String(candidate.authorizedTenantId) === String(tenantId)
    ? { authorized: true, policy: 'isolated_postgres_objective_admission_fixture', actorId: String(candidate.id) } : { authorized: false });

(async () => {
  const tenantId = process.env.B2_TENANT;
  const count = Math.max(1, Number(process.env.B2_COUNT || 1));
  const pool = new Pool({ connectionString: process.env.DATABASE_URL, max: Math.max(2, Math.min(count, 10)) });
  const store = createDurableExecutionOwnership(pool);
  const plan = JSON.parse(fs.readFileSync(process.env.B2_PLAN_FILE, 'utf8'));
  const call = () => store.admitObjectivePlan({ tenantId, rootTaskId: process.env.B2_ROOT, plan, actor: { id: 'worker', authorizedTenantId: tenantId } });
  process.stdout.write('started\n');
  if (count === 1) {
    const out = await call();
    process.stdout.write(`${JSON.stringify({ admitted: out.admitted, replay: out.replay })}\n`);
    await pool.end();
    return;
  }
  // Many concurrent admissions from ONE operating-system process (the test runs several such processes).
  const settled = await Promise.allSettled(Array.from({ length: count }, call));
  process.stdout.write(`${JSON.stringify({
    pid: process.pid,
    results: settled.map((s) => (s.status === 'fulfilled' ? { admitted: s.value.admitted, replay: s.value.replay } : { error: s.reason && s.reason.code ? s.reason.code : String(s.reason) })),
  })}\n`);
  await pool.end();
})().catch((error) => { process.stderr.write(`${error.code || ''} ${error.message}\n`); process.exit(2); });
