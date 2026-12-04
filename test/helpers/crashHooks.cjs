'use strict';
// Test-only preload (node --require). P0_CRASH_AFTER = objective | root | admission:<ms>. Kills the CLI process with SIGKILL (no cleanup,
// no finally blocks) right after the named real step, to prove recovery at each existing transaction boundary. Never loaded by production.
const at = process.env.P0_CRASH_AFTER || '';
const kill = () => process.kill(process.pid, 'SIGKILL');
if (at === 'objective') {
  const o = require('../../services/operatorObjectives'); const real = o.createOperatorObjective;
  o.createOperatorObjective = async (...a) => { const r = await real(...a); kill(); return r; };
}
if (at === 'root') {
  const d = require('../../services/maxReliability/durableExecutionOwnership'); const real = d.createDurableExecutionOwnership;
  d.createDurableExecutionOwnership = (...a) => { const s = real(...a); const acc = s.accept; s.accept = async (...b) => { const r = await acc(...b); kill(); return r; }; return s; };
}
if (at.startsWith('admission:')) {
  const A = require('../../packages/max/objectiveOrchestration/ObjectiveTaskAdmission'); const real = A.admitObjectiveTasks; const ms = Number(at.split(':')[1]);
  A.admitObjectiveTasks = (...a) => { const p = real(...a); setTimeout(kill, ms); return p; };
}
