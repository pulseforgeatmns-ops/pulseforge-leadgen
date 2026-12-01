'use strict';
// Test-only preload (node --require): forces the real admission entry point to return a genuine "refused" outcome so the CLI's
// refusal-reporting path can be exercised end to end. Never loaded by production.
const A = require('../../packages/max/objectiveOrchestration/ObjectiveTaskAdmission');
A.admitObjectiveTasks = async () => ({ enabled: true, admitted: false, outcome: 'refused', reason: 'insufficient_context', detail: { reasons: ['forced_by_test'] } });
