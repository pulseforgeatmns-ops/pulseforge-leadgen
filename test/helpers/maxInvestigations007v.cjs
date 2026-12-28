'use strict';
// Real public Max runtime, deterministic presentation and hermetic dependencies.
// No response adapter is mocked; this is used only by the synthetic app fixture.
const { createMaxReasoningRuntime } = require('../../packages/max');
const { hermeticWorkspaceOptions } = require('../../packages/max/workspace/tests/workspaceTestHarness');
const max = createMaxReasoningRuntime(hermeticWorkspaceOptions({ disableLlm: true, loadOperatorContext: false }));
require('../../utils/maxRuntime').getMaxRuntime = async () => max;
