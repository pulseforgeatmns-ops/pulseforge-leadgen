'use strict';

/** Deterministic offline stand-in used ONLY for self-tests. Output is not model writing. */
function createMockAdapter({ id = 'mock', failOn = null, inTokens = 250, outTokens = 200 } = {}) {
  let n = 0;
  return {
    kind: 'mock',
    async verifyModel(modelId) { return { ok: true, servedModel: modelId, status: 200 }; },
    async generate({ model, user }) {
      n += 1;
      if (failOn && failOn(n)) throw Object.assign(new Error('mock_failure'), { code: 'mock_failure', status: 500 });
      let text;
      if (/EDITOR CRITIQUE/.test(user)) text = `<revised>\nMock revised text ${id} #${n}. Crews work after hours.\n</revised>\n<scores>{"specificity":7,"originality":6,"hook_strength":6,"audience_fit":7}</scores>`;
      else if (/Return JSON with exactly/.test(user)) text = JSON.stringify({ verdict: 'revise', issues: [{ severity: 'low', note: 'mock' }], advisory_scores: { specificity: 6, originality: 5, hook_strength: 5, audience_fit: 6 }, revise_instructions: 'mock' });
      else text = `Mock draft from ${id} #${n}. Crews work after hours and finish early.`;
      return { text, inputTokens: inTokens, outputTokens: outTokens, servedModel: model, finishReason: 'stop', truncated: false, latencyMs: 12, requestId: `mock-${n}` };
    },
  };
}
module.exports = { createMockAdapter };
