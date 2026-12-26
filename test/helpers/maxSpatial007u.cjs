'use strict';
// Construction-time test dependency. Never loaded by product startup.
const { normalizeContext } = require('../../packages/max/workspace/ContextEnvelope');
const { buildOpeningState } = require('../../packages/max/workspace/OpeningStateBuilder');
const sessions = new Map(); let next = 0;
const runtime = {
  workspace: { sessions },
  async openWorkspace(raw) {
    const context = normalizeContext(raw); const sessionId = 'synthetic-max-007u-' + ++next;
    sessions.set(sessionId, { context });
    return { sessionId, context, opening: buildOpeningState(context), suggestions: [] };
  },
  async askWorkspace({ sessionId, context }) {
    if (!sessions.has(sessionId)) throw new Error('Unknown workspace session');
    const normalized = normalizeContext(context); sessions.get(sessionId).context = normalized;
    const prose = 'Context seen: ' + (normalized.spatialWorkspace?.selected?.title || 'workspace overview');
    return { sessionId, context: normalized, answer: prose, prose, suggestions: [],
      structured: { answer: prose, reasoning: [], supportingEvidence: [], recommendedActions: [],
        nextInvestigations: [], relatedEntities: [], metadata: { unavailable: [] } } };
  },
};
const owner = require('../../utils/maxRuntime');
const existing = owner.getMaxRuntime;
owner.getMaxRuntime = async (...args) => {
  const actual = await existing(...args);
  return new Proxy(actual, { get(target, key, receiver) {
    if (Object.hasOwn(runtime, key)) return runtime[key];
    return Reflect.get(target, key, receiver);
  } });
};
