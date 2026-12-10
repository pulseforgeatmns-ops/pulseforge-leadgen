'use strict';

/**
 * MAX-P0-005 Package C -- pure graph progression over the P0-004 task graph.
 *
 * No I/O, no clock, no randomness. The store locks one objective family
 * (root, children, edges, requirement rows, supersessions, correction
 * decisions) and hands the rows here; the result is a deterministic list of
 * actions the store then applies in the same transaction. The same effective
 * step resolution drives dependency evaluation AND root aggregation, so a
 * successfully superseded historical failure can never block objective success.
 *
 * Reported (awaiting_verification) is never verified (completed): only the
 * verdict path produces `completed`, and this module never emits it for a
 * child.
 */

const TERMINAL = Object.freeze(['completed', 'failed', 'cancelled', 'escalated']);
const TERMINAL_SET = new Set(TERMINAL);
const REPORTED = 'awaiting_verification';
const DEAD_STATES = new Set(['failed', 'cancelled', 'escalated']);
const MAX_CHAIN = 32;
const REQUIREMENTS = Object.freeze(['required', 'optional']);

class ObjectiveProgressionError extends Error {
  constructor(code, message) { super(message); this.name = 'ObjectiveProgressionError'; this.code = code; }
}
const bad = (code, message) => new ObjectiveProgressionError(code, message);

const isChild = (task) => !!task && !!task.parentTaskId;
const roleOf = (task) => (task && task.executionScope && task.executionScope.role) || null;
const isVerifier = (task) => roleOf(task) === 'verifier';
const INTERNAL_VERIFIER = 'max_objective_verifier';
/**
 * C-R2 F-2: the canonical verifier, never merely a verifier ROLE. It is a child of THIS root, in the objective_orchestration scope,
 * carries the internal verifier specialist and is bound (immutable input) to the plan the root admitted.
 */
function isCanonicalVerifier(family, task) {
  return !!task && roleOf(task) === 'verifier' && !!family.root.planFingerprint
    && String(task.parentTaskId) === String(family.root.id)
    && !!task.executionScope && task.executionScope.kind === 'objective_orchestration'
    && task.specialist === INTERNAL_VERIFIER
    && !!task.immutableInput && task.immutableInput.planFingerprint === family.root.planFingerprint;
}
const isTerminal = (state) => TERMINAL_SET.has(state);

/**
 * Normalise rows into an immutable family snapshot.
 *   root          { id, state, ... }
 *   children      [{ id, logicalKey, state, executionScope, ... }]
 *   edges         [{ taskId, dependsOnTaskId }]
 *   requirements  [{ taskId, dependsOnTaskId, requirement }]   absence = required
 *   supersessions [{ supersededTaskId, replacementTaskId, stepId, ordinal }]
 *   decisions     [{ taskId, decision }]                       persisted ineligible decisions
 */
function buildFamily({ root, children = [], edges = [], requirements = [], supersessions = [], decisions = [], turnWindow = null } = {}) {
  if (!root || !root.id) throw bad('objective_family_invalid', 'A family requires a root.');
  const byId = new Map();
  for (const c of children) {
    if (!c || !c.id) throw bad('objective_family_invalid', 'Every child requires an id.');
    if (byId.has(String(c.id))) throw bad('objective_family_invalid', 'Duplicate child id.');
    byId.set(String(c.id), c);
  }
  const deps = new Map();
  for (const e of edges) {
    const t = String(e.taskId); const d = String(e.dependsOnTaskId);
    if (!byId.has(t) || !byId.has(d)) throw bad('objective_family_invalid', 'An edge references a task outside the family.');
    if (!deps.has(t)) deps.set(t, []);
    deps.get(t).push(d);
  }
  const requirement = new Map();
  for (const r of requirements) {
    if (!REQUIREMENTS.includes(r.requirement)) throw bad('objective_family_invalid', 'Unknown edge requirement.');
    requirement.set(`${r.taskId}>${r.dependsOnTaskId}`, r.requirement);
  }
  const next = new Map(); const replaced = new Set();
  for (const s of supersessions) {
    const a = String(s.supersededTaskId); const b = String(s.replacementTaskId);
    if (!byId.has(a) || !byId.has(b) || a === b) throw bad('objective_family_invalid', 'A supersession references a task outside the family.');
    if (next.has(a) || replaced.has(b)) throw bad('objective_family_invalid', 'A task is superseded or a replacement more than once.');
    next.set(a, b); replaced.add(b);
  }
  const decided = new Map(decisions.map((d) => [String(d.taskId), d.decision]));
  const family = { root, byId, deps, requirement, next, replaced, decided, children: [...byId.values()], turnWindow };
  // Acyclic by construction check: every chain must terminate within MAX_CHAIN.
  for (const id of byId.keys()) effectiveTaskId(family, id);
  return family;
}

/** Follow the supersession chain to the effective (tail) task. Throws on a cycle or an over-long chain. */
function effectiveTaskId(family, id) {
  let cur = String(id); const seen = new Set();
  for (let i = 0; i <= MAX_CHAIN; i += 1) {
    if (seen.has(cur)) throw bad('objective_family_invalid', 'Supersession cycle.');
    seen.add(cur);
    const nxt = family.next.get(cur);
    if (!nxt) return cur;
    cur = nxt;
  }
  throw bad('objective_family_invalid', 'Supersession chain exceeds the limit.');
}

/** Children that are not superseded, i.e. the steps the objective is actually waiting on. */
function effectiveSteps(family) {
  return family.children.filter((c) => !family.next.has(String(c.id)))
    .sort((a, b) => (a.logicalKey < b.logicalKey ? -1 : a.logicalKey > b.logicalKey ? 1 : 0));
}

/** A failed effective step whose correction eligibility has not yet been decided. */
function needsDecision(family, state = (t) => t.state) {
  return effectiveSteps(family).filter((c) => state(c) === 'failed' && !family.decided.has(String(c.id))).map((c) => String(c.id));
}

/**
 * Evaluate one task's dependencies against the (possibly virtual) states.
 *   eligible: every edge satisfied          -> promotable / claimable
 *   dead:     a required edge can never be satisfied -> branch is terminal
 *   held:     a failed effective dependency may still be corrected
 *   pending:  otherwise
 * `eligibleOf(failedTask)` tells whether a correction may still be requested.
 */
function evaluateDependencies(family, task, state, correctable) {
  const id = String(task.id);
  const edges = family.deps.get(id) || [];
  const verifier = isCanonicalVerifier(family, task);
  const result = { status: 'eligible', unmet: [] };
  let dead = null; let held = false; let pending = false;
  for (const dep of edges) {
    const requirement = family.requirement.get(`${id}>${dep}`) || 'required';
    const eff = effectiveTaskId(family, dep);
    const effTask = family.byId.get(eff);
    const s = state(effTask);
    // The reported-predecessor exception is for the canonical verifier on a REQUIRED edge to an objective STEP of this root.
    const satisfied = s === 'completed' || (verifier && requirement === 'required' && s === REPORTED
      && !!effTask && roleOf(effTask) === 'step' && String(effTask.parentTaskId) === String(family.root.id));
    if (satisfied) continue;
    if (DEAD_STATES.has(s)) {
      if (s === 'failed' && !family.decided.has(eff) && correctable(effTask)) { held = true; result.unmet.push({ dependency: dep, effective: eff, state: s, kind: 'held' }); continue; }
      if (requirement === 'optional') continue; // a dead optional dependency is skipped, never propagated
      dead = dead || { dependency: dep, effective: eff, state: s, kind: 'dead' };
      result.unmet.push({ dependency: dep, effective: eff, state: s, kind: 'dead' });
      continue;
    }
    pending = true;
    result.unmet.push({ dependency: dep, effective: eff, state: s, kind: 'pending' });
  }
  if (dead) { result.status = 'dead'; result.dead = dead; } else if (held) result.status = 'held'; else if (pending) result.status = 'pending';
  return result;
}

/**
 * The one progression function.
 * options.mode  'safety' (default): only ever ends things (dead-branch
 *                terminalization, root failure, cascade); never promotes work
 *                and never completes the root.
 *               'full': additionally promotes ready tasks and completes the root.
 * options.correctable(task)  trusted-eligibility oracle for a failed effective
 *                step that has no persisted decision (the store resolves it
 *                before calling; unknown => false).
 */
function computeProgression(family, options = {}) {
  const mode = options.mode === 'full' ? 'full' : 'safety';
  const correctable = typeof options.correctable === 'function' ? options.correctable : () => false;
  const actions = []; const virtual = new Map();
  const state = (t) => (virtual.has(String(t.id)) ? virtual.get(String(t.id)) : t.state);
  const rootTerminal = isTerminal(family.root.state);
  const steps = effectiveSteps(family);
  const live = (t) => !isTerminal(state(t));

  if (!rootTerminal) {
    // Dead-branch terminalization to a fixpoint (a dead task makes its dependents dead too).
    let changed = true; let rounds = 0;
    while (changed && rounds <= steps.length + 1) {
      changed = false; rounds += 1;
      for (const task of steps) {
        if (!live(task) || ['claimed', 'running', REPORTED].includes(state(task))) continue;
        const ev = evaluateDependencies(family, task, state, correctable);
        if (ev.status === 'dead') {
          virtual.set(String(task.id), 'cancelled'); changed = true;
          actions.push({ kind: 'terminalize', taskId: String(task.id), from: task.state, to: 'cancelled', reason: 'required_dependency_unmet', detail: { dependency: ev.dead.dependency, effective: ev.dead.effective, dependencyState: ev.dead.state } });
        }
      }
    }
    if (mode === 'full') {
      for (const task of steps) {
        if (task.executionScope && task.executionScope.sketchTurn === true) continue; // Package 2 turns remain non-claimable.
        if (state(task) !== 'blocked_dependency' && state(task) !== 'requested') continue;
        const ev = evaluateDependencies(family, task, state, correctable);
        if (ev.status === 'eligible') {
          virtual.set(String(task.id), 'queued');
          actions.push({ kind: 'promote', taskId: String(task.id), from: task.state, to: 'queued', reason: 'dependencies_satisfied', detail: {} });
        }
      }
    }
  }

  // Root aggregation over EFFECTIVE steps only.
  let outcome = null;
  if (!rootTerminal) {
    const states = steps.map((t) => ({ task: t, s: state(t) }));
    const failedHard = states.filter(({ task, s }) => !(task.executionScope && task.executionScope.sketchTurn === true)
      && ((s === 'failed' && !(family.decided.get(String(task.id)) === undefined && correctable(task))) || s === 'escalated' || s === 'cancelled'));
    if (failedHard.length) {
      const escalated = failedHard.some(({ task, s }) => s === 'escalated' || (s === 'failed' && family.decided.get(String(task.id)) === 'ineligible_untrusted'));
      outcome = { to: escalated ? 'escalated' : 'failed', reason: escalated ? 'required_step_escalated' : 'required_step_failed',
        steps: failedHard.map(({ task, s }) => ({ taskId: String(task.id), state: s })) };
    } else if (mode === 'full' && (family.turnWindow === null || family.turnWindow === 'closed')
      && steps.length > 0 && states.every(({ s }) => s === 'completed')) {
      outcome = { to: 'completed', reason: 'all_effective_steps_verified', steps: states.map(({ task }) => ({ taskId: String(task.id), state: 'completed' })) };
    }
  }
  if (outcome) {
    // Terminal root => terminal children: cancel everything still live (including claimed/running).
    for (const task of family.children) {
      if (!live(task)) continue;
      if (outcome.to === 'completed') continue; // a completed root has only completed effective steps (superseded ones are terminal)
      actions.push({ kind: 'cascade_cancel', taskId: String(task.id), from: state(task), to: 'cancelled', reason: `root_${outcome.to}`, detail: {} });
      virtual.set(String(task.id), 'cancelled');
    }
    actions.push({ kind: outcome.to === 'completed' ? 'root_complete' : 'root_terminal', taskId: String(family.root.id), from: family.root.state, to: outcome.to, reason: outcome.reason, detail: { steps: outcome.steps } });
  }
  return Object.freeze({ mode, actions: Object.freeze(actions), outcome, effectiveStepIds: steps.map((t) => String(t.id)) });
}

/** Cascade plan used by every path that makes the root terminal (cancel, deadline, recovery). */
function cascadePlan(family, reason) {
  return family.children.filter((t) => !isTerminal(t.state)).map((t) => ({ kind: 'cascade_cancel', taskId: String(t.id), from: t.state, to: 'cancelled', reason, detail: {} }));
}

module.exports = {
  TERMINAL, REPORTED, REQUIREMENTS, MAX_CHAIN, ObjectiveProgressionError,
  buildFamily, effectiveTaskId, effectiveSteps, needsDecision, evaluateDependencies, computeProgression, cascadePlan,
  isTerminal, isVerifier, isCanonicalVerifier, isChild, roleOf,
};
