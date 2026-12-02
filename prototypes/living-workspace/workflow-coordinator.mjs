// Deterministic prototype coordinator. It advances only the next registered
// command for an already-authorized fixture action. It has no network, retry
// loop, production agent runtime, or authority beyond the exact proposal.
export function nextWorkflowCommand(state, fixtures) {
  const fixture = fixtures[state.tenantId];
  for (const [objectiveId, workflow] of Object.entries(state.objectiveWorkflows || {})) {
    const proposal = workflow.proposal, objective = fixture.records.find(record => record.id === objectiveId);
    if (!proposal || !objective?.nextAction.specialist || proposal.authorizationStatus !== 'approved' || proposal.status !== 'approved') continue;
    const common = { recordId: objectiveId, objectiveId, proposalId: proposal.id, proposalRevision: proposal.revision };
    if (proposal.execution.status === 'not_started') return { ...common, type: 'queue_objective_action' };
    if (proposal.execution.status === 'queued') return { ...common, type: 'start_objective_action', scenario: proposal.diagnostic?.scenario || 'sufficient' };
    if (proposal.execution.status === 'running') {
      if (proposal.diagnostic?.pauseAt === 'running') continue;
      return { ...common, type: 'complete_objective_action', attemptId: proposal.execution.activeAttemptId };
    }
    if (proposal.execution.status === 'completed' && proposal.verification.status === 'unverified') return { ...common, type: 'evaluate_objective_result' };
  }
  return null;
}

export function lifecycleLabel(proposal) {
  if (!proposal) return 'No action prepared';
  if (proposal.status === 'proposed') return 'Awaiting approval';
  if (proposal.authorizationStatus === 'rejected') return 'Authorization rejected — no execution';
  if (proposal.execution.status === 'not_started' || proposal.execution.status === 'queued') return 'Authorized — preparing research';
  if (proposal.execution.status === 'running') return 'Research in progress';
  if (proposal.execution.status === 'interrupted') return 'Execution interrupted — recovery required';
  if (proposal.execution.status === 'failed') return 'Execution failed — review required';
  if (proposal.execution.status === 'completed' && proposal.verification.status === 'unverified') return 'Evaluating evidence';
  if (proposal.verification.status === 'verified') return 'Research completed — evidence verified';
  if (proposal.verification.status === 'verification_failed') return 'Research completed — additional evidence needed';
  return `${proposal.authorizationStatus} · ${proposal.execution.status} · ${proposal.verification.status}`;
}

export function createWorkflowCoordinator(workspace, fixtures, { delay = 60, schedule = (fn, ms) => setTimeout(fn, ms) } = {}) {
  const scheduled = new Set();
  const inspect = state => {
    const command = nextWorkflowCommand(state, fixtures); if (!command) return;
    const key = JSON.stringify([state.tenantId, state.generation, command.objectiveId, command.proposalId, command.proposalRevision, command.type, command.attemptId || null]);
    if (scheduled.has(key)) return;
    scheduled.add(key);
    schedule(() => {
      const current = workspace.getState(), next = nextWorkflowCommand(current, fixtures);
      if (next && next.type === command.type && next.proposalId === command.proposalId && next.proposalRevision === command.proposalRevision
        && (next.attemptId || null) === (command.attemptId || null)) workspace.dispatch({ ...next, source: 'max', ...workspace.scope() });
      scheduled.delete(key);
    }, delay);
  };
  const unsubscribe = workspace.subscribe(inspect); inspect(workspace.getState());
  return { inspect: () => inspect(workspace.getState()), stop: unsubscribe };
}
