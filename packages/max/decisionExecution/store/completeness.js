'use strict';

// Correlated with the tenant-scoped decision. Never replay an interrupted
// authorization or report success from a decision without its local evidence.
const incompleteSql = `execution_status IN ('AUTHORIZED','EXECUTING') OR
  (execution_status='EXECUTED' AND NOT EXISTS (
    SELECT FROM max_operational_action_intents i
    WHERE i.client_id=max_operational_decisions.client_id
      AND i.decision_id=max_operational_decisions.id
      AND i.idempotency_key=max_operational_decisions.idempotency_key
      AND i.action_type=max_operational_decisions.selected_action->>'action_type'
      AND i.execution_status='EXECUTED' AND i.verification_status='VERIFIED'
      AND max_operational_decisions.verification_status='VERIFIED'
      AND (i.action_type NOT IN ('ASK_AO_STATUS','CREATE_AO_TASK') OR EXISTS (
        SELECT FROM max_ao_follow_up_tasks t WHERE t.client_id=i.client_id
          AND t.decision_id=i.decision_id AND t.id::text=i.output_payload->>'task_id'
      ))
  ))`;

function requireComplete(row) {
  if (row?.incomplete) throw Object.assign(Error('decision_incomplete'), {
    statusCode: 409, code: 'decision_incomplete',
  });
}
module.exports = { incompleteSql, requireComplete };
