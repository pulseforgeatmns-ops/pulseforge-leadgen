'use strict';

/**
 * MAX-P0-003 — durable external-action ledger.
 *
 * Exactly-once delivery to an external provider is not universally achievable:
 * a process can crash after the provider accepted a request and before the
 * acknowledgement is persisted. This ledger therefore makes the uncertainty
 * explicit instead of hiding it, and never retries an uncertain action.
 *
 * One row per (tenant_id, idempotency_key). States:
 *
 *   claimed                   claim committed; provider NOT invoked
 *   dispatch_attempted        committed BEFORE the provider call; outcome pending
 *   provider_acknowledged     provider accepted (provider_ref when supplied)
 *   verified                  independently verified (webhook, provider lookup, operator evidence)
 *   failed_definitive         provably not delivered (rejected before/at the boundary)
 *   outcome_unknown           dispatched, outcome not known — escalated, never auto-retried
 *   abandoned_not_dispatched  a claim whose holder died before the dispatch marker
 *
 * Invariants:
 *   - The provider is invoked only after markDispatchAttempted() has COMMITTED,
 *     on its own connection (never inside a longer business transaction that
 *     could roll the marker back).
 *   - A key reused with a different request fingerprint is rejected.
 *   - provider_acknowledged / verified replay the original receipt; nothing is
 *     dispatched again.
 *   - dispatch_attempted / outcome_unknown block every new claim until an
 *     evidence-backed reconcile() resolves them.
 *   - Only failed_definitive and abandoned_not_dispatched may be claimed again.
 *   - Rows never expire; there is no TTL. Retention must never delete a row
 *     whose action was, or may have been, dispatched.
 *   - Every read and write is tenant-scoped.
 */

const crypto = require('crypto');
const os = require('os');
const { redact, shortHash } = require('./redaction');
const { recordReliabilityAudit } = require('./reliabilityAudit');
const { assertReliabilitySchema } = require('./schema');

const STATES = Object.freeze({
  CLAIMED: 'claimed',
  DISPATCH_ATTEMPTED: 'dispatch_attempted',
  PROVIDER_ACKNOWLEDGED: 'provider_acknowledged',
  VERIFIED: 'verified',
  FAILED_DEFINITIVE: 'failed_definitive',
  OUTCOME_UNKNOWN: 'outcome_unknown',
  ABANDONED_NOT_DISPATCHED: 'abandoned_not_dispatched',
});

const CLAIM_OUTCOMES = Object.freeze({
  CLAIMED: 'claimed',
  REPLAY: 'replay',
  BLOCKED: 'blocked',
});

const BLOCK_CODES = Object.freeze({
  KEY_REUSED: 'idempotency_key_reused',
  IN_PROGRESS: 'external_action_in_progress',
  OUTCOME_UNKNOWN: 'external_action_outcome_unknown',
  SUBJECT_ALREADY_DISPATCHED: 'outreach_intent_already_dispatched',
  /** MAX-P0-004: the key belongs to a durable task; only a task-fenced caller may reclaim it. */
  TASK_LINKED: 'external_action_task_linked',
});

const REPLAYABLE = new Set([STATES.PROVIDER_ACKNOWLEDGED, STATES.VERIFIED]);
const RECLAIMABLE = new Set([STATES.FAILED_DEFINITIVE, STATES.ABANDONED_NOT_DISPATCHED]);
const UNRESOLVED = new Set([STATES.DISPATCH_ATTEMPTED, STATES.OUTCOME_UNKNOWN]);

function ledgerError(code, message, extra = {}) {
  return Object.assign(new Error(message), { code, spec: 'MAX-P0-003' }, extra);
}

function requireText(value, name) {
  const text = value == null ? '' : String(value).trim();
  if (!text) throw ledgerError('external_action_invalid', `${name} is required.`);
  return text;
}

/** Canonical, order-independent SHA-256 of the logical request. */
function requestFingerprint(value) {
  const canonical = (v) => {
    if (v == null || typeof v !== 'object') return v === undefined ? null : v;
    if (Array.isArray(v)) return v.map(canonical);
    return Object.keys(v).sort().reduce((acc, k) => {
      if (v[k] !== undefined) acc[k] = canonical(v[k]);
      return acc;
    }, {});
  };
  return crypto.createHash('sha256').update(JSON.stringify(canonical(value))).digest('hex');
}

function newOwnerToken() {
  return `${os.hostname().slice(0, 32)}:${process.pid}:${crypto.randomBytes(8).toString('hex')}`;
}

function receiptFromRow(row) {
  if (!row) return null;
  return {
    tenantId: String(row.tenant_id),
    idempotencyKey: row.idempotency_key,
    actionKind: row.action_kind,
    state: row.state,
    attempt: Number(row.attempt),
    missionId: row.mission_id || null,
    taskId: row.task_id || null,
    subjectRef: row.subject_ref || null,
    provider: row.provider || null,
    providerRef: row.provider_ref || null,
    correlationId: row.correlation_id || null,
    errorClass: row.error_class || null,
    claimedAt: row.claimed_at ? new Date(row.claimed_at).toISOString() : null,
    dispatchAttemptedAt: row.dispatch_attempted_at ? new Date(row.dispatch_attempted_at).toISOString() : null,
    acknowledgedAt: row.acknowledged_at ? new Date(row.acknowledged_at).toISOString() : null,
    verifiedAt: row.verified_at ? new Date(row.verified_at).toISOString() : null,
    resolvedAt: row.resolved_at ? new Date(row.resolved_at).toISOString() : null,
  };
}

/**
 * Classify a provider result. Unknown is the default: only explicit evidence
 * that nothing was (or could have been) accepted counts as definitive.
 */
function classifyProviderResult(result) {
  if (result && result.success === true) {
    return { state: STATES.PROVIDER_ACKNOWLEDGED, providerRef: result.providerMessageId || result.messageId || null };
  }
  if (!result || typeof result !== 'object') return { state: STATES.OUTCOME_UNKNOWN, errorClass: 'no_provider_result' };
  if (result.definitive === true) return { state: STATES.FAILED_DEFINITIVE, errorClass: String(result.providerErrorCode || 'provider_rejected') };
  if (result.providerBoundaryCrossed === false) {
    return { state: STATES.FAILED_DEFINITIVE, errorClass: String(result.providerErrorCode || 'rejected_before_provider') };
  }
  const http = /^brevo_http_(\d{3})$/.exec(String(result.providerErrorCode || ''));
  if (http) {
    const status = Number(http[1]);
    // 4xx is a provider rejection — except statuses where the request may still
    // have been (or be) processed: timeout, conflict, too-early, rate limit.
    if (status >= 400 && status < 500 && ![408, 409, 425, 429].includes(status)) {
      return { state: STATES.FAILED_DEFINITIVE, errorClass: `provider_http_${status}` };
    }
  }
  return { state: STATES.OUTCOME_UNKNOWN, errorClass: String(result.providerErrorCode || 'provider_outcome_unknown') };
}

function createExternalActionLedger(pool, options = {}) {
  if (!pool || typeof pool.query !== 'function') throw ledgerError('external_action_ledger_unavailable', 'A database pool is required.');
  const now = typeof options.now === 'function' ? options.now : () => new Date();

  async function audit(row, event, fromState, toState, detail) {
    await recordReliabilityAudit(pool, {
      tenantId: row.tenant_id,
      correlationId: row.correlation_id,
      subjectKind: 'external_action',
      subjectKey: row.idempotency_key,
      event,
      fromState,
      toState,
      detail: { actionKind: row.action_kind, missionId: row.mission_id, attempt: row.attempt, ...(detail || {}) },
    });
  }

  async function load(tenantId, idempotencyKey) {
    const r = await pool.query(
      'SELECT * FROM max_external_action_claims WHERE tenant_id = $1 AND idempotency_key = $2',
      [tenantId, idempotencyKey]
    );
    return r.rows[0] || null;
  }

  /**
   * Claim an action before any provider call.
   * @returns {Promise<{ outcome: 'claimed'|'replay'|'blocked', code?: string, ownerToken?: string, receipt: object|null }>}
   */
  async function claim(input = {}) {
    await assertReliabilitySchema(pool);
    const tenantId = requireText(input.tenantId, 'tenantId');
    const idempotencyKey = requireText(input.idempotencyKey, 'idempotencyKey');
    const actionKind = requireText(input.actionKind, 'actionKind');
    const fingerprint = requireText(input.requestFingerprint, 'requestFingerprint');
    const ownerToken = newOwnerToken();
    const correlationId = input.correlationId || null;

    const r7Block = (err) => {
      if (err && err.code === '23505' && err.constraint === 'max_external_action_claims_one_outbound_per_subject') {
        return { outcome: CLAIM_OUTCOMES.BLOCKED, code: BLOCK_CODES.SUBJECT_ALREADY_DISPATCHED, receipt: null };
      }
      throw err;
    };
    // task_id is introduced by the additive P0-004 migration. Keep the
    // P0-003-only path usable until that migration is explicitly applied.
    const taskColumn = input.taskId ? ', task_id' : '';
    const taskValue = input.taskId ? ',$6' : '';
    const offset = input.taskId ? 1 : 0;
    const inserted = await pool.query(
      `INSERT INTO max_external_action_claims (
         tenant_id, idempotency_key, action_kind, request_fingerprint, attempt, state,
         mission_id${taskColumn}, subject_ref, provider, provider_idempotency_key, correlation_id, owner_token,
         claimed_at, updated_at)
       VALUES ($1,$2,$3,$4,1,'claimed',$5${taskValue},$${6 + offset},$${7 + offset},$${8 + offset},$${9 + offset},$${10 + offset},$${11 + offset},$${11 + offset})
       ON CONFLICT (tenant_id, idempotency_key) DO NOTHING
       RETURNING *`,
      input.taskId
        ? [tenantId, idempotencyKey, actionKind, fingerprint, input.missionId || null, input.taskId, input.subjectRef || null,
          input.provider || null, input.providerIdempotencyKey || null, correlationId, ownerToken, now()]
        : [tenantId, idempotencyKey, actionKind, fingerprint, input.missionId || null, input.subjectRef || null,
          input.provider || null, input.providerIdempotencyKey || null, correlationId, ownerToken, now()]
    ).catch((err) => ({ r7: r7Block(err) }));
    // A speculative INSERT can lose on the subject index even for the
    // identical key. Read the durable winner before deciding which race won.
    // Never enter the reclaim UPDATE on the strength of this collision.
    const subjectCollision = inserted.r7;
    if (!subjectCollision && inserted.rows[0]) {
      await audit(inserted.rows[0], 'claimed', null, STATES.CLAIMED);
      return { outcome: CLAIM_OUTCOMES.CLAIMED, ownerToken, receipt: receiptFromRow(inserted.rows[0]) };
    }

    const existing = await load(tenantId, idempotencyKey);
    const missionId = input.missionId == null ? null : String(input.missionId);
    const subjectRef = input.subjectRef == null ? null : String(input.subjectRef);
    if (existing && (existing.request_fingerprint !== fingerprint || existing.action_kind !== actionKind)) {
      await audit(existing, 'claim_rejected_fingerprint_mismatch', existing.state, existing.state,
        { offeredFingerprint: shortHash(fingerprint) });
      return { outcome: CLAIM_OUTCOMES.BLOCKED, code: BLOCK_CODES.KEY_REUSED, receipt: receiptFromRow(existing) };
    }
    if (existing && (existing.mission_id !== missionId || existing.subject_ref !== subjectRef)) {
      return { outcome: CLAIM_OUTCOMES.BLOCKED, code: BLOCK_CODES.KEY_REUSED, receipt: null };
    }
    if (subjectCollision && (!existing || RECLAIMABLE.has(existing.state))) {
      // A released same-key row cannot establish who owns the subject.
      const blocker = missionId && subjectRef && await findBlockingForSubject({
        tenantId, actionKind, missionId, subjectRef, excludeKey: idempotencyKey,
      });
      return blocker ? subjectCollision
        : { outcome: CLAIM_OUTCOMES.BLOCKED, code: BLOCK_CODES.IN_PROGRESS, receipt: null };
    }
    if (!existing) {
      // Deleted between the conflict and the read — refuse rather than guess.
      return { outcome: CLAIM_OUTCOMES.BLOCKED, code: BLOCK_CODES.IN_PROGRESS, receipt: null };
    }
    if (REPLAYABLE.has(existing.state)) {
      if (subjectCollision && (!missionId || !subjectRef || !existing.provider_ref?.trim())) {
        return { outcome: CLAIM_OUTCOMES.BLOCKED, code: BLOCK_CODES.OUTCOME_UNKNOWN, receipt: null };
      }
      return { outcome: CLAIM_OUTCOMES.REPLAY, receipt: receiptFromRow(existing) };
    }
    if (UNRESOLVED.has(existing.state)) {
      await audit(existing, 'claim_rejected_outcome_unknown', existing.state, existing.state);
      return { outcome: CLAIM_OUTCOMES.BLOCKED, code: BLOCK_CODES.OUTCOME_UNKNOWN, receipt: receiptFromRow(existing) };
    }
    if (existing.state === STATES.CLAIMED) {
      return { outcome: CLAIM_OUTCOMES.BLOCKED, code: BLOCK_CODES.IN_PROGRESS, receipt: receiptFromRow(existing) };
    }
    if (RECLAIMABLE.has(existing.state) && existing.task_id && !input.taskId) {
      // MAX-P0-004: never let an untasked caller reuse a task-linked claim;
      // the send would bypass the task fence and be attributed to that task.
      await audit(existing, 'claim_rejected_task_linked', existing.state, existing.state);
      return { outcome: CLAIM_OUTCOMES.BLOCKED, code: BLOCK_CODES.TASK_LINKED, receipt: receiptFromRow(existing) };
    }
    if (RECLAIMABLE.has(existing.state)) {
      // Compare-and-set on the observed state + attempt: two concurrent re-claims
      // cannot both win.
      // MAX-P0-004: a reclaim by a durable task re-attributes the never-delivered
      // claim to that task (the migration allows this only from
      // abandoned_not_dispatched/failed_definitive back to claimed), so the
      // fenced dispatch marker can bind it to the reclaiming owner.
      const reclaimTask = input.taskId ? ', task_id = $8' : '';
      const reclaimParams = [tenantId, idempotencyKey, ownerToken, correlationId, now(), existing.state, existing.attempt];
      if (input.taskId) reclaimParams.push(input.taskId);
      const reclaimed = await pool.query(
        `UPDATE max_external_action_claims
            SET state = 'claimed', attempt = attempt + 1, owner_token = $3, correlation_id = $4,
                provider_ref = NULL, error_class = NULL, claimed_at = $5, dispatch_attempted_at = NULL,
                acknowledged_at = NULL, verified_at = NULL, resolved_at = NULL, updated_at = $5${reclaimTask}
          WHERE tenant_id = $1 AND idempotency_key = $2 AND state = $6 AND attempt = $7
        RETURNING *`,
        reclaimParams
      ).catch((err) => ({ r7: r7Block(err) }));
      if (reclaimed.r7) return reclaimed.r7;
      if (reclaimed.rows[0]) {
        await audit(reclaimed.rows[0], 'reclaimed', existing.state, STATES.CLAIMED);
        return { outcome: CLAIM_OUTCOMES.CLAIMED, ownerToken, receipt: receiptFromRow(reclaimed.rows[0]) };
      }
      return { outcome: CLAIM_OUTCOMES.BLOCKED, code: BLOCK_CODES.IN_PROGRESS, receipt: receiptFromRow(await load(tenantId, idempotencyKey)) };
    }
    return { outcome: CLAIM_OUTCOMES.BLOCKED, code: BLOCK_CODES.IN_PROGRESS, receipt: receiptFromRow(existing) };
  }

  async function transition(input, fromStates, toState, set, event) {
    await assertReliabilitySchema(pool);
    const tenantId = requireText(input.tenantId, 'tenantId');
    const idempotencyKey = requireText(input.idempotencyKey, 'idempotencyKey');
    const ownerClause = input.ownerToken ? 'AND owner_token = $4' : '';
    const params = [tenantId, idempotencyKey, fromStates];
    if (input.ownerToken) params.push(input.ownerToken);
    const base = params.length;
    const assignments = [`state = '${toState}'`, `updated_at = $${base + 1}`];
    params.push(now());
    for (const [column, value] of Object.entries(set || {})) {
      params.push(value);
      assignments.push(`${column} = $${params.length}`);
    }
    const before = await load(tenantId, idempotencyKey);
    const r = await pool.query(
      `UPDATE max_external_action_claims SET ${assignments.join(', ')}
        WHERE tenant_id = $1 AND idempotency_key = $2 AND state = ANY($3::text[]) ${ownerClause}
      RETURNING *`,
      params
    );
    if (!r.rows[0]) {
      throw ledgerError('external_action_state_conflict',
        `External action cannot move to ${toState} from ${before ? before.state : 'missing'}.`,
        { receipt: receiptFromRow(before) });
    }
    await audit(r.rows[0], event, before && before.state, toState, input.auditDetail);
    return receiptFromRow(r.rows[0]);
  }

  /**
   * Must COMMIT before the provider is invoked.
   *
   * MAX-P0-004: with `taskFence` ({ taskId, ownershipToken, fenceEpoch }) the
   * marker commits only if, in the same transaction, the claim is linked to
   * that task and the task row (locked FOR SHARE) is still owned by that
   * token/epoch with an unexpired lease and deadline. Task cancellation,
   * recovery and verification lock the row FOR UPDATE, so either the marker
   * commits first and they observe the dispatch, or the marker is fenced.
   */
  async function markDispatchAttempted(input) {
    if (!input || !input.taskFence) {
      // A claim already linked to a durable task must be marked through that
      // task's live fence.  The legacy unfenced path remains available only
      // for genuinely legacy (task_id NULL) claims.
      if (input) {
        // P0-003 is independently deployable: its schema legitimately lacks
        // task_id. Probe metadata first so the new P0-004 fence cannot break
        // the established legacy ledger lane.
        const column = await pool.query("SELECT 1 FROM information_schema.columns WHERE table_name='max_external_action_claims' AND column_name='task_id'");
        if (column.rows[0]) {
          const linked = await pool.query('SELECT task_id FROM max_external_action_claims WHERE tenant_id=$1 AND idempotency_key=$2 AND owner_token=$3', [input.tenantId, input.idempotencyKey, input.ownerToken]);
          if (linked.rows[0] && linked.rows[0].task_id) throw ledgerError('durable_task_fenced', 'A task-linked external action requires its task ownership fence.');
        }
      }
      return transition(input, [STATES.CLAIMED], STATES.DISPATCH_ATTEMPTED, { dispatch_attempted_at: now() }, 'dispatch_attempted');
    }
    await assertReliabilitySchema(pool);
    const tenantId = requireText(input.tenantId, 'tenantId');
    const idempotencyKey = requireText(input.idempotencyKey, 'idempotencyKey');
    const ownerToken = requireText(input.ownerToken, 'ownerToken');
    const fence = input.taskFence;
    const taskId = requireText(fence.taskId, 'taskFence.taskId');
    const taskToken = requireText(fence.ownershipToken, 'taskFence.ownershipToken');
    const fenceEpoch = Number(fence.fenceEpoch);
    if (!Number.isSafeInteger(fenceEpoch) || fenceEpoch < 1) throw ledgerError('external_action_invalid', 'taskFence.fenceEpoch must be a positive integer.');
    if (typeof pool.connect !== 'function') throw ledgerError('external_action_ledger_unavailable', 'A fenced dispatch marker requires a connection pool.');
    const client = await pool.connect();
    let updated;
    try {
      await client.query('BEGIN');
      const owner = await client.query(
        `SELECT t.id, t.mission_id AS task_mission_id, t.specialist, t.execution_scope, c.mission_id AS claim_mission_id,
                t.objective_id AS task_objective_id, t.parent_task_id AS task_parent_id,
                (t.immutable_input ? 'delegationId') AS bound_delegation,
                EXISTS (SELECT 1 FROM max_durable_execution_tasks p WHERE p.id=t.parent_task_id AND p.tenant_id=t.tenant_id
                         AND p.mission_id IS NULL AND p.objective_id IS NOT NULL
                         AND (p.specialist='max_objective' OR p.execution_scope->>'role'='root')) AS parent_objective_root
           FROM max_durable_execution_tasks t
           JOIN max_external_action_claims c ON c.task_id=t.id AND c.tenant_id=t.tenant_id
          WHERE t.id = $1 AND t.tenant_id = $2 AND t.ownership_token = $3 AND t.fence_epoch = $4
            AND c.tenant_id=$2 AND c.idempotency_key=$5 AND c.owner_token=$6 AND c.state='claimed'
            AND t.state IN ('claimed','running') AND t.lease_expires_at > clock_timestamp()
            AND (t.deadline_at IS NULL OR t.deadline_at > clock_timestamp())
          FOR SHARE`,
        [taskId, tenantId, taskToken, fenceEpoch, idempotencyKey, ownerToken]
      );
      if (!owner.rows[0]) {
        throw ledgerError('durable_task_fenced', 'Task ownership is stale, expired, cancelled or past its deadline; nothing was dispatched.');
      }
      // MAX-P0-005: any objective-scoped task (root, Scout step, or the internal
      // verifier) is mission-less and Package B approves no external action
      // class, so none of them can ever pass the dispatch fence. The database
      // trigger max_p005_objective_dispatch_guard is the twin of this check.
      // Package A predicate (kept byte-identical; pinned by objectivePlan.test.js):
      const rootTask = owner.rows[0].specialist === 'max_objective' || owner.rows[0].execution_scope?.role === 'root';
      // Package B2 widening: step/verifier children are objective-scoped, not root-shaped.
      // PR-B2-R1: classification comes from authoritative parentage and persisted binding, never only
      // from a self-declared scope label (the database trigger uses the same predicate).
      const objectiveScoped = owner.rows[0].specialist === 'max_objective_verifier'
        || owner.rows[0].execution_scope?.kind === 'objective_orchestration'
        || ['step', 'verifier'].includes(owner.rows[0].execution_scope?.role)
        || (owner.rows[0].task_objective_id != null && !owner.rows[0].task_mission_id)
        || (owner.rows[0].task_parent_id != null && !owner.rows[0].task_mission_id && owner.rows[0].bound_delegation === true)
        || (owner.rows[0].parent_objective_root === true && !owner.rows[0].task_mission_id);
      if (rootTask || objectiveScoped || (owner.rows[0].claim_mission_id
          && !owner.rows[0].task_mission_id)
        || (owner.rows[0].claim_mission_id
          && String(owner.rows[0].task_mission_id) !== String(owner.rows[0].claim_mission_id))) {
        throw ledgerError('durable_task_fenced', 'A null-mission or mismatched task fence cannot authorize a mission external action.');
      }
      const r = await client.query(
        `UPDATE max_external_action_claims SET state = 'dispatch_attempted', dispatch_attempted_at = $5, updated_at = $5
          WHERE tenant_id = $1 AND idempotency_key = $2 AND owner_token = $3 AND task_id = $4 AND state = 'claimed'
        RETURNING *`,
        [tenantId, idempotencyKey, ownerToken, taskId, now()]
      );
      if (!r.rows[0]) {
        throw ledgerError('external_action_state_conflict', 'External action is not a claimed action of this task.');
      }
      await client.query('COMMIT');
      updated = r.rows[0];
    } catch (err) {
      await client.query('ROLLBACK').catch(() => {});
      throw err;
    } finally {
      client.release();
    }
    await audit(updated, 'dispatch_attempted', STATES.CLAIMED, STATES.DISPATCH_ATTEMPTED, { taskId, fenceEpoch });
    return receiptFromRow(updated);
  }

  /** Record a provider result classified by classifyProviderResult(). */
  function recordProviderResult(input, providerResult) {
    const c = classifyProviderResult(providerResult);
    const set = { error_class: c.errorClass || null };
    if (c.state === STATES.PROVIDER_ACKNOWLEDGED) {
      set.provider_ref = c.providerRef || null;
      set.acknowledged_at = now();
    } else if (c.state === STATES.FAILED_DEFINITIVE) {
      set.resolved_at = now();
    }
    return transition(input, [STATES.DISPATCH_ATTEMPTED], c.state, set, `provider_${c.state}`);
  }

  /** The provider call threw: the request may or may not have been accepted. */
  function markOutcomeUnknown(input, errorClass = 'provider_exception') {
    return transition(input, [STATES.DISPATCH_ATTEMPTED], STATES.OUTCOME_UNKNOWN,
      { error_class: String(errorClass).slice(0, 120) }, 'outcome_unknown');
  }

  /** Release a claim that never reached the provider (pre-dispatch guard refused). */
  function releaseUndispatched(input, reason = 'not_dispatched') {
    return transition(input, [STATES.CLAIMED], STATES.ABANDONED_NOT_DISPATCHED,
      { error_class: String(reason).slice(0, 120), resolved_at: now() }, 'released_not_dispatched');
  }

  /**
   * Resolve an uncertain or acknowledged action from independent evidence.
   * evidence.source is required (e.g. 'brevo_webhook_delivered',
   * 'brevo_message_lookup', 'operator_attestation'); providerRef when known.
   */
  async function reconcile(input = {}) {
    const evidence = input.evidence || {};
    const source = requireText(evidence.source, 'evidence.source');
    const resolution = input.resolution;
    const allowed = {
      [STATES.VERIFIED]: [STATES.DISPATCH_ATTEMPTED, STATES.OUTCOME_UNKNOWN, STATES.PROVIDER_ACKNOWLEDGED],
      [STATES.PROVIDER_ACKNOWLEDGED]: [STATES.DISPATCH_ATTEMPTED, STATES.OUTCOME_UNKNOWN],
      [STATES.FAILED_DEFINITIVE]: [STATES.DISPATCH_ATTEMPTED, STATES.OUTCOME_UNKNOWN],
    }[resolution];
    if (!allowed) throw ledgerError('external_action_invalid', 'resolution must be verified, provider_acknowledged or failed_definitive.');
    const set = { resolved_at: now() };
    if (resolution === STATES.VERIFIED) set.verified_at = now();
    if (resolution === STATES.PROVIDER_ACKNOWLEDGED) set.acknowledged_at = now();
    if (evidence.providerRef) set.provider_ref = String(evidence.providerRef);
    return transition({ ...input, ownerToken: null, auditDetail: { evidence: redact({ source, ...evidence }), actor: input.actor || null } },
      allowed, resolution, set, `reconciled_${resolution}`);
  }

  async function get(tenantId, idempotencyKey) {
    await assertReliabilitySchema(pool);
    return receiptFromRow(await load(requireText(tenantId, 'tenantId'), requireText(idempotencyKey, 'idempotencyKey')));
  }

  /**
   * R7 — claims for the SAME logical outreach target under a DIFFERENT key that
   * may have reached (or are reaching) the recipient. Changing message content
   * creates a new key; it must not create a second send while any of these exist.
   * failed_definitive and abandoned_not_dispatched never delivered and do not block.
   */
  async function findBlockingForSubject(input = {}) {
    await assertReliabilitySchema(pool);
    const r = await pool.query(
      `SELECT * FROM max_external_action_claims
        WHERE tenant_id = $1 AND action_kind = $2 AND mission_id = $3 AND subject_ref = $4
          AND idempotency_key <> $5
          AND state IN ('claimed','dispatch_attempted','provider_acknowledged','verified','outcome_unknown')
        ORDER BY updated_at DESC LIMIT 1`,
      [requireText(input.tenantId, 'tenantId'), requireText(input.actionKind, 'actionKind'),
        requireText(input.missionId, 'missionId'), requireText(input.subjectRef, 'subjectRef'),
        requireText(input.excludeKey, 'excludeKey')]
    );
    return receiptFromRow(r.rows[0]);
  }

  async function listUnresolved(tenantId, { limit = 100 } = {}) {
    await assertReliabilitySchema(pool);
    const r = await pool.query(
      `SELECT * FROM max_external_action_claims
        WHERE tenant_id = $1 AND state IN ('dispatch_attempted','outcome_unknown','claimed')
        ORDER BY updated_at ASC LIMIT $2`,
      [requireText(tenantId, 'tenantId'), Math.min(Math.max(1, Number(limit) || 100), 1000)]
    );
    return r.rows.map(receiptFromRow);
  }

  return {
    claim,
    markDispatchAttempted,
    recordProviderResult,
    markOutcomeUnknown,
    releaseUndispatched,
    reconcile,
    get,
    findBlockingForSubject,
    listUnresolved,
  };
}

module.exports = {
  STATES,
  CLAIM_OUTCOMES,
  BLOCK_CODES,
  createExternalActionLedger,
  classifyProviderResult,
  requestFingerprint,
  receiptFromRow,
};
