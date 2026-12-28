'use strict';

/**
 * SPEC-118 — persist acquisition missions, events, contributions, learning.
 * ADR-075 — core mission tables are writable only inside persistStageCommit().
 */

const {
  acquireMissionDurableLock,
  releaseMissionDurableLock,
  isGlobalLockHeld,
} = require('../packages/acquisition-mission/TransactionalPersistence');
const {
  buildCanonicalMissionProjection,
  snapshotFromEngine,
  diffCanonicalMissionProjections,
} = require('../packages/acquisition-mission/CanonicalMissionProjection');
const { persistOutboundExecution, ensureOutboundExecutionSchema } = require('./acquisitionMissionOutboundPersistence');
const { currentTaskFence, assertTaskFenceOnClient, fencedError } = require('./maxReliability/taskExecutionContext');
const {
  ownershipEnforced, ownershipError, isWriteExempt, currentOwnershipExemption, auditExemptWrite, EXEMPT_GUARDED_FIELDS,
} = require('./maxReliability/executionOwnershipPolicy');
const {
  ensureAcquisitionKnowledgeSchema,
  persistLearningCandidatesForStageCommit,
} = require('./acquisitionKnowledgePersistence');

function defaultPool() {
  return require('../db');
}

/** Depth counter — only persistStageCommit may write core mission tables (ADR-075). */
let stageCommitDepth = 0;

function assertExclusiveMissionWriter(fnName) {
  if (stageCommitDepth <= 0) {
    const err = new Error(
      `${fnName} is not allowed outside persistStageCommit (ADR-075).`
    );
    err.code = 'tme_persistence_exclusivity';
    err.spec = 'ADR-075';
    throw err;
  }
}

/**
 * MAX-P0-003 — durable mission fingerprint used for optimistic concurrency.
 * `version` is bumped by every TME stage; `updatedAt` changes on every
 * mutation, so the pair identifies the exact durable revision a writer read.
 */
function missionFingerprint(mission) {
  if (!mission) return null;
  // JSON round-trip first: the durable payload is JSON, so a Date updatedAt is
  // compared as its ISO string, exactly as PostgreSQL stores it.
  return fingerprintFromPayload(JSON.parse(JSON.stringify({ version: mission.version, updatedAt: mission.updatedAt })));
}

/**
 * Mirror of MISSION_FINGERPRINT_SQL over a stored JSON payload. Both sides of
 * the compare-and-set MUST use the payload (never the updated_at column, which
 * missionFromRow prefers and which is a timestamptz, not the written string).
 */
function fingerprintFromPayload(payload) {
  const p = payload && typeof payload === 'object' ? payload : {};
  const rawVersion = p.version == null ? null : (typeof p.version === 'string' ? p.version : JSON.stringify(p.version));
  const version = rawVersion != null && /^-?[0-9]+$/.test(rawVersion) ? String(BigInt(rawVersion)) : '0';
  const updatedAt = p.updatedAt == null ? '' : (typeof p.updatedAt === 'string' ? p.updatedAt : JSON.stringify(p.updatedAt));
  return `${version}|${updatedAt}`;
}

function MISSION_VERSION_SQL(col) {
  return `(CASE WHEN (${col}->>'version') ~ '^-?[0-9]+$' THEN (${col}->>'version')::bigint ELSE 0 END)`;
}

function MISSION_FINGERPRINT_SQL(col) {
  return `(${MISSION_VERSION_SQL(col)}::text || '|' || COALESCE(${col}->>'updatedAt', ''))`;
}

async function ensureAcquisitionMissionSchema(pool = defaultPool()) {
  if (require('../utils/runtimeSchema').managedSchema()) return;
  if (process.env.PF_PREPARED_RUNTIME_SCHEMA === '1') {
    const ready = require('../utils/preparedRuntimeSchema');
    for (const table of [
      'acquisition_missions', 'acquisition_mission_events',
      'acquisition_mission_contributions', 'acquisition_mission_observations',
      'acquisition_mission_outcomes', 'acquisition_mission_learning',
    ]) await ready.requireColumns(pool, table, ['id', 'tenant_id']);
    await ready.requireColumns(pool, 'acquisition_mission_observations', ['payload']);
    await ensureOutcomeLearningSchema(pool);
    await ensureObserveReactionSchema(pool);
    return;
  }
  await pool.query(`
    CREATE TABLE IF NOT EXISTS acquisition_missions (
      id TEXT PRIMARY KEY,
      tenant_id TEXT NOT NULL,
      client_id INTEGER,
      stage TEXT NOT NULL,
      status TEXT NOT NULL,
      objective TEXT NOT NULL,
      target_segment TEXT,
      campaign TEXT,
      title TEXT,
      priority TEXT NOT NULL DEFAULT 'normal',
      confidence DOUBLE PRECISION,
      owner TEXT,
      created_by TEXT,
      orchestration_mission_id TEXT,
      payload JSONB NOT NULL DEFAULT '{}'::jsonb,
      created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
      updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )
  `);
  await pool.query(`
    CREATE TABLE IF NOT EXISTS acquisition_mission_events (
      id TEXT PRIMARY KEY,
      mission_id TEXT NOT NULL REFERENCES acquisition_missions(id) ON DELETE CASCADE,
      tenant_id TEXT NOT NULL,
      kind TEXT NOT NULL,
      specialist TEXT,
      label TEXT,
      payload JSONB NOT NULL DEFAULT '{}'::jsonb,
      at TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )
  `);
  await pool.query(`
    CREATE TABLE IF NOT EXISTS acquisition_mission_contributions (
      id TEXT PRIMARY KEY,
      mission_id TEXT NOT NULL REFERENCES acquisition_missions(id) ON DELETE CASCADE,
      tenant_id TEXT NOT NULL,
      specialist TEXT NOT NULL,
      kind TEXT NOT NULL,
      payload JSONB NOT NULL DEFAULT '{}'::jsonb,
      at TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )
  `);
  await pool.query(`
    CREATE TABLE IF NOT EXISTS acquisition_mission_observations (
      id TEXT PRIMARY KEY,
      mission_id TEXT NOT NULL REFERENCES acquisition_missions(id) ON DELETE CASCADE,
      tenant_id TEXT NOT NULL,
      specialist TEXT NOT NULL,
      observation TEXT NOT NULL,
      at TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )
  `);
  await pool.query(`
    ALTER TABLE acquisition_mission_observations
      ADD COLUMN IF NOT EXISTS payload JSONB NOT NULL DEFAULT '{}'::jsonb
  `);
  await pool.query(`
    CREATE TABLE IF NOT EXISTS acquisition_mission_outcomes (
      id TEXT PRIMARY KEY,
      mission_id TEXT NOT NULL REFERENCES acquisition_missions(id) ON DELETE CASCADE,
      tenant_id TEXT NOT NULL,
      client_id INTEGER,
      outcome_type TEXT NOT NULL,
      segment TEXT,
      prospect_id INTEGER,
      payload JSONB NOT NULL DEFAULT '{}'::jsonb,
      at TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )
  `);
  await pool.query(`
    CREATE TABLE IF NOT EXISTS acquisition_mission_learning (
      id TEXT PRIMARY KEY,
      tenant_id TEXT NOT NULL,
      mission_id TEXT,
      segment TEXT NOT NULL,
      sends INTEGER,
      replies INTEGER,
      reply_rate DOUBLE PRECISION,
      statement TEXT,
      auto_applied BOOLEAN NOT NULL DEFAULT FALSE,
      payload JSONB NOT NULL DEFAULT '{}'::jsonb,
      created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )
  `);
  await ensureOutcomeLearningSchema(pool);
  await ensureObserveReactionSchema(pool);
}

async function ensureObserveReactionSchema(pool = defaultPool()) {
  if (require('../utils/runtimeSchema').managedSchema()) return;
  if (process.env.PF_PREPARED_RUNTIME_SCHEMA === '1') {
    const ready = require('../utils/preparedRuntimeSchema');
    await ready.requireColumns(pool, 'acquisition_mission_observe_reactions', [
      'id', 'mission_id', 'tenant_id', 'observation_id', 'evaluation_kind',
      'evaluation_sequence', 'reevaluation_trigger_kind', 'reevaluation_trigger_id',
      'supersedes_reaction_id', 'payload',
    ]);
    await ready.requireColumns(pool, 'acquisition_mission_candidate_observe_state',
      ['mission_id', 'prospect_id', 'tenant_id', 'disposition', 'payload']);
    for (const index of ['acquisition_mission_observe_reactions_initial_uidx',
      'acquisition_mission_observe_reactions_reeval_uidx',
      'acquisition_mission_observe_reactions_mission_idx']) {
      await ready.requireNamedIndex(pool, index);
    }
    return;
  }
  await pool.query(`
    CREATE TABLE IF NOT EXISTS acquisition_mission_observe_reactions (
      id TEXT PRIMARY KEY,
      observation_id TEXT NOT NULL,
      mission_id TEXT NOT NULL REFERENCES acquisition_missions(id) ON DELETE CASCADE,
      tenant_id TEXT NOT NULL,
      prospect_id TEXT,
      evidence_type TEXT NOT NULL,
      evidence_strength TEXT NOT NULL,
      interpretation_type TEXT,
      prior_disposition TEXT,
      updated_disposition TEXT NOT NULL,
      mission_evidence_tier TEXT,
      recommended_next_action TEXT NOT NULL,
      recommended_timing JSONB NOT NULL DEFAULT '{}'::jsonb,
      rationale TEXT NOT NULL DEFAULT '',
      human_approval_required BOOLEAN NOT NULL DEFAULT FALSE,
      external_action_permitted BOOLEAN NOT NULL DEFAULT FALSE,
      cadence_source TEXT NOT NULL DEFAULT 'unresolved',
      evaluation_kind TEXT NOT NULL DEFAULT 'initial',
      evaluation_sequence INTEGER NOT NULL DEFAULT 0,
      reevaluation_trigger_kind TEXT,
      reevaluation_trigger_id TEXT,
      supersedes_reaction_id TEXT,
      payload JSONB NOT NULL DEFAULT '{}'::jsonb,
      at TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )
  `);
  await pool.query(`
    ALTER TABLE acquisition_mission_observe_reactions
      ADD COLUMN IF NOT EXISTS evaluation_kind TEXT NOT NULL DEFAULT 'initial'
  `);
  await pool.query(`
    ALTER TABLE acquisition_mission_observe_reactions
      ADD COLUMN IF NOT EXISTS evaluation_sequence INTEGER NOT NULL DEFAULT 0
  `);
  await pool.query(`
    ALTER TABLE acquisition_mission_observe_reactions
      ADD COLUMN IF NOT EXISTS reevaluation_trigger_kind TEXT
  `);
  await pool.query(`
    ALTER TABLE acquisition_mission_observe_reactions
      ADD COLUMN IF NOT EXISTS reevaluation_trigger_id TEXT
  `);
  await pool.query(`
    ALTER TABLE acquisition_mission_observe_reactions
      ADD COLUMN IF NOT EXISTS supersedes_reaction_id TEXT
  `);
  await pool.query(`
    ALTER TABLE acquisition_mission_observe_reactions
      DROP CONSTRAINT IF EXISTS acquisition_mission_observe_reactions_observation_id_key
  `);
  await pool.query(`
    CREATE UNIQUE INDEX IF NOT EXISTS acquisition_mission_observe_reactions_initial_uidx
      ON acquisition_mission_observe_reactions (observation_id)
      WHERE evaluation_kind = 'initial'
  `);
  await pool.query(`
    CREATE UNIQUE INDEX IF NOT EXISTS acquisition_mission_observe_reactions_reeval_uidx
      ON acquisition_mission_observe_reactions (observation_id, reevaluation_trigger_id)
      WHERE reevaluation_trigger_id IS NOT NULL
  `);
  await pool.query(`
    CREATE INDEX IF NOT EXISTS acquisition_mission_observe_reactions_mission_idx
      ON acquisition_mission_observe_reactions (mission_id, at ASC)
  `);
  await pool.query(`
    CREATE TABLE IF NOT EXISTS acquisition_mission_candidate_observe_state (
      mission_id TEXT NOT NULL REFERENCES acquisition_missions(id) ON DELETE CASCADE,
      prospect_id TEXT NOT NULL,
      tenant_id TEXT NOT NULL,
      disposition TEXT NOT NULL,
      evidence_strength TEXT,
      last_observation_id TEXT,
      last_evidence_type TEXT,
      last_reaction_id TEXT,
      recommended_next_action TEXT,
      recommended_timing JSONB NOT NULL DEFAULT '{}'::jsonb,
      sequence_step_sent INTEGER,
      payload JSONB NOT NULL DEFAULT '{}'::jsonb,
      updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
      PRIMARY KEY (mission_id, prospect_id)
    )
  `);
}

async function ensureOutcomeLearningSchema(pool = defaultPool()) {
  if (require('../utils/runtimeSchema').managedSchema()) return;
  if (process.env.PF_PREPARED_RUNTIME_SCHEMA === '1') {
    const { requireColumns } = require('../utils/preparedRuntimeSchema');
    for (const table of ['acquisition_mission_predictions',
      'acquisition_mission_outcome_evaluations', 'acquisition_mission_outcome_learnings']) {
      await requireColumns(pool, table, ['id', 'tenant_id', 'mission_id', 'payload']);
    }
    return;
  }
  await pool.query(`
    CREATE TABLE IF NOT EXISTS acquisition_mission_predictions (
      id TEXT PRIMARY KEY,
      tenant_id TEXT NOT NULL,
      mission_id TEXT NOT NULL REFERENCES acquisition_missions(id) ON DELETE CASCADE,
      opportunity_id TEXT,
      status TEXT NOT NULL DEFAULT 'pending',
      payload JSONB NOT NULL DEFAULT '{}'::jsonb,
      captured_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
      resolved_at TIMESTAMPTZ
    )
  `);
  await pool.query(`
    CREATE TABLE IF NOT EXISTS acquisition_mission_outcome_evaluations (
      id TEXT PRIMARY KEY,
      tenant_id TEXT NOT NULL,
      mission_id TEXT NOT NULL REFERENCES acquisition_missions(id) ON DELETE CASCADE,
      prediction_id TEXT NOT NULL,
      accuracy TEXT NOT NULL,
      payload JSONB NOT NULL DEFAULT '{}'::jsonb,
      evaluated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )
  `);
  await pool.query(`
    CREATE TABLE IF NOT EXISTS acquisition_mission_outcome_learnings (
      id TEXT PRIMARY KEY,
      tenant_id TEXT NOT NULL,
      mission_id TEXT,
      evaluation_id TEXT,
      kind TEXT NOT NULL,
      subject TEXT,
      direction TEXT,
      statement TEXT,
      auto_applied BOOLEAN NOT NULL DEFAULT FALSE,
      payload JSONB NOT NULL DEFAULT '{}'::jsonb,
      created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )
  `);
}

function columnOrPayload(rowValue, payloadValue) {
  return rowValue === undefined ? payloadValue : rowValue;
}

function missionFromRow(row) {
  const payload = row.payload && typeof row.payload === 'object' ? row.payload : {};
  return {
    ...payload,
    id: row.id,
    tenantId: columnOrPayload(row.tenant_id, payload.tenantId),
    clientId: columnOrPayload(row.client_id, payload.clientId),
    stage: columnOrPayload(row.stage, payload.stage),
    status: columnOrPayload(row.status, payload.status),
    objective: columnOrPayload(row.objective, payload.objective),
    targetSegment: columnOrPayload(row.target_segment, payload.targetSegment),
    campaign: columnOrPayload(row.campaign, payload.campaign),
    title: columnOrPayload(row.title, payload.title),
    priority: columnOrPayload(row.priority, payload.priority),
    confidence: columnOrPayload(row.confidence, payload.confidence),
    owner: columnOrPayload(row.owner, payload.owner),
    createdBy: columnOrPayload(row.created_by, payload.createdBy),
    orchestrationMissionId: columnOrPayload(row.orchestration_mission_id, payload.orchestrationMissionId),
    createdAt: columnOrPayload(row.created_at, payload.createdAt),
    updatedAt: columnOrPayload(row.updated_at, payload.updatedAt),
  };
}

async function persistMission(mission, pool = defaultPool(), opts = {}) {
  if (!mission?.id) return null;
  if (opts.internalStageCommit !== true) assertExclusiveMissionWriter('persistMission');
  if (opts.skipEnsure !== true) await ensureAcquisitionMissionSchema(pool);
  const result = await pool.query(
    `INSERT INTO acquisition_missions (
       id, tenant_id, client_id, stage, status, objective, target_segment, campaign,
       title, priority, confidence, owner, created_by, orchestration_mission_id, payload, created_at, updated_at
     ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17)
     ON CONFLICT (id) DO UPDATE SET
       stage = EXCLUDED.stage,
       status = EXCLUDED.status,
       objective = EXCLUDED.objective,
       target_segment = EXCLUDED.target_segment,
       campaign = EXCLUDED.campaign,
       title = EXCLUDED.title,
       priority = EXCLUDED.priority,
       confidence = EXCLUDED.confidence,
       owner = EXCLUDED.owner,
       payload = EXCLUDED.payload,
       updated_at = EXCLUDED.updated_at
     WHERE acquisition_missions.tenant_id = EXCLUDED.tenant_id
       AND ${MISSION_VERSION_SQL('acquisition_missions.payload')} <= ${MISSION_VERSION_SQL('EXCLUDED.payload')}
       AND ($18::text IS NULL OR ${MISSION_FINGERPRINT_SQL('acquisition_missions.payload')} = $18::text)`,
    [
      mission.id,
      String(mission.tenantId),
      mission.clientId || null,
      mission.stage,
      mission.status,
      mission.objective,
      mission.targetSegment || null,
      mission.campaign || null,
      mission.title || null,
      mission.priority,
      mission.confidence,
      mission.owner || null,
      mission.createdBy || null,
      mission.orchestrationMissionId || null,
      mission,
      mission.createdAt || new Date().toISOString(),
      mission.updatedAt || new Date().toISOString(),
      opts.expectedFingerprint != null ? String(opts.expectedFingerprint) : null,
    ]
  );
  // MAX-P0-003 — the conditional upsert affected no row: the durable mission
  // belongs to another tenant, is newer than this writer's copy, or changed
  // since this writer read it. Never overwrite it (lost update).
  if (result && result.rowCount === 0) {
    throw await missionWriteConflict(mission, pool, opts.expectedFingerprint);
  }
  return mission;
}

async function missionWriteConflict(mission, pool, expectedFingerprint) {
  let current = null;
  try {
    current = (await pool.query(
      `SELECT tenant_id, ${MISSION_FINGERPRINT_SQL('payload')} AS fingerprint FROM acquisition_missions WHERE id = $1`,
      [mission.id]
    )).rows[0] || null;
  } catch (_) { /* diagnosis is best-effort; the write was refused either way */ }
  const tenantMismatch = current && String(current.tenant_id) !== String(mission.tenantId);
  const err = new Error(tenantMismatch
    ? 'Mission does not belong to the active tenant.'
    : `Mission ${mission.id} changed since it was read; refusing to overwrite a newer durable version.`);
  err.code = tenantMismatch ? 'mission_tenant_mismatch' : 'mission_version_conflict';
  err.spec = 'MAX-P0-003';
  err.missionId = mission.id;
  err.recoverable = !tenantMismatch;
  if (!tenantMismatch) {
    err.details = {
      expectedFingerprint: expectedFingerprint != null ? String(expectedFingerprint) : null,
      writerFingerprint: missionFingerprint(mission),
      durableFingerprint: current ? current.fingerprint : null,
      recovery: 'rehydrate_and_retry_decision',
    };
  }
  return err;
}

async function persistEvent(event, tenantId, pool = defaultPool(), opts = {}) {
  if (!event?.id) return null;
  if (opts.internalStageCommit !== true) assertExclusiveMissionWriter('persistEvent');
  if (opts.skipEnsure !== true) await ensureAcquisitionMissionSchema(pool);
  await pool.query(
    `INSERT INTO acquisition_mission_events (id, mission_id, tenant_id, kind, specialist, label, payload, at)
     VALUES ($1,$2,$3,$4,$5,$6,$7,$8)
     ON CONFLICT (id) DO NOTHING`,
    [event.id, event.missionId, String(tenantId), event.kind, event.specialist, event.label, event, event.at]
  );
  return event;
}

async function persistContribution(row, tenantId, pool = defaultPool(), opts = {}) {
  if (!row?.id) return null;
  if (opts.internalStageCommit !== true) assertExclusiveMissionWriter('persistContribution');
  if (opts.skipEnsure !== true) await ensureAcquisitionMissionSchema(pool);
  await pool.query(
    `INSERT INTO acquisition_mission_contributions (id, mission_id, tenant_id, specialist, kind, payload, at)
     VALUES ($1,$2,$3,$4,$5,$6,$7)
     ON CONFLICT (id) DO UPDATE SET
       specialist = EXCLUDED.specialist,
       kind = EXCLUDED.kind,
       payload = EXCLUDED.payload,
       at = EXCLUDED.at`,
    [row.id, row.missionId, String(tenantId), row.specialist, row.kind, row, row.at]
  );
  return row;
}

async function persistObservation(row, tenantId, pool = defaultPool(), opts = {}) {
  if (!row?.id) return null;
  if (opts.internalStageCommit !== true && opts.providerWebhookSideEffect !== true) {
    assertExclusiveMissionWriter('persistObservation');
  }
  if (opts.skipEnsure !== true) await ensureAcquisitionMissionSchema(pool);
  await pool.query(
    `INSERT INTO acquisition_mission_observations (id, mission_id, tenant_id, specialist, observation, payload, at)
     VALUES ($1,$2,$3,$4,$5,$6,$7)
     ON CONFLICT (id) DO NOTHING`,
    [row.id, row.missionId, String(tenantId), row.specialist, row.observation, row, row.at]
  );
  return row;
}

/**
 * Durable provider webhook observation — idempotent on observation id (obs_<provider_event_row_id>).
 * Does not require mission hydration or stage-commit locks (ADR-099 continuity for Brevo evidence).
 */
async function persistProviderCommunicationObservation(providerEvent = {}, pool = defaultPool(), opts = {}) {
  const {
    createCommunicationObservation,
    isCommunicationEvidenceEventType,
    buildCommunicationObservationId,
  } = require('../packages/acquisition-mission/CommunicationObservation');

  if (!providerEvent?.missionId) {
    return { skipped: true, reason: 'missing_mission' };
  }
  const tenantId = providerEvent.tenantId != null && providerEvent.tenantId !== ''
    ? String(providerEvent.tenantId)
    : null;
  if (!tenantId) {
    return { skipped: true, reason: 'missing_tenant' };
  }
  if (!isCommunicationEvidenceEventType(providerEvent.eventType)) {
    return { skipped: true, reason: 'unsupported_event_type', eventType: providerEvent.eventType };
  }

  const observation = createCommunicationObservation(providerEvent);
  if (!observation) {
    return { skipped: true, reason: 'observation_not_created' };
  }

  const observationId = buildCommunicationObservationId(providerEvent);
  if (opts.skipEnsure !== true) await ensureAcquisitionMissionSchema(pool);

  const existing = await pool.query(
    'SELECT id FROM acquisition_mission_observations WHERE id = $1 LIMIT 1',
    [observationId]
  );
  const duplicate = existing.rows.length > 0;
  if (!duplicate) {
    await persistObservation(observation, tenantId, pool, {
      skipEnsure: true,
      providerWebhookSideEffect: true,
    });
  }

  return {
    observation,
    observationId,
    inserted: !duplicate,
    duplicate,
    persisted: true,
  };
}

function observeReactionFromRow(row) {
  const payload = row.payload && typeof row.payload === 'object' ? row.payload : {};
  return {
    ...payload,
    id: row.id,
    observationId: row.observation_id,
    missionId: row.mission_id,
    tenantId: row.tenant_id,
    prospectId: row.prospect_id,
    evidenceType: row.evidence_type,
    evidenceStrength: row.evidence_strength,
    interpretationType: row.interpretation_type,
    priorDisposition: row.prior_disposition,
    updatedDisposition: row.updated_disposition,
    missionEvidenceTier: row.mission_evidence_tier,
    recommendedNextAction: row.recommended_next_action,
    recommendedTiming: row.recommended_timing || {},
    rationale: row.rationale,
    humanApprovalRequired: row.human_approval_required === true,
    externalActionPermitted: row.external_action_permitted === true,
    cadenceSource: row.cadence_source,
    evaluationKind: row.evaluation_kind || payload.evaluationKind || 'initial',
    evaluationSequence: row.evaluation_sequence != null
      ? Number(row.evaluation_sequence)
      : (payload.evaluationSequence != null ? Number(payload.evaluationSequence) : 0),
    reevaluationTriggerKind: row.reevaluation_trigger_kind || payload.reevaluationTriggerKind || null,
    reevaluationTriggerId: row.reevaluation_trigger_id || payload.reevaluationTriggerId || null,
    supersedesReactionId: row.supersedes_reaction_id || payload.supersedesReactionId || null,
    at: row.at,
  };
}

async function findInitialObserveReaction(observationId, pool = defaultPool()) {
  if (!observationId) return null;
  const result = await pool.query(
    `SELECT * FROM acquisition_mission_observe_reactions
     WHERE observation_id = $1 AND evaluation_kind = 'initial'
     LIMIT 1`,
    [String(observationId)]
  );
  return result.rows[0] ? observeReactionFromRow(result.rows[0]) : null;
}

async function findObserveReactionReevaluation(observationId, reevaluationTriggerId, pool = defaultPool()) {
  if (!observationId || !reevaluationTriggerId) return null;
  const result = await pool.query(
    `SELECT * FROM acquisition_mission_observe_reactions
     WHERE observation_id = $1 AND reevaluation_trigger_id = $2
     LIMIT 1`,
    [String(observationId), String(reevaluationTriggerId)]
  );
  return result.rows[0] ? observeReactionFromRow(result.rows[0]) : null;
}

async function loadEffectiveObserveReactions(missionId, pool = defaultPool(), opts = {}) {
  if (!missionId) return [];
  if (opts.skipEnsure !== true) await ensureObserveReactionSchema(pool);
  const result = await pool.query(
    `SELECT DISTINCT ON (observation_id) *
     FROM acquisition_mission_observe_reactions
     WHERE mission_id = $1
     ORDER BY observation_id, evaluation_sequence DESC, at DESC`,
    [String(missionId)]
  );
  return result.rows.map(observeReactionFromRow);
}

function candidateObserveStateFromRow(row) {
  const payload = row.payload && typeof row.payload === 'object' ? row.payload : {};
  return {
    ...payload,
    missionId: row.mission_id,
    prospectId: row.prospect_id,
    tenantId: row.tenant_id,
    disposition: row.disposition,
    evidenceStrength: row.evidence_strength,
    lastObservationId: row.last_observation_id,
    lastEvidenceType: row.last_evidence_type,
    lastReactionId: row.last_reaction_id,
    recommendedNextAction: row.recommended_next_action,
    recommendedTiming: row.recommended_timing || {},
    sequenceStepSent: row.sequence_step_sent,
    updatedAt: row.updated_at,
  };
}

async function insertObserveReactionRow(row, pool = defaultPool(), opts = {}) {
  await pool.query(
    `INSERT INTO acquisition_mission_observe_reactions (
      id, observation_id, mission_id, tenant_id, prospect_id,
      evidence_type, evidence_strength, interpretation_type,
      prior_disposition, updated_disposition, mission_evidence_tier,
      recommended_next_action, recommended_timing, rationale,
      human_approval_required, external_action_permitted, cadence_source,
      evaluation_kind, evaluation_sequence, reevaluation_trigger_kind,
      reevaluation_trigger_id, supersedes_reaction_id,
      payload, at
    ) VALUES (
      $1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,$20,$21,$22,$23,$24
    )`,
    [
      row.id,
      row.observationId,
      row.missionId,
      String(row.tenantId),
      row.prospectId != null ? String(row.prospectId) : null,
      row.evidenceType,
      row.evidenceStrength,
      row.interpretationType || null,
      row.priorDisposition || null,
      row.updatedDisposition,
      row.missionEvidenceTier || row.evidenceStrength,
      row.recommendedNextAction,
      JSON.stringify(row.recommendedTiming || {}),
      row.rationale || '',
      row.humanApprovalRequired === true,
      false,
      row.cadenceSource || row.recommendedTiming?.cadenceSource || 'unresolved',
      row.evaluationKind || 'initial',
      row.evaluationSequence != null ? Number(row.evaluationSequence) : 0,
      row.reevaluationTriggerKind || null,
      row.reevaluationTriggerId || null,
      row.supersedesReactionId || null,
      JSON.stringify(row),
      row.at,
    ]
  );
  return row;
}

async function persistObserveReactionReevaluation(row, pool = defaultPool(), opts = {}) {
  if (!row?.id || !row.observationId) return null;
  if (opts.skipEnsure !== true) await ensureObserveReactionSchema(pool);

  const triggerId = opts.reevaluationTriggerId || row.reevaluationTriggerId;
  if (!triggerId) {
    throw Object.assign(new Error('reevaluationTriggerId is required for cadence re-evaluation.'), {
      code: 'reevaluation_trigger_required',
    });
  }

  const existing = await findObserveReactionReevaluation(row.observationId, triggerId, pool);
  if (existing) return existing;

  const initial = await findInitialObserveReaction(row.observationId, pool);
  const reevaluationRow = {
    ...row,
    evaluationKind: row.evaluationKind || 'cadence_reevaluation',
    evaluationSequence: row.evaluationSequence != null ? Number(row.evaluationSequence) : 1,
    reevaluationTriggerKind: row.reevaluationTriggerKind
      || opts.reevaluationTriggerKind
      || 'historical_cadence_annotation',
    reevaluationTriggerId: triggerId,
    supersedesReactionId: row.supersedesReactionId || initial?.id || null,
  };

  try {
    await insertObserveReactionRow(reevaluationRow, pool, opts);
    return reevaluationRow;
  } catch (err) {
    if (err.code === '23505') {
      const loaded = await findObserveReactionReevaluation(row.observationId, triggerId, pool);
      if (loaded) return loaded;
    }
    throw err;
  }
}

async function persistObserveReaction(row, pool = defaultPool(), opts = {}) {
  if (!row?.id || !row.observationId) return null;
  if (opts.skipEnsure !== true) await ensureObserveReactionSchema(pool);

  if (opts.reevaluate === true) {
    return persistObserveReactionReevaluation(row, pool, opts);
  }

  const existing = await findInitialObserveReaction(row.observationId, pool);
  if (existing) return existing;

  try {
    await insertObserveReactionRow({
      ...row,
      evaluationKind: row.evaluationKind || 'initial',
      evaluationSequence: row.evaluationSequence != null ? Number(row.evaluationSequence) : 0,
    }, pool, opts);
    return row;
  } catch (err) {
    if (err.code === '23505') {
      const loaded = await findInitialObserveReaction(row.observationId, pool);
      if (loaded) return loaded;
    }
    throw err;
  }
}

async function upsertCandidateObserveState(row, pool = defaultPool(), opts = {}) {
  if (!row?.missionId || row.prospectId == null) return null;
  if (opts.skipEnsure !== true) await ensureObserveReactionSchema(pool);

  await pool.query(
    `INSERT INTO acquisition_mission_candidate_observe_state (
      mission_id, prospect_id, tenant_id, disposition, evidence_strength,
      last_observation_id, last_evidence_type, last_reaction_id,
      recommended_next_action, recommended_timing, sequence_step_sent,
      payload, updated_at
    ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13)
    ON CONFLICT (mission_id, prospect_id) DO UPDATE SET
      tenant_id = EXCLUDED.tenant_id,
      disposition = EXCLUDED.disposition,
      evidence_strength = EXCLUDED.evidence_strength,
      last_observation_id = EXCLUDED.last_observation_id,
      last_evidence_type = EXCLUDED.last_evidence_type,
      last_reaction_id = EXCLUDED.last_reaction_id,
      recommended_next_action = EXCLUDED.recommended_next_action,
      recommended_timing = EXCLUDED.recommended_timing,
      sequence_step_sent = EXCLUDED.sequence_step_sent,
      payload = EXCLUDED.payload,
      updated_at = EXCLUDED.updated_at`,
    [
      row.missionId,
      String(row.prospectId),
      String(row.tenantId),
      row.disposition,
      row.evidenceStrength || null,
      row.lastObservationId || null,
      row.lastEvidenceType || null,
      row.lastReactionId || null,
      row.recommendedNextAction || null,
      JSON.stringify(row.recommendedTiming || {}),
      row.sequenceStepSent != null ? row.sequenceStepSent : null,
      JSON.stringify(row),
      row.updatedAt || new Date().toISOString(),
    ]
  );
  return row;
}

/**
 * Evaluate + persist observe reaction immediately after durable observation write.
 */
async function persistObserveReactionFromObservation(input = {}, pool = defaultPool(), opts = {}) {
  const {
    mission = {},
    observation,
    interpretation = null,
    executionRecord = null,
    store = {},
    outcomes = [],
  } = input;

  if (!observation?.id || !mission?.id) {
    return { skipped: true, reason: 'missing_observation_or_mission' };
  }

  const {
    evaluateObserveReaction,
  } = require('../packages/acquisition-mission/ObserveEvaluator');
  const {
    foldCandidateObserveState,
    createObserveReactionReevaluation,
  } = require('../packages/acquisition-mission/ObserveReaction');

  let preparedCadence = input.preparedCadence || null;
  if (!preparedCadence && pool && executionRecord?.preparedArtifactRevision) {
    try {
      const { loadPreparedOutreachCadence } = require('./preparedOutreachArtifactLoader');
      preparedCadence = await loadPreparedOutreachCadence({
        missionId: mission.id,
        preparedArtifactRevision: executionRecord.preparedArtifactRevision,
        executionApprovalContributionId: executionRecord.executionApprovalContributionId,
        executionRecordId: executionRecord.id || observation.evidence?.executionRecordId || null,
        prospectId: observation.prospectId,
      }, pool);
    } catch (_) {
      preparedCadence = null;
    }
  }

  let priorState = input.priorState || null;
  if (!priorState && observation.prospectId != null) {
    try {
      const prior = await pool.query(
        `SELECT * FROM acquisition_mission_candidate_observe_state
         WHERE mission_id = $1 AND prospect_id = $2 LIMIT 1`,
        [mission.id, String(observation.prospectId)]
      );
      priorState = prior.rows[0] ? candidateObserveStateFromRow(prior.rows[0]) : {};
    } catch (_) {
      priorState = store.getCandidateObserveState
        ? (store.getCandidateObserveState(mission.id, observation.prospectId) || {})
        : {};
    }
  }

  const evaluated = evaluateObserveReaction({
    mission,
    observation,
    interpretation,
    priorState: priorState || {},
    store,
    outcomes,
    executionRecord,
    preparedCadence,
    now: opts.now,
  });

  if (evaluated.skipped || !evaluated.reaction) {
    return evaluated;
  }

  const isReevaluate = opts.reevaluate === true && opts.reevaluationTriggerId;
  let reactionToPersist = evaluated.reaction;
  if (isReevaluate) {
    const initial = await findInitialObserveReaction(observation.id, pool);
    reactionToPersist = createObserveReactionReevaluation({
      ...evaluated.reaction,
      supersedesReactionId: initial?.id || null,
      reevaluationTriggerId: opts.reevaluationTriggerId,
      reevaluationTriggerKind: opts.reevaluationTriggerKind || 'historical_cadence_annotation',
    }) || evaluated.reaction;
  }

  const reaction = await persistObserveReaction(reactionToPersist, pool, opts);
  const reactionForFold = isReevaluate || reaction.id === reactionToPersist.id
    ? reactionToPersist
    : reaction;
  const folded = foldCandidateObserveState(priorState || {}, reactionForFold);
  const candidateState = {
    missionId: mission.id,
    tenantId: mission.tenantId,
    prospectId: observation.prospectId,
    ...folded,
    updatedAt: reactionForFold.at,
  };
  await upsertCandidateObserveState(candidateState, pool, opts);

  if (store.addObserveReaction) store.addObserveReaction(reaction);
  if (store.putCandidateObserveState) {
    store.putCandidateObserveState(candidateState);
  }

  return {
    reaction,
    candidateState,
    duplicate: reaction.id !== reactionToPersist.id,
    reevaluated: isReevaluate === true,
  };
}

async function persistOutcome(row, pool = defaultPool(), opts = {}) {
  if (!row?.id) return null;
  if (opts.internalStageCommit !== true) assertExclusiveMissionWriter('persistOutcome');
  if (opts.skipEnsure !== true) await ensureAcquisitionMissionSchema(pool);
  await pool.query(
    `INSERT INTO acquisition_mission_outcomes (id, mission_id, tenant_id, client_id, outcome_type, segment, prospect_id, payload, at)
     VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)
     ON CONFLICT (id) DO NOTHING`,
    [row.id, row.missionId, String(row.tenantId), row.clientId || null, row.type, row.segment, row.prospectId || null, row, row.at]
  );
  return row;
}

async function persistLearning(row, pool = defaultPool()) {
  if (!row?.id) return null;
  await ensureAcquisitionMissionSchema(pool);
  await pool.query(
    `INSERT INTO acquisition_mission_learning (id, tenant_id, mission_id, segment, sends, replies, reply_rate, statement, auto_applied, payload)
     VALUES ($1,$2,$3,$4,$5,$6,$7,$8,FALSE,$9)
     ON CONFLICT (id) DO NOTHING`,
    [row.id, String(row.tenantId), row.missionId || null, row.segment, row.sends, row.replies, row.replyRate, row.statement, row]
  );
  return row;
}

async function persistPrediction(row, pool = defaultPool()) {
  if (!row?.id) return null;
  await ensureAcquisitionMissionSchema(pool);
  await pool.query(
    `INSERT INTO acquisition_mission_predictions (id, tenant_id, mission_id, opportunity_id, status, payload, captured_at, resolved_at)
     VALUES ($1,$2,$3,$4,$5,$6,$7,$8)
     ON CONFLICT (id) DO UPDATE SET
       status = EXCLUDED.status,
       payload = EXCLUDED.payload,
       resolved_at = EXCLUDED.resolved_at`,
    [
      row.id,
      String(row.tenantId),
      row.missionId,
      row.opportunityId || null,
      row.status || 'pending',
      row,
      row.capturedAt || new Date().toISOString(),
      row.resolvedAt || null,
    ]
  );
  return row;
}

async function persistOutcomeEvaluation(row, pool = defaultPool()) {
  if (!row?.id) return null;
  await ensureAcquisitionMissionSchema(pool);
  await pool.query(
    `INSERT INTO acquisition_mission_outcome_evaluations (id, tenant_id, mission_id, prediction_id, accuracy, payload, evaluated_at)
     VALUES ($1,$2,$3,$4,$5,$6,$7)
     ON CONFLICT (id) DO NOTHING`,
    [
      row.id,
      String(row.tenantId),
      row.missionId,
      row.predictionId,
      row.accuracy,
      row,
      row.evaluatedAt || new Date().toISOString(),
    ]
  );
  return row;
}

async function persistOutcomeLearning(row, pool = defaultPool()) {
  if (!row?.id) return null;
  await ensureAcquisitionMissionSchema(pool);
  await pool.query(
    `INSERT INTO acquisition_mission_outcome_learnings (id, tenant_id, mission_id, evaluation_id, kind, subject, direction, statement, auto_applied, payload, created_at)
     VALUES ($1,$2,$3,$4,$5,$6,$7,$8,FALSE,$9,$10)
     ON CONFLICT (id) DO NOTHING`,
    [
      row.id,
      String(row.tenantId),
      row.missionId || null,
      row.evaluationId || null,
      row.kind,
      row.subject || null,
      row.direction || null,
      row.statement || null,
      row,
      row.at || new Date().toISOString(),
    ]
  );
  return row;
}

async function ensureExecutionAuditSchema(pool = defaultPool()) {
  if (require('../utils/runtimeSchema').managedSchema()) return;
  if (process.env.PF_PREPARED_RUNTIME_SCHEMA === '1') {
    const ready = require('../utils/preparedRuntimeSchema');
    await ready.requireColumns(pool, 'acquisition_mission_execution_audit', [
      'id', 'transaction_id', 'mission_id', 'tenant_id', 'commit_status', 'payload', 'at',
    ]);
    for (const index of ['acquisition_mission_execution_audit_txn_idx',
      'acquisition_mission_execution_audit_mission_idx']) {
      await ready.requireNamedIndex(pool, index);
    }
    return;
  }
  await pool.query(`
    CREATE TABLE IF NOT EXISTS acquisition_mission_execution_audit (
      id TEXT PRIMARY KEY,
      transaction_id TEXT NOT NULL,
      mission_id TEXT,
      tenant_id TEXT,
      mission_version INTEGER,
      specialist TEXT,
      stage TEXT,
      preconditions JSONB NOT NULL DEFAULT '{}'::jsonb,
      duration_ms INTEGER,
      commit_status TEXT NOT NULL,
      rollback_reason TEXT,
      error_class TEXT,
      exception TEXT,
      payload JSONB NOT NULL DEFAULT '{}'::jsonb,
      at TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )
  `);
  await pool.query(`
    CREATE INDEX IF NOT EXISTS acquisition_mission_execution_audit_txn_idx
      ON acquisition_mission_execution_audit (transaction_id)
  `);
  await pool.query(`
    CREATE INDEX IF NOT EXISTS acquisition_mission_execution_audit_mission_idx
      ON acquisition_mission_execution_audit (mission_id, at DESC)
  `);
}

async function persistExecutionAudit(row, pool = defaultPool(), opts = {}) {
  if (!row?.id && !row?.transactionId) return null;
  if (opts.skipEnsure !== true) await ensureExecutionAuditSchema(pool);
  const id = row.id || row.transactionId;
  await pool.query(
    `INSERT INTO acquisition_mission_execution_audit (
       id, transaction_id, mission_id, tenant_id, mission_version, specialist, stage,
       preconditions, duration_ms, commit_status, rollback_reason, error_class, exception, payload, at
     ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15)
     ON CONFLICT (id) DO NOTHING`,
    [
      id,
      row.transactionId,
      row.missionId || null,
      row.tenantId != null ? String(row.tenantId) : null,
      row.missionVersion != null ? row.missionVersion : 0,
      row.specialist || null,
      row.stage || null,
      row.preconditions || {},
      row.durationMs != null ? row.durationMs : 0,
      row.commitStatus,
      row.rollbackReason || null,
      row.errorClass || null,
      row.exception || null,
      row.payload || {},
      row.at || new Date().toISOString(),
    ]
  );
  return row;
}

/** Write every row of a stage bundle on one transactional client. */
async function writeStageBundle(bundle, mission, client, expectedFingerprint) {
  const writeOpts = { skipEnsure: true, internalStageCommit: true };
  await persistMission(mission, client, { ...writeOpts, expectedFingerprint });
  for (const event of bundle.events || []) {
    await persistEvent(event, mission.tenantId, client, writeOpts);
  }
  for (const row of bundle.contributions || []) {
    await persistContribution(row, mission.tenantId, client, writeOpts);
  }
  for (const row of bundle.observations || []) {
    await persistObservation(row, mission.tenantId, client, writeOpts);
  }
  for (const row of bundle.outcomes || []) {
    await persistOutcome(row, client, writeOpts);
  }
  for (const row of bundle.executionRecords || []) {
    await persistOutboundExecution(row, client, { skipEnsure: true });
  }
  if (bundle.audit) {
    await persistExecutionAudit(bundle.audit, client, writeOpts);
  }
  if ((bundle.outcomes || []).length || mission.stage === 'learn' || mission.stage === 'improve') {
    await persistLearningCandidatesForStageCommit(bundle, client, writeOpts);
  }
}

function wrapStageCommitError(err) {
  if (err && err.code === 'tme_persistence' && err.cause) return err;
  const wrapped = new Error((err && err.message) || 'Persistence failure.');
  const passthrough = ['tme_transaction_overlap', 'mission_version_conflict', 'mission_tenant_mismatch',
    'mission_lock_timeout', 'mission_lease_lost', 'durable_task_fenced', 'durable_task_owner_required', 'durable_task_exemption_scope'];
  wrapped.code = err && passthrough.includes(err.code) ? err.code : 'tme_persistence';
  wrapped.cause = err;
  if (err && err.details) wrapped.details = err.details;
  if (err && err.recoverable != null) wrapped.recoverable = err.recoverable;
  return wrapped;
}

/**
 * SPEC-131 — persist mission + events + contributions + commit audit in one SQL transaction.
 *
 * MAX-P0-003 — three modes:
 *   - opts.lease: write inside the caller's mission lease transaction (inside a
 *     SAVEPOINT). The caller commits the lease; nothing is durable until then.
 *   - default: take a mission lease, write, commit, release (lock and write
 *     share one transaction on one connection).
 *   - opts.skipGlobalLock: legacy, unlocked single transaction. Still guarded
 *     by the tenant + version compare-and-set in persistMission.
 * opts.expectedFingerprint pins the durable revision the writer read.
 */
/**
 * MAX-P0-004 criterion 1 — a write exemption is bound to what it may change,
 * checked against the durable row inside the lease transaction:
 *   mission_creation               only a mission that does not exist yet;
 *   operator_restriction_tightening only authorizationConstraints, tightening;
 *   inbound_observation            none of stage, pending decision, plan,
 *                                  objective, tenant or constraints (it may
 *                                  only add observations/outcomes/events).
 * Anything else — e.g. an unowned stage advance riding along — is refused.
 */
async function assertExemptWriteScope(client, mission, reason, bundle = {}) {
  const { requestFingerprint } = require('./maxReliability/externalActionLedger');
  const row = (await client.query('SELECT payload FROM acquisition_missions WHERE id = $1', [mission.id])).rows[0];
  const durable = row && row.payload;
  const scopeError = (detail) => ownershipError('durable_task_exemption_scope',
    `The ${reason} exemption does not permit this write (${detail}); nothing was written.`, { missionId: mission.id });
  if (reason === 'mission_creation') {
    if (durable) throw scopeError('the mission already exists');
    return;
  }
  if (!durable) throw scopeError('no existing mission');
  const same = (a, b) => requestFingerprint({ v: a === undefined ? null : a }) === requestFingerprint({ v: b === undefined ? null : b });
  const changed = EXEMPT_GUARDED_FIELDS.filter((f) => !same(durable[f], mission[f]));
  const allowed = reason === 'operator_restriction_tightening' ? ['authorizationConstraints'] : [];
  const forbidden = changed.filter((f) => !allowed.includes(f));
  if (forbidden.length) throw scopeError(`changes ${forbidden.join(', ')}`);
  if (reason === 'inbound_observation') {
    // An inbound event adds no specialist contribution. A contribution that is
    // new or differs from its durable row (e.g. an approval left in memory by a
    // failed owned write) must not ride along on an exempt write.
    const rows = (bundle.contributions || []).filter((r) => r && r.id);
    if (rows.length) {
      const durableRows = (await client.query(
        'SELECT id, payload FROM acquisition_mission_contributions WHERE mission_id = $1 AND id = ANY($2::text[])',
        [mission.id, rows.map((r) => String(r.id))]
      )).rows;
      const byId = new Map(durableRows.map((r) => [String(r.id), r.payload]));
      const drift = rows.filter((r) => !byId.has(String(r.id)) || !same(byId.get(String(r.id)), JSON.parse(JSON.stringify(r))));
      if (drift.length) throw scopeError(`carries ${drift.length} unpersisted contribution(s)`);
    }
  }
  if (changed.includes('authorizationConstraints')) {
    // Monotonic: every existing prohibition (and review-only) is kept, and at
    // least one is added. tightens() alone only checks the addition.
    const { tightens } = require('../packages/acquisition-mission/AuthorizationConstraints');
    const cur = durable.authorizationConstraints || {}; const nxt = mission.authorizationConstraints || {};
    const nextSet = new Set(nxt.prohibited || []);
    const keepsAll = (cur.prohibited || []).every((c) => nextSet.has(c)) && !(cur.reviewOnly === true && nxt.reviewOnly !== true);
    if (!keepsAll || !tightens(durable.authorizationConstraints, mission.authorizationConstraints)) throw scopeError('constraints do not only tighten');
  }
}

/** MAX-P0-004 P3 — the current task fence must be live and of the mission's tenant. */
async function assertMissionTaskFence(mission, client, bundle = {}) {
  const fence = currentTaskFence();
  if (!fence) {
    // Criterion 1 — with durable tasks enabled, an unowned write is allowed only
    // under a closed write exemption, and is audited in this same transaction.
    if (!ownershipEnforced()) return;
    if (!isWriteExempt()) {
      throw ownershipError('durable_task_owner_required',
        'Mission writes require durable task ownership; nothing was written.', { missionId: mission.id });
    }
    await assertExemptWriteScope(client, mission, currentOwnershipExemption(), bundle);
    await auditExemptWrite(client, { missionId: mission.id, tenantId: mission.tenantId ?? mission.clientId, reason: currentOwnershipExemption() });
    return;
  }
  // A fence of another mission does not own this mission (nested work on a
  // second mission must take its own task); an audited exemption may still apply.
  // A root/objective fence carries no mission authority.  Only the exact
  // mission-specific child task may persist this mission.
  if (String(fence.missionId || '') !== String(mission.id)) {
    if (!isWriteExempt()) {
      throw fencedError('The current task owns a different mission; nothing was written.', { missionId: mission.id });
    }
    await assertExemptWriteScope(client, mission, currentOwnershipExemption(), bundle);
    await auditExemptWrite(client, { missionId: mission.id, tenantId: mission.tenantId ?? mission.clientId, reason: currentOwnershipExemption() });
    return;
  }
  const missionTenant = mission.tenantId != null ? String(mission.tenantId)
    : (mission.clientId != null ? String(mission.clientId) : null);
  if (missionTenant !== fence.tenantId) {
    throw fencedError('The task fence belongs to a different tenant than the mission; nothing was written.',
      { missionId: mission.id });
  }
  await assertTaskFenceOnClient(client, fence);
}

async function persistStageCommit(bundle = {}, pool = defaultPool(), opts = {}) {
  const mission = bundle.mission;
  if (!mission?.id) {
    const err = new Error('Mission is required to persist a stage commit.');
    err.code = 'tme_persistence';
    throw err;
  }
  if (opts.skipEnsure !== true) {
    await ensureAcquisitionMissionSchema(pool);
    await ensureExecutionAuditSchema(pool);
    await ensureOutboundExecutionSchema(pool);
    await ensureAcquisitionKnowledgeSchema(pool);
  }
  const expectedFingerprint = opts.expectedFingerprint != null ? opts.expectedFingerprint : null;

  if (opts.lease) {
    const lease = opts.lease;
    if (!lease.isOpen()) {
      const err = new Error('Mission lease is not open; refusing an unlocked stage write.');
      err.code = 'mission_lease_lost';
      throw wrapStageCommitError(err);
    }
    stageCommitDepth += 1;
    try {
      await lease.client.query('SAVEPOINT amo_stage_commit');
      try {
        // MAX-P0-004 P3 — inside a task-owned execution the stage commits only
        // while that owner is current: the fence is re-checked FOR SHARE in the
        // lease transaction itself, so a superseded, cancelled, recovered or
        // past-deadline owner can never make mission state durable.
        await assertMissionTaskFence(mission, lease.client, bundle);
        await writeStageBundle(bundle, mission, lease.client, expectedFingerprint);
        await lease.client.query('RELEASE SAVEPOINT amo_stage_commit');
      } catch (err) {
        await lease.client.query('ROLLBACK TO SAVEPOINT amo_stage_commit').catch(() => {});
        throw err;
      }
    } catch (err) {
      throw wrapStageCommitError(err);
    } finally {
      stageCommitDepth -= 1;
    }
    return mission;
  }

  const lockPool = opts.lockPool || pool;
  if (opts.skipGlobalLock !== true && !isGlobalLockHeld(mission.id)) {
    let lockResult;
    try {
      lockResult = await acquireMissionDurableLock(mission.id, lockPool, {
        tryOnly: opts.tryLock !== false,
        tenantId: mission.tenantId,
        lockTimeoutMs: opts.lockTimeoutMs,
        correlationId: opts.correlationId,
      });
    } catch (err) {
      throw wrapStageCommitError(err);
    }
    if (lockResult.acquired === true && lockResult.lease) {
      try {
        await persistStageCommit(bundle, pool, { ...opts, skipEnsure: true, lease: lockResult.lease });
        await lockResult.lease.commit();
      } catch (err) {
        throw wrapStageCommitError(err);
      } finally {
        await releaseMissionDurableLock(mission.id);
      }
      return mission;
    }
  }

  // MAX-P0-004 P3 — a task-owned write never takes the unlocked path: without
  // a mission lease the fence cannot be checked atomically with the write.
  if (currentTaskFence()) {
    throw wrapStageCommitError(fencedError('A task-owned mission write requires the mission lease; nothing was written.',
      { missionId: mission.id }));
  }
  // Criterion 1 — with durable tasks enabled, the unlocked path is never allowed
  // (no exemption covers it): ownership cannot be checked or audited atomically.
  if (ownershipEnforced()) {
    throw wrapStageCommitError(ownershipError('durable_task_owner_required',
      'Mission writes require durable task ownership and the mission lease; nothing was written.', { missionId: mission.id }));
  }
  const client = typeof pool.connect === 'function' ? await pool.connect() : pool;
  const ownsClient = client !== pool && typeof client.release === 'function';

  stageCommitDepth += 1;
  try {
    await client.query('BEGIN');
    await writeStageBundle(bundle, mission, client, expectedFingerprint);
    await client.query('COMMIT');
  } catch (err) {
    try {
      await client.query('ROLLBACK');
    } catch (_) {
      /* rollback best-effort */
    }
    throw wrapStageCommitError(err);
  } finally {
    stageCommitDepth -= 1;
    if (ownsClient) client.release();
  }
  return mission;
}

/**
 * SPEC-139 — load one mission + tenant-scoped side effects for durable verification.
 */
async function loadMissionSnapshot(missionId, tenantId, pool = defaultPool(), opts = {}) {
  const loaded = await loadTenantMissions(tenantId, pool, opts);
  const mission = loaded.missions.find((row) => row && row.id === missionId) || null;
  if (!mission) return null;
  const contributions = loaded.contributions.filter((row) => row && row.missionId === missionId);
  const events = loaded.events
    .map((row) => {
      const payload = row.payload && typeof row.payload === 'object' ? row.payload : row;
      return {
        id: payload.id || row.id,
        missionId: payload.missionId || row.mission_id,
        kind: payload.kind || row.kind,
        specialist: payload.specialist || row.specialist,
        label: payload.label || row.label,
        at: payload.at || row.at,
        payload: payload.payload || {},
      };
    })
    .filter((row) => row.missionId === missionId);
  const observations = loaded.observations.filter((row) => row && row.missionId === missionId);
  const outcomes = loaded.outcomes.filter((row) => row && row.missionId === missionId);
  return { mission, contributions, events, observations, outcomes };
}

/**
 * SPEC-169 — subset comparator removed. Persistence verification uses the
 * canonical mission projection only. Kept as a compatibility alias.
 */
function comparableMissionState(snapshot) {
  return buildCanonicalMissionProjection(snapshot);
}

/**
 * SPEC-139 / SPEC-169 — persisted canonical projection must match in-memory
 * engine state before commit succeeds.
 */
async function assertPersistedMatchesEngine(engine, missionId, tenantId, pool = defaultPool(), opts = {}) {
  const inMemory = snapshotFromEngine(engine, missionId, tenantId);
  const persisted = await loadMissionSnapshot(missionId, tenantId, pool, opts);
  if (!persisted || !persisted.mission) {
    const err = new Error('Persisted mission snapshot is missing after stage commit.');
    err.code = 'tme_persistence_verify';
    throw err;
  }
  const memoryProjection = buildCanonicalMissionProjection(inMemory);
  const persistedProjection = buildCanonicalMissionProjection(persisted);
  const diff = diffCanonicalMissionProjections(memoryProjection, persistedProjection);
  if (!diff.equal) {
    const first = diff.firstDivergence;
    const err = new Error(
      `Persisted mission does not match committed in-memory mission (${first.field}: ${first.reason}).`
    );
    err.code = 'tme_persistence_verify';
    err.details = {
      firstDivergence: first,
      diff: diff.fields,
      memory: first && first.memory,
      persisted: first && first.persisted,
      reason: first && first.reason,
      field: first && first.field,
    };
    throw err;
  }
  return persisted;
}

/**
 * SPEC-139 — bind durable stage persistence + verification for TME commits.
 * Returns null when persistence is disabled or no pool is available.
 */
function bindStagePersistDurable(input = {}, engine, tenantId) {
  if (typeof input.persistStage === 'function') {
    return (ctx) => input.persistStage(ctx);
  }
  if (input.persist === false || !input.pool || !engine) return null;
  return async (ctx) => {
    const missionId = ctx.missionId;
    const skipEnsure = input.preinitializedSchema === true;
    const bundle = {
      mission: engine.get(missionId, tenantId),
      events: engine.store.listEvents(missionId),
      contributions: engine.store.listContributions(missionId),
      observations: engine.store.listObservations(missionId),
      outcomes: engine.store.listOutcomes(missionId),
      executionRecords: engine.store.listExecutionRecords
        ? engine.store.listExecutionRecords(missionId)
        : [],
      audit: ctx.audit,
    };
    const expectedFingerprint = expectedFingerprintFor(engine, missionId, ctx);
    const lease = ctx.lease && typeof ctx.lease.isOpen === 'function' ? ctx.lease : null;
    if (lease) {
      // MAX-P0-003 — write, verify and commit in the lease transaction: the
      // stage either becomes durable under the lock or not at all. A failed
      // verification rolls the durable write back instead of leaving it behind.
      if (!skipEnsure) {
        await ensureAcquisitionMissionSchema(input.pool);
        await ensureExecutionAuditSchema(input.pool);
        await ensureOutboundExecutionSchema(input.pool);
        await ensureAcquisitionKnowledgeSchema(input.pool);
      }
      await persistStageCommit(bundle, input.pool, { skipEnsure: true, lease, expectedFingerprint });
      await assertPersistedMatchesEngine(engine, missionId, tenantId, lease.client, { skipEnsure: true });
      await lease.commit();
      recordDurableBaseline(engine, bundle.mission);
      return;
    }
    await persistStageCommit(bundle, input.pool, { skipGlobalLock: true, skipEnsure, expectedFingerprint });
    recordDurableBaseline(engine, bundle.mission);
    await assertPersistedMatchesEngine(engine, missionId, tenantId, input.pool, { skipEnsure });
  };
}

/**
 * MAX-P0-003 — the durable revision this engine last read for a mission.
 * The runtime records it at hydrate and after every successful write
 * (engine.durableBaseline). TME supplies ctx.priorFingerprint as a fallback.
 */
function expectedFingerprintFor(engine, missionId, ctx = {}) {
  const baseline = engine && engine.durableBaseline;
  if (baseline && typeof baseline.get === 'function' && baseline.has(missionId)) {
    return baseline.get(missionId);
  }
  return ctx.priorFingerprint != null ? ctx.priorFingerprint : null;
}

function recordDurableBaseline(engine, mission) {
  const baseline = engine && engine.durableBaseline;
  if (mission && baseline && typeof baseline.set === 'function') {
    baseline.set(mission.id, missionFingerprint(mission));
  }
}

async function loadTenantMissions(tenantId, pool = defaultPool(), opts = {}) {
  if (opts.skipEnsure !== true) await ensureAcquisitionMissionSchema(pool);
  const key = String(tenantId);
  const missionRows = (await pool.query(
    `SELECT * FROM acquisition_missions WHERE tenant_id = $1 ORDER BY updated_at DESC`,
    [key]
  )).rows;
  const missions = missionRows.map(missionFromRow);
  // MAX-P0-003 — durable revision of each mission as read, from the raw payload.
  const missionFingerprints = new Map(missionRows.map((row) => [row.id, fingerprintFromPayload(row.payload)]));
  const events = (await pool.query(
    `SELECT payload, id, mission_id, kind, specialist, label, at FROM acquisition_mission_events WHERE tenant_id = $1`,
    [key]
  )).rows;
  const contributions = (await pool.query(
    `SELECT payload FROM acquisition_mission_contributions
      WHERE tenant_id = $1
      ORDER BY at ASC, id ASC`,
    [key]
  )).rows.map((row) => row.payload);
  const observations = (await pool.query(
    `SELECT id, mission_id, specialist, observation, payload, at FROM acquisition_mission_observations WHERE tenant_id = $1`,
    [key]
  )).rows.map((row) => {
    const payload = row.payload && typeof row.payload === 'object' ? row.payload : {};
    return {
      ...payload,
      id: row.id,
      missionId: row.mission_id,
      specialist: row.specialist,
      observation: row.observation,
      at: row.at,
    };
  });
  const outcomes = (await pool.query(
    `SELECT payload FROM acquisition_mission_outcomes WHERE tenant_id = $1`,
    [key]
  )).rows.map((row) => row.payload);
  const learning = (await pool.query(
    `SELECT payload FROM acquisition_mission_learning WHERE tenant_id = $1`,
    [key]
  )).rows.map((row) => row.payload);
  const predictions = (await pool.query(
    `SELECT payload FROM acquisition_mission_predictions WHERE tenant_id = $1`,
    [key]
  )).rows.map((row) => row.payload);
  const evaluations = (await pool.query(
    `SELECT payload FROM acquisition_mission_outcome_evaluations WHERE tenant_id = $1`,
    [key]
  )).rows.map((row) => row.payload);
  const outcomeLearnings = (await pool.query(
    `SELECT payload FROM acquisition_mission_outcome_learnings WHERE tenant_id = $1`,
    [key]
  )).rows.map((row) => row.payload);

  let observeReactions = [];
  let candidateObserveStates = [];
  try {
    observeReactions = (await pool.query(
      `SELECT * FROM acquisition_mission_observe_reactions WHERE tenant_id = $1 ORDER BY at ASC`,
      [key]
    )).rows.map(observeReactionFromRow);
    candidateObserveStates = (await pool.query(
      `SELECT * FROM acquisition_mission_candidate_observe_state WHERE tenant_id = $1`,
      [key]
    )).rows.map(candidateObserveStateFromRow);
  } catch (error) {
    if (opts.skipEnsure === true) throw error;
    /* tables may not exist on older deployments until migration runs */
  }

  return {
    missions,
    missionFingerprints,
    events,
    contributions,
    observations,
    outcomes,
    learning,
    predictions,
    evaluations,
    outcomeLearnings,
    observeReactions,
    candidateObserveStates,
  };
}

const AMO_TABLES = Object.freeze([
  'acquisition_mission_candidate_observe_state',
  'acquisition_mission_observe_reactions',
  'acquisition_mission_provider_events',
  'acquisition_mission_outbound_executions',
  'acquisition_mission_outcome_learnings',
  'acquisition_mission_outcome_evaluations',
  'acquisition_mission_predictions',
  'acquisition_mission_execution_audit',
  'acquisition_mission_learning',
  'acquisition_mission_outcomes',
  'acquisition_mission_observations',
  'acquisition_mission_contributions',
  'acquisition_mission_events',
  'acquisition_missions',
]);

/**
 * SPEC-138 — row counts for AMO tables (optional tenant scope).
 */
async function countAmoRows(tenantId = null, pool = defaultPool()) {
  await ensureAcquisitionMissionSchema(pool);
  await ensureExecutionAuditSchema(pool);
  await ensureOutboundExecutionSchema(pool);
  const counts = {};
  const tenantClause = tenantId != null ? ' WHERE tenant_id = $1' : '';
  const params = tenantId != null ? [String(tenantId)] : [];
  for (const table of AMO_TABLES) {
    const result = await pool.query(`SELECT COUNT(*)::int AS count FROM ${table}${tenantClause}`, params);
    counts[table] = result.rows[0].count;
  }
  return counts;
}

/**
 * SPEC-138 — delete all AMO workflow state. Business intelligence tables are untouched.
 */
async function deleteAllAmoData(tenantId = null, pool = defaultPool()) {
  await ensureAcquisitionMissionSchema(pool);
  await ensureExecutionAuditSchema(pool);
  await ensureOutboundExecutionSchema(pool);

  const client = typeof pool.connect === 'function' ? await pool.connect() : pool;
  const ownsClient = client !== pool && typeof client.release === 'function';
  const tenantKey = tenantId != null ? String(tenantId) : null;
  const before = await countAmoRows(tenantId, pool);

  try {
    await client.query('BEGIN');
    if (tenantKey) {
      await client.query('DELETE FROM acquisition_mission_provider_events WHERE tenant_id = $1', [tenantKey]);
      await client.query('DELETE FROM acquisition_mission_outbound_executions WHERE tenant_id = $1', [tenantKey]);
      await client.query('DELETE FROM acquisition_mission_execution_audit WHERE tenant_id = $1', [tenantKey]);
      await client.query('DELETE FROM acquisition_mission_learning WHERE tenant_id = $1', [tenantKey]);
      await client.query('DELETE FROM acquisition_mission_outcomes WHERE tenant_id = $1', [tenantKey]);
      await client.query('DELETE FROM acquisition_mission_observations WHERE tenant_id = $1', [tenantKey]);
      await client.query('DELETE FROM acquisition_mission_observe_reactions WHERE tenant_id = $1', [tenantKey]);
      await client.query('DELETE FROM acquisition_mission_candidate_observe_state WHERE tenant_id = $1', [tenantKey]);
      await client.query('DELETE FROM acquisition_mission_contributions WHERE tenant_id = $1', [tenantKey]);
      await client.query('DELETE FROM acquisition_mission_events WHERE tenant_id = $1', [tenantKey]);
      await client.query('DELETE FROM acquisition_missions WHERE tenant_id = $1', [tenantKey]);
    } else {
      await client.query('DELETE FROM acquisition_mission_provider_events');
      await client.query('DELETE FROM acquisition_mission_outbound_executions');
      await client.query('DELETE FROM acquisition_mission_execution_audit');
      await client.query('DELETE FROM acquisition_mission_learning');
      await client.query('DELETE FROM acquisition_mission_outcomes');
      await client.query('DELETE FROM acquisition_mission_observations');
      await client.query('DELETE FROM acquisition_mission_observe_reactions');
      await client.query('DELETE FROM acquisition_mission_candidate_observe_state');
      await client.query('DELETE FROM acquisition_mission_contributions');
      await client.query('DELETE FROM acquisition_mission_events');
      await client.query('DELETE FROM acquisition_missions');
    }
    await client.query('COMMIT');
  } catch (err) {
    try {
      await client.query('ROLLBACK');
    } catch (_) {
      /* rollback best-effort */
    }
    throw err;
  } finally {
    if (ownsClient) client.release();
  }

  const after = await countAmoRows(tenantId, pool);
  return { before, after, tenantId: tenantKey };
}

/**
 * SPEC-138 — clear persisted session references to deleted AMO missions.
 */
async function clearAmoSessionBindings(pool = defaultPool()) {
  const result = await pool.query(`
    UPDATE session
    SET sess = (
      (sess::jsonb - 'context' - '_amoHydration')
      || jsonb_build_object(
        'context',
        COALESCE(sess::jsonb->'context', '{}'::jsonb)
          - 'missionId'
          - 'acquisitionMissionId'
          - 'acquisitionOwner'
      )
    )::json
    WHERE sess::jsonb ? 'context'
      AND (
        sess::jsonb->'context' ? 'missionId'
        OR sess::jsonb->'context' ? 'acquisitionMissionId'
        OR sess::jsonb->'context' ? 'acquisitionOwner'
      )
      OR sess::jsonb ? '_amoHydration'
  `);
  return { sessionsCleared: result.rowCount || 0 };
}

module.exports = {
  ensureAcquisitionMissionSchema,
  missionFromRow,
  ensureOutcomeLearningSchema,
  ensureExecutionAuditSchema,
  persistMission,
  persistEvent,
  persistContribution,
  persistObservation,
  persistProviderCommunicationObservation,
  ensureObserveReactionSchema,
  persistObserveReaction,
  persistObserveReactionReevaluation,
  findInitialObserveReaction,
  findObserveReactionReevaluation,
  loadEffectiveObserveReactions,
  upsertCandidateObserveState,
  persistObserveReactionFromObservation,
  persistOutcome,
  persistLearning,
  persistPrediction,
  persistOutcomeEvaluation,
  persistOutcomeLearning,
  persistExecutionAudit,
  persistStageCommit,
  loadMissionSnapshot,
  comparableMissionState,
  buildCanonicalMissionProjection,
  snapshotFromEngine,
  diffCanonicalMissionProjections,
  assertPersistedMatchesEngine,
  bindStagePersistDurable,
  missionFingerprint,
  fingerprintFromPayload,
  expectedFingerprintFor,
  recordDurableBaseline,
  loadTenantMissions,
  countAmoRows,
  deleteAllAmoData,
  clearAmoSessionBindings,
};
