'use strict';

const { randomUUID, createHash } = require('node:crypto');

const { createResearchBudgetAdmission, withResearchBudgetScope,
  getResearchBudgetScope, isBudgetExhaustionError, resolveTriggerEventResearchBudgetAuthorization,
  BUDGET_SCOPE } = require('../anchorTriggerEventResearchBudget');
const { resolveTriggerEventTargeting } = require('../../packages/acquisition-mission/AnchorTriggerEventTargeting');
const { isResearchProviderControlError } = require('../../utils/anchorResearchProviderPause');
const { requestFingerprint } = require('./externalActionLedger');
const { createDurableExecutionOwnership } = require('./durableExecutionOwnership');
const { BudgetRefusal } = require('../../packages/scout/research/planning/OperationContracts');
const { runResearchCycle } = require('../../packages/scout/research/planning/ResearchLoop');
const { buildResearchCycleRequest, toMaxReport } = require('../../packages/scout/research/planning/MaxResearchRequest');
const { validateReading } = require('../../packages/scout/research/contracts');
const { verifyReading } = require('../../packages/scout/research/EvidenceVerifier');
const { processTriggerEventResearchCycle } = require('../anchorTriggerEventAllocationStore');

const VERSION = 1;
const RECOVERY = 'scout_research_interrupted';
const SEARCH_STAGES = new Set(['search', 'follow', 'follow_search']);
const INACTIVE_TASK_STATES = new Set(['recovery_required', 'escalated', 'cancelled', 'blocked_dependency']);
const MAX_CHECKPOINT_BYTES = 1024 * 1024;

function interrupted(cause) {
  return Object.assign(new Error('Scout research stage requires recovery', { cause }), { code: RECOVERY });
}

function asBudgetRefusal(error) {
  if (error instanceof BudgetRefusal) return error;
  if (isBudgetExhaustionError(error) || isResearchProviderControlError(error)
    || error?.code === 'anchor_trigger_research_operation_not_authorized') {
    return new BudgetRefusal(error.detail ? `${error.code}:${error.detail}` : error.code);
  }
  return null;
}

function pack(stage, result) {
  if (!SEARCH_STAGES.has(stage)) return result ?? null;
  return { ...result, hits: (result.hits || []).map((hit) => ({ ...hit, linkedUrls: [...(hit.linkedUrls || [])] })) };
}

function unpack(stage, result) {
  if (!SEARCH_STAGES.has(stage)) return result;
  return { ...result, hits: result.hits.map((hit) => ({ ...hit, linkedUrls: new Set(hit.linkedUrls) })) };
}

// Store one checkpoint on the canonical Max task. An attempted stage belongs to
// the writing fence epoch. Replay saved results or stop for reconciliation.
async function openJournal({ ownership, owner, task, identity, runScoped, recoverPending }) {
  let checkpoint = task.progress_checkpoint || {};
  let position = 0;
  if (Object.keys(checkpoint).length && (checkpoint.version !== VERSION || checkpoint.identity !== identity)) {
    throw new Error('Scout research checkpoint identity mismatch');
  }

  async function write(next) {
    const value = JSON.parse(JSON.stringify(next));
    if (Buffer.byteLength(JSON.stringify(value)) > MAX_CHECKPOINT_BYTES) throw interrupted();
    try {
      await ownership.checkpoint({ ...owner, expectedCheckpoint: checkpoint, checkpoint: value });
    } catch (err) {
      throw interrupted(err);
    }
    checkpoint = value;
  }

  if (!checkpoint.identity) await write({ version: VERSION, identity, stages: [] });

  return {
    get terminal() { return checkpoint.terminal; },
    get recoveredHits() {
      return checkpoint.stages.filter((stage) => stage.state === 'completed' && SEARCH_STAGES.has(stage.stage))
        .flatMap((stage) => (stage.result?.hits || []).map(({ sourceId, outcome }) => ({ sourceId, outcome, intentId: stage.detail.intentId })));
    },
    get pending() { return checkpoint.stages.at(-1)?.state === 'attempted' ? checkpoint.stages.at(-1) : null; },
    async runStage(stage, detail, work) {
      if (checkpoint.terminal) throw interrupted();
      const index = position++;
      const key = `${task.id}:${index}`;
      const prior = checkpoint.stages[index];
      if (prior) {
        if (prior.stage !== stage || requestFingerprint(prior.detail) !== requestFingerprint(detail)) throw interrupted();
        if (prior.state === 'refused') throw new BudgetRefusal(prior.reason);
        if (prior.state === 'completed') return unpack(stage, prior.result);
        throw interrupted();
      }
      const record = { key, stage, detail, state: 'attempted', fenceEpoch: task.fenceEpoch };
      const prefix = checkpoint.stages;
      await write({ ...checkpoint, stages: [...prefix, record] });
      let result;
      try {
        result = await runScoped(key, work);
      } catch (error) {
        const refusal = asBudgetRefusal(error);
        if (!refusal) throw interrupted(error);
        await write({ ...checkpoint, stages: [...prefix, { ...record, state: 'refused', reason: refusal.code }] });
        throw refusal;
      }
      const completed = { ...record, state: 'completed', result: pack(stage, result) };
      await write({ ...checkpoint, stages: [...prefix, completed] });
      return unpack(stage, completed.result);
    },
    async markRecovery(pending) {
      if (pending.fenceEpoch >= task.fenceEpoch) throw interrupted();
      return recoverPending(pending.key);
    },
    async finish(report, maxReport) {
      if (checkpoint.terminal) return checkpoint.terminal;
      // Keep dispositions and evidence summaries after completion. Replay payloads
      // such as source page text and raw model output are no longer needed.
      await write({ ...checkpoint, stages: checkpoint.stages.map(({ result, ...stage }) => stage),
        terminal: { report, maxReport } });
      return checkpoint.terminal;
    },
  };
}

function createCycleBudget(admission, prepared, modelId) {
  const { request, budget } = prepared;
  return {
    async startCycle() {},
    async reserve({ operation, missionId, estimatedUsd }) {
      if (missionId !== request.missionId || !budget.authorizedOperations.has(operation)) throw new BudgetRefusal('operation_not_authorized');
      if (!Number.isFinite(estimatedUsd) || estimatedUsd < 0) throw new BudgetRefusal('unpriced_request');
      try {
        return await getResearchBudgetScope().admitAndReserve({
          provider: 'anthropic', agentName: 'scout', operation, model: modelId,
          estimatedUsd, pricingBasis: 'claude_research_upper_bound',
        });
      } catch (error) {
        throw asBudgetRefusal(error) || interrupted(error);
      }
    },
    async settle(id, outcome) {
      if (!admission.ownsReservation(id)) throw interrupted();
      try {
        await admission.settleApiCall(id, outcome);
      } catch (error) {
        throw interrupted(error);
      }
    },
    async snapshot() {
      const totals = await admission.cycleUsage();
      return { committedUsd: totals.cycleUsd, callsThisCycle: totals.byOp, ceilingUsd: admission.authorization.limits.cycleUsd };
    },
  };
}

/**
 * Disabled composition point for a trusted Max worker. The worker supplies the
 * persisted mission and its current lease. All model operations still fail
 * closed in canonical admission. No provider SDK or schedule is registered here.
 */
async function openOwnedScoutResearchCycle({ pool, owner, cer, source, mission, modelId, env }) {
  const prepared = buildResearchCycleRequest(cer, { env });
  if (!prepared.ok) return prepared;
  const { request } = prepared;
  const ownership = createDurableExecutionOwnership(pool);
  const task = await ownership.requireOwner(owner);
  const authorization = resolveTriggerEventResearchBudgetAuthorization(source);
  const targeting = resolveTriggerEventTargeting(source);
  const approvedCities = new Set(targeting?.geography?.cities);
  const accepted = task.immutableInput || {};
  const operations = [...new Set(cer.authorization.researchCycle.operations || [])].sort();
  if (task.state !== 'running' || task.id !== cer.durableTaskId || task.tenantId !== String(request.tenantId)
    || task.missionId !== request.missionId || task.executionScope?.kind !== 'scout_research_cycle'
    || accepted.cycleId !== request.cycleId || accepted.requestId !== request.requestId
    || accepted.objectiveText !== request.objectiveText || accepted.budgetUsd !== prepared.budget.ceilingUsd
    || requestFingerprint(accepted.operations || []) !== requestFingerprint(operations)
    || !authorization.ok || authorization.tenantId !== task.tenantId || authorization.missionId !== task.missionId
    || authorization.targetingHash !== mission.targetingHash || mission.missionId !== task.missionId
    || ![...mission.cities].every((city) => approvedCities.has(city))
    || ![...mission.categories].every((category) => (targeting.triggerCategoryAllocation[category] || 0) > 0)
    || !Number.isInteger(mission.serpQueries) || mission.serpQueries < 0 || mission.serpQueries > authorization.limits.serpQueries) {
    return { ok: false, refusal: 'research_cycle_binding_mismatch' };
  }
  authorization.limits.cycleUsd = Math.min(authorization.limits.cycleUsd, prepared.budget.ceilingUsd);
  const admission = createResearchBudgetAdmission({ pool, authorization, cycleId: request.cycleId });
  const budget = createCycleBudget(admission, prepared, modelId);
  const identity = requestFingerprint({ request, modelId, targetingHash: mission.targetingHash,
    limits: authorization.limits, operations: [...prepared.budget.authorizedOperations].sort(),
    excludedPatterns: mission.excludedPatterns.map(String), observationIds: [...mission.observationIds].sort(),
    categories: [...mission.categories].sort(), cities: [...mission.cities].sort(), serpQueries: mission.serpQueries });

  const journal = await openJournal({ ownership, owner, task, identity,
    runScoped: (key, work) => {
      const scoped = { ...admission,
        async admitAndReserve(metadata) {
          await ownership.requireOwner(owner);
          return admission.admitAndReserve({
            ...metadata, usage: { ...metadata.usage, scoutResearchStage: key },
          }, { existingSchemaOnly: true });
        },
      };
      scoped.reserveApiCall = scoped.admitAndReserve;
      return withResearchBudgetScope(scoped, work);
    },
    recoverPending: (key) => stageReservations(pool, task, key),
  });
  return { ok: true, pool, ownership, task, request, journal, budget };
}

async function executeOwnedScoutResearchCycle(args) {
  const opened = await openOwnedScoutResearchCycle(args);
  if (!opened.ok) return opened;
  return runOwnedScoutResearchCycle(opened, args);
}

async function runOwnedScoutResearchCycle(opened, { owner, mission, models, modelId, ports = {} }) {
  const { pool, binding, task, request, journal, budget, ownership } = opened;
  async function previousReport() {
    const previousId = task.immutableInput?.previousTaskId;
    if (!previousId || previousId === task.id) return null;
    const previous = await ownership.get({ tenantId: task.tenantId, taskId: previousId });
    if (previous?.executionScope?.kind !== 'scout_research_cycle'
      || previous.missionId !== task.missionId || !previous.result_ref?.scoutResearch) return null;
    if (task.immutableInput?.rootTaskId && (previous.immutableInput?.rootTaskId !== task.immutableInput.rootTaskId
      || previous.immutableInput?.grantId !== task.immutableInput.grantId
      || previous.immutableInput?.targetingRevision !== task.immutableInput.targetingRevision)) return null;
    return previous.progress_checkpoint?.terminal?.report ?? null;
  }
  async function publish(terminal) {
    await ownership.reportCompletion({ ...owner, resultRef: { scoutResearch: terminal.maxReport }, evidenceRefs: [] });
    return { ok: true, ...terminal };
  }
  if (journal.terminal) return publish(journal.terminal);
  let report;
  if (journal.pending) {
    const pending = journal.pending;
    const reservations = (await journal.markRecovery(pending)).map(({ id, status }) => ({ id, status }));
    report = {
      tenantId: task.tenantId, missionId: task.missionId, cycleId: request.cycleId,
      state: 'recovery_required', replenishmentStatus: 'unresolved', stoppedBy: RECOVERY,
      hits: journal.recoveredHits, investigations: [], budget: await budget.snapshot(), admissionEligible: false,
      unresolved: [{ stage: pending.stage, ...pending.detail, reason: RECOVERY, reservations }],
    };
  } else {
    const cyclePorts = { ...ports, previousReport, runStage: journal.runStage };
    delete cyclePorts.admitVerified;
    if (ports.admissionSource) cyclePorts.admitVerified = (hits) => admitClaimedScoutEvidence({
      pool, binding, owner, task, source: ports.admissionSource, mission, hits,
    });
    report = await runResearchCycle({ request, mission, models,
      ports: cyclePorts, budget, modelId });
  }
  if (task.immutableInput?.rootTaskId && report.state !== 'completed') report.replenishmentStatus = 'blocked';
  const maxReport = { ...toMaxReport(report), taskId: task.id, objective: { ...objectiveFor(task), rootTaskId: task.immutableInput?.rootTaskId } };
  return publish(await journal.finish(report, maxReport));
}

// Admission is a stage of the existing owned cycle. The reader's claims are
// revalidated against the retrieved bytes; the canonical qualification and
// allocation ledger then makes the only candidate decision. Research-only
// rows are held outside delivered inventory until an explicit later approval.
async function admitClaimedScoutEvidence({ pool, binding, owner, task, source, mission, hits }) {
  await createDurableExecutionOwnership(pool).requireOwner(owner);
  const live = binding && (await pool.query(`SELECT 1 FROM scout_research_only_cycles c
    JOIN scout_research_only_grants g USING (grant_id)
    WHERE c.tenant_id=$1 AND c.cycle_id=$2 AND c.grant_id=$3 AND c.state='claimed'
      AND c.lease_expires_at>clock_timestamp() AND g.revoked_at IS NULL AND g.expires_at>clock_timestamp()`,
  [binding.tenantId, binding.cycleId, binding.grantId])).rowCount === 1;
  if (!live || binding.tenantId !== task.tenantId || binding.missionId !== task.missionId
    || binding.cycleId !== task.immutableInput?.cycleId
    || binding.targetingRevision !== task.immutableInput?.targetingRevision
    || binding.grantId !== task.immutableInput?.grantId
    || binding.rootTaskId !== task.immutableInput?.rootTaskId
    || source?.id !== binding.missionId || source?.payload?.researchOnly !== true
    || source?.payload?.outboundEligible !== false
    || mission?.missionId !== binding.missionId || mission?.targetingHash !== binding.targetingRevision
    || ![...mission.cities].every((city) => binding.cities.includes(city))
    || require('../scoutBoundedAcquisitionBudget').hash(source.payload) !== binding.targetingRevision) throw interrupted();
  const candidates = [];
  const refused = [];
  for (const hit of hits || []) {
    const receipt = hit.sourceReceipt;
    if (hit.outcome !== 'verified' || receipt?.status !== 'retrieved' || receipt?.httpStatus !== 200
      || receipt?.finalUrl !== hit.sourceId || !/^https?:\/\//.test(hit.sourceId || '')
      || typeof hit.pageText !== 'string' || hit.pageText.length > 12000) {
      refused.push({ url: hit.sourceId || null, stage: 'source', disposition: 'rejected', reason: 'source_receipt_invalid' });
      continue;
    }
    let verification;
    try { verification = verifyReading(validateReading(hit.reading), hit.pageText, { now: new Date() }); }
    catch { refused.push({ url: hit.sourceId, stage: 'verification', disposition: 'rejected', reason: 'reading_contract_invalid' }); continue; }
    for (const event of verification.events) {
      if (event.status !== 'verified' || !event.observation) {
        refused.push({ url: hit.sourceId, stage: 'verification', disposition: 'rejected',
          reason: event.reasons[0]?.code || 'evidence_unverified',
          claim: { organizationName: event.claim?.organizationName || null,
            actorRole: event.claim?.role || null, facilityKind: event.claim?.facilityKind || null } });
        continue;
      }
      const readingEvent = hit.reading.events.find((row) => row.id === event.id);
      const observation = event.observation;
      if (!mission.categories.has(observation.primaryTriggerCategory)
        || !mission.cities.has(readingEvent.place.city)) {
        refused.push({ url: hit.sourceId, stage: 'mission', disposition: 'rejected', reason: 'outside_claimed_research_scope' });
        continue;
      }
      candidates.push({
        name: observation.organizationName,
        primaryTriggerCategory: observation.primaryTriggerCategory,
        triggerEvidence: {
          organizationName: observation.organizationName, facilityLocation: observation.facilityLocation,
          actorRole: event.claim.role, facilityKind: event.claim.facilityKind,
          purchasingResponsibility: 'unconfirmed',
          eventDate: observation.eventDate, primaryTriggerCategory: observation.primaryTriggerCategory,
          discoveryChannel: 'trigger_event_public_web', evidenceUrl: receipt.finalUrl,
          evidenceSummary: observation.excerpt, observedAt: receipt.observedAt || null,
          observedFacts: readingEvent.eventStatement.quotes,
          sourceInvestigation: { status: 'retrieved', httpStatus: receipt.httpStatus, finalUrl: receipt.finalUrl,
            evidenceAuthority: 'source_page_excerpt', freshness: 'fresh',
            sourceSha256: createHash('sha256').update(hit.pageText).digest('hex') },
        },
      });
    }
  }
  let result;
  try {
    result = await processTriggerEventResearchCycle(pool, {
      source, cycleId: binding.cycleId, candidates, researchOnly: true,
    });
  } catch (err) {
    if (err.message === 'cross_channel_identity_scan_limit') throw new BudgetRefusal('cross_channel_identity_scan_limit');
    throw err;
  }
  if (result.admitted !== 0 || result.newDelivered !== 0 || result.promoted !== 0) throw interrupted();
  result.reverificationRejected = refused.length;
  result.qualification.dispositions.push(...refused);
  result.rejected += refused.length;
  return result;
}

async function openClaimedScoutIntelligenceTask(pool, journalOptions = {}, previousTaskId = null) {
  const binding = await require('../scoutResearchOnlyGrant').loadClaimedIntelligenceBinding();
  const { tenantId, missionId, targetingRevision, grantId, cycleId, rootTaskId, objectiveId, deadlineAt } = binding;
  const requestId = `scout-intelligence:${cycleId}`;
  const ownership = createDurableExecutionOwnership(pool);
  const { task } = await ownership.accept({
    tenantId, missionId, objectiveId, logicalKey: requestId, deadlineAt, specialist: 'scout', retryBudget: 1,
    executionScope: { kind: 'scout_research_cycle' },
    immutableInput: { requestId, cycleId, rootTaskId, grantId, targetingRevision, ...(previousTaskId ? { previousTaskId } : {}) },
  });
  const existing = task.result_ref?.scoutResearch;
  if (existing) return { existing };
  const ownershipToken = randomUUID();
  const claimed = await ownership.claimTask({ tenantId, taskId: task.id, ownerToken: ownershipToken });
  if (!claimed) throw interrupted();
  const owner = { tenantId, taskId: task.id, ownershipToken, fenceEpoch: claimed.fenceEpoch };
  await ownership.start(owner);
  const journal = await openJournal({
    ...journalOptions, ownership, owner, task: claimed, identity: requestFingerprint(binding),
  });
  return { binding, task: claimed, journal, owner, ownership, requestId, pool };
}

/** The production grant remains Places-only, including when the bridge is selected. */
async function reportClaimedScoutIntelligenceBlock(pool) {
  const opened = await openClaimedScoutIntelligenceTask(pool);
  if (opened.existing) return opened.existing;
  const { binding, task, journal, ownership, owner, requestId } = opened;
  const { tenantId, missionId, cycleId, targetingRevision, objectiveId, rootTaskId } = binding;
  const reason = 'research_only_intelligence_providers_not_granted';
  const report = {
    tenantId, missionId, cycleId, targetingHash: targetingRevision,
    state: 'blocked', replenishmentStatus: 'blocked', stoppedBy: reason,
    hits: [], investigations: [], admissionEligible: false,
    unresolved: [{ stage: 'authorization', objectiveId, reason,
      nextAction: 'Keep the objective open pending approved intelligence provider authority.' }],
  };
  const maxReport = {
    ...toMaxReport(report), taskId: task.id, objective: { objectiveId, rootTaskId, requestId },
  };
  const terminal = journal.terminal || await journal.finish(report, maxReport);
  await ownership.reportCompletion({ ...owner, resultRef: { scoutResearch: terminal.maxReport }, evidenceRefs: [] });
  return terminal.maxReport;
}

async function readClaimedScoutIntelligenceReport(pool, { tenantId, cycleId, grantId }) {
  const ownership = createDurableExecutionOwnership(pool);
  const task = await ownership.getByLogicalKey({ tenantId, logicalKey: `scout-intelligence:${cycleId}` });
  if (task?.executionScope?.kind !== 'scout_research_cycle'
    || task.immutableInput.cycleId !== cycleId || task.immutableInput.grantId !== grantId) return null;
  if (task.result_ref?.scoutResearch) return task.result_ref.scoutResearch;
  const checkpoint = task.progress_checkpoint;
  const terminal = checkpoint?.terminal?.maxReport;
  const pending = checkpoint?.stages?.at(-1);
  if (!terminal && pending?.state !== 'attempted') return null;

  // A duplicate governed claim can recover the stale owned task for reporting
  // only. It never gets a transport or reserves a new call.
  const [expired] = await ownership.recoverExpired({ tenantId, nonObjectiveTaskId: task.id });
  if (expired?.state !== 'recovery_required') return terminal ?? null;
  await ownership.revalidateDependencies({ tenantId, taskId: task.id, dependencyRefs: [] });
  const ownershipToken = randomUUID();
  const claimed = await ownership.claimTask({ tenantId, taskId: task.id, ownerToken: ownershipToken });
  if (!claimed) return terminal ?? null;
  const owner = { tenantId, taskId: task.id, ownershipToken, fenceEpoch: claimed.fenceEpoch };
  await ownership.start(owner);
  if (terminal) {
    await ownership.reportCompletion({ ...owner, resultRef: { scoutResearch: terminal }, evidenceRefs: [] });
    return terminal;
  }
  const journal = await openJournal({ ownership, owner, task: claimed, identity: checkpoint.identity,
    recoverPending: (key) => stageReservations(pool, task, key) });
  const reservations = await journal.markRecovery(journal.pending);
  const report = {
    tenantId, missionId: task.missionId, cycleId, targetingHash: task.immutableInput.targetingRevision,
    state: 'recovery_required', replenishmentStatus: 'blocked', stoppedBy: RECOVERY,
    hits: journal.recoveredHits, investigations: [], admissionEligible: false,
    unresolved: [{ stage: pending.stage, ...pending.detail, reason: RECOVERY, reservations }],
  };
  const usage = await pool.query(`SELECT COALESCE(sum(COALESCE(estimated_usd,reserved_usd,0)),0) AS spend
    FROM api_usage_events WHERE tenant_id=$1 AND mission_id=$2 AND usage->>'cycleId'=$3 AND usage->>'budgetScope'=$4`,
  [tenantId, task.missionId, cycleId, BUDGET_SCOPE]);
  report.budget = { committedUsd: Number(usage.rows[0].spend) };
  const maxReport = { ...toMaxReport(report), taskId: task.id,
    objective: { ...objectiveFor(task), rootTaskId: task.immutableInput.rootTaskId } };
  await journal.finish(report, maxReport);
  await ownership.reportCompletion({ ...owner, resultRef: { scoutResearch: maxReport }, evidenceRefs: [] });
  return maxReport;
}

function objectiveFor(task) {
  return {
    objectiveId: task.objectiveId ?? null,
    requestId: task.immutableInput.requestId,
    ...(task.immutableInput.objectiveText ? { text: task.immutableInput.objectiveText } : {}),
  };
}

async function stageReservations(pool, task, stageKey) {
  const { rows } = await pool.query(`SELECT id, status FROM api_usage_events
    WHERE tenant_id=$1 AND mission_id=$2 AND usage->>'cycleId'=$3
      AND usage->>'budgetScope'=$4 AND usage->>'scoutResearchStage'=$5
    ORDER BY created_at, id`,
  [task.tenantId, task.missionId, task.immutableInput.cycleId, BUDGET_SCOPE, stageKey]);
  return rows;
}

async function readScoutResearchDisposition({ pool, tenantId, taskId }) {
  const task = await createDurableExecutionOwnership(pool).get({ tenantId, taskId });
  if (task?.executionScope?.kind !== 'scout_research_cycle') return null;
  const checkpoint = task.progress_checkpoint;
  const persisted = task.result_ref?.scoutResearch ?? checkpoint?.terminal?.maxReport;
  if (persisted) return persisted;
  if (!INACTIVE_TASK_STATES.has(task.state) || checkpoint?.version !== VERSION) return null;

  const last = checkpoint.stages.at(-1);
  const rows = last?.state === 'attempted' ? await stageReservations(pool, task, last.key) : [];
  return {
    ...toMaxReport({
      missionId: task.missionId, cycleId: task.immutableInput.cycleId,
      state: 'recovery_required', replenishmentStatus: 'unresolved', stoppedBy: last?.reason || RECOVERY,
      hits: [], investigations: [],
      unresolved: [{ stage: last?.stage || 'cycle', ...last?.detail, reason: last?.reason || RECOVERY,
        reservations: rows.map(({ id, status }) => ({ id, status })) }],
    }),
    // This is an interim disposition. Totals come from the terminal cycle
    // report, since other stages may also have consumed the shared budget.
    spendUsd: null,
    objective: objectiveFor(task),
  };
}

module.exports = { openClaimedScoutIntelligenceTask, runOwnedScoutResearchCycle, admitClaimedScoutEvidence, reportClaimedScoutIntelligenceBlock, readClaimedScoutIntelligenceReport, openOwnedScoutResearchCycle, executeOwnedScoutResearchCycle, readScoutResearchDisposition };
