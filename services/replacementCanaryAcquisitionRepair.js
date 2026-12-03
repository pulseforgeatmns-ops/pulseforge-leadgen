'use strict';

const { latestDecision } = require('./acquisitionCandidateDecision');
const { requalifyHistoricalCandidate } = require('./acquisitionFacilityBuyerQualification');
const { refreshEmailVerificationIfStale } = require('./emailVerificationRefresh');
const { materializeGovernedVariant, buildComposeContext } = require('./anchorGovernedPaigePipeline');
const { evaluateOutreachMessage } = require('./outreachMessageEvaluation');
const { isAuthorizedOutboundSenderResolution } = require('../utils/aoCommunicationIdentity');

async function loadReplacementCanaryPrimaryItem(pool, { tenantId, programId, supersedeEnvelopeId }) {
  const envelope = (await pool.query(
    `SELECT * FROM acquisition_outbound_envelopes
     WHERE tenant_id=$1 AND program_id=$2 AND status='frozen' AND approval_id IS NULL
     ORDER BY created_at DESC LIMIT 1`,
    [tenantId, programId],
  )).rows[0];
  if (!envelope || envelope.id === supersedeEnvelopeId) return null;
  const item = (await pool.query(
    `SELECT * FROM acquisition_outbound_items WHERE envelope_id=$1 AND status='pending' ORDER BY id LIMIT 1`,
    [envelope.id],
  )).rows[0];
  if (!item) return { envelope, item: null };
  return { envelope, item };
}

async function ensurePersistedQualification(pool, { tenantId, programId, item, prospect }) {
  const candidateId = item?.candidate_id ? String(item.candidate_id) : null;
  if (!candidateId) return { ok: false, code: 'candidate_id_missing' };
  let decision = await latestDecision(pool, { tenantId, candidateId });
  if (!decision) {
    decision = await requalifyHistoricalCandidate(pool, {
      tenantId,
      candidateId,
      crm: prospect,
      programId,
    });
  }
  if (!decision) return { ok: false, code: 'qualification_record_missing' };
  return {
    ok: decision.disposition === 'pursue',
    decision,
    code: decision.disposition === 'pursue' ? null : `disposition_${decision.disposition}`,
  };
}

async function ensureProspectBouncerVerification(pool, prospect, { tenantId, now = Date.now() } = {}) {
  if (!prospect) return { ok: false, code: 'prospect_missing' };
  const refresh = await refreshEmailVerificationIfStale(pool, prospect, { tenantId, now });
  const row = (await pool.query(
    `SELECT * FROM prospects WHERE id=$1 AND client_id=$2 LIMIT 1`,
    [prospect.id, Number(tenantId)],
  )).rows[0];
  return { ok: refresh.freshness?.eligible === true, refresh, prospect: row || prospect };
}

async function recomposeFrozenItemSnapshot(pool, {
  tenantId,
  item,
  prospect,
  qualification,
  sender,
}) {
  if (!qualification || qualification.disposition !== 'pursue') {
    return { ok: false, code: 'qualification_not_pursue' };
  }
  const variant = {
    candidateId: String(item.candidate_id),
    prospectId: String(item.prospect_id),
    companyId: String(item.company_id || ''),
    companyName: prospect?.company_name,
    attributableIntelligence: { senderName: sender?.senderName || null },
  };
  const composeContext = await buildComposeContext({
    variant,
    crmRecord: prospect,
    mission: { tenantId },
    qualification,
    commercialApproach: qualification.record?.commercialApproach,
  });
  const result = await materializeGovernedVariant(variant, composeContext, { pool });
  if (!result.ok) return { ok: false, code: result.reason || 'paige_compose_failed', failures: result.failures };
  const evaluation = evaluateOutreachMessage(result.message, {
    ...composeContext,
    evidenceStatements: (qualification.record?.evidence || []).map((e) => e.statement).filter(Boolean),
  });
  if (!evaluation.ok) {
    return { ok: false, code: 'message_evaluation_failed', failures: evaluation.failures };
  }
  const prior = typeof item.snapshot === 'string' ? JSON.parse(item.snapshot) : (item.snapshot || {});
  const snapshot = {
    ...prior,
    sender: prior.sender || sender,
    subject: result.message.subject,
    body: result.message.body,
    message: {
      ...(prior.message || {}),
      subject: result.message.subject,
      body: result.message.body,
      qualificationRecordHash: qualification.record_hash,
    },
    qualificationRecordHash: qualification.record_hash,
    governedPaige: {
      composer: 'anchor_governed_paige_v1',
      repair: 'replacement_canary_acquisition_repair',
      attempt: result.attempt,
    },
  };
  await pool.query(
    'UPDATE acquisition_outbound_items SET snapshot=$2::jsonb WHERE id=$1',
    [item.id, JSON.stringify(snapshot)],
  );
  return { ok: true, snapshot, evaluation };
}

async function repairReplacementCanaryAcquisitionPath(pool, {
  tenantId,
  programId,
  clientId,
  supersedeEnvelopeId,
  now = Date.now(),
} = {}) {
  const loaded = await loadReplacementCanaryPrimaryItem(pool, { tenantId, programId, supersedeEnvelopeId });
  if (!loaded?.envelope) return { skipped: true, reason: 'no_replacement_frozen_envelope' };
  if (!loaded.item) return { skipped: true, reason: 'no_pending_items', envelopeId: loaded.envelope.id };

  const prospect = (await pool.query(
    `SELECT p.*, c.name AS company_name, c.industry
     FROM prospects p LEFT JOIN companies c ON c.id=p.company_id
     WHERE p.id::text=$1 OR p.id=$1::uuid LIMIT 1`,
    [String(loaded.item.prospect_id)],
  )).rows[0];

  const clientSender = (await pool.query(
    'SELECT name, sender_email, sending_domain FROM clients WHERE id=$1',
    [clientId],
  )).rows[0];
  const { resolveOutboundSenderForProspect } = require('../utils/aoCommunicationIdentity');
  const senderResolution = prospect
    ? await resolveOutboundSenderForProspect(pool, {
      assignedAoId: prospect.assigned_ao_id,
      tenantId,
      fallbackSender: clientSender ? {
        senderEmail: clientSender.sender_email,
        senderName: clientSender.name,
        sendingDomain: clientSender.sending_domain,
      } : null,
    })
    : null;

  const qualification = await ensurePersistedQualification(pool, {
    tenantId,
    programId,
    item: loaded.item,
    prospect,
  });
  const bouncer = await ensureProspectBouncerVerification(pool, prospect, { tenantId, now });
  const paige = qualification.ok
    ? await recomposeFrozenItemSnapshot(pool, {
      tenantId,
      item: loaded.item,
      prospect: bouncer.prospect || prospect,
      qualification: qualification.decision,
      sender: senderResolution?.sender,
    })
    : { ok: false, skipped: true, code: qualification.code };

  return {
    envelopeId: loaded.envelope.id,
    itemId: loaded.item.id,
    candidateId: loaded.item.candidate_id,
    qualification,
    bouncer: {
      ok: bouncer.ok,
      refresh: {
        refreshed: bouncer.refresh?.refreshed,
        accepted: bouncer.refresh?.accepted,
        code: bouncer.refresh?.freshness?.code,
      },
    },
    sender: {
      authorized: isAuthorizedOutboundSenderResolution(senderResolution),
      reason: senderResolution?.reason || null,
      email: senderResolution?.sender?.senderEmail || null,
    },
    paige,
  };
}

module.exports = {
  loadReplacementCanaryPrimaryItem,
  ensurePersistedQualification,
  ensureProspectBouncerVerification,
  recomposeFrozenItemSnapshot,
  repairReplacementCanaryAcquisitionPath,
};