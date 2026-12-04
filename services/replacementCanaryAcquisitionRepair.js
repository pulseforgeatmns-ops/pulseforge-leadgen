'use strict';

const { latestDecision } = require('./acquisitionCandidateDecision');
const {
  requalifyHistoricalCandidate,
  hasSubstantiveBuyerEvidence,
} = require('./acquisitionFacilityBuyerQualification');
const { refreshEmailVerificationIfStale } = require('./emailVerificationRefresh');
const { materializeGovernedVariant, buildComposeContext } = require('./anchorGovernedPaigePipeline');
const { evaluateOutreachMessage } = require('./outreachMessageEvaluation');
const { isAuthorizedOutboundSenderResolution } = require('../utils/aoCommunicationIdentity');
const { GovernedOutboundStore } = require('./governedOutboundStore');

async function loadProgram(pool, programId, tenantId) {
  const row = (await pool.query(
    'SELECT * FROM acquisition_outbound_programs WHERE id=$1 AND tenant_id=$2',
    [programId, tenantId],
  )).rows[0];
  if (!row) return null;
  return { ...row, policy: typeof row.policy === 'string' ? JSON.parse(row.policy) : row.policy };
}

async function loadReplacementCanaryPrimaryItem(pool, { tenantId, programId, supersedeEnvelopeId }) {
  const envelope = (await pool.query(
    `SELECT * FROM acquisition_outbound_envelopes
     WHERE tenant_id=$1 AND program_id=$2 AND status='frozen' AND approval_id IS NULL
     ORDER BY created_at DESC LIMIT 1`,
    [tenantId, programId],
  )).rows[0];
  if (!envelope || envelope.id === supersedeEnvelopeId) return null;
  if (typeof envelope.manifest === 'string') envelope.manifest = JSON.parse(envelope.manifest);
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

async function composeGovernedItemSnapshot({
  pool,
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
    companyId: String(item.company_id || prospect?.company_id || ''),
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
  return { ok: true, snapshot, evaluation, message: result.message };
}

async function recomposeFrozenItemSnapshot(opts) {
  const { pool } = opts;
  const composed = await composeGovernedItemSnapshot(opts);
  if (!composed.ok) return composed;
  await pool.query(
    'UPDATE acquisition_outbound_items SET snapshot=$2::jsonb WHERE id=$1',
    [opts.item.id, JSON.stringify(composed.snapshot)],
  );
  return composed;
}

async function findNextPursueCandidate(pool, tenantId, { excludeCandidateIds = [] } = {}) {
  const exclude = new Set(excludeCandidateIds.map(String));
  const pursueRows = (await pool.query(
    `SELECT candidate_id, disposition, record, record_hash, decided_at
     FROM acquisition_candidate_decisions
     WHERE tenant_id=$1 AND disposition='pursue'
     ORDER BY decided_at DESC`,
    [tenantId],
  )).rows;
  for (const row of pursueRows) {
    const candidateId = String(row.candidate_id);
    if (exclude.has(candidateId)) continue;
    const evidence = row.record?.evidence || [];
    if (!hasSubstantiveBuyerEvidence(evidence)) continue;
    const prospect = (await pool.query(
      `SELECT p.*, c.name AS company_name, c.industry
       FROM prospects p LEFT JOIN companies c ON c.id=p.company_id
       WHERE p.id::text=$1 OR p.id=$1::uuid LIMIT 1`,
      [candidateId],
    )).rows[0];
    if (!prospect?.email) continue;
    return { candidateId, decision: row, prospect };
  }
  const inventory = (await pool.query(
    `SELECT p.*, c.name AS company_name, c.industry
     FROM prospects p
     LEFT JOIN companies c ON c.id=p.company_id
     WHERE p.client_id=$1 AND COALESCE(p.do_not_contact, false)=false
     ORDER BY p.icp_score DESC NULLS LAST
     LIMIT 25`,
    [Number(tenantId)],
  )).rows;
  for (const prospect of inventory) {
    const candidateId = String(prospect.id);
    if (exclude.has(candidateId)) continue;
    let decision = await latestDecision(pool, { tenantId, candidateId });
    if (!decision) {
      decision = await requalifyHistoricalCandidate(pool, {
        tenantId,
        candidateId,
        crm: prospect,
      });
    }
    if (!decision || decision.disposition !== 'pursue') continue;
    const evidence = decision.record?.evidence || [];
    if (!hasSubstantiveBuyerEvidence(evidence)) continue;
    return { candidateId, decision, prospect };
  }
  return null;
}

async function buildGovernedCanaryManifestEntry(pool, {
  tenantId,
  programId,
  clientId,
  candidateId,
  prospect,
  decision,
  revision,
}) {
  const clientSender = (await pool.query(
    'SELECT name, sender_email, sending_domain FROM clients WHERE id=$1',
    [clientId],
  )).rows[0];
  const { resolveOutboundSenderForProspect } = require('../utils/aoCommunicationIdentity');
  const senderResolution = await resolveOutboundSenderForProspect(pool, {
    assignedAoId: prospect?.assigned_ao_id,
    tenantId,
    fallbackSender: clientSender ? {
      senderEmail: clientSender.sender_email,
      senderName: clientSender.name,
      sendingDomain: clientSender.sending_domain,
    } : null,
  });
  if (!isAuthorizedOutboundSenderResolution(senderResolution)) {
    return { ok: false, code: 'sender_unauthorized', reason: senderResolution?.reason };
  }
  const bouncer = await ensureProspectBouncerVerification(pool, prospect, { tenantId });
  if (!bouncer.ok) {
    return { ok: false, code: 'bouncer_not_fresh', refresh: bouncer.refresh };
  }
  const prospectRow = bouncer.prospect;
  const stubItem = {
    candidate_id: candidateId,
    prospect_id: prospectRow.id,
    company_id: prospectRow.company_id,
  };
  const composed = await composeGovernedItemSnapshot({
    pool,
    tenantId,
    item: stubItem,
    prospect: prospectRow,
    qualification: decision,
    sender: senderResolution.sender,
  });
  if (!composed.ok) return composed;
  const email = String(prospectRow.email || '').trim().toLowerCase();
  return {
    ok: true,
    entry: {
      candidateId: String(candidateId),
      prospectId: String(prospectRow.id),
      companyId: String(prospectRow.company_id || ''),
      email,
      message: composed.snapshot.message,
      sender: composed.snapshot.sender,
      revision,
      qualificationRecordHash: decision.record_hash,
      governedPaige: composed.snapshot.governedPaige,
    },
    bouncer,
    sender: senderResolution,
  };
}

async function continueAfterRejectedCanaryItem(pool, {
  tenantId,
  programId,
  clientId,
  envelope,
  rejectedItem,
  qualification,
}) {
  const store = new GovernedOutboundStore(pool, tenantId);
  const rejectCode = qualification?.code
    || (qualification?.disqualifiers || []).join(',')
    || qualification?.disposition
    || 'rejected';
  await store.finish(rejectedItem, 'suppressed', `qualification_reject:${rejectCode}`);

  const program = await loadProgram(pool, programId, tenantId);
  if (!program) return { ok: false, code: 'program_missing' };

  const next = await findNextPursueCandidate(pool, tenantId, {
    excludeCandidateIds: [String(rejectedItem.candidate_id)],
  });
  if (!next) return { ok: false, code: 'no_pursue_candidate' };

  const built = await buildGovernedCanaryManifestEntry(pool, {
    tenantId,
    programId,
    clientId,
    candidateId: next.candidateId,
    prospect: next.prospect,
    decision: next.decision,
    revision: envelope.revision,
  });
  if (!built.ok) return { ok: false, code: built.code, candidateId: next.candidateId, detail: built };

  await store.appendToEnvelope(envelope, [built.entry], envelope.revision, { shadowProgram: program });

  return {
    ok: true,
    retired: {
      itemId: rejectedItem.id,
      candidateId: rejectedItem.candidate_id,
      reason: `qualification_reject:${rejectCode}`,
    },
    next: {
      candidateId: next.candidateId,
      prospectId: next.prospect.id,
      company: next.prospect.company_name,
      email: next.prospect.email,
    },
    bouncer: built.bouncer,
    sender: built.sender,
  };
}

async function repairReplacementCanaryAcquisitionPath(pool, {
  tenantId,
  programId,
  clientId,
  supersedeEnvelopeId,
  now = Date.now(),
  _depth = 0,
} = {}) {
  let loaded = await loadReplacementCanaryPrimaryItem(pool, { tenantId, programId, supersedeEnvelopeId });
  if (!loaded?.envelope) return { skipped: true, reason: 'no_replacement_frozen_envelope' };
  if (!loaded.item) return { skipped: true, reason: 'no_pending_items', envelopeId: loaded.envelope.id };

  let prospect = (await pool.query(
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

  let qualification = await ensurePersistedQualification(pool, {
    tenantId,
    programId,
    item: loaded.item,
    prospect,
  });

  let continuation = null;
  if (!qualification.ok && qualification.decision?.disposition === 'reject' && _depth < 1) {
    continuation = await continueAfterRejectedCanaryItem(pool, {
      tenantId,
      programId,
      clientId,
      envelope: loaded.envelope,
      rejectedItem: loaded.item,
      qualification: qualification.decision,
    });
    if (continuation.ok) {
      return repairReplacementCanaryAcquisitionPath(pool, {
        tenantId,
        programId,
        clientId,
        supersedeEnvelopeId,
        now,
        _depth: _depth + 1,
      });
    }
  }

  const qualificationRejected = !qualification.ok
    && ['reject', 'defer'].includes(String(qualification.decision?.disposition || ''));
  const bouncer = (qualificationRejected || (continuation && !continuation.ok))
    ? {
      ok: false,
      skipped: true,
      code: 'bouncer_skipped_qualification_gate',
      refresh: { skipped: true, code: qualificationRejected ? 'qualification_rejected' : 'no_pursue_candidate' },
    }
    : await ensureProspectBouncerVerification(pool, prospect, { tenantId, now });
  const paige = qualification.ok
    ? await recomposeFrozenItemSnapshot({
      pool,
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
    continuation,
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
  findNextPursueCandidate,
  continueAfterRejectedCanaryItem,
  repairReplacementCanaryAcquisitionPath,
};