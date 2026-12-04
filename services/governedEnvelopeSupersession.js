'use strict';

const { hash, fail } = require('../packages/acquisition-mission/DailyOutboundPolicy');
const { assertGovernedEnvelopeOperator } = require('./governedEnvelopeOperatorAuth');

async function supersedeFrozenEnvelope(store, {
  envelopeId,
  actor,
  approvalRef,
  reason = 'operator_supersede',
  preserveManifest = true,
} = {}) {
  if (!store?.pool) fail('store_required');
  if (!envelopeId || !actor?.id) fail('supersede_inputs_required');
  const ref = approvalRef != null ? String(approvalRef).trim() : '';
  if (!ref) fail('supersede_approval_ref_required');
  const db = await store.pool.connect();
  try {
    await db.query('BEGIN');
    await assertGovernedEnvelopeOperator(db, store, actor);
    const envelope = (await db.query(
      `SELECT * FROM acquisition_outbound_envelopes
       WHERE id = $1 AND tenant_id = $2 FOR UPDATE`,
      [envelopeId, store.tenantId],
    )).rows[0];
    if (!envelope) fail('envelope_not_found');
    if (envelope.status !== 'frozen') fail('envelope_not_frozen');
    if (envelope.approval_id) fail('envelope_already_authorized');
    const items = (await db.query(
      `SELECT * FROM acquisition_outbound_items WHERE envelope_id = $1 FOR UPDATE`,
      [envelopeId],
    )).rows;
    const blocking = items.filter((row) => row.status !== 'pending' || row.attempted_at);
    if (blocking.length) fail('envelope_not_supersedeable');
    await db.query(
      `UPDATE acquisition_outbound_items
       SET status = 'suppressed', reason = $2
       WHERE envelope_id = $1 AND status = 'pending'`,
      [envelopeId, reason],
    );
    await db.query(
      `UPDATE acquisition_outbound_envelopes
       SET status = 'cancelled'
       WHERE id = $1 AND status = 'frozen' AND approval_id IS NULL`,
      [envelopeId],
    );
    const payload = {
      envelopeId,
      programId: envelope.program_id,
      actor: String(actor.id),
      approvalRef: ref,
      reason,
      previousManifestHash: envelope.manifest_hash,
      previousRevision: envelope.revision,
      preservedManifest: preserveManifest ? envelope.manifest : null,
      itemIds: items.map((row) => row.id),
    };
    await store.event('envelope_superseded', [envelopeId, hash(payload)], {
      programId: envelope.program_id,
      envelopeId,
      localDay: envelope.local_day,
      ...payload,
      sameDayReplacementEligible: true,
    }, db);
    await db.query('COMMIT');
    return {
      superseded: true,
      envelopeId,
      itemCount: items.length,
      localDay: envelope.local_day,
      programId: envelope.program_id,
      sameDayReplacementEligible: true,
      payload,
    };
  } catch (error) {
    await db.query('ROLLBACK');
    throw error;
  } finally {
    db.release();
  }
}

module.exports = {
  supersedeFrozenEnvelope,
};