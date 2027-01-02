'use strict';

const { createHash, createHmac, timingSafeEqual } = require('node:crypto');
const { decide } = require('../utils/tenantPilotPolicy');

// This separate permission never admits a prospect to the CRM working set,
// changes a review flag, or authorizes a call provider. There is no grant API.
const PROSPECT = '414fe554-a651-42aa-a211-32b52e8989d0';

function enabled(actor, sessionID) {
  return process.env.PF_AO_WORKSPACE === '1' && process.env.PF_AO_ONE_TIME_PHONE === '10/24'
    && actor?.clientId === 10 && actor.aoUserId === 24 && actor.acting === false
    && typeof sessionID === 'string' && !!sessionID && decide(10, 'outbound').allowed;
}

// Only the reviewed, undecided record qualifies. A positive hold always wins.
// Version changes, including a number or owner changing away and back, invalidate
// the decision. Lock again at confirmation, then check conflicts on a fresh snapshot.
async function eligible(db, sessionID, lock) {
  const { rows } = await db.query(`
    SELECT g.approval_id, g.approved_at::text AS version, g.phone_digest, p.phone,
           g.prospect_version, g.company_version,
           c.name, c.id AS company_id
    FROM public.ao_one_time_phone g
    JOIN public.prospects p ON p.id=g.prospect_id AND p.client_id=g.client_id
      AND p.assigned_ao_id=g.ao_id AND p.xmin::text=g.prospect_version
    JOIN public.companies c ON c.id=p.company_id AND c.client_id=p.client_id
      AND c.id=g.company_id AND c.xmin::text=g.company_version
    JOIN public.users u ON u.id=g.ao_id AND u.client_id=g.client_id
    JOIN public.users reviewer ON reviewer.id=g.approved_by AND reviewer.client_id=g.client_id
    WHERE g.prospect_id=$1 AND g.client_id=10 AND g.ao_id=24
      AND g.consumed_at IS NULL AND g.revoked_at IS NULL
      AND g.approved_at<=clock_timestamp() AND clock_timestamp()<g.expires_at
      AND reviewer.active IS TRUE AND reviewer.role IN ('admin','manager')
      AND u.active IS TRUE AND u.role='ao' AND u.ao_operational_status='active'
      AND p.ao_outreach_review_required IS NULL AND p.ao_call_suppressed IS FALSE
      AND p.do_not_contact IS FALSE AND p.is_synthetic IS FALSE
      AND p.ao_paused IS FALSE AND p.ao_review_bucket IS NULL AND p.help_requested IS FALSE
      AND p.ao_current_status='call_attempted' AND p.ao_next_action='call'
      AND p.disposition_status='active' AND p.prospect_motion='HYBRID'
      AND NULLIF(btrim(p.ao_disqualification_reason),'') IS NULL
      AND p.last_reply_at IS NULL AND p.callback_at IS NULL AND p.email IS NULL
    ${lock ? 'FOR UPDATE OF g FOR SHARE OF p,c,u,reviewer' : ''}`, [PROSPECT]);
  if (rows.length !== 1) return null;
  const grant = rows[0];
  const phone = String(grant.phone || '').replace(/[ ().-]/g, '');
  if (!/^(?:\+?1)?[2-9]\d{2}[2-9]\d{6}$/.test(phone) || !grant.name) return null;
  const digits = phone.slice(-10);
  if (createHash('sha256').update(digits).digest('hex') !== grant.phone_digest) return null;

  const conflict = await db.query(`SELECT 1 WHERE
    EXISTS (SELECT 1 FROM prospects p WHERE p.client_id=10 AND p.id::text<>$1
      AND (p.company_id::text=$2 OR right(regexp_replace(p.phone,'[^0-9]','','g'),10)=$3))
    OR EXISTS (SELECT 1 FROM companies WHERE client_id=10 AND id::text<>$2
      AND lower(btrim(name))=lower(btrim($4)))
    OR EXISTS (SELECT 1 FROM ao_leads WHERE client_id=10 AND
      (crm_prospect_id::text=$1 OR lower(btrim(business_name))=lower(btrim($4))))
    OR EXISTS (SELECT 1 FROM setter_callbacks WHERE client_id=10 AND prospect_id::text=$1)
    OR EXISTS (SELECT 1 FROM ao_prospect_tasks WHERE client_id=10 AND prospect_id::text=$1
      AND status IN ('open','in_progress'))
    OR EXISTS (SELECT 1 FROM acquisition_outbound_items WHERE tenant_id='10'
      AND (prospect_id::text=$1 OR company_id::text=$2))
    OR EXISTS (SELECT 1 FROM acquisition_outbound_lifecycle WHERE tenant_id='10'
      AND (prospect_id::text=$1 OR company_id::text=$2))
    OR EXISTS (SELECT 1 FROM anchor_email_quarantines WHERE tenant_id='10'
      AND (prospect_id::text=$1 OR company_id::text=$2))
    OR EXISTS (SELECT 1 FROM acquisition_mission_outbound_executions
      WHERE tenant_id='10' AND prospect_id::text=$1)
    OR EXISTS (SELECT 1 FROM acquisition_outbound_replies WHERE tenant_id='10' AND prospect_id::text=$1)
    OR EXISTS (SELECT 1 FROM email_events WHERE client_id=10 AND prospect_id::text=$1)
    OR EXISTS (SELECT 1 FROM tenant_outreach_messages WHERE tenant_id='10' AND prospect_id::text=$1)
    OR EXISTS (SELECT 1 FROM tenant_outreach_scheduled_sends WHERE tenant_id='10' AND prospect_id::text=$1)
    OR EXISTS (SELECT 1 FROM tenant_outreach_suppressions WHERE tenant_id='10' AND revoked_at IS NULL
      AND (strpos(contact_ref::text,$1)>0 OR strpos(metadata::text,$1)>0
        OR right(regexp_replace(contact_ref::text,'[^0-9]','','g'),10)=$3))
    OR EXISTS (SELECT 1 FROM public.ao_one_time_phone a WHERE a.prospect_id::text=$1 AND (
      EXISTS (SELECT 1 FROM touchpoints t WHERE t.client_id=10 AND t.prospect_id=a.prospect_id
        AND t.created_at >= a.verified_at)
      OR EXISTS (SELECT 1 FROM ao_prospect_activity v WHERE v.tenant_id=10 AND v.prospect_id=a.prospect_id
        AND v.created_at >= a.verified_at)))`,
  [PROSPECT, grant.company_id, digits, grant.name]);
  if (conflict.rows.length) return null;
  const token = createHmac('sha256', grant.approval_id)
    .update(JSON.stringify([sessionID, grant.version, PROSPECT, grant.company_id, grant.phone_digest,
      grant.prospect_version, grant.company_version])).digest('hex');
  return { token, name: grant.name, id: grant.approval_id, tel: 'tel:+1' + digits };
}

async function preview(pool, actor, sessionID) {
  if (!enabled(actor, sessionID)) return null;
  try {
    const grant = await eligible(pool, sessionID, false);
    return grant && { name: grant.name, token: grant.token };
  } catch {
    // Optional preparation may be absent. The normal workspace must still load.
    return null;
  }
}

async function redeem(pool, actor, sessionID, body) {
  if (!enabled(actor, sessionID) || body?.confirm !== true || Object.keys(body).length !== 2
      || typeof body.token !== 'string' || !/^[0-9a-f]{64}$/.test(body.token)) return null;
  const db = await pool.connect();
  let discard = false;
  try {
    await db.query('BEGIN');
    await db.query("SET LOCAL lock_timeout='3s'");
    await db.query("SET LOCAL statement_timeout='5s'");
    const grant = await eligible(db, sessionID, true);
    if (!grant || !timingSafeEqual(Buffer.from(body.token), Buffer.from(grant.token))) {
      await db.query('ROLLBACK');
      return null;
    }
    const used = await db.query(`UPDATE public.ao_one_time_phone SET consumed_at=clock_timestamp()
      WHERE prospect_id=$1 AND approval_id=$2 AND consumed_at IS NULL AND revoked_at IS NULL
        AND approved_at<=clock_timestamp() AND clock_timestamp()<expires_at RETURNING prospect_id`,
    [PROSPECT, grant.id]);
    if (used.rowCount !== 1) {
      await db.query('ROLLBACK');
      return null;
    }
    await db.query('COMMIT');
    return grant.tel;
  } catch (err) {
    discard = true;
    await db.query('ROLLBACK').catch(() => {});
    throw err;
  } finally {
    db.release(discard);
  }
}

module.exports = { preview, redeem };
