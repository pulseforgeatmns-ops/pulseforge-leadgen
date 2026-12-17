'use strict';
const { anchorOutreachReviewSql } = require('../utils/anchorOutreachReview');

/**
 * SPEC-117 — build an inbox intelligence snapshot from live client data.
 */

const { getWarmupProgress, resolveWarmupDailyCap } = require('../utils/sendWarmup');
const { localDateOf } = require('../packages/emmett-outbound');
const { authenticationFromVerificationState } = require('../packages/emmett-outbound/AuthEvidence');
const { ensureSenderIdentityEventSchema } = require('../utils/emailEventIdentitySchema');

function pct(part, whole) {
  const w = Number(whole || 0);
  if (w <= 0) return 0;
  return Number(part || 0) / w;
}

function daysBetween(from, now) {
  if (!from) return 0;
  const start = from instanceof Date ? from : new Date(from);
  if (Number.isNaN(start.getTime())) return 0;
  return Math.max(0, (now.getTime() - start.getTime()) / 86400000);
}

async function querySafe(pool, sql, params, fallback) {
  try {
    return await pool.query(sql, params);
  } catch (err) {
    if (err.code === '42P01' || err.code === '42703') return fallback;
    throw err;
  }
}

/** Event types that prove a send was launched/accepted (Brevo request/sent/delivered). */
const FIRST_SEND_EVENT_TYPES = ['sent', 'delivered'];

/**
 * Resolve inbox age from durable operational evidence — independent of reputation windows.
 * Precedence: first_send → warmup_start_date → created_at → safe default.
 */
function resolveInboxAge({ firstSentAt, warmupStartDate, createdAt, now, fallbackAgeDays = 0 }) {
  if (firstSentAt) {
    return {
      inboxAgeDays: Math.round(daysBetween(firstSentAt, now)),
      inboxAgeSource: 'first_send',
      inboxAgeAnchor: firstSentAt,
    };
  }
  if (warmupStartDate) {
    return {
      inboxAgeDays: Math.round(daysBetween(warmupStartDate, now)),
      inboxAgeSource: 'warmup_start_date',
      inboxAgeAnchor: warmupStartDate,
    };
  }
  if (createdAt) {
    return {
      inboxAgeDays: Math.round(daysBetween(createdAt, now)),
      inboxAgeSource: 'created_at',
      inboxAgeAnchor: createdAt,
    };
  }
  return {
    inboxAgeDays: Math.max(0, Number(fallbackAgeDays || 0)),
    inboxAgeSource: 'default',
    inboxAgeAnchor: null,
  };
}

/**
 * All-time first operational send for a tenant-scoped sending identity.
 * Scoped to client_id today; opts.inboxId reserved for future multi-inbox narrowing.
 */
async function queryFirstOperationalSendAt(pool, clientId, _opts = {}) {
  const res = await querySafe(
    pool,
    `SELECT MIN(event_at) AS first_sent_at
       FROM email_events
      WHERE client_id = $1
        AND event_type = ANY($2::text[])
        AND COALESCE(sender_identity_status, 'match') <> 'mismatch'`,
    [clientId, FIRST_SEND_EVENT_TYPES],
    { rows: [{ first_sent_at: null }] }
  );
  return res.rows[0]?.first_sent_at || null;
}

async function buildInboxSnapshot(clientId, opts = {}) {
  // Explicit preparation-only callers may require preinitialized, fail-closed
  // telemetry. The legacy default keeps its historical schema/fallback behavior.
  const pool = opts.strictReadOnly === true ? { async query(...args) {
    try { return await opts.pool.query(...args); }
    catch (cause) { throw Object.assign(new Error('emmett_telemetry_unavailable'), { code: 'emmett_telemetry_unavailable', cause }); }
  } } : opts.pool;
  const now = opts.now instanceof Date ? opts.now : new Date(opts.now || Date.now());
  const timeZone = opts.timeZone || 'America/New_York';
  const tenantId = String(clientId);
  const localDate = opts.localDate || localDateOf(now, timeZone);
  if (pool && opts.skipEnsure !== true) {
    try {
      await ensureSenderIdentityEventSchema(pool);
    } catch (_) {
      /* mock or pre-migration pools may not support ALTER */
    }
  }

  const clientRes = await querySafe(
    pool,
    `SELECT id, sender_email, sending_domain, created_at, warmup_start_date, autosend_enabled
     FROM clients WHERE id = $1`,
    [clientId],
    { rows: [] }
  );
  const client = clientRes.rows[0] || { id: clientId };

  // One Brevo request can have several recipients and many webhook rows.
  // Keep lifecycle flags independent of arrival order. Unattributed events
  // remain visible as raw counts, never as inferred message identities.
  const events = await querySafe(
    pool,
    lifecycleSql(),
    [clientId],
    { rows: [] }
  );
  const stats = events.rows[0] || {};

  const firstSentAt = await queryFirstOperationalSendAt(pool, clientId, {
    inboxId: opts.inboxId || null,
  });

  const todayRes = await querySafe(
    pool,
    `SELECT COUNT(*)::int AS sent_today
       FROM agent_log
      WHERE agent_name = 'emmett'
        AND action = 'email_sent'
        AND client_id = $1
        AND (ran_at AT TIME ZONE $3)::date = $2::date`,
    [clientId, localDate, timeZone],
    { rows: [{ sent_today: 0 }] }
  );

  const yesterdayRes = await querySafe(
    pool,
    `SELECT COUNT(*)::int AS sent_yesterday
       FROM agent_log
      WHERE agent_name = 'emmett'
        AND action = 'email_sent'
        AND client_id = $1
        AND (ran_at AT TIME ZONE $3)::date = ($2::date - INTERVAL '1 day')`,
    [clientId, localDate, timeZone],
    { rows: [{ sent_yesterday: 0 }] }
  );

  const avgRes = await querySafe(
    pool,
    `SELECT COALESCE(AVG(daily_count), 0)::float AS historical_daily_avg
       FROM (
         SELECT COUNT(*)::int AS daily_count
           FROM agent_log
          WHERE agent_name = 'emmett'
            AND action = 'email_sent'
            AND client_id = $1
            AND ran_at >= NOW() - INTERVAL '14 days'
          GROUP BY (ran_at AT TIME ZONE $2)::date
       ) days`,
    [clientId, timeZone],
    { rows: [{ historical_daily_avg: 0 }] }
  );

  let warmupProgress = { activeSendDays: 0, reset: true };
  try {
    warmupProgress = await getWarmupProgress(pool, clientId, 7, now);
  } catch (error) {
    if (opts.strictReadOnly === true) throw error;
    warmupProgress = { activeSendDays: 0, reset: true };
  }

  const warmupStages = opts.warmupStages || [];
  const warmupCap = resolveWarmupDailyCap(warmupStages, warmupProgress.activeSendDays);
  let warmupStatus = 'none';
  if (warmupStages.length) {
    if (warmupProgress.reset) warmupStatus = 'warming';
    else if (warmupCap && warmupCap < (opts.providerCeiling || 50)) warmupStatus = 'warming';
    else warmupStatus = 'healthy';
  } else if (Number(warmupProgress.activeSendDays || 0) >= 14) {
    warmupStatus = 'healthy';
  }

  const { inboxAgeDays, inboxAgeSource, inboxAgeAnchor } = resolveInboxAge({
    firstSentAt,
    warmupStartDate: client.warmup_start_date,
    createdAt: client.created_at,
    now,
    fallbackAgeDays: opts.inboxAgeDays,
  });

  const auth = opts.authentication
    || (opts.verificationState
      ? authenticationFromVerificationState(opts.verificationState)
      : null)
    || {
      spf: Boolean(client.sending_domain),
      dkim: Boolean(client.sending_domain),
      dmarc: client.sending_domain ? 'none' : false,
    };

  const sends = Number(stats.sends || 0);
  return {
    tenantId,
    clientId,
    inboxId: client.sender_email || `client-${clientId}`,
    domain: client.sending_domain || null,
    localDate,
    timeZone,
    inboxAgeDays,
    inboxAgeSource,
    inboxAgeAnchor,
    providerCeiling: Number(opts.providerCeiling || 50),
    authentication: auth,
    warmup: {
      status: warmupStatus,
      dailyCap: warmupCap || opts.providerCeiling || 50,
      activeSendDays: warmupProgress.activeSendDays,
      reset: warmupProgress.reset,
    },
    bounceRate: pct(stats.bounces, sends),
    replyRate: pct(stats.replies, sends),
    openRate: pct(stats.opens, sends),
    complaintRate: pct(stats.complaints, sends),
    blacklist: opts.blacklist || { listed: false, sources: [] },
    sentToday: Number(todayRes.rows[0]?.sent_today || 0),
    sentYesterday: Number(yesterdayRes.rows[0]?.sent_yesterday || 0),
    historicalDailyAvg: Number(avgRes.rows[0]?.historical_daily_avg || 0),
    recentSends: sends,
    lifecycle: {
      uniqueSends: sends,
      providerAccepted: Number(stats.accepted || 0),
      delivered: Number(stats.delivered || 0),
      deferred: Number(stats.deferred || 0),
      softBounces: Number(stats.soft_bounces || 0),
      hardBounces: Number(stats.hard_bounces || 0),
      blocked: Number(stats.blocked || 0),
      complaints: Number(stats.complaints || 0),
      uniqueOpens: Number(stats.opens || 0),
      uniqueClicks: Number(stats.clicks || 0),
      uniqueReplies: Number(stats.replies || 0),
      missingProviderIdEvents: Number(stats.missing_id || 0),
      missingRecipientEvents: Number(stats.missing_recipient || 0),
    },
    // Never turn an unmeasurable adverse signal into a clean zero rate.
    governorEmergency: !events.rows.length || stats.unresolved_risk === true ||
      (sends === 0 && (stats.complaints > 0 || stats.bounces > 0)),
    operatorOverride: opts.operatorOverride || null,
    replyByWeekday: opts.replyByWeekday || {},
  };
}

async function loadQueueProspects(clientId, pool, limit = 80) {
  const res = await querySafe(
    pool,
    `SELECT
        p.id, p.email, p.vertical, p.icp_score, p.do_not_contact,
        c.name AS company,
        (
          SELECT MAX(t.created_at)
            FROM touchpoints t
           WHERE t.prospect_id = p.id
             AND t.client_id = p.client_id
             AND t.action_type IN ('open','email_opened','click','email_clicked','hot_flag','inbound_reply')
        ) AS buying_signal_at
      FROM prospects p
      LEFT JOIN companies c ON c.id = p.company_id AND c.client_id = p.client_id
      WHERE p.client_id = $1
        AND COALESCE(p.do_not_contact, FALSE) = FALSE
        AND COALESCE((to_jsonb(p)->>'ao_outreach_review_required')::boolean,false) = false AND ${anchorOutreachReviewSql('p')}
        AND p.email IS NOT NULL AND p.email <> ''
        AND p.status IN ('cold','contacted','warm')
      ORDER BY p.icp_score DESC NULLS LAST
      LIMIT $2`,
    [clientId, limit],
    { rows: [] }
  );
  return res.rows.map((row) => ({
    id: row.id,
    email: row.email,
    vertical: row.vertical,
    company: row.company,
    icpScore: Number(row.icp_score || 0),
    maxPriority: Number(row.icp_score || 0) / 100,
    buyingSignalAt: row.buying_signal_at,
    expectedResponse: row.buying_signal_at ? 0.12 : 0.05,
    dnc: row.do_not_contact === true,
    paige: null,
    contentSource: null,
  }));
}

// Receipts use exactly the snapshot's message identity and lifecycle flags.
// A missing provider ID cannot establish delivery, even to a unique recipient.
function lifecycleSql(oneMessage = false) {
  return `WITH recent AS (
       SELECT client_id, event_type,
              -- Older webhook rows sometimes used the callback UUID as the message ID.
              CASE WHEN brevo_message_id = raw_payload->>'uuid'
                    AND brevo_message_id NOT IN (coalesce(raw_payload->>'messageId',''),
                        coalesce(raw_payload->>'message_id',''),coalesce(raw_payload->>'message-id',''),
                        coalesce(raw_payload->>'Message-ID',''))
                   THEN NULL
                   ELSE NULLIF(btrim(regexp_replace(btrim(brevo_message_id), '^<([^<>]*)>$', '\\1')), '')
              END AS message,
              NULLIF(lower(btrim(recipient_email)), '') AS recipient
         FROM email_events
        WHERE client_id = $1
          ${oneMessage ? 'AND lower(btrim(recipient_email)) = $2' : "AND event_at >= NOW() - INTERVAL '7 days'"}
          AND COALESCE(sender_identity_status, 'match') <> 'mismatch'
     ), messages AS (
       SELECT client_id, message, recipient,
              bool_or(event_type = 'sent') AS accepted,
              bool_or(event_type = 'delivered') AS delivered,
              bool_or(event_type = 'deferred') AS deferred,
              bool_or(event_type = 'hard_bounce') AS hard_bounce,
              bool_or(event_type = 'soft_bounce') AS soft_bounce,
              bool_or(event_type = 'blocked') AS blocked,
              bool_or(event_type IN ('opened','open')) AS opened,
              bool_or(event_type IN ('clicked','click','clicks')) AS clicked,
              bool_or(event_type IN ('replied','reply')) AS replied,
              bool_or(event_type IN ('spam','complaint')) AS complaint
         FROM recent
        WHERE message IS NOT NULL AND recipient IS NOT NULL
          ${oneMessage ? 'AND message = $3' : ''}
        GROUP BY client_id, message, recipient
     )
     SELECT count(*) FILTER (WHERE accepted OR delivered)::int AS sends,
            count(*) FILTER (WHERE accepted)::int AS accepted,
            count(*) FILTER (WHERE delivered)::int AS delivered,
            count(*) FILTER (WHERE deferred)::int AS deferred,
            count(*) FILTER (WHERE hard_bounce)::int AS hard_bounces,
            count(*) FILTER (WHERE soft_bounce)::int AS soft_bounces,
            count(*) FILTER (WHERE blocked)::int AS blocked,
            count(*) FILTER (WHERE hard_bounce OR soft_bounce OR blocked)::int AS bounces,
            count(*) FILTER (WHERE opened)::int AS opens,
            count(*) FILTER (WHERE clicked)::int AS clicks,
            count(*) FILTER (WHERE replied)::int AS replies,
            count(*) FILTER (WHERE complaint)::int AS complaints,
            (SELECT count(*)::int FROM recent WHERE message IS NULL) AS missing_id,
            (SELECT count(*)::int FROM recent WHERE recipient IS NULL) AS missing_recipient,
            EXISTS (SELECT 1 FROM recent WHERE (message IS NULL OR recipient IS NULL)
              AND event_type IN ('spam','complaint','hard_bounce','soft_bounce','blocked')) AS unresolved_risk
       FROM messages`;
}

async function messageLifecycle(db, clientId, email, providerId) {
  const message = String(providerId || '').trim().replace(/^<([^<>]*)>$/, '$1').trim();
  const recipient = String(email || '').trim().toLowerCase();
  if (!message || !recipient || !clientId) throw Error('Missing message identity');
  const { rows: [row] } = await db.query(lifecycleSql(true), [clientId, recipient, message]);
  const { sends, accepted, delivered, deferred, soft_bounces, hard_bounces, blocked,
    complaints, bounces, opens, clicks, replies } = row;
  return { sends, accepted, delivered, deferred, soft_bounces, hard_bounces, blocked,
    complaints, bounces, opens, clicks, replies };
}

module.exports = {
  messageLifecycle,
  buildInboxSnapshot,
  loadQueueProspects,
  resolveInboxAge,
  queryFirstOperationalSendAt,
  FIRST_SEND_EVENT_TYPES,
};
