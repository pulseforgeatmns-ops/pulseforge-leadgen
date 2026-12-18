'use strict';

// Operator-only. No send, verification, broad history import or direct SQL writes.
// Only the protected exact-canary receipt can select a message for recovery.
const origin = 'https://pulseforge-api-migration.onrender.com';
const canonical = '/api/webhooks/brevo';
const service = 'srv-dbtgtp3bc2fs73f5ukr0';
const key = id => String(id || '').trim().replace(/^<([^<>]+)>$/, '$1');
function need(ok, stage) {
  if (!ok) throw Object.assign(Error('Check failed'), { stage });
}

async function post(path, token, event, request) {
  const headers = { 'content-type':'application/json' };
  if (token) headers.authorization = 'Bearer ' + token;
  if (!event) headers['x-pulseforge-webhook-check'] = '1';
  return request(origin + path, { method:'POST', redirect:'error', headers,
    body:JSON.stringify(event || {}), signal:AbortSignal.timeout(15000) });
}

async function probe(token, request = fetch) {
  need(/^[A-Za-z0-9._~+/-]{32,}=*$/.test(token || ''), 'missing_or_invalid_token');
  const checks = {};
  for (const path of [canonical, '/webhooks/brevo']) {
    const denied = await post(path, null, null, request);
    need(denied.status === 401, 'missing_auth_not_denied');
    const verified = await post(path, token, null, request);
    need(verified.status === 204, 'auth_not_verified');
    checks[path] = { missing:denied.status, authenticated:verified.status };
  }
  return checks;
}

// Date.parse alone rolls invalid days into the next month. Check the
// provider's local calendar before applying the supplied UTC offset.
function validTimestamp(value) {
  if (typeof value !== 'string') return false;
  const parts = /^(\d{4})-(\d{2})-(\d{2})T([01]\d|2[0-3]):[0-5]\d:[0-5]\d(?:\.\d+)?(?:Z|[+-](?:[01]\d|2[0-3]):[0-5]\d)$/.exec(value);
  if (!parts) return false;
  const year = Number(parts[1]), month = Number(parts[2]), day = Number(parts[3]);
  const leap = year % 4 === 0 && (year % 100 !== 0 || year % 400 === 0);
  const days = [0,31,leap ? 29 : 28,31,30,31,30,31,31,30,31,30,31];
  return year > 0 && day >= 1 && day <= days[month] && Number.isFinite(Date.parse(value));
}

function selectHistory(events, sent) {
  need(Array.isArray(events) && events.length < 100, 'incomplete_history');
  const found = new Map();
  for (const event of events) {
    if (key(event.messageId) !== key(sent.provider_message_id) ||
        String(event.email || '').trim().toLowerCase() !== sent.email) continue;
    if (!['requests','sent','request','delivered'].includes(event.event)) continue;
    const type = event.event === 'delivered' ? 'delivered' : 'sent';
    need(!event.ts && validTimestamp(event.date), 'provider_timestamp');
    need((!event.from || event.from.trim().toLowerCase() === sent.sender) &&
      (!event.subject || event.subject === sent.subject) &&
      !event.templateId && !event.campaignId && !event.template_id && !event.campaign_id,
      'provider_attribution');
    // Preserve the original record exactly, including the API's "requests" name.
    if (!found.has(type)) found.set(type,event);
  }
  need(found.size === 2, 'provider_evidence_incomplete');
  return found;
}

async function readReceipt(pool, expected) {
  const c = await pool.connect();
  try {
    await c.query('BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY');
    await c.query("SET LOCAL statement_timeout='15s'; SET LOCAL lock_timeout='2s'");
    const {rows:[target]} = await c.query(`SELECT current_database()='pulseforge_production'
      AND current_user='pulseforge_runtime' AND session_user=current_user AS ok`);
    need(target.ok, 'database');
    const r = await require('../services/governedOutbound')
      .productionService(c,{tenantId:'10'}).exactCanary('receipt');
    need(r.accepted && r.attempts === 1 && r.canonicalSends === 1 && r.executionId === expected &&
      r.authority === 'consumed' && r.programMode === 'paused' && r.retryAllowed === false,
      'exact_receipt');
    const {rows} = await c.query(`SELECT a.id,a.tenant_id,a.mission_id,e.program_id,a.provider_message_id,
        a.prospect_id,e.id AS envelope_id,i.id AS item_id,i.prospect_id AS crm_id,
        lower(btrim(a.payload->>'email')) email, lower(a.payload->>'senderEmail') sender,
        a.payload->>'subject' subject, a.sent_at,
        (SELECT count(*)::int FROM acquisition_mission_provider_events p
          WHERE p.tenant_id=a.tenant_id AND p.execution_record_id=a.id AND p.mission_id=a.mission_id
          AND p.prepared_artifact_revision=a.prepared_artifact_revision AND p.provider='brevo'
          AND p.provider_message_id=a.provider_message_id AND p.event_type='sent') linked_acceptances,
        (SELECT count(*)::int FROM acquisition_mission_provider_events p
          WHERE p.tenant_id=a.tenant_id AND p.execution_record_id=a.id AND p.mission_id=a.mission_id
          AND p.prepared_artifact_revision=a.prepared_artifact_revision AND p.provider='brevo'
          AND p.provider_message_id=a.provider_message_id AND p.event_type='delivered') linked_deliveries
      FROM acquisition_mission_outbound_executions a
      JOIN acquisition_outbound_envelopes e ON e.tenant_id=a.tenant_id AND e.mission_id=a.mission_id
        AND e.revision=a.prepared_artifact_revision AND e.approval_id=a.execution_approval_contribution_id
      JOIN acquisition_outbound_items i ON i.tenant_id=e.tenant_id AND i.envelope_id=e.id
        AND i.candidate_id=a.prospect_id AND i.provider_message_id=a.provider_message_id
        AND lower(btrim(i.email))=lower(btrim(a.payload->>'email')) AND i.status='sent'
      WHERE a.id=$1 AND a.tenant_id='10' AND a.provider='brevo' AND a.status='sent'
        AND a.provider_message_id=$2 AND a.execution_approval_contribution_id=$3`,
    [expected,r.brevoMessageId,r.approvalId]);
    need(rows.length===1 && rows[0].sent_at && rows[0].subject && rows[0].sender,'execution_binding');
    need(r.contentDigest && r.executionIdentity && r.revision && r.approvalId &&
      [0,1].includes(r.events.accepted) && [0,1].includes(r.events.delivered) &&
      rows[0].linked_deliveries === r.events.delivered &&
      rows[0].linked_acceptances === r.events.accepted, 'receipt_evidence');
    return { receipt:r, sent:rows[0] };
  } finally {
    try { await c.query('ROLLBACK'); } finally { c.release(); }
  }
}

async function recover(pool, expected, token, apiKey, request = fetch) {
  need(apiKey && apiKey !== token, 'provider_credential');
  const { receipt, sent } = await readReceipt(pool,expected);
  // Each read owns a short snapshot. Never hold it across either transport.
  let previous = receipt.events;
  async function refresh() {
    const current = await readReceipt(pool,expected);
    const stable = ['executionId','executionIdentity','brevoMessageId','approvalId','revision','contentDigest'];
    const binding = ['id','tenant_id','mission_id','program_id','provider_message_id','prospect_id',
      'envelope_id','item_id','crm_id','email','sender','subject'];
    need(stable.every(k => current.receipt[k] === receipt[k]) &&
      binding.every(k => current.sent[k] === sent[k]) &&
      +current.sent.sent_at === +sent.sent_at &&
      current.receipt.events.accepted >= previous.accepted &&
      current.receipt.events.delivered >= previous.delivered, 'receipt_changed');
    previous = current.receipt.events;
    return current;
  }
  const day = sent.sent_at.toISOString().slice(0,10);
  const url = new URL('https://api.brevo.com/v3/smtp/statistics/events');
  url.search = new URLSearchParams({messageId:sent.provider_message_id,
    email:sent.email,startDate:day,endDate:day,limit:'100'});
  const response = await request(url, { method:'GET', redirect:'error',
    headers:{'api-key':apiKey,accept:'application/json'}, signal:AbortSignal.timeout(15000) });
  need(response.status === 200,'provider_history');
  const history = selectHistory((await response.json()).events,sent);
  for (const [type, event] of history) {
    const current = await refresh();
    if (current.receipt.events[type === 'sent' ? 'accepted' : 'delivered'] === 1) continue;
    const result = await post(canonical,token,event,request);
    need(result.status === 200 && (await result.json()).ok === true,'ingestion');
  }
  const {receipt:after,sent:link} = await refresh();
  need(after.brevoMessageId===receipt.brevoMessageId && after.approvalId===receipt.approvalId &&
    after.revision===receipt.revision && after.contentDigest===receipt.contentDigest &&
    link.linked_deliveries===1 && after.delivery==='delivered' && after.events.sends===1 &&
    after.events.delivered===1 && after.events.accepted===1,'reconciliation');
  return {receipt:after, program:link.program_id, mission:link.mission_id,
    template:'exact_copy', providerTemplateId:history.get('sent').templateId || null,
    linkedDeliveries:link.linked_deliveries, deliveredAt:history.get('delivered').date};
}

async function main() {
  const [mode, sha, expected, ...extra] = process.argv.slice(2);
  const e = process.env;
  need(e.RENDER_SERVICE_ID===service && e.PF_DB_RUNTIME_ROLE==='pulseforge_runtime' &&
    /^[a-f0-9]{40}$/.test(sha) && sha===e.RENDER_GIT_COMMIT && !extra.length &&
    ((mode==='check' && !expected) || (mode==='recover' && /^amo_send_[a-f0-9-]{36}$/.test(expected))),
    'scope');
  const token = e.BREVO_WEBHOOK_TOKEN;
  need(token && token !== e.BREVO_API_KEY && token !== e.BREVO_WEBHOOK_SECRET, 'dedicated_token');
  const endpoints = await probe(token);
  if (mode==='check') return {sha,endpoints};
  const pool = require('../db');
  try { return {sha,endpoints,...await recover(pool,expected,token,e.BREVO_API_KEY)}; }
  finally { await pool.end(); }
}

if (require.main===module) main().then(r=>console.log(JSON.stringify(r))).catch(err=>{
  console.log(JSON.stringify({ stopped:err.stage || 'inspect_receipt', retryAllowed:false }));
  process.exitCode=1;
});
module.exports = { probe, selectHistory, recover };
