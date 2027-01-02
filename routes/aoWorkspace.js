'use strict';

const path = require('node:path');
const { getEffectiveActor, getAuthenticatedActor, isImpersonating } = require('../utils/requestIdentity');
const google = require('../services/aoPersonalGoogle');
const oneTimePhone = require('../services/aoOneTimePhone');
const { aoWorkingEligibilitySql } = require('../utils/aoWorkingEligibility');
const { accountIsActive } = require('../utils/aoCrmTypes');
const { isAoEligibleForAssignment, isTransferredReviewAccount } = require('../utils/aoRosterOperational');
const { AO_ACCOUNT_FLAG_REASONS } = require('../utils/aoAccountFlagTypes');

const uuid = /^[a-f\d]{8}-(?:[a-f\d]{4}-){3}[a-f\d]{12}$/i;

function enabled(req) {
  const tony = actor => actor?.role === 'ao' && actor.active !== false &&
    google.personal({clientId:Number(actor.client_id), aoUserId:Number(actor.id)});
  return process.env.PF_AO_WORKSPACE === '1' && !isImpersonating(req) &&
    tony(getAuthenticatedActor(req)) && tony(getEffectiveActor(req));
}

function scope(req) {
  const actor = getEffectiveActor(req);
  const clientId = Number(actor?.client_id);
  const aoUserId = Number(actor?.id);
  if (!enabled(req) || actor.active === false ||
      ![clientId, aoUserId].every(id => Number.isSafeInteger(id) && id > 0)) return null;
  return { clientId, aoUserId, aoUserName: actor.name, acting: isImpersonating(req) };
}

function scopeKey({ clientId, aoUserId, acting }) {
  return [clientId, aoUserId, Number(acting)].join('/');
}

// Command Center supplies priority only. It cannot admit an account or a task.
function project(identity, crm, center) {
  const { clientId, aoUserId } = identity;
  for (const source of [crm, center]) {
    if (String(source.tenant_id) !== String(clientId) ||
        String(source.ao_user.id) !== String(aoUserId) || source.date !== crm.date) {
      throw new Error('Workspace scope changed');
    }
  }
  const mine = row => row.prospect_id && String(row.assigned_ao_id) === String(aoUserId);
  const ranks = new Map(center.sections.priority_accounts.filter(mine).map((row, i) =>
    [row.prospect_id, { order: i, owner: row.next_action_owner, action: row.recommended_first_action }]));
  const active = crm.summary.ao_queue_eligible === true;
  // A reassignment between the two reads must not revive an old CRM snapshot.
  const latest = center.workspaceAccounts;
  const accounts = crm.sections.my_accounts.filter(row =>
    mine(row) && (!latest || latest.has(row.prospect_id))).map(row => {
    const restriction = latest?.get(row.prospect_id);
    const callHeld = restriction?.callHeld === true;
    const rank = ranks.get(row.prospect_id);
    const available = active && !isTransferredReviewAccount(row) &&
      accountIsActive({ ao_current_status: row.current_status, ao_paused: row.ao_paused });
    return {
      canDial: available && !callHeld && restriction?.hasPhone === true,
      id: row.prospect_id, name: row.company_name, segment: row.segment, status: callHeld && row.current_status === 'ready_to_call' ? 'call_restricted' : row.current_status,
      action: callHeld && (!row.next_action || /call/i.test(row.next_action))
        ? 'Review non-call options' : row.next_action || rank?.action || null, due: row.next_action_date,
      overdue: !!row.overdue, today: !!row.due_today, help: row.help_requested,
      why: row.why_account_matters || row.recommended_angle, note: row.latest_note_preview,
      task: row.open_task_id, available, review: row.transferred_review_label,
    };
  });
  const byId = new Map(accounts.map(a => [a.id, a]));
  const order = id => ranks.get(id)?.order ?? Infinity;
  const queue = [...new Set(crm.sections.today_queue.filter(mine).map(r => r.prospect_id))]
    .filter(id => {
      const owner = latest?.get(id)?.owner ?? ranks.get(id)?.owner;
      return byId.get(id)?.available && (!owner || owner === 'ao' || String(owner) === String(aoUserId));
    }).sort((a, b) => order(a) - order(b));
  const conversations = center.sections.conversations_to_continue
    .filter(c => ['active', 'reopened'].includes(c.conversation_status) && c.session_id &&
      c.prospect_id && byId.get(c.prospect_id)?.available)
    .map(c => ({ id: c.prospect_id, session: c.session_id, preview: c.last_message_preview }));
  return {
    scope: scopeKey(identity), owner: String(aoUserId), acting: identity.acting,
    name: crm.ao_user.name, greeting: center.ao_user.greeting, date: crm.date,
    active, accounts, queue, conversations, outcomes: crm.outcomes, nextActions: crm.next_actions,
    reasons: AO_ACCOUNT_FLAG_REASONS.filter(r => r.value !== 'conversation_flag'),
  };
}

// A user-initiated handoff to the local dialer. Never accept a number from the browser.
async function dialTarget(db, identity, prospectId, assertAllowed, buildTelUrl) {
  if (!uuid.test(prospectId)) return null;
  const { clientId, aoUserId } = identity;
  const { rows } = await db.query(`
    SELECT p.phone, p.ao_current_status, p.advisory_stage, p.ao_review_bucket, p.ao_paused
    FROM prospects p JOIN users u ON u.id = p.assigned_ao_id AND u.client_id = p.client_id
    WHERE p.id = $1 AND p.client_id = $2 AND p.assigned_ao_id = $3
      AND u.active IS TRUE AND COALESCE(u.ao_operational_status,'active') = 'active'
      AND ${aoWorkingEligibilitySql('p')}`, [prospectId, clientId, aoUserId]);
  const row = rows[0];
  if (!row || !accountIsActive(row) || isTransferredReviewAccount(row) ||
      !/^\+?[\d ().-]+$/.test(String(row.phone || '').trim())) return null;
  await assertAllowed(db, prospectId, clientId);
  const tel = buildTelUrl(row.phone);
  return /^tel:\+?\d{7,15}$/.test(tel) ? tel : null;
}

// The tab scope is a consistency check only. Authentication and ownership
// remain with the existing route middleware and services.
function checkSession(req, res, next, profile) {
  const identity = scope(req);
  const key = req.headers['x-ao-workspace'];
  if (!identity || !profile || profile.role !== 'ao' || profile.active !== true ||
      Number(profile.id) !== identity.aoUserId || Number(profile.client_id) !== identity.clientId ||
      (key !== undefined && key !== scopeKey(identity)) ||
      (req.method === 'POST' && !isAoEligibleForAssignment(profile))) return res.sendStatus(403);
  res.set('Cache-Control', 'private, no-store');
  return next();
}

// A tab can stay open across reassignment, a new hold or a closed Max session.
// Validate the live record before passing a workspace action to an existing handler.
async function checkAccount(req, res, next, db) {
  if (!req.headers['x-ao-workspace']) return next();
  const route = req.route?.path;
  const brief = route === '/api/max/prospect-brief';
  const ask = route === '/api/max/ask';
  const resume = route === '/api/max/conversations/:id';
  const savedEmail = route === '/api/crm/accounts/:prospectId/followup/drafts';
  if (!(brief || ask || resume || req.params.prospectId)) return next();

  const { clientId, aoUserId } = scope(req);
  const changed = () => res.status(409).json({ code:'AO_WORK_CHANGED' });
  const sessionId = resume ? req.params.id : (ask || brief) && req.body?.session_id;
  let id = req.params.prospectId || req.body?.prospect_id || null;
  try {
    if (sessionId) {
      if (!uuid.test(sessionId)) return changed();
      const { rows } = await db.query(`SELECT prospect_id FROM ao_max_sessions
        WHERE id=$1 AND client_id=$2 AND ao_owner_id=$3 AND mode='conversation'
          AND status IN ('active','reopened') AND completed=false`, [sessionId,clientId,aoUserId]);
      if (!rows.length || (!resume && rows[0].prospect_id !== id)) return changed();
      id = rows[0].prospect_id;
    }
    if (ask && !id) return next(); // General Max thread.
    if (!uuid.test(id) || (ask && !sessionId)) return changed();
    const { rows } = await db.query(`
      SELECT p.ao_paused, p.ao_review_bucket, p.ao_current_status, p.advisory_stage,
        p.ao_call_suppressed, p.is_synthetic, p.ao_outreach_review_required, p.client_id,
        (SELECT t.id FROM ao_prospect_tasks t WHERE t.client_id=p.client_id
          AND t.prospect_id=p.id AND t.assigned_ao_id=p.assigned_ao_id
          AND t.status IN ('open','in_progress') ORDER BY t.created_at DESC LIMIT 1) AS task_id
      FROM prospects p WHERE p.id=$1 AND p.client_id=$2 AND p.assigned_ao_id=$3
        AND ${aoWorkingEligibilitySql('p')}`, [id,clientId,aoUserId]);
    const row = rows[0];
    if (!row || ((req.method === 'POST' || resume || savedEmail) &&
        (!accountIsActive(row) || isTransferredReviewAccount(row)))) return changed();
    if (route === '/api/crm/accounts/:prospectId/outcome' &&
        (req.body?.task_id || null) !== row.task_id) return changed();
    if (route === '/api/crm/accounts/:prospectId/followup/save') {
      const snapshot = req.body?.input_snapshot;
      if (snapshot?.accountId !== id || Number(snapshot.tenantId) !== clientId ||
          Number(snapshot.assignedAoId) !== aoUserId) return changed();
    }
    req.aoWorkspace = {
      callHeld: require('../utils/callEligibility').callProhibited(row) ||
        !require('../utils/tenantPilotPolicy').decide(clientId,'outbound').allowed,
    };
  } catch {
    return res.status(503).json({ error:'Account check unavailable' });
  }
  return next();
}

function mount(router, { requireAoRead, requireAoWrite, refreshAoSession, pool, aoCrm, aoCommandCenter, buildTelUrl }) {
  router.get('/workspace', requireAoRead, (req, res) => {
    if (!enabled(req)) return res.sendStatus(404);
    res.set('Cache-Control', 'private, no-store');
    return res.sendFile(path.join(__dirname, '..', 'public', 'ao-workspace', 'index.html'));
  });

  function read(handler) {
    return async (req, res) => {
      res.set('Cache-Control', 'private, no-store');
      const identity = scope(req);
      if (!identity) return res.sendStatus(404);
      try {
        return res.json(await handler(req, identity));
      } catch (err) {
        if (err.code === 'CALL_SUPPRESSED') return res.json({ tel: null });
        return res.status(503).json({ error: 'Workspace unavailable' });
      }
    };
  }

  router.get('/api/workspace', requireAoRead, refreshAoSession, read(async (req, identity) => {
    const crm = await aoCrm.getAoCrmDashboard(identity);
    const center = await aoCommandCenter.getCommandCenter({ ...identity, date: crm.date, forWorkspace:true });
    const view = project(identity, crm, center);
    if (view.active) {
      const handoff = await oneTimePhone.preview(pool, identity, req.sessionID);
      if (handoff) view.phoneHandoff = handoff;
    }
    // Personal setup belongs to the AO. It never requires or admits a prospect.
    if (view.active && require('./aoPersonalMailbox').authorized(req,identity)) {
      view.mailbox = await google.status(pool,identity);
    }
    return view;
  }));
  router.get('/api/workspace/accounts/:id/phone', requireAoRead, refreshAoSession,
    read(async (req, identity) => ({
      tel: await dialTarget(pool, identity, req.params.id, require('../utils/callEligibility').assertCallAllowed, buildTelUrl),
    })));
  // Separate from GET /phone. Reading an account must never consume an approval.
  router.post('/api/workspace/phone-handoff', requireAoWrite, refreshAoSession, async (req, res) => {
    res.set('Cache-Control', 'private, no-store');
    const actor = scope(req);
    const site = req.headers['sec-fetch-site'];
    if (!actor || req.headers['x-ao-workspace'] !== scopeKey(actor) ||
        !req.is('application/json') || site !== 'same-origin') return res.sendStatus(403);
    try {
      const tel = await oneTimePhone.redeem(pool, actor, req.sessionID, req.body);
      if (!tel) return res.status(409).json({ code: 'HANDOFF_UNAVAILABLE' });
      return res.json({ tel });
    } catch {
      return res.status(503).json({ code: 'HANDOFF_UNCONFIRMED' });
    }
  });
}

module.exports = { enabled, scope, mount, project, dialTarget, checkSession, checkAccount };
