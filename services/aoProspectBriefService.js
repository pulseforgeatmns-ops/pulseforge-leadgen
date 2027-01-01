'use strict';

const pool = require('../db');
const { fetchProspectBundle } = require('./aoProspectTaskService');
const { findAssignedLeadById } = require('./aoAccountIntelligence');
const {
  formatProspectBrief,
  formatLeadBrief,
  buildProspectBriefSections,
} = require('../utils/aoProspectBrief');
const { logAoAuditEvent } = require('../utils/aoAuditEvents');
const { activityReadModel } = require('../utils/spreadsheetCrmEvidence');

async function fetchOpenTaskForProspect({ prospectId, clientId, aoOwnerId }) {
  const { rows } = await pool.query(`
    SELECT *
    FROM ao_prospect_tasks
    WHERE prospect_id = $1
      AND client_id = $2
      AND assigned_ao_id = $3
      AND status IN ('open', 'in_progress')
    ORDER BY created_at DESC
    LIMIT 1
  `, [prospectId, clientId, aoOwnerId]);
  return rows[0] || null;
}

async function fetchRecentActivity({ prospectId, clientId, db = pool }) {
  const { rows } = await db.query(`
    SELECT activity_type, outcome, notes, created_at, metadata
    FROM ao_prospect_activity
    WHERE prospect_id = $1::uuid AND tenant_id = $2
    ORDER BY created_at DESC
  `, [prospectId, clientId]);
  return rows.map(activityReadModel)
    .sort((a, b) => String(b.occurredAt || '').localeCompare(String(a.occurredAt || ''))).slice(0, 20);
}

async function fetchAoDisplayName(aoOwnerId, db = pool) {
  const { rows } = await db.query(`
    SELECT name FROM users WHERE id = $1 LIMIT 1
  `, [aoOwnerId]);
  return rows[0]?.name || null;
}

async function buildProspectBriefById({ prospectId, clientId, aoOwnerId, nonCall = false }) {
  const bundle = await fetchProspectBundle(prospectId, clientId);
  if (!bundle) return null;

  const [task, activity, aoName] = await Promise.all([
    fetchOpenTaskForProspect({ prospectId, clientId, aoOwnerId }),
    fetchRecentActivity({ prospectId, clientId }),
    fetchAoDisplayName(aoOwnerId),
  ]);
  if (nonCall) {
    const account = bundle.company?.name || 'Assigned account';
    const state = String(bundle.prospect.ao_current_status || 'Assigned').replace(/_/g, ' ');
    const guidance = 'Calling is unavailable. Review the account history and choose a permitted non-call follow-up.';
    return {
      prospect_id: prospectId, company: bundle.company, mission_id: task?.routing_snapshot?.mission_id || null,
      brief: [account, guidance, 'Account status: ' + state, 'Recent activity entries: ' + activity.length].join('\n\n'),
      brief_sections: { account_name:account, where_this_stands:state, next_action:guidance },
    };
  }
  const briefInput = {
    prospect: bundle.prospect,
    company: bundle.company,
    touchpoints: bundle.touchpoints,
    task,
    activity,
    aoName,
  };
  const brief = formatProspectBrief(briefInput);
  const brief_sections = buildProspectBriefSections(briefInput);

  return {
    brief,
    brief_sections,
    prospect: bundle.prospect,
    company: bundle.company,
    task,
    prospect_id: prospectId,
    mission_id: task?.routing_snapshot?.mission_id || null,
  };
}

async function buildLeadBriefById({ leadId, aoOwnerId, clientId }) {
  const lead = await findAssignedLeadById({ aoOwnerId, clientId, leadId });
  if (!lead) return null;

  return {
    brief: formatLeadBrief(lead),
    lead_id: leadId,
    prospect_id: lead.crm_prospect_id || null,
    business_name: lead.business_name,
  };
}

async function requestProspectBrief({
  clientId,
  aoOwnerId,
  prospectId = null,
  leadId = null,
  source = 'prospect_card_brief_button',
}) {
  let result = null;

  if (prospectId) {
    result = await buildProspectBriefById({
      prospectId, clientId, aoOwnerId, nonCall: source === 'ao_workspace_non_call',
    });
  } else if (leadId) {
    result = await buildLeadBriefById({ leadId, aoOwnerId, clientId });
    if (result?.prospect_id) {
      const crmBrief = await buildProspectBriefById({
        prospectId: result.prospect_id,
        clientId,
        aoOwnerId,
      });
      if (crmBrief) result = { ...result, ...crmBrief, brief: crmBrief.brief };
    }
  }

  if (!result) {
    return { error: 'Prospect or lead not found for this AO', status: 404 };
  }

  await logAoAuditEvent({
    event: 'AO_PROSPECT_BRIEF_REQUESTED',
    clientId,
    aoUserId: aoOwnerId,
    prospectId: result.prospect_id || prospectId || null,
    missionId: result.mission_id || null,
    payload: {
      source,
      lead_id: leadId || null,
      action: 'prospect_brief',
    },
  });

  return {
    ok: true,
    action: 'prospect_brief',
    brief: result.brief,
    brief_sections: result.brief_sections || null,
    prospect_id: result.prospect_id || prospectId || null,
    lead_id: result.lead_id || leadId || null,
    mission_id: result.mission_id || null,
    business_name: result.business_name || result.company?.name || result.prospect?.name || null,
    account_status: result.prospect?.ao_current_status || null,
  };
}

module.exports = {
  fetchRecentActivity,
  buildProspectBriefById,
  buildLeadBriefById,
  requestProspectBrief,
};
