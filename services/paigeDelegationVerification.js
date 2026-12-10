'use strict';

/**
 * PAIGE-P0-004: the persisted relationships a bounded Max -> Paige draft
 * delegation must leave behind. Pure: takes rows, returns invariant results.
 *
 *   specialist_delegations (id, tenant_id, specialist='paige', authority='draft', constraints.allowedChannels=[1])
 *     -> specialist_results (delegation_id, status, artifact_refs[{id, kind:'social_content_draft'}], started_at, completed_at)
 *         -> paige_social_content_artifacts (id = ref.id, mission_id = delegation.id, tenant_id, platform = allowed channel)
 *             -> pending_comments mirror (id = artifact.pending_comment_id), copy hash equal
 *     -> specialist_evaluations (result_id, accepted_as_ground_truth = false)
 *
 * Source of the artifact linkage: PaigeSocialAdapter passes missionId: delegation.id.
 */

const SLACK_MS = 5000;
const DRAFT_STATES = ['PENDING_APPROVAL', 'APPROVED', 'REJECTED'];

function evaluate({ delegation, results = [], artifacts = [], mirrors = {}, evaluations = [], artifactsByMission = [] }) {
  const out = []; const check = (id, pass, detail) => out.push({ id, pass: !!pass, detail: pass ? null : detail });
  if (!delegation) { check('I1_delegation_exists', false, 'delegation not found'); return { pass: false, invariants: out }; }
  const channels = (delegation.constraints && delegation.constraints.allowedChannels) || [];
  check('I1_delegation_shape', delegation.specialist === 'paige' && delegation.authority === 'draft' && channels.length === 1,
    `specialist=${delegation.specialist} authority=${delegation.authority} channels=${channels.length}`);
  check('I2_terminal_status', ['completed', 'blocked', 'failed', 'partial'].includes(delegation.status), `status=${delegation.status}`);
  check('I3_exactly_one_result', results.length === 1, `results=${results.length}`);
  const r = results[0];
  if (r) {
    check('I4_result_status_matches_delegation', r.status === delegation.status, `result=${r.status} delegation=${delegation.status}`);
    check('I4b_result_tenant_and_specialist', String(r.tenant_id) === String(delegation.tenant_id) && r.specialist === 'paige', 'tenant or specialist differs');
    const refs = (Array.isArray(r.artifact_refs) ? r.artifact_refs : []).filter((x) => x && x.kind === 'social_content_draft');
    if (r.status === 'completed') check('I5_completed_has_artifact_refs', refs.length >= 1, `refs=${refs.length}`);
    else check('I5_non_completed_has_no_artifacts', refs.length === 0 && artifactsByMission.length === 0, `refs=${refs.length} orphanByMission=${artifactsByMission.length}`);
    const byId = Object.fromEntries(artifacts.map((a) => [a.id, a]));
    check('I6_every_ref_resolves', refs.every((x) => byId[x.id]), 'a result artifact_ref has no artifact row');
    const refIds = new Set(refs.map((x) => x.id));
    check('I7_no_orphan_artifacts_for_delegation', artifactsByMission.every((a) => refIds.has(a.id)), `artifacts with mission_id=delegation not in result: ${artifactsByMission.filter((a) => !refIds.has(a.id)).map((a) => a.id).join(',')}`);
    for (const a of refs.map((x) => byId[x.id]).filter(Boolean)) {
      const tag = a.id.slice(0, 8);
      check(`I8_artifact_${tag}_scope`, String(a.tenant_id) === String(delegation.tenant_id) && String(a.client_id) === String(delegation.tenant_id) && a.mission_id === delegation.id && channels.includes(a.platform), 'tenant/client/mission/platform linkage wrong');
      check(`I9_artifact_${tag}_draft_only`, DRAFT_STATES.includes(a.approval_state) && (a.approval_state !== 'PENDING_APPROVAL' || (!a.approval_binding && a.publish_state === 'NOT_PUBLISHED')) && !a.published_url, `approval=${a.approval_state} publish=${a.publish_state} binding=${!!a.approval_binding}`);
      const t = new Date(a.created_at).getTime(); const lo = new Date(delegation.created_at).getTime() - SLACK_MS; const hi = r.completed_at ? new Date(r.completed_at).getTime() + SLACK_MS : Infinity;
      check(`I10_artifact_${tag}_chronology`, t >= lo && t <= hi && (!r.started_at || new Date(r.started_at) >= new Date(delegation.created_at) - SLACK_MS), 'artifact outside delegation..result window');
      const m = a.pending_comment_id ? mirrors[a.pending_comment_id] : null;
      check(`I11_artifact_${tag}_mirror`, !!m && (a.approval_state !== 'PENDING_APPROVAL' || m.status === 'pending') && m.copy_sha256 === a.body_sha256, m ? `mirror status=${m.status} copyMatch=${m.copy_sha256 === a.body_sha256}` : 'no mirror row');
    }
    const ev = evaluations.filter((e) => String(e.result_id) === String(r.id));
    check('I12_evaluation_recorded_not_ground_truth', ev.length >= 1 && ev.every((e) => e.accepted_as_ground_truth === false && String(e.delegation_id) === String(delegation.id)), `evaluations=${ev.length}`);
  }
  return { pass: out.every((x) => x.pass), invariants: out };
}

module.exports = { evaluate, DRAFT_STATES };
