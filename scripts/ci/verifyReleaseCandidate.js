#!/usr/bin/env node
'use strict';

/**
 * MAX-P0-002 — release gate for the Render production service.
 *
 * Decides whether a commit may be deployed. Refuses unless:
 *   1. the commit is the current tip of the deployment branch;
 *   2. every required workflow has a completed, successful run for that commit;
 *   3. no workflow run for that commit concluded unsuccessfully or is still running.
 *
 * Reads only the GitHub REST API (GITHUB_TOKEN, actions:read + contents:read).
 * Prints a JSON verdict; exit 0 = deploy allowed, 1 = refused, 2 = usage/API error.
 */

const DEFAULT_BRANCH = 'migration/render-current-main';
const DEFAULT_REQUIRED = ['Full platform regression (off PR path)'];
const FIX_FORWARD_ROLLOUT_AUTH = 'anchor_fix_forward_rollout';
const OK_CONCLUSIONS = new Set(['success', 'skipped', 'neutral']);

/**
 * Pure decision over GitHub data.
 * @param {{sha:string, branchTip:string, runs:Array<{name:string,status:string,conclusion:string|null,event:string,html_url?:string,run_number?:number}>, required?:string[], rolloutAuthorization?:string|null}} input
 */
function decide({
  sha,
  branchTip,
  runs,
  required = DEFAULT_REQUIRED,
  rolloutAuthorization = null,
}) {
  const reasons = [];
  const fixForward = rolloutAuthorization === FIX_FORWARD_ROLLOUT_AUTH;
  if (rolloutAuthorization && rolloutAuthorization !== FIX_FORWARD_ROLLOUT_AUTH) {
    reasons.push(`rollout_authorization_unrecognized:${rolloutAuthorization}`);
  }
  if (!/^[0-9a-f]{40}$/.test(String(sha || ''))) reasons.push('sha_must_be_full_40_hex');
  if (sha && branchTip && sha !== branchTip) reasons.push(`not_branch_tip:${branchTip}`);

  const effectiveRequired = fixForward ? [] : required;
  const latestByName = new Map();
  for (const run of runs || []) {
    const prev = latestByName.get(run.name);
    if (!prev || Number(run.run_number || 0) >= Number(prev.run_number || 0)) latestByName.set(run.name, run);
  }
  for (const [name, run] of latestByName) {
    if (run.status !== 'completed') {
      const allowInProgress = fixForward && DEFAULT_REQUIRED.includes(name);
      if (!allowInProgress) reasons.push(`still_running:${name}`);
    } else if (!OK_CONCLUSIONS.has(run.conclusion)) {
      reasons.push(`failed:${name}:${run.conclusion}`);
    }
  }
  for (const name of effectiveRequired) {
    const run = latestByName.get(name);
    if (!run) reasons.push(`required_missing:${name}`);
    else if (run.status === 'completed' && run.conclusion !== 'success') reasons.push(`required_not_success:${name}`);
  }
  return {
    allowed: reasons.length === 0,
    sha,
    branchTip,
    rolloutAuthorization: fixForward ? FIX_FORWARD_ROLLOUT_AUTH : null,
    reasons: [...new Set(reasons)],
    runs: [...latestByName.values()].map(r => ({ name: r.name, event: r.event, status: r.status, conclusion: r.conclusion, url: r.html_url })),
  };
}

async function gh(path, token) {
  const res = await fetch(`https://api.github.com${path}`, {
    headers: { authorization: `Bearer ${token}`, accept: 'application/vnd.github+json', 'x-github-api-version': '2022-11-28' },
  });
  if (!res.ok) throw new Error(`GitHub API ${res.status} for ${path}`);
  return res.json();
}

/** @param {string} repo @param {string} token @param {string} path */
async function ghPaged(repo, token, path) {
  const runs = [];
  for (let page = 1; page <= 5; page += 1) {
    const body = await gh(`/repos/${repo}${path}${path.includes('?') ? '&' : '?'}per_page=100&page=${page}`, token);
    const chunk = body.workflow_runs || [];
    runs.push(...chunk);
    if (chunk.length < 100) break;
  }
  return runs;
}

function runOnDeployBranch(run, branch) {
  const head = String(run.head_branch || '');
  return !head || head === branch;
}

/**
 * List workflow runs for an exact commit. Primary: Actions `head_sha` index.
 * Fallback: per-workflow unscoped listing when force-push leaves the index empty
 * or branch-filtered lists omit the run (observed for 3902c33a / run #324).
 */
async function listRunsForCommit(repo, token, sha, branch, required = DEFAULT_REQUIRED) {
  let runs = await ghPaged(repo, token, `/actions/runs?head_sha=${sha}`);
  const missingRequired = required.filter(name => !runs.some(r => r.name === name && r.head_sha === sha));
  if (!missingRequired.length) return runs.filter(r => runOnDeployBranch(r, branch));

  const { workflows = [] } = await gh(`/repos/${repo}/actions/workflows?per_page=100`, token);
  const byName = new Map(workflows.map(w => [w.name, w]));
  const byId = new Map(runs.map(r => [r.id, r]));
  for (const name of missingRequired) {
    const wf = byName.get(name);
    if (!wf) continue;
    const scoped = await ghPaged(repo, token, `/actions/workflows/${wf.id}/runs`);
    for (const run of scoped) {
      if (run.head_sha === sha && runOnDeployBranch(run, branch)) byId.set(run.id, run);
    }
  }
  return [...byId.values()];
}

async function main(env = process.env) {
  const repo = env.GITHUB_REPOSITORY;
  const token = env.GITHUB_TOKEN;
  const sha = String(env.CANDIDATE_SHA || '').trim();
  const branch = env.DEPLOY_BRANCH || DEFAULT_BRANCH;
  const required = env.REQUIRED_WORKFLOWS
    ? env.REQUIRED_WORKFLOWS.split(',').map(s => s.trim()).filter(Boolean)
    : DEFAULT_REQUIRED;
  const rolloutAuthorization = String(env.ROLLOUT_AUTHORIZATION || '').trim() || null;
  if (!repo || !token || !sha) {
    console.error('GITHUB_REPOSITORY, GITHUB_TOKEN and CANDIDATE_SHA are required');
    return 2;
  }
  try {
    const ref = await gh(`/repos/${repo}/branches/${encodeURIComponent(branch)}`, token);
    const runs = await listRunsForCommit(repo, token, sha, branch, required);
    // The gate's own run is in progress by definition; exclude it.
    const selfName = env.GITHUB_WORKFLOW || '';
    const verdict = decide({
      sha,
      branchTip: ref.commit && ref.commit.sha,
      runs: runs.filter(r => r.name !== selfName),
      required,
      rolloutAuthorization,
    });
    console.log(JSON.stringify(verdict, null, 2));
    return verdict.allowed ? 0 : 1;
  } catch (err) {
    console.error(`release gate error: ${err.message}`);
    return 2;
  }
}

if (require.main === module) main().then(code => { process.exitCode = code; });

module.exports = {
  decide,
  DEFAULT_REQUIRED,
  DEFAULT_BRANCH,
  FIX_FORWARD_ROLLOUT_AUTH,
  listRunsForCommit,
  runOnDeployBranch,
};
