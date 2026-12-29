#!/usr/bin/env node
'use strict';

// One immutable exception to the release branch selection, never to the tests.
// This verifier lives on the protected control branch and uses no candidate code.
const { decide, DEFAULT_BRANCH, DEFAULT_REQUIRED } = require('./verifyReleaseCandidate');
const repo = 'pulseforgeatmns-ops/pulseforge-leadgen';
const control = DEFAULT_BRANCH;
const parent = 'f9e7f60e49af84bdca15f56e2f9cd450ebe9da48';
const sha = '07f108a8f21e2993743e8b1ada4f8442ab0af005';
const tree = '5b933ae659bc02fa42050b2fe1d0c585a16d2b2a';
const branch = 'review/anchor-v3-continuity-07f108a8';
const baseline = 'review/anchor-v3-base-f9e7f60e';
const files = [
  "packages/acquisition-mission/DailyOutboundPolicy.js",
  "packages/acquisition-mission/StructuredMission.js",
  "packages/max/workspace/AmoOperatorApproval.js",
  "packages/max/workspace/PaigeVariantsExecutor.js",
  "services/acquisitionFacilityBuyerQualification.js",
  "services/anchorGovernedPaigePipeline.js",
  "services/anchorScopedResumeCrmPreparation.js",
  "services/anchorV3.js",
  "services/governedOutbound.js",
  "services/governedOutboundStore.js",
  "services/tenantBusinessKnowledge.js",
  "test/anchorV3.test.js",
  "utils/anchorAcquisitionGates.js"
];
const pr = 'PR CI (SPEC-CI-LEAN-001)';
const full = DEFAULT_REQUIRED[0];

function requireCheck(condition, reason) {
  if (!condition) throw Error(reason);
}

function checkOperator(env) {
  requireCheck(env.GITHUB_REPOSITORY === repo && env.GITHUB_EVENT_NAME === 'workflow_dispatch'
    && env.GITHUB_REF === 'refs/heads/' + control && env.GITHUB_REF_PROTECTED === 'true'
    && /^[a-f0-9]{40}$/.test(env.GITHUB_SHA) && env.GITHUB_ACTOR
    && env.GITHUB_RUN_ATTEMPT === '1', 'protected_manual_dispatch_required');
  requireCheck(env.CANDIDATE_SHA === sha, 'candidate_changed');
  // The operator reads the live API commit from Render immediately before
  // approval. This is an attestation, not a call to Render or a second token.
  requireCheck(env.CONFIRMED_LIVE_SHA === parent, 'live_baseline_not_confirmed');
}

function checkChange(commit, ref, controlTip, request, env) {
  requireCheck(controlTip?.commit?.sha === env.GITHUB_SHA, 'control_branch_moved');
  requireCheck(ref?.commit?.sha === sha, 'candidate_branch_moved');
  requireCheck(commit?.sha === sha && commit.commit?.tree?.sha === tree
    && commit.parents?.length === 1 && commit.parents[0].sha === parent, 'wrong_tree_or_parent');
  const paths = commit.files?.map(file => file.filename).sort();
  requireCheck(JSON.stringify(paths) === JSON.stringify(files), 'unexpected_change_set');
  requireCheck(request?.number === 1363 && request.state === 'open' && request.draft === false && request.merged === false
    && request.head?.repo?.full_name === repo && request.base?.repo?.full_name === repo
    && request.head.ref === branch && request.head.sha === sha
    && request.base.ref === baseline && request.base.sha === parent, 'review_changed');
}

function checkRuns(runs) {
  requireCheck(runs.length > 0 && runs.every(run => run.head_sha === sha
    && run.head_repository?.full_name === repo && run.head_branch === branch
    && Number.isSafeInteger(run.run_number) && run.run_number > 0), 'run_scope_mismatch');
  // Same standard decision as the normal release path. No fix-forward option.
  const verdict = decide({ sha, branchTip:sha, runs, required:[pr, full] });
  requireCheck(verdict.allowed, verdict.reasons.join(','));
  const latest = name => runs.filter(r => r.name === name).sort((a,b)=>b.run_number-a.run_number)[0];
  const review = latest(pr), regression = latest(full);
  for (const [run, file, event] of [[review,'pr-ci-lean.yml','pull_request'],
    [regression,'full-regression.yml','workflow_dispatch']]) {
    requireCheck(run.path === '.github/workflows/' + file && run.event === event
      && run.status === 'completed' && run.conclusion === 'success'
      && Number.isSafeInteger(run.id) && run.id > 0, 'required_workflow_mismatch');
  }
  requireCheck(review.pull_requests?.some(p => p.number === 1363 && p.head?.sha === sha
    && p.base?.sha === parent), 'wrong_review_run');
  return [review, regression];
}

function checkJobs(reviewJobs, regressionJobs) {
  function verify(jobs, expected) {
    for (const name of expected) {
      const matches = jobs.filter(j => j.name === name);
      requireCheck(matches.length === 1 && matches[0].status === 'completed'
        && matches[0].conclusion === 'success', 'missing_or_failed_job:' + name);
    }
  }
  verify(reviewJobs, ['Plan affected suites', 'Global startup smoke', 'Anchor governed outbound safety',
    'Anchor canonical outbound recovery', 'Paige governed social safety', 'Max orchestration', 'PR CI gate']);
  verify(regressionJobs, ['Global startup smoke','Signal V1 core','Paige governed social',
    'Anchor governed outbound','Decision shadow','Revenue PostgreSQL','Max orchestration',
    'Studio Substral','Acquisition mission suite (test:amo ratchet)']);
}

async function verify(env, get) {
  checkOperator(env);
  async function list(path, key) {
    const data = await get(path + (path.includes('?') ? '&' : '?') + 'per_page=100');
    requireCheck(Array.isArray(data[key]) && data[key].length === data.total_count, 'incomplete_' + key);
    return data[key];
  }
  const runs = await list('/actions/runs?head_sha=' + sha, 'workflow_runs');
  const [review, regression] = checkRuns(runs);
  const jobs = await Promise.all([review,regression].map(run =>
    list('/actions/runs/' + run.id + '/jobs', 'jobs')));
  checkJobs(...jobs);
  const {verifyJobs} = require('./releaseCertification');
  verifyJobs(regression, jobs[1]);
  verifyJobs(review, jobs[0], ['Plan affected suites','Global startup smoke','Anchor governed outbound safety',
    'Anchor canonical outbound recovery','Paige governed social safety','Max orchestration','PR CI gate']);
  const [commit, ref, tip, request] = await Promise.all(['/commits/' + sha,
    '/branches/' + encodeURIComponent(branch), '/branches/' + encodeURIComponent(control),
    '/pulls/1363'].map(get));
  checkChange(commit, ref, tip, request, env);
  return { sha, parent, tree, control:env.GITHUB_SHA, review:review.id,
    regression:regression.id, actor:env.GITHUB_ACTOR };
}

async function main(env) {
  requireCheck(env.GITHUB_TOKEN, 'github_token_required');
  const result = await verify(env, async path => {
    const response = await fetch('https://api.github.com/repos/' + repo + path, {
      redirect:'error', signal:AbortSignal.timeout(15000),
      headers:{ authorization:'Bearer ' + env.GITHUB_TOKEN, accept:'application/vnd.github+json' }
    });
    requireCheck(response.ok, 'github_status_' + response.status);
    return response.json();
  });
  console.log(JSON.stringify(result));
}
if (require.main === module) main(process.env).catch(error => {
  console.error('Anchor V3 release refused:',error.message);
  process.exitCode = 1;
});
module.exports = {verify, checkOperator, checkChange, checkRuns, checkJobs};
