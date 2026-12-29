'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const { verify } = require('../scripts/ci/verifyAnchorV3Release');

const sha = '07f108a8f21e2993743e8b1ada4f8442ab0af005';
const parent = 'f9e7f60e49af84bdca15f56e2f9cd450ebe9da48';
const tree = '5b933ae659bc02fa42050b2fe1d0c585a16d2b2a';
const control = 'migration/render-current-main';
const branch = 'review/anchor-v3-continuity-07f108a8';
const repo = { full_name:'pulseforgeatmns-ops/pulseforge-leadgen' };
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
const success = {status:'completed', conclusion:'success'};
const jobs = names => ({ total_count:names.length, jobs:names.map(name => ({name, ...success})) });

function fixture() {
  const env = {
    GITHUB_REPOSITORY:repo.full_name, GITHUB_REF:'refs/heads/' + control,
    GITHUB_REF_PROTECTED:'true', GITHUB_RUN_ATTEMPT:'1', GITHUB_SHA:'a'.repeat(40),
    GITHUB_EVENT_NAME:'workflow_dispatch', GITHUB_ACTOR:'operator',
    CANDIDATE_SHA:sha, CONFIRMED_LIVE_SHA:parent
  };
  const request = { number:1363, state:'open', draft:false, merged:false,
    head:{repo,ref:branch,sha}, base:{repo,ref:'review/anchor-v3-base-f9e7f60e',sha:parent} };
  const commit = {sha, parents:[{sha:parent}], commit:{tree:{sha:tree}},
    files:files.map(filename => ({filename})).reverse()};
  const ref = {commit:{sha}}, tip = {commit:{sha:env.GITHUB_SHA}};
  const common = {...success, head_repository:repo, head_branch:branch, head_sha:sha, run_attempt:1, run_number:1};
  const review = {...common, id:1, name:'PR CI (SPEC-CI-LEAN-001)', event:'pull_request',
    path:'.github/workflows/pr-ci-lean.yml', pull_requests:[structuredClone(request)]};
  const regression = {...common, id:2, name:'Full platform regression (off PR path)',
    event:'workflow_dispatch', path:'.github/workflows/full-regression.yml'};
  const runs = {total_count:2,workflow_runs:[review, regression]};
  const lean = jobs(['Plan affected suites','Global startup smoke','Paige governed social safety',
    'Anchor governed outbound safety','Anchor canonical outbound recovery','Max orchestration','PR CI gate']);
  const full = jobs(['Global startup smoke','Signal V1 core','Paige governed social','Anchor governed outbound',
    'Decision shadow','Revenue PostgreSQL','Max orchestration','Studio Substral',
    'Acquisition mission suite (test:amo ratchet)']);
  for (const [run, page] of [[review,lean],[regression,full]]) {
    for (const job of page.jobs) Object.assign(job,{run_id:run.id,run_attempt:run.run_attempt,
      head_sha:run.head_sha,completed_at:'2026-12-20T12:00:00Z'});
  }
  const data = {
    ['/actions/runs?head_sha=' + sha + '&per_page=100']:runs,
    '/actions/runs/1/jobs?per_page=100':lean, '/actions/runs/2/jobs?per_page=100':full,
    ['/commits/' + sha]:commit, ['/branches/' + encodeURIComponent(branch)]:ref,
    ['/branches/' + encodeURIComponent(control)]:tip, '/pulls/1363':request
  };
  const get = async url => {
    assert.ok(Object.hasOwn(data,url), 'unexpected request ' + url);
    return data[url];
  };
  return {env, get, request, commit, ref, tip, review, regression, runs, lean, full};
}

test('only the exact isolated application and its own evidence qualify', async () => {
  const {env,get} = fixture();
  assert.deepEqual(await verify(env,get), {sha,parent,tree,control:env.GITHUB_SHA,
    review:1,regression:2,actor:'operator'});
});

for (const [field,value] of Object.entries({
  GITHUB_REPOSITORY:'fork/repo', GITHUB_EVENT_NAME:'push', GITHUB_REF:'refs/heads/' + branch,
  GITHUB_REF_PROTECTED:'false', GITHUB_ACTOR:'', GITHUB_RUN_ATTEMPT:'2', GITHUB_SHA:'short',
  CANDIDATE_SHA:parent, CONFIRMED_LIVE_SHA:sha
})) {
  test('rejects invalid ' + field + ' before network access', async () => {
    const {env} = fixture();
    let calls = 0;
    await assert.rejects(verify({...env,[field]:value}, async () => { calls++; }));
    assert.equal(calls,0);
  });
}

for (const [name,mutate,pattern] of [
  ['control drift', f => f.tip.commit.sha = sha, /control_branch/],
  ['candidate drift', f => f.ref.commit.sha = parent, /candidate_branch/],
  ['wrong tree', f => f.commit.commit.tree.sha = sha, /wrong_tree/],
  ['merge', f => f.commit.parents.push({sha}), /wrong_tree/],
  ['other parent', f => f.commit.parents[0].sha = sha, /wrong_tree/],
  ['added file', f => f.commit.files.push({filename:'other.js'}), /unexpected_change/],
  ['replaced file', f => f.commit.files[0] = f.commit.files[1], /unexpected_change/],
  ['draft PR', f => f.request.draft = true, /review_changed/],
  ['closed PR', f => f.request.state = 'closed', /review_changed/],
  ['moved base', f => f.request.base.sha = sha, /review_changed/],
  ['other review', f => f.review.pull_requests[0].number++, /wrong_review_run/],
  ['different branch', f => f.regression.head_branch = control, /run_scope/],
  ['other revision', f => f.regression.head_sha = parent, /run_scope/],
  ['unrelated workflow', f => f.regression.path = f.review.path, /required_workflow/],
  ['wrong event', f => f.regression.event = 'push', /required_workflow/],
  ['truncated runs', f => f.runs.total_count++, /incomplete_workflow/],
  ['missing regression', f => { f.runs.workflow_runs.pop(); f.runs.total_count--; }, /required_missing/],
  ['new failure', f => {
    f.runs.workflow_runs.push({...f.regression,id:3,run_number:2,conclusion:'failure'});
    f.runs.total_count++;
  }, /failed:/],
  ['pending regression', f => f.regression.status = 'queued', /still_running/],
  ['skipped PR check', f => f.lean.jobs[3].conclusion = 'skipped', /failed_job/],
  ['failed ratchet', f => f.full.jobs.at(-1).conclusion = 'failure', /failed_job/],
  ['truncated jobs', f => f.full.jobs.pop(), /incomplete_jobs/],
  ['duplicate result', f => {f.full.jobs.push(f.full.jobs[0]); f.full.total_count++;}, /failed_job/]
]) {
  test('rejects ' + name, async () => {
    const f = fixture();
    mutate(f);
    await assert.rejects(verify(f.env,f.get),pattern);
  });
}

test('candidate tests cannot access production hook, protected controller verifies first', () => {
  const workflow = fs.readFileSync(path.join(__dirname,'../.github/workflows/render-release-gate.yml'),'utf8');
  const [original, isolated] = workflow.split('\n  anchor-v3-tests:');
  const [tests, release] = isolated.split('\n  anchor-v3-release:');
  assert.match(original,/gate:\n    if: inputs.authorization_mode != 'anchor_v3_isolated'/);
  assert.match(tests,/if: inputs.authorization_mode == 'anchor_v3_isolated'/);
  assert.ok(tests.includes('ref: ' + sha) && tests.includes(parent));
  assert.doesNotMatch(tests,/secrets\.|environment: production|RENDER_DEPLOY_HOOK_URL/);
  assert.match(release,/github.ref_protected/);
  assert.match(release,/needs: anchor-v3-tests/);
  assert.match(release,/environment: production/);
  assert.ok(release.includes('ref: ${{ github.sha }}'));
  assert.match(release,/run: node scripts\/ci\/verifyAnchorV3Release.js\n      - name: Trigger Render/);
  assert.doesNotMatch(release,/continue-on-error|always\(\)|anchor_fix_forward_rollout/);
});

test('refuses the retired eleven-file candidate and its old PR evidence', async () => {
  const f = fixture();
  await assert.rejects(verify({...f.env,CANDIDATE_SHA:'b6ca5e184d502ed60837170ba4da02510bf3a3bd'},f.get),/candidate_changed/);
  f.review.pull_requests[0].number = 1361;
  await assert.rejects(verify(f.env,f.get),/wrong_review_run/);
});
