'use strict';

// GitHub Actions job lists default to the latest attempt. A partial rerun
// cannot certify a mixture of attempts, even on the same commit.
const fullName = 'Full platform regression (off PR path)';
const fullPath = '.github/workflows/full-regression.yml';
const mandatory = [
  'Global startup smoke', 'Signal V1 core', 'Paige governed social', 'Anchor governed outbound',
  'Decision shadow', 'Revenue PostgreSQL', 'Max orchestration', 'Studio Substral',
  'Acquisition mission suite (test:amo ratchet)',
];
const positive = n => Number.isSafeInteger(n) && n > 0;
const successful = row => row.status === 'completed' && row.conclusion === 'success';

function selectCertificate({runs, repo, sha, branch}) {
  const matches = runs.filter(r => r.name === fullName || r.path === fullPath);
  if (!matches.length || !/^[a-f0-9]{40}$/.test(sha)) throw Error('missing_full_regression');
  for (const r of matches) {
    if (r.name !== fullName || r.path !== fullPath || r.head_sha !== sha || r.head_branch !== branch ||
        r.head_repository?.full_name !== repo || !['workflow_dispatch','schedule','push'].includes(r.event) ||
        !positive(r.id) || !positive(r.run_number) || !positive(r.run_attempt)) throw Error('invalid_regression_scope');
  }
  matches.sort((a,b) => b.run_number - a.run_number);
  const latest = matches[0];
  if (matches[1]?.run_number === latest.run_number || !successful(latest) ||
      matches.some(r => r.status !== 'completed')) throw Error('ambiguous_or_unsuccessful_regression');
  return latest;
}

function verifyJobs(run, jobs, expected = mandatory) {
  if (!Array.isArray(jobs) || !positive(run.run_attempt) || !positive(run.id) || !successful(run))
    throw Error('incomplete_certificate');
  for (const name of expected) {
    const group = jobs.filter(j => j.name === name);
    const j = group[0];
    if (group.length !== 1 || !successful(j) || j.run_id !== run.id || j.head_sha !== run.head_sha ||
        j.run_attempt !== run.run_attempt || !Number.isFinite(Date.parse(j.completed_at))) {
      throw Error('missing_or_failed_job:' + name);
    }
  }
  return {sha:run.head_sha, run:run.id, attempt:run.run_attempt, passed:expected.length};
}

function protectedDispatch(env, branch) {
  if (env.GITHUB_EVENT_NAME !== 'workflow_dispatch' || env.GITHUB_REF !== 'refs/heads/' + branch ||
      env.GITHUB_REF_PROTECTED !== 'true' || env.GITHUB_RUN_ATTEMPT !== '1' ||
      env.GITHUB_SHA !== env.CANDIDATE_SHA || !/^[a-f0-9]{40}$/.test(env.GITHUB_SHA || '')) {
    throw Error('current_protected_dispatch_required');
  }
}

async function certify({repo, sha, branch, runs, get}) {
  const run = selectCertificate({repo, sha, branch, runs});
  const page = await get('/actions/runs/' + run.id + '/jobs?filter=latest&per_page=100');
  if (!Array.isArray(page.jobs) || page.total_count !== page.jobs.length) throw Error('incomplete_jobs');
  const proof = verifyJobs(run, page.jobs);
  const refreshed = await get('/actions/runs/' + run.id);
  const latest = selectCertificate({repo,sha,branch,runs:[refreshed]});
  if (latest.id !== run.id || latest.run_attempt !== run.run_attempt) throw Error('regression_changed');
  const tip = await get('/branches/' + encodeURIComponent(branch));
  if (tip?.commit?.sha !== sha || tip.protected !== true) throw Error('protected_tip_changed');
  return proof;
}

module.exports = {certify, protectedDispatch, verifyJobs, selectCertificate, mandatory, fullName, fullPath};
