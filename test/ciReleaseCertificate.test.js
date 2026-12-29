'use strict';
const test = require('node:test');
const assert = require('node:assert/strict');
const {certify, protectedDispatch, mandatory, fullName, fullPath} = require('../scripts/ci/releaseCertification');
const {decide, DEFAULT_BRANCH:branch, FIX_FORWARD_ROLLOUT_AUTH} = require('../scripts/ci/verifyReleaseCandidate');
const repo = 'owner/application';
const sha = 'b'.repeat(40);
function fixture() {
  const r = {name:fullName,path:fullPath,head_sha:sha,head_branch:branch,head_repository:{full_name:repo},
    status:'completed',conclusion:'success',id:127,run_attempt:1,run_number:21,event:'workflow_dispatch'};
  const runs = [r];
  const jobs = mandatory.map(name=>({name,head_sha:sha,status:'completed',conclusion:'success',
    run_id:r.id,run_attempt:1,completed_at:'2026-12-20T12:00:00Z'}));
  const data = {page:{total_count:jobs.length,jobs},r,runs,tip:{commit:{sha},protected:true},fresh:{...r}};
  data.run = () => certify({repo,branch,sha,runs,get:async path => {
    if (path==='/actions/runs/127/jobs?filter=latest&per_page=100') return data.page;
    if (path==='/actions/runs/127') return data.fresh;
    if (path==='/branches/'+encodeURIComponent(branch)) return data.tip;
    throw Error('unexpected request');
  }});
  return data;
}

test('the complete latest attempt on the exact protected tip qualifies',async()=>{
  assert.deepEqual(await fixture().run(),{sha,run:127,attempt:1,passed:9});
});
for (const [label,change] of Object.entries({
  missing:f=>f.runs.pop(), stale:f=>f.tip.commit.sha='a'.repeat(40), unprotected:f=>f.tip.protected=false,
  spoofed:f=>f.r.path='.github/workflows/post-merge.yml', fork:f=>f.r.head_repository.full_name='other/repo',
  branch:f=>f.r.head_branch='main', revision:f=>f.r.head_sha='a'.repeat(40), pr:f=>f.r.event='pull_request',
  pending:f=>f.r.status='in_progress', failed:f=>f.r.conclusion='failure', cancelled:f=>f.r.conclusion='cancelled',
  incomplete:f=>f.page.total_count++, missingJob:f=>{f.page.jobs.pop();f.page.total_count--;},
  duplicate:f=>{f.page.jobs.push(f.page.jobs[0]);f.page.total_count++;}, skipped:f=>f.page.jobs[1].conclusion='skipped',
  mixed:f=>f.page.jobs[2].run_attempt++, wrongJob:f=>f.page.jobs[3].run_id++, wrongTree:f=>f.page.jobs[0].head_sha='b',
  ratchet:f=>f.page.jobs.at(-1).conclusion='failure', rerun:f=>f.fresh.run_attempt++,
  newer:f=>f.runs.push({...f.r,run_number:22,id:128,conclusion:'failure'}),
  smoke:f=>{f.page.jobs=[f.page.jobs[0]];f.page.total_count=1;},
})) test('release certificate rejects '+label,async()=>{
  const f=fixture();change(f);await assert.rejects(f.run());
});
test('no release option or empty list bypasses required regression',()=>{
  for(const rolloutAuthorization of [null,FIX_FORWARD_ROLLOUT_AUTH]){
    assert.equal(decide({sha,branchTip:sha,runs:[],required:[],rolloutAuthorization}).allowed,false);
    assert.equal(decide({sha,branchTip:null,runs:[fixture().r],rolloutAuthorization}).allowed,false);
  }
});
test('require manual protected control context for current candidate, including fix-forward',()=>{
  const env={GITHUB_SHA:sha,CANDIDATE_SHA:sha,GITHUB_EVENT_NAME:'workflow_dispatch',GITHUB_REF:'refs/heads/'+branch,
    GITHUB_REF_PROTECTED:'true',GITHUB_RUN_ATTEMPT:'1'};
  protectedDispatch(env,branch);
  for(const key of Object.keys(env)) assert.throws(()=>protectedDispatch({...env,[key]:'other'},branch));
});
