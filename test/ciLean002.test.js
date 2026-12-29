'use strict';
const {test} = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const os = require('node:os');
const vm = require('node:vm');
const {execFileSync} = require('node:child_process');
const {files} = require('../.github/scripts/ci-range');
const {buildPlan,loadDomainMap} = require('../.github/scripts/ci-plan-pr');
const {choose,forPush,smoke,selection} = require('../.github/scripts/ci-post-merge');
const {partitions,count,crash,crashFilter,checkSummaries} = require('../scripts/ci/maxReliabilityShard');
const {mandatory} = require('../scripts/ci/releaseCertification');
const {scripts} = require('../package.json');
const workflow = file => fs.readFileSync(path.join(__dirname,'../.github/workflows',file+'.yml'),'utf8');
const pr = workflow('pr-ci-lean');
const post = workflow('post-merge');
const full = workflow('full-regression');
const all = Object.keys(loadDomainMap().suites).sort();

for (const [input,suites,fallback] of [
  ['services/scoutCandidateTickets.js',['anchor-outbound','global'],false],
  ['maxAgent.js',['global','max'],false],
  ['docs/design.md',['global'],false],
  ['db.js',['anchor-outbound','global','paige-social','revenue-postgres'],true],
  ['scripts/not-classified.cjs',all,true],
]) test('PR and post-merge scopes for ' + input, () => {
  assert.deepEqual(buildPlan([input]).suites,suites);
  const plan = choose([input]);
  assert.equal(plan.full,fallback);
  assert.deepEqual(plan.suites,suites);
  const tests = selection(plan.suites);
  assert.ok(tests.includes('test/globalProductionStartupSmoke.test.js'));
  if (suites.includes('max') || suites.includes('anchor-outbound')) {
    assert.ok(tests.includes('test/maxScoutReplenishment.test.js'));
  }
});

test('unknown files cannot hide among mapped changes or documentation', () => {
  for (const list of [[],['docs/q.md','docs/execute.sh'],['maxAgent.js','new/index.ts'],['unknown/index.md']]) {
    assert.equal(choose(list).full,true);
    assert.deepEqual(buildPlan(list).suites,all);
  }
  for (const input of ['package-lock.json','server.js','migrations/x.sql','.github/workflows/custom.yml','routes/api.js']) {
    assert.equal(choose([input]).full,true);
  }
  assert.deepEqual(Object.keys(smoke).sort(),all);
  const tests = selection(all);
  assert.equal(new Set(tests).size,tests.length);
  for (const item of tests) assert.ok(fs.existsSync(item),item);
  assert.throws(()=>selection(['max']));
  assert.throws(()=>selection(['global','unknown']));
});

test('complete range includes intermediate edits, reversions, rename sources, and deletions', t => {
  const cwd = fs.mkdtempSync(path.join(os.tmpdir(),'ci-range-'));
  t.after(()=>fs.rmSync(cwd,{recursive:true,force:true}));
  const git = (...args)=>execFileSync('git',args,{cwd,encoding:'utf8'}).trim();
  git('init','--quiet');
  const commit = () => {
    git('add','-A');
    git('-c','user.name=CI','-c','user.email=ci@example.invalid','-c','commit.gpgsign=false','commit','-qm','probe');
    return git('rev-parse','HEAD');
  };
  fs.writeFileSync(path.join(cwd,'README.md'),'hello');
  const initial = commit();
  fs.writeFileSync(path.join(cwd,'db.js'),'shared');
  const middle = commit();
  git('mv','db.js','notes.md');
  const last = commit();
  assert.deepEqual(files(initial,last,'push',cwd),['db.js','notes.md']);
  assert.deepEqual(files(middle,last,'pr',cwd),['db.js','notes.md']);
  assert.deepEqual(files(initial,last,'pr',cwd),['notes.md']);
  assert.equal(forPush(initial,last,cwd).full,true);
  for (const [a,b] of [[last,initial],[last,last],['0'.repeat(40),last],[middle,'b'.repeat(40)],[undefined,last]]) {
    assert.equal(forPush(a,b,cwd).full,true);
  }
  fs.writeFileSync(path.join(cwd,'odd\nx.md'),'unsafe');
  assert.equal(forPush(last,commit(),cwd).full,true);
});

test('push fallback, nightly, explicit dispatch and supersession are separate', () => {
  assert.match(pr,/group: pr-ci-lean-.*pull_request\.number/);
  assert.match(pr,/cancel-in-progress: true/);
  assert.match(pr,/--pr-range --github-output/);
  assert.match(post,/BEFORE: .*github\.event\.before/);
  assert.match(post,/fetch-depth: 0/);
  assert.match(post,/always\(\).*needs\.impact\.result != 'success'.*outputs\.full != 'false'/);
  assert.match(post,/uses: \.\/\.github\/workflows\/full-regression\.yml/);
  assert.doesNotMatch(full,/^  (?:push|pull_request):/m);
  assert.match(full,/cron: '0 6 \* \* \*'/);
  assert.match(full,/^  workflow_dispatch:/m);
  for (const label of mandatory) assert.ok(full.includes('label: '+label+'\n') || full.includes('name: '+label+'\n'),label);
  assert.equal(mandatory.length,9);
  assert.match(full,/testRatchet\.js --baseline test\/baselines\/amo-known-failures\.json/);
});

test('every original Max reliability file executes exactly once across mandatory lanes', () => {
  const groups = partitions();
  const ids = JSON.parse(pr.match(/shard: (\[.+\])/)[1]);
  assert.deepEqual(ids,Array.from({length:count},(_,i)=>i+1));
  assert.match(pr,/node scripts\/ci\/maxReliabilityShard.js .*matrix.shard/);
  assert.match(pr,/npm run test:max > max-test-output/);
  const original = scripts['test:max:reliability-core'].split(' ').slice(2);
  assert.ok(scripts['test:max'].startsWith('node --test packages/max/tests/*.test.js '));
  const covered = original.filter(f=>/^packages\/max\/tests\/[^/]+\.test\.js$/.test(f));
  assert.deepEqual([...groups.flat(),crash,...covered].sort(),original.sort());
  assert.deepEqual(partitions({...scripts,'test:max':''}).flat().concat(crash).sort(),original);
  assert.throws(()=>partitions({...scripts,'test:max:reliability-core':'node --test --bad'}));
  for (const testName of ['scoutCommercialQualificationPreview','scoutQueryContinuation','scoutRecoveryDiscovery']) {
    assert.equal(pr.split('test/'+testName+'.test.js').length,2);
  }
});

test('gate requires global and every selected parallel job, including skipped or absent outcomes', () => {
  const body = pr.match(/node <<'NODE'\n([\s\S]*?)\n          NODE/)[1];
  const success = {GLOBAL:'success',ANCHOR:'success',ANCHOR_INTEGRATION:'success',MAX:'success',MAX_RELIABILITY:'success'};
  const run = (suites,changes) => vm.runInNewContext(body,{
    process:{env:{...success,SUITES:JSON.stringify(suites),...changes},exit:()=>{throw Error('blocked');}},
    console:{log(){},error(){}},
  });
  const suites = ['global','max','anchor-outbound'];
  run(suites,{});
  assert.throws(()=>run([],{}),/blocked/);
  for (const job of Object.keys(success)) {
    for (const result of [undefined,'skipped','cancelled','failure']) {
      assert.throws(()=>run(suites,{[job]:result}),/blocked/);
    }
  }
  for (const id of ['max-reliability','anchor-integration']) {
    assert.ok(pr.includes('      - '+id+'\n'));
    assert.ok(pr.includes('needs.'+id+'.result'));
  }
});

test('each crash and fence case has exactly one owner and must report its result', () => {
  const source = fs.readFileSync(crash,'utf8');
  const scenarios = Array.from(source.matchAll(/^  '([\w-]+)': \{ contract: CONTRACT/gm),m=>m[1]);
  assert.equal(scenarios.length,12);
  assert.ok(source.includes("for (const mode of ['sigkill', 'terminate'])"));
  const assigned = new Map();
  const cases = [];
  for (const scenario of scenarios) for (const mode of ['sigkill','terminate']) {
    cases.push(['K-'+scenario+' '+mode+': every statement boundary is atomic and recoverable',
      'R1K_SUMMARY '+JSON.stringify({scenario,mode})]);
  }
  cases.push(['K-fence a SIGKILLed owner',''],['any future contract','']);
  // Check actual Node selection, including the runner's ancestor matching.
  const temp = fs.mkdtempSync(path.join(os.tmpdir(),'ci-pattern-'));
  const probe = path.join(temp,'cases.cjs');
  fs.writeFileSync(probe, 'const {test}=require("node:test");for (const [name,line] of '+
    JSON.stringify(cases)+') test(name,()=>{if(line) console.log(line)});');
  const env = {...process.env};
  delete env.NODE_TEST_CONTEXT;
  try {
    for (let i=0;i<count;i++) {
      const tap = execFileSync(process.execPath,['--test','--test-reporter=tap',crashFilter(i),probe],
        {env,encoding:'utf8'});
      checkSummaries(i,tap);
      assert.throws(()=>checkSummaries(i,tap+tap));
      assert.throws(()=>checkSummaries(i,tap.replace(/^# R1K_SUMMARY .+$/m,'')));
      for (const [,name] of tap.matchAll(/^ok \d+ - (.+)$/gm)) {
        assert.ok(!assigned.has(name),name);
        assigned.set(name,i);
      }
    }
  } finally {
    fs.rmSync(temp,{recursive:true,force:true});
  }
  assert.deepEqual([...assigned.keys()].sort(),cases.map(([name])=>name).sort());
});
