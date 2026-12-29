'use strict';

const fs = require('node:fs');
const {spawnSync} = require('node:child_process');
const {files} = require('./ci-range');
const {buildPlan,loadDomainMap,pathMatchesPattern} = require('./ci-plan-pr');

// Only checked-in test paths reach the runner. Each domain keeps an explicit
// contract. A new domain without a smoke contract cannot silently go green.
const smoke = {
  global:['globalProductionStartupSmoke','clientsStartupHardening','scoutCandidateMaturity',
    'scoutCandidateRouting','scoutCandidateEnrichmentHandoff','scoutCommercialQualificationPreview'],
  'signal-v1':['signalV1Startup','signalPaperAccount'],
  'paige-social':['spec259aPublicationAdapterBoundary','anchorCopyDoctrine'],
  'anchor-outbound':['scoutMissionScopeContinuity','scoutCandidateTickets','scoutResearchOnlyGrant',
    'governedOutboundContractGuard','maxScoutReplenishment'],
  'decision-shadow':['decisionService'],
  'revenue-postgres':['aoAdvisoryDebriefEvaluator','maxOperationalAuthorization'],
  walkthrough:['walkthroughRoutes'],
  'spec245-evidence':['spec245EvidenceImmutability','spec224CIECanonicalIntegration'],
  'anchor-canonical-outbound':['anchorCanonicalOutboundRecovery','reconcileAnchorUncertainSend'],
  'studio-substral':['paigeStudioSubstralOutboundDoctrine'],
  max:['maxReliabilityPolicy','maxOperationalAuthorization','maxAttentionAuthorization','maxScoutReplenishment'],
  sketch:['sketchPhase1','sketchStudioShell'],
  atlas:['atlasCanonicalContracts','atlasMeasurement'],
};

function choose(paths) {
  const map=loadDomainMap();
  const plan=buildPlan(paths);
  const rules=map.escalationRules.filter(rule=>paths.some(f=>rule.paths.some(p=>pathMatchesPattern(f,p))));
  // Cross-domain APIs and shared infrastructure retain full fallback. A
  // missing mapping, even among otherwise known files, always expands scope.
  const full=plan.failClosed || rules.length>0 || plan.suites.some(k=>!Object.hasOwn(smoke,k));
  return {full, suites:plan.suites, failClosed:plan.failClosed, files:paths.length,
    reasons:rules.map(r=>r.id)};
}

function forPush(before,after,cwd) {
  try {return choose(files(before,after,'push',cwd));}
  catch {return {full:true,suites:Object.keys(smoke),failClosed:true,reasons:['untrusted range or selector']};}
}

function selection(suites) {
  if (!Array.isArray(suites) || !suites.includes('global')) throw Error('missing global safety checks');
  return [...new Set(suites.flatMap(k=>{
    if (!Object.hasOwn(smoke,k)) throw Error('missing smoke contract: '+k);
    return smoke[k].map(t=>'test/'+t+'.test.js');
  }))];
}

if (require.main===module) {
  if (process.argv[2]==='plan') {
    const p=forPush(process.env.BEFORE,process.env.GITHUB_SHA);
    console.log(JSON.stringify(p));
    fs.appendFileSync(process.env.GITHUB_OUTPUT,'full='+p.full+'\nsuites='+JSON.stringify(p.suites)+'\n');
  } else if (process.argv[2]==='smoke') {
    const tests=selection(JSON.parse(process.env.SUITES));
    console.log('One execution per selected contract',tests);
    // Use the same public-route boundary as PR CI. The file also contains
    // a separate Anchor home-page advertising contract. PostgreSQL evidence
    // checks share disposable clusters and must run in series.
    const routes = 'test/walkthroughRoutes.test.js';
    const sets = [
      [[], tests.filter(t => t !== routes && !smoke['spec245-evidence'].some(x => t === 'test/'+x+'.test.js'))],
      [['--test-concurrency=1'], tests.filter(t => smoke['spec245-evidence'].some(x => t === 'test/'+x+'.test.js'))],
      [['--test-name-pattern=walkthrough'], tests.filter(t => t === routes)],
    ];
    for (const [flags, paths] of sets) {
      if (!paths.length) continue;
      const result=spawnSync(process.execPath,
        ['--require','./.github/scripts/smoke-transport.cjs','--test',...flags,...paths],{stdio:'inherit'});
      if (result.error) throw result.error;
      if (result.status !== 0) process.exitCode = result.status ?? 1;
    }
  } else throw Error('expected plan or smoke');
}
module.exports={choose,forPush,smoke,selection};
