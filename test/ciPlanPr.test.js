'use strict';

const assert = require('node:assert/strict');
const { describe, it } = require('node:test');
const { buildPlan, pathMatchesPattern } = require('../.github/scripts/ci-plan-pr.js');

it('Levi Scout weekly workflow is manual-dispatch-only', () => {
  const fs = require('node:fs');
  const path = require('node:path');
  const workflow = fs.readFileSync(
    path.join(__dirname, '../.github/workflows/levi-scout-weekly.yml'),
    'utf8',
  );
  const triggerBlock = workflow.match(/^on:\n([\s\S]*?)(?=^permissions:)/m);
  assert.ok(triggerBlock, 'Levi workflow must declare its triggers');
  assert.match(triggerBlock[0], /^  workflow_dispatch:\s*$/m);
  assert.doesNotMatch(triggerBlock[0], /^  schedule:/m,
    'Levi recurring execution requires explicit activation approval');
  assert.doesNotMatch(triggerBlock[0], /^\s*-\s*cron:/m,
    'Levi recurring execution requires explicit activation approval');
});

it('Penny Anchor daily workflow is manual-dispatch-only (paused)', () => {
  const fs = require('node:fs');
  const path = require('node:path');
  const workflow = fs.readFileSync(
    path.join(__dirname, '../.github/workflows/penny-anchor-daily.yml'),
    'utf8',
  );
  const triggerBlock = workflow.match(/^on:\n([\s\S]*?)(?=^permissions:)/m);
  assert.ok(triggerBlock, 'Penny workflow must declare its triggers');
  assert.match(triggerBlock[0], /^  workflow_dispatch:\s*$/m);
  assert.doesNotMatch(triggerBlock[0], /^  schedule:/m,
    'Penny recurring execution requires explicit activation approval');
  assert.doesNotMatch(triggerBlock[0], /^\s*-\s*cron:/m,
    'Penny recurring execution requires explicit activation approval');
});

it('Max operational principal and tenant boundaries retain strict and full regression coverage', () => {
  for (const file of ['utils/maxOperationalAuthorization.js', 'utils/maxAttentionAuthorization.js',
    'routes/maxDecisionExecution.js', 'routes/maxStateIngestion.js', 'test/maxOperationalAuthorization.test.js']) {
    assert.ok(buildPlan([file]).suites.includes('max'), file);
  }
  assert.match(require('../package.json').scripts['test:max'], /test\/maxOperationalAuthorization\.test\.js/);
});

it('legacy prepared-history isolation and its native regression retain the Anchor safety gate', () => {
  for (const file of ['services/anchorCrmPreparationLegacyHistory.js', 'services/acquisitionMissionRuntime.js',
    'services/anchorScopedResumeCrmPreparation.js', 'test/anchorScopedResumeLegacyHistoryPostgres.test.js']) {
    assert.ok(buildPlan([file]).suites.includes('anchor-outbound'), file);
  }
  assert.match(require('../package.json').scripts['test:anchor-outbound'], /test\/anchorScopedResume\*\.test\.js/);
});

it('preparation phase diagnostics and real historical-data regressions retain the Anchor gate', () => {
  for (const file of ['services/anchorCrmPreparationDiagnostics.js', 'services/anchorScopedResumeCrmPreparation.js',
    'test/anchorScopedResumePreparationDiagnostics.test.js', 'test/anchorScopedResumePreparationDiagnosticsPostgres.test.js']) {
    assert.ok(buildPlan([file]).suites.includes('anchor-outbound'), file);
  }
  assert.match(require('../package.json').scripts['test:anchor-outbound'], /test\/anchorScopedResume\*\.test\.js/);
});

it('native Anchor approval UI and identity changes retain real browser/SQL safety gates', () => {
  for (const file of ['routes/anchorPreparationApprovalPage.js', 'public/anchor-preparation-approval.html',
    'public/anchor-preparation-approval.js', 'public/anchor-preparation-approval.css',
    'services/anchorCrmPreparationApproval.js', 'services/anchorCrmPreparationReceipt.js',
    'test/anchorScopedResumePreparationReceiptPostgres.test.js', 'test/browser/anchorPreparationApprovalBrowser.test.js',
    'test/helpers/anchorPreparationApprovalBrowserHarness.js', 'public/shared/tokens.css',
    'routes/identityTenantSelection.js', 'services/identityTenantSelection.js', 'test/helpers/loginIdentityHarness.js']) {
    assert.ok(buildPlan([file]).suites.includes('anchor-outbound'), file);
  }
  const fs = require('node:fs'), path = require('node:path');
  for (const file of ['pr-ci-lean.yml', 'anchor-governed-outbound-tests.yml', 'full-regression.yml']) {
    const workflow = fs.readFileSync(path.join(__dirname, '../.github/workflows', file), 'utf8');
    assert.match(workflow, /browser-actions\/setup-chrome@v1/);
    assert.match(workflow, /node --require \.\/test\/helpers\/denyExternalProviders\.cjs --test test\/browser\/anchorPreparationApprovalBrowser\.test\.js/);
  }
});

describe('CI plan PR selector (SPEC-CI-LEAN-001)', () => {
  it('selects the direct Sketch lane for admission, artifact, Studio and migration changes', () => {
    for (const file of ['packages/max/sketch/StageAAdmission.js', 'test/sketchStageBPostgres.test.js',
      'public/command-deck/sketch-studio.js', 'migrations/2026-12-10-sketch-stage-b-turns.sql',
      '.github/ci/sketch-browser.Dockerfile']) {
      assert.ok(buildPlan([file]).suites.includes('sketch'), file);
    }
    const workflow = require('node:fs').readFileSync(require('node:path').join(__dirname, '../.github/workflows/pr-ci-lean.yml'), 'utf8');
    for (const testFile of ['sketchStageA.test.js', 'sketchStageBPostgres.test.js', 'sketchPhase2Postgres.test.js',
      'sketchPhase3Browser.test.js', 'sketchPhase4Browser.test.js', 'sketchStudioShellBrowser.test.js',
      'sketchPublicationReceiptsPostgres.test.js']) assert.ok(workflow.includes(testFile), testFile);
    assert.match(workflow, /sketch: process\.env\.SKETCH/);
  });
  it('opportunity engine and acceptance tests select the Signal domain',()=>{
    for(const file of ['services/signalOpportunities/worker.js','test/signalOpportunity.test.js','test/signalOpportunityPostgres.test.js','test/signalOpportunityBrowser.test.js','test/signalHistoricalBackfill.test.js','test/signalHistoricalReconstruction.test.js','test/signalHistoricalStats.test.js','test/signalPaperAccount.test.js'])assert.deepEqual(buildPlan([file]).suites,['global','signal-v1']);
  });
  it('isolated initial SMS safety edits select Signal and retain its test command coverage', () => {
    for (const file of ['test/signalInitialSms.test.js', 'test/signalInitialSmsEnqueueConcurrencyPostgres.test.js', 'docs/sql-drafts/2026-10-22-signal-initial-sms.sql']) {
      assert.deepEqual(buildPlan([file]).suites, ['global', 'signal-v1'], file);
    }
    const command = require('../package.json').scripts['test:signal-v1'];
    assert.equal(command, 'node --test packages/signal-v1/tests/*.test.js test/signalDistribution*.test.js test/signalInitialSms.test.js test/signalInitialSmsEnqueueConcurrencyPostgres.test.js test/signalDashboard*.test.js test/signalOpportunity*.test.js test/signalHistorical*.test.js test/signalPaperAccount.test.js');
  });

  it('matches glob and directory patterns', () => {
    assert.equal(pathMatchesPattern('packages/signal-v1/foo.js', 'packages/signal-v1/'), true);
    assert.equal(pathMatchesPattern('scripts/runSignalProbe.js', 'scripts/*Signal*'), true);
    assert.equal(pathMatchesPattern('test/paigeAgent.test.js', 'test/paige'), true);
    assert.equal(pathMatchesPattern('routes/revenue.js', 'packages/signal-v1/'), false);
  });

  it('runs Max and its browser acceptance for changes to Living Command and content review', () => {
    for (const file of [
      'public/command-deck/command-deck.js', 'public/command-deck.html',
      'public/shared/content-review.js', 'public/shared/content-review.css', 'public/shared/shell.js',
      'services/contentReview.js', 'services/livingCommandBrief.js', 'routes/contentReview.js',
      'test/contentReview.test.js', 'test/livingCommandBrief.test.js', 'test/browser/livingCommandUi.test.js',
      'public/shared/operator-outcome.js', 'public/shared/operator-outcome-intent.js',
      'test/operatorOutcomeUi.test.js', 'test/browser/operatorOutcomeUi.test.js',
    ]) assert.ok(buildPlan([file]).suites.includes('max'), `${file} must run review browser coverage`);
  });

  const cases = [
    {
      name: 'Small-business website evidence safety',
      files: ['utils/websiteSmallBusinessEvidence.js', 'services/scoutWebsiteBusinessEvidence.js', 'test/scoutSmallBusinessWebsiteEvidence.test.js'],
      expect: ['global', 'anchor-outbound'],
      forbid: ['signal-v1', 'paige-social'],
    },
    {
      name: 'Signal-only (PR #899 shape)',
      files: [
        'packages/signal-v1/operator/alertText.js',
        'services/telegramCallerFeed/feedAuth.js',
        'services/signalV1ShadowScheduler.js',
      ],
      expect: ['global', 'signal-v1'],
      forbid: ['paige-social', 'revenue-postgres', 'anchor-outbound'],
    },
    {
      name: 'Paige-only',
      files: ['paigeAgent.js', 'test/paigeSocial.test.js'],
      expect: ['global', 'paige-social'],
      forbid: ['signal-v1', 'revenue-postgres'],
    },
    {
      name: 'AO-only',
      files: ['routes/aoProspectRouting.js', 'test/aoProspectRouting.test.js'],
      expect: ['global', 'revenue-postgres'],
      forbid: ['signal-v1', 'paige-social'],
    },
    {
      name: 'Shared package dependency',
      files: ['package.json'],
      expect: ['global', 'signal-v1', 'paige-social', 'anchor-outbound', 'decision-shadow', 'revenue-postgres'],
      forbid: [],
    },
    {
      name: 'Server startup',
      files: ['server.js'],
      expect: ['global', 'anchor-outbound', 'signal-v1', 'revenue-postgres', 'decision-shadow'],
      forbid: ['paige-social'],
    },
    {
      name: 'Migration',
      files: ['migrations/2026-10-01-example.sql'],
      expect: ['global', 'revenue-postgres', 'spec245-evidence'],
      forbid: ['paige-social'],
    },
    {
      name: 'CI workflow change',
      files: ['.github/workflows/pr-ci-lean.yml'],
      expect: ['global', 'signal-v1', 'paige-social', 'anchor-outbound', 'decision-shadow', 'revenue-postgres'],
      forbid: ['max'],
    },
  ];

  for (const row of cases) {
    it(row.name, () => {
      const plan = buildPlan(row.files);
      for (const suite of row.expect) {
        assert.ok(plan.suites.includes(suite), `expected ${suite} in ${plan.suites.join(', ')}`);
      }
      for (const suite of row.forbid) {
        assert.equal(plan.suites.includes(suite), false, `did not expect ${suite}`);
      }
    });
  }

  it('spreadsheet gate is selected for isolated parser, approval, UI, guard and fixture edits', () => {
    const files = [
      'packages/max/composer/adapters/spreadsheet.js',
      'packages/max/composer/headerMap.js',
      'packages/max/stateIngestion/spreadsheetProposalStore.js',
      'routes/maxStateIngestion.js',
      'services/maxSpreadsheetService.js',
      'services/maxStateIngestionService.js',
      'services/maxComposerService.js',
      'public/shared/spreadsheetReview.js',
      'public/shared/spreadsheetReview.css',
      'public/ao-dashboard.html',
      'public/command-deck/command-deck.js',
      'utils/maxSpreadsheetAuthorization.js',
      'utils/spreadsheetCrmEvidence.js',
      'utils/callEligibility.js',
      'utils/canonicalEmailEligibility.js',
      'utils/sendingReadiness.js',
      'test/maxSpreadsheetFixtureScenarios.test.js',
      'test/spreadsheetCallSuppression.test.js',
      'test/fixtures/anchor-cleaning-actual.xlsx',
      'test/fixtures/maxSpreadsheetBaseSchema.sql',
      'test/helpers/puppeteerTestBrowser.js',
    ];
    for (const file of files) {
      const plan = buildPlan([file]);
      assert.ok(plan.suites.includes('revenue-postgres'), `${file} must run the real spreadsheet gate`);
      assert.equal(plan.suites.includes('signal-v1'), false, `${file} must preserve lean domain selection`);
    }
  });

  it('fail-closed selects the full safe set', () => {
    const plan = buildPlan([], { failClosed: true });
    assert.equal(plan.failClosed, true);
    assert.ok(plan.suites.includes('paige-social'));
    assert.ok(plan.suites.includes('revenue-postgres'));
    assert.ok(plan.suites.length >= 8);
  });

  it('Places cache, client, provider and focused tests select the outbound gate', () => {
    for (const file of ['utils/placesApi.js', 'utils/placesQueryCache.js',
      'services/scoutPublicSourcing.js',
      'packages/capabilities/discovery/providers/PlacesProvider.js',
      'test/placesFailureCache.test.js', 'test/placesCostAttribution.test.js']) {
      assert.ok(buildPlan([file]).suites.includes('anchor-outbound'), file);
    }
  });
});

// Exercise the actual workflow gate body so a skipped planned suite cannot be
// mistaken for an intentionally unselected job that GitHub marks as skipped.
describe('PR CI gate selected-suite enforcement', () => {
  const fs = require('node:fs');
  const path = require('node:path');
  const vm = require('node:vm');
  const workflow = fs.readFileSync(path.join(__dirname, '../.github/workflows/pr-ci-lean.yml'), 'utf8');
  const body = workflow.match(/node <<'NODE'\n([\s\S]*?)\n          NODE/)[1];
  function run(suites, results) {
    let exitCode = 0;
    try {
      vm.runInNewContext(body, {
        process: {
          env: { SUITES: JSON.stringify(suites), ...results },
          exit: code => { exitCode = code; throw new Error('gate exit'); },
        },
        console: { log() {}, error() {} },
      });
    } catch (error) {
      if (error.message !== 'gate exit') throw error;
    }
    return exitCode;
  }
  it('accepts successful selected jobs and skips only unselected jobs', () => {
    assert.equal(run(['global', 'revenue-postgres'], { GLOBAL: 'success', REVENUE: 'success', SIGNAL: 'skipped' }), 0);
  });
  for (const outcome of ['skipped', 'cancelled', 'failure', undefined]) {
    it(`blocks selected spreadsheet/Revenue PostgreSQL job result ${outcome || 'missing'}`, () => {
      assert.equal(run(['global', 'revenue-postgres'], { GLOBAL: 'success', REVENUE: outcome }), 1);
    });
  }
  it('rejects a selected unknown job', () => {
    assert.equal(run(['not-wired'], {}), 1);
  });
});

describe('outbound diagnostic accuracy CI coverage', () => {
  for (const file of ['services/outboundControlDiagnostics.js', 'test/outboundControlDiagnostics.test.js']) {
    it(`selects governed outbound for ${file}`, () => {
      const plan = buildPlan([file]);
      assert.ok(plan.suites.includes('anchor-outbound'));
    });
  }
  it('runs diagnostic regression in the governed outbound workflow', () => {
    const workflow = require('node:fs').readFileSync(require('node:path').join(__dirname, '../.github/workflows/pr-ci-lean.yml'), 'utf8');
    assert.ok(workflow.includes('test/outboundControlDiagnostics.test.js'));
  });
});

it('selects governed outbound for Babrun provider-chain persistence and both regression files', () => {
  for (const file of ['scripts/lib/anchorMissionBoundEnrichment.js',
    'test/babrunGovernedEnrichmentEvidence.test.js', 'test/babrunGovernedEnrichmentEvidencePostgres.test.js']) {
    assert.ok(buildPlan([file]).suites.includes('anchor-outbound'), file);
  }
  const workflow = require('node:fs').readFileSync(require('node:path').join(__dirname, '../.github/workflows/pr-ci-lean.yml'), 'utf8');
  assert.match(workflow, /node --test test\/babrunGovernedEnrichmentEvidence\.test\.js test\/babrunGovernedEnrichmentEvidencePostgres\.test\.js/);
});

describe('Substral preparation-only CI coverage', () => {
  for (const file of ['services/substralPreparationGrant.js',
    'test/anchorDailyOutboundSubstralPreparationOnly.test.js',
    'test/anchorDailyOutboundSubstralPreparationPostgres.test.js']) {
    it(`selects governed outbound for ${file}`, () => {
      assert.ok(buildPlan([file]).suites.includes('anchor-outbound'));
    });
  }
  it('runs both new regressions through the PostgreSQL-enabled outbound glob', () => {
    const command = require('../package.json').scripts['test:anchor-outbound'];
    assert.ok(command.includes('test/anchorDailyOutbound*.test.js'));
    assert.ok(command.includes('ANCHOR_OUTBOUND_TEST_POSTGRES=true'));
  });
});


describe('Babrun owner evidence and promotion safety CI coverage', () => {
  for (const file of ['utils/websiteOwnerEvidence.js', 'test/websiteOwnerEvidence.test.js',
    'utils/websiteSmallBusinessEvidence.js', 'services/scoutWebsiteBusinessEvidence.js', 'test/scoutSmallBusinessWebsiteEvidence.test.js',
    'test/scoutPromotionEvidence.test.js', 'test/scoutPromotionRetention.test.js',
    'test/scoutPromotionCohort.test.js', 'test/helpers/denyWebsiteEvidenceNetwork.cjs']) {
    it(`selects governed outbound for ${file}`, () => {
      assert.ok(buildPlan([file]).suites.includes('anchor-outbound'), file);
    });
  }
  it('executes both new suites through the network-denying preload', () => {
    const workflow = require('node:fs').readFileSync(require('node:path').join(__dirname, '../.github/workflows/pr-ci-lean.yml'), 'utf8');
    assert.ok(workflow.includes('node --require ./test/helpers/denyWebsiteEvidenceNetwork.cjs --test test/websiteOwnerEvidence.test.js test/scoutSmallBusinessWebsiteEvidence.test.js test/scoutPromotionEvidence.test.js test/scoutPromotionRetention.test.js test/scoutPromotionCohort.test.js'));
  });
});


describe('Scout business evidence cursor CI coverage', () => {
  for (const file of ['services/scoutBusinessEvidenceCursor.js', 'test/scoutBusinessEvidenceCursor.test.js',
    'test/scoutBusinessEvidenceCursorRamp.test.js', 'test/scoutBusinessEvidenceCursorPostgres.test.js',
    'test/scoutCheckpointStallDiagnosis.test.js', 'test/helpers/scoutEvidenceCursorFakePool.js']) {
    it(`selects governed outbound for ${file}`, () => {
      assert.ok(buildPlan([file]).suites.includes('anchor-outbound'), file);
    });
  }
  it('runs pure and mocked cursor contracts with the network-denying preload', () => {
    const workflow = require('node:fs').readFileSync(require('node:path').join(__dirname, '../.github/workflows/pr-ci-lean.yml'), 'utf8');
    assert.ok(workflow.includes('node --require ./test/helpers/denyWebsiteEvidenceNetwork.cjs --test test/scoutBusinessEvidenceCursor.test.js test/scoutBusinessEvidenceCursorRamp.test.js test/scoutCheckpointStallDiagnosis.test.js'));
  });
  it('requires disposable PostgreSQL for the native cursor CAS contract', () => {
    const workflow = require('node:fs').readFileSync(require('node:path').join(__dirname, '../.github/workflows/pr-ci-lean.yml'), 'utf8');
    const gate = workflow.split('      - name: Scout evidence cursor required disposable PostgreSQL CAS contract (no providers)')[1]?.split('      - name:')[0];
    assert.ok(gate?.includes("SCOUT_EVIDENCE_CURSOR_REQUIRE_POSTGRES: 'true'"));
    assert.ok(gate?.includes('run: node --test test/scoutBusinessEvidenceCursorPostgres.test.js'));
    const native = require('node:fs').readFileSync(require('node:path').join(__dirname, 'scoutBusinessEvidenceCursorPostgres.test.js'), 'utf8');
    assert.ok(native.includes("process.env.SCOUT_EVIDENCE_CURSOR_REQUIRE_POSTGRES !== 'true'"));
    assert.ok(native.includes("await startDisposablePostgres('scout-evidence-cursor-')"));
    assert.equal(native.includes('t.skip('), false, 'native prerequisites must throw, not silently skip');
  });
});


describe('SPEC262 scoped recovery CI coverage', () => {
  it('maps runtime, native tests and manual schema to the real PostgreSQL Anchor suite', () => {
    for (const file of ['scripts/anchorCrmPreparationOnce.js','services/anchorScopedResume.js','services/anchorScopedResumeControl.js',
      'test/anchorScopedResumeLifecyclePostgres.test.js','test/helpers/anchorScopedResumePostgresFixture.js',
      'docs/sql/anchor-scoped-resume-schema-proposal.sql']) {
      assert.ok(buildPlan([file]).suites.includes('anchor-outbound'), file);
    }
    assert.match(require('../package.json').scripts['test:anchor-outbound'], /test\/anchorScopedResume\*\.test\.js/);
  });
});

// SPEC-265: the reviewed provider pause cannot change without its regressions.
it('research provider pause leaves and callers select the Anchor suite', () => {
  for (const file of [
    "leadgen.js",
    "lib/serpapi.js",
    "packages/capabilities/acquisition/ProspectAcquisition.js",
    "packages/capabilities/acquisition/providerContract.js",
    "packages/capabilities/discovery/ProspectDiscovery.js",
    "packages/capabilities/discovery/providers/PlacesProvider.js",
    "packages/max/scoutAcquisition/DiscoveryAdapters.js",
    "packages/max/scoutAcquisition/ScoutAdapter.js",
    "packages/max/workspace/MissionBoundWebsiteDiscovery.js",
    "packages/max/workspace/ScoutDiscoveryExecutor.js",
    "packages/scout/DiscoveryPipeline.js",
    "packages/scout/coverage/DiscoveryCoverageEngine.js",
    "packages/scout/coverage/HypothesisDrivenDiscoveryEngine.js",
    "packages/scout/investigation/CandidateInvestigation.js",
    "phoneEnrich.js",
    "routes/clientIntelligence.js",
    "routes/cron.js",
    "scoutUnenrichedEnrichmentAgent.js",
    "scripts/backfill_email_verification.js",
    "scripts/diagnoseScoutPlaces.js",
    "scripts/importAnchorCallList.js",
    "scripts/lib/anchorMissionBoundEnrichment.js",
    "scripts/lib/babrunCohort002.js",
    "scripts/lib/babrunContactResolution.js",
    "scripts/lib/webCohort002.js",
    "scripts/lib/webCohort003.js",
    "scripts/promoteUnenriched.js",
    "scripts/resolveBabrunFirstTenContacts.js",
    "server.js",
    "services/emailVerificationRecovery.js",
    "services/governedOutboundAdapters.js",
    "services/maxOutboundControlLoop.js",
    "services/sameCompanyContactRecovery.js",
    "services/scoutPlacesDiagnostic.js",
    "services/scoutPublicSourcing.js",
    "tieredEnrichmentAgent.js",
    "utils/anchorResearchProviderPause.js",
    "utils/emailVerifier.js",
    "utils/placesApi.js",
    "test/anchorResearchProviderPauseCore.test.js"
]) {
    assert.ok(buildPlan([file]).suites.includes('anchor-outbound'), file);
  }
  assert.match(require('../package.json').scripts['test:anchor-outbound'], /test\/anchorResearchProviderPause\*\.test\.js/);
});

describe('promotion schema lifecycle CI coverage', () => {
  it('runs both Max CRM admission and native Anchor coverage for the shared schema helper', () => {
    const suites = buildPlan(['utils/businessNameShort.js']).suites;
    assert.ok(suites.includes('max'), 'shared CRM admission schema changes must select Max');
    assert.ok(suites.includes('anchor-outbound'), 'shared promotion schema changes must select native Anchor');
  });
  it('runs native Anchor regressions for both runtime paths and the concurrency test', () => {
    for (const file of ['utils/businessNameShort.js', 'scripts/promoteUnenriched.js',
      'test/anchorDailyOutboundPromotionSchemaPostgres.test.js']) {
      assert.ok(buildPlan([file]).suites.includes('anchor-outbound'), file);
    }
    assert.match(require('../package.json').scripts['test:anchor-outbound'], /test\/anchorDailyOutbound\*\.test\.js/);
  });
});

describe('renewable Scout coverage grants CI coverage', () => {
  it('selects the native Scout domain for every new grant boundary', () => {
    for (const file of ['services/scoutCoverageGrant.js', 'services/scoutCoverageGrantStore.js',
      'migrations/2026-10-20-scout-coverage-grants.sql', 'test/scoutCoverageGrant.test.js',
      'test/scoutCoverageGrantPostgres.test.js']) {
      assert.ok(buildPlan([file]).suites.includes('anchor-outbound'), file);
    }
    const fs = require('node:fs');
    const workflow = fs.readFileSync(require('node:path').join(__dirname, '../.github/workflows/pr-ci-lean.yml'), 'utf8');
    assert.match(workflow, /test\/scoutCoverageGrant\.test\.js test\/scoutCoverageGrantPostgres\.test\.js/);
  });
});

// PF-CLARITY-001: an isolated auth/parser/UI edit must retain real database/browser gates.
it('Clarity files always select Max with non-skipping PostgreSQL and browser validation',()=>{
 for(const file of ['services/clarityAuthorization.js','services/clarityGmail.js','routes/clarity.js','public/clarity-review.html','packages/max/clarity/parser.js','test/clarityPostgres.test.js','test/browser/clarityReviewUi.test.js']) {
  assert.ok(buildPlan([file]).suites.includes('max'),file);
 }
 const fs=require('node:fs');const workflow=fs.readFileSync(require('node:path').join(__dirname,'../.github/workflows/pr-ci-lean.yml'),'utf8');
 assert.match(workflow,/npm run test:clarity/);assert.match(workflow,/npm run test:clarity:browser/);
});


it('bounded research authority selects native Scout and executes both new isolated suites', () => {
  for (const file of ['services/scoutBoundedResearchAuthority.js',
    'migrations/2026-10-26-scout-bounded-research-authority.sql', 'test/helpers/scoutBoundedResearchFixture.js',
    'test/helpers/denyAcquisitionHydration.cjs',
    'test/scoutBoundedResearchAuthorityPostgres.test.js', 'test/scoutBoundedResearchCli.test.js',
    'scripts/scout-bounded/run.cjs']) {
    assert.ok(buildPlan([file]).suites.includes('anchor-outbound'), file);
  }
  for (const file of ['pr-ci-lean.yml', 'full-regression.yml']) {
    const workflow = require('node:fs').readFileSync(require('node:path').join(__dirname, '../.github/workflows', file), 'utf8');
    assert.match(workflow, /test\/scoutBoundedResearchAuthorityPostgres\.test\.js/);
    assert.match(workflow, /test\/scoutBoundedResearchCli\.test\.js/);
  }
});

// SPEC-SCOUT-P0-003: research-only grant files must run their PostgreSQL suite.
it('research-only grant files select native Scout and run the research-only suites', () => {
  for (const file of ['services/scoutResearchOnlyGrant.js', 'services/scoutResearchOnlyCycle.js', 'services/scoutResearchMission.js',
    'services/scoutResearchRetrospective.js', 'test/scoutResearchRetrospective.test.js', 'test/scoutResearchRetrospectivePostgres.test.js',
    'migrations/2026-10-28-scout-research-only-grants.sql', 'test/helpers/scoutResearchOnlyFixture.js',
    'test/scoutResearchOnlyGrantPostgres.test.js', 'scripts/scout-research-only/run.cjs']) {
    assert.ok(buildPlan([file]).suites.includes('anchor-outbound'), file);
  }
  for (const file of ['pr-ci-lean.yml', 'full-regression.yml']) {
    const workflow = require('node:fs').readFileSync(require('node:path').join(__dirname, '../.github/workflows', file), 'utf8');
    assert.match(workflow, /test\/scoutResearchOnlyGrantPostgres\.test\.js/);
    assert.match(workflow, /test\/scoutResearchOnlyGrant\.test\.js/);
  }
});


it('authorized Scout backlog recovery selects native Scout and executes its unit and PostgreSQL suites', () => {
  for (const file of ['services/scoutBacklogRecovery.js', 'migrations/2026-10-27-scout-backlog-recovery.sql',
    'scripts/scout-backlog-recovery/run.cjs', 'test/scoutBacklogRecovery.test.js', 'test/scoutBacklogRecoveryPostgres.test.js']) {
    assert.ok(buildPlan([file]).suites.includes('anchor-outbound'), file);
  }
  for (const file of ['pr-ci-lean.yml', 'full-regression.yml']) {
    const workflow = require('node:fs').readFileSync(require('node:path').join(__dirname, '../.github/workflows', file), 'utf8');
    assert.match(workflow, /test\/scoutBacklogRecovery\.test\.js/);
    assert.match(workflow, /test\/scoutBacklogRecoveryPostgres\.test\.js/);
  }
});


it('native login persistence is covered by identity and Anchor CI with PostgreSQL', () => {
  assert.ok(buildPlan(['test/loginSessionPersistencePostgres.test.js']).suites.includes('anchor-outbound'));
  for (const file of ['identity-workflow.yml', 'pr-ci-lean.yml', 'anchor-governed-outbound-tests.yml', 'full-regression.yml']) {
    const workflow = require('node:fs').readFileSync(require('node:path').join(__dirname, '../.github/workflows', file), 'utf8');
    assert.match(workflow, /test\/loginSessionPersistencePostgres\.test\.js/);
    assert.match(workflow, /setup-postgres-environment/);
  }
});

it('full platform regression is off the pull_request critical path', () => {
  const fs = require('node:fs');
  const path = require('node:path');
  const workflow = fs.readFileSync(path.join(__dirname, '../.github/workflows/full-regression.yml'), 'utf8');
  const triggerBlock = workflow.match(/^on:\n([\s\S]*?)(?=^permissions:)/m);
  assert.ok(triggerBlock, 'full-regression must declare triggers');
  assert.doesNotMatch(triggerBlock[0], /^\s*pull_request:/m,
    'narrow PR gates use ci-plan-pr affected suites; full regression runs post-merge/schedule/dispatch');
  assert.match(triggerBlock[0], /^\s*workflow_call:/m);
  const push = fs.readFileSync(path.join(__dirname, '../.github/workflows/post-merge.yml'), 'utf8');
  assert.match(push, /^  push:\n    branches: \[main, migration\/render-current-main\]/m);
  assert.match(push, /uses: \.\/\.github\/workflows\/full-regression\.yml/);
  assert.match(triggerBlock[0], /^\s*schedule:/m);
});

it('ANCHOR-ACQ-TARGET-002 paths select anchor-outbound and max orchestration in PR CI', () => {
  const anchorPaths = [
    'services/anchorTriggerEventProductionPreflight.js',
    'services/anchorTriggerEventActivationIdempotency.js',
    'scripts/anchorTriggerEventProductionPreflight.cjs',
    'scripts/anchorTriggerEventBoundedDispatch.cjs',
    'test/anchorAcqTarget002ActivationIdempotencyPostgres.test.js',
    'services/anchorTriggerEventSourcePage.js',
    'migrations/2026-12-07-anchor-trigger-event-allocation.sql',
  ];
  const maxPaths = [
    'packages/acquisition-mission/AnchorTriggerEventTargeting.js',
    'services/anchorTriggerEventCycle.js',
  ];
  for (const file of anchorPaths) {
    assert.ok(buildPlan([file]).suites.includes('anchor-outbound'), file);
  }
  for (const file of maxPaths) {
    assert.ok(buildPlan([file]).suites.includes('max'), file);
  }
});

it('Scout evidence lifecycle edits select anchor-outbound with lifecycle regressions in PR CI', () => {
  for (const file of [
    'services/scoutCandidateEvidenceLifecycle.js',
    'services/scoutFacilityBuyerEvidenceCompletion.js',
    'services/scoutWebsiteBusinessEvidence.js',
    'utils/anchorFacilityResearch.js',
    'test/scoutFacilityResearchAdmissionContext.test.js',
    'test/scoutFacilityResearchAdmissionRouting.test.js',
    'test/scoutCandidateEvidenceLifecycle.test.js',
    'utils/replenishmentAdmissionAccounting.js',
    'test/scoutResearchInProgressAdmissionAccounting.test.js',
    'test/scoutFacilityBuyerEvidenceCompletion.test.js',
    'test/scoutFacilityResearchAdmissionRouting.test.js',
  ]) {
    assert.ok(buildPlan([file]).suites.includes('anchor-outbound'), file);
  }
  const workflow = require('node:fs').readFileSync(
    require('node:path').join(__dirname, '../.github/workflows/pr-ci-lean.yml'),
    'utf8',
  );
  assert.match(workflow, /test\/scoutCandidateEvidenceLifecycle\.test\.js/);
  assert.match(workflow, /test\/scoutCandidateEvidenceLifecycleDispatchPostgres\.test\.js/);
  assert.match(workflow, /test\/scoutResearchInProgressAdmissionAccounting\.test\.js/);
  assert.match(workflow, /test\/scoutFacilityBuyerEvidenceCompletion\.test\.js/);
});
