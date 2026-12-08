#!/usr/bin/env node
'use strict';
/**
 * PAIGE-QUALITY-001 benchmark CLI (offline; no database, no production routing).
 *   --freeze                         write fixtures/FROZEN.json (fixture + prompt hashes)
 *   --governance                     run the five governance fixtures (no model, no network)
 *   --preflight [--out dir]          verify access, pricing, freeze, plan; writes preflight.json
 *   --run-stage1 --run-dir D --preflight-file F --confirm <planHash> [--prior-usd N]
 *   --review-package --run-dir D     blind package + unblinding key (separate file)
 *   --aggregate --run-dir D --ratings R.json   winner from human ratings only
 *   --verify-archive [--archive F] [--extract-to EMPTY_DIR]   hash + safety check of the PAIGE-P0-002 package (held-out members never extracted)
 *   --reconcile-manifest M.json      compare an original fixture manifest with the current development fixtures
 *   --selftest [--out dir]           whole pipeline against the mock provider ($0)
 */
const fs = require('node:fs');
const path = require('node:path');
const B = require('../packages/paige-benchmark');
const { runPreflight, loadCohorts } = require('../packages/paige-benchmark/preflight');
const { createRunStore, createMemoryStore } = require('../packages/paige-benchmark/store');
const { createMockAdapter } = require('../packages/paige-benchmark/mockProvider');

const arg = (n, d = null) => { const i = process.argv.indexOf(n); return i > -1 ? process.argv[i + 1] : d; };
const has = (n) => process.argv.includes(n);
const out = (o) => console.log(JSON.stringify(o, null, 2));

async function main() {
  if (has('--freeze')) return out(B.writeFreeze());
  if (has('--governance')) { const g = B.runGovernanceFixtures(); out(g); process.exitCode = g.pass ? 0 : 1; return; }
  if (has('--verify-archive')) {
    const A = require('../packages/paige-benchmark/archive'); const file = arg('--archive', A.DEFAULT_ARCHIVE);
    const r = A.inspectArchive(file); const to = arg('--extract-to');
    if (r.ok && to) r.extracted = A.extractSafe(file, to, r);
    out({ ...r, entries: r.entries ? r.entries.slice(0, 200) : undefined }); process.exitCode = r.ok ? 0 : 1; return;
  }
  if (has('--reconcile-manifest')) return out(require('../packages/paige-benchmark/archive').reconcileManifest(arg('--reconcile-manifest'), B.loadDevCases()));
  if (has('--selftest')) return selftest();
  const prior = Number(arg('--prior-usd', 0));
  if (has('--preflight')) {
    const { cohorts } = loadCohorts();
    const { report, plan } = await runPreflight({ cohorts, priorProgramUsd: prior });
    const dir = arg('--out'); if (dir) { fs.mkdirSync(dir, { recursive: true }); fs.writeFileSync(path.join(dir, 'preflight.json'), JSON.stringify(report, null, 2) + '\n'); }
    out({ ...report, planOrderOmitted: plan.order.length }); process.exitCode = report.pass ? 0 : 1; return;
  }
  if (has('--run-stage1')) {
    const dir = arg('--run-dir'); const file = arg('--preflight-file'); const confirm = arg('--confirm');
    if (!dir || !file || !confirm) throw new Error('--run-dir, --preflight-file and --confirm are required');
    const { cohorts } = loadCohorts();
    const { report, plan, pricings, adapters, feedback } = await runPreflight({ cohorts, priorProgramUsd: prior });
    const saved = JSON.parse(fs.readFileSync(file, 'utf8'));
    if (!report.pass) { out({ refused: 'preflight_failed_at_run_time', checks: report.checks.filter((c) => !c.pass) }); process.exitCode = 1; return; }
    const store = createRunStore(dir);
    const meter = B.createBenchmarkMeter({ limits: B.STAGE1, priorProgramUsd: prior, programMaxUsd: B.PROGRAM.maxUsd, perRequest: B.PER_REQUEST, sink: store.meterSink });
    out(await B.runStage1({ cases: B.loadDevCases(), cohorts, adapters, pricings, meter, store, plan, report: saved, confirm, feedback: feedback.items }));
    return;
  }
  if (has('--review-package')) {
    const dir = arg('--run-dir'); const store = createRunStore(dir);
    const pkg = B.buildReviewPackage({ records: store.readAll().filter((r) => !r.mock), cases: B.loadDevCases(), seed: arg('--seed', 'paige-quality-001-stage1') });
    fs.writeFileSync(path.join(dir, 'review-package.md'), pkg.markdown); fs.writeFileSync(path.join(dir, 'review-sheet.csv'), pkg.csv);
    fs.writeFileSync(path.join(dir, 'UNBLINDING-KEY-do-not-share-with-reviewers.json'), JSON.stringify(pkg.key, null, 2) + '\n');
    return out({ samples: pkg.key.entries.length });
  }
  if (has('--aggregate')) {
    const dir = arg('--run-dir');
    const key = JSON.parse(fs.readFileSync(path.join(dir, 'UNBLINDING-KEY-do-not-share-with-reviewers.json'), 'utf8'));
    return out(B.aggregate({ ratings: JSON.parse(fs.readFileSync(arg('--ratings'), 'utf8')), key, minReviewers: Number(arg('--min-reviewers', 1)) }));
  }
  console.error('see header of scripts/paigeBenchmark.js for commands'); process.exitCode = 2;
}

async function selftest() {
  const cohorts = ['a', 'b', 'c', 'd', 'e'].map((x) => ({ cohortId: `cohort_${x}`, adapter: 'mock', modelId: `mock-model-${x}`, apiKeyEnv: `PAIGE_BENCH_COHORT_${x.toUpperCase()}_KEY` }));
  const att = { entries: cohorts.map((c) => ({ cohortId: c.cohortId, modelId: c.modelId, inputUsdPerMTok: 0.5, outputUsdPerMTok: 2, sourceUrl: 'https://example.invalid/pricing', verifiedBy: 'selftest', verifiedAt: new Date().toISOString() })) };
  const { report, plan, pricings } = await runPreflight({ cohorts, attestation: att, buildAdapters: false });
  const adapters = Object.fromEntries(cohorts.map((c) => [c.cohortId, createMockAdapter({ id: c.cohortId })]));
  const dir = arg('--out'); const store = dir ? createRunStore(dir) : createMemoryStore();
  const meter = B.createBenchmarkMeter({ limits: B.STAGE1, programMaxUsd: B.PROGRAM.maxUsd, perRequest: B.PER_REQUEST, sink: store.meterSink });
  // Self-test preflight cannot pass the live access check by design; mark it as the selftest authorization.
  const forced = { ...report, pass: true, checks: report.checks }; forced.reportHash = B.reportHash(forced);
  const summary = await B.runStage1({ cases: B.loadDevCases(), cohorts, adapters, pricings, meter, store, plan, report: forced, confirm: plan.planHash, mock: true });
  const pkg = B.buildReviewPackage({ records: store.readAll(), cases: B.loadDevCases(), seed: 'selftest', mock: true });
  out({ selftest: true, preflightChecksFailedAsExpected: report.checks.filter((c) => !c.pass).map((c) => c.id), completedUnits: summary.completed, requests: summary.meter.requests, samples: pkg.key.entries.length });
}

main().catch((e) => { console.error(e.code || e.message); process.exitCode = 1; });
