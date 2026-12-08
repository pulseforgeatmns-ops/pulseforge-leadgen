'use strict';

const fs = require('node:fs');
const path = require('node:path');
const { STAGE1, PROGRAM } = require('./limits');
const { loadDevCases, verifyFrozen } = require('./fixtures');
const { runGovernanceFixtures } = require('./governance');
const { resolvePricing, loadAttestation } = require('./pricing');
const { createAdapter, assertNotExcluded } = require('./providers');
const { buildPlan } = require('./plan');
const { reportHash } = require('./runner');
const { loadOperatorFeedback } = require('./editorialContext');

/** Static scan: the package must not reach production persistence, outbound, publication or routing. */
function isolationScan(root = __dirname) {
  const FORBIDDEN = [/require\(\s*['"][^'"]*\/(?:db|dbClient)['"]\s*\)/, /require\(\s*['"]pg['"]\s*\)/, /apiSpendControl/, /meteredAnthropic/, /meteredGemini/,
    /publishPipeline|SocialContentPublish|paigeSocialContentPublication/, /paigeAgent/, /brevo|sendEmail|nodemailer|twilio/i, /specialistDelegation|WorkspaceEngine/];
  const hits = [];
  const walk = (d) => fs.readdirSync(d, { withFileTypes: true }).forEach((e) => {
    const p = path.join(d, e.name);
    if (e.isDirectory()) { if (e.name !== 'tests' && e.name !== 'fixtures') walk(p); return; }
    if (!e.name.endsWith('.js') || e.name === 'preflight.js') return;
    const src = fs.readFileSync(p, 'utf8').replace(/\/\*[\s\S]*?\*\//g, '').replace(/^\s*\/\/.*$/gm, '');
    for (const re of FORBIDDEN) if (re.test(src)) hits.push(`${e.name}:${re}`);
  });
  walk(root);
  return hits;
}

function loadOperatorFeedbackSafe() { try { return loadOperatorFeedback(); } catch (e) { return { items: [], sha256: null, declared: 'invalid', error: e.message }; } }

function loadCohorts(file = process.env.PAIGE_BENCH_COHORTS_FILE || path.join(__dirname, 'config', 'cohorts.stage1.json')) {
  if (!file || !fs.existsSync(file)) return { cohorts: [], source: null };
  return { cohorts: JSON.parse(fs.readFileSync(file, 'utf8')).cohorts || [], source: path.basename(file) };
}

async function runPreflight({ cohorts, env = process.env, fetchImpl, now = new Date(), priorProgramUsd = 0, attestation, buildAdapters = true, feedback = loadOperatorFeedbackSafe() } = {}) {
  const checks = []; const add = (id, pass, detail) => checks.push({ id, pass: !!pass, detail: pass ? null : detail });
  const cases = loadDevCases();

  add('cohort_count', cohorts.length === STAGE1.cohorts, `expected ${STAGE1.cohorts} cohorts, got ${cohorts.length}`);
  const excluded = cohorts.filter((c) => { try { assertNotExcluded(c); return false; } catch { return true; } }).map((c) => c.cohortId);
  add('anthropic_excluded', excluded.length === 0, `excluded provider configured: ${excluded.join(',')}`);
  add('model_ids_exact', cohorts.length > 0 && cohorts.every((c) => typeof c.modelId === 'string' && c.modelId.length > 0), 'every cohort needs an exact model identifier');
  add('credentials_present_and_isolated', cohorts.length > 0 && cohorts.every((c) => c.apiKeyEnv && env[c.apiKeyEnv] && !/^(GEMINI_API_KEY|ANTHROPIC_API_KEY|OPENAI_API_KEY)$/.test(c.apiKeyEnv)),
    'each cohort needs its own benchmark-only key variable set (never a production key); names only are reported');

  // Account-specific model access: a listing read per cohort, no generation.
  const adapters = {};
  const accessFailures = [];
  if (buildAdapters) {
    for (const c of cohorts) {
      try {
        adapters[c.cohortId] = createAdapter(c, { env, fetchImpl });
        const v = await adapters[c.cohortId].verifyModel(c.modelId);
        if (!v.ok) accessFailures.push(`${c.cohortId}:http_${v.status}:served=${v.servedModel || 'none'}`);
      } catch (e) { accessFailures.push(`${c.cohortId}:${e.code || e.name}`); }
    }
  }
  add('account_model_access', buildAdapters && cohorts.length > 0 && accessFailures.length === 0, accessFailures.join('; ') || 'not attempted');

  const pricings = {}; const pricingFailures = [];
  let att = attestation; try { att = att || loadAttestation(); } catch (e) { pricingFailures.push(e.code); }
  for (const c of cohorts) { try { pricings[c.cohortId] = resolvePricing(c, { attestation: att, now }); } catch (e) { pricingFailures.push(`${c.cohortId}:${e.code}`); } }
  add('pricing_attested_current', cohorts.length > 0 && pricingFailures.length === 0, pricingFailures.join('; '));

  const frozen = verifyFrozen();
  add('fixtures_and_prompts_frozen', frozen.ok, frozen.reason + (frozen.changed ? `: ${frozen.changed.join(',')}` : ''));
  const cats = new Set(cases.map((c) => c.category));
  add('nine_cases_one_per_category', cases.length === STAGE1.cases && cats.size === STAGE1.cases, `cases=${cases.length} categories=${cats.size}`);
  const gov = runGovernanceFixtures();
  add('five_governance_fixtures_pass', gov.pass, gov.results.filter((r) => !r.pass).map((r) => r.id).join(','));

  add('operator_feedback_decided', feedback.declared === 'export' || feedback.declared === 'none',
    feedback.declared === 'invalid' ? feedback.error : 'set PAIGE_BENCH_OPERATOR_FEEDBACK_FILE to an operator-approved export, or PAIGE_BENCH_OPERATOR_FEEDBACK=none to run the pipeline condition without it. Synthetic feedback is never used.');
  const plan = buildPlan({ cases, cohorts: cohorts.length ? cohorts : [], pricings, feedback: feedback.items, feedbackSha256: feedback.sha256 });
  add('plan_within_stage_limits', plan.admissible && cohorts.length === STAGE1.cohorts && plan.requests === STAGE1.maxRequests, `violations=${plan.violations.join(',') || 'none'} requests=${plan.requests}`);
  add('program_spend_headroom', priorProgramUsd + plan.worstCaseUsd <= PROGRAM.maxUsd, `prior ${priorProgramUsd} + worst case ${plan.worstCaseUsd} exceeds ${PROGRAM.maxUsd}`);
  const iso = isolationScan();
  add('benchmark_isolated_from_production', iso.length === 0, iso.join('; '));

  const body = { spec: 'PAIGE-QUALITY-001', stage: 'stage1', generatedAt: now.toISOString(), pass: checks.every((c) => c.pass), checks,
    manifestHash: frozen.manifestHash || null, operatorFeedback: { declared: feedback.declared, sha256: feedback.sha256, items: feedback.items.length }, planHash: plan.planHash, planSummary: { requests: plan.requests, worstCaseInputTokens: plan.worstCaseInputTokens,
      worstCaseOutputTokens: plan.worstCaseOutputTokens, worstCaseUsd: plan.worstCaseUsd }, priorProgramUsd };
  return { report: { ...body, reportHash: reportHash(body) }, plan, pricings, adapters, feedback };
}

module.exports = { runPreflight, isolationScan, loadCohorts };
