#!/usr/bin/env node
'use strict';

/**
 * SPEC-SCOUT-P0-INTELLIGENCE-FOUNDATION-001 evaluation CLI.
 *
 *   --offline (default)   deterministic reader vs scripted readings; no network, no spend
 *       [--write <file>] [--json]
 *   --plan --model-id <id>
 *                         price the corpus at the model's worst-case reservation; no network
 *       [--reference-labels n07-opening-v1] uses the separately audited scoring reference
 *   --live --model-id <id> --max-usd <n> --max-calls <n> --confirm-paid [--preflight] [--out <dir>]
 *       [--reference-labels n07-opening-v1] scores n07 as Northgate's opening while
 *                         retaining the original score separately; ceiling stays <= $2.60
 *                         one real model call per page (33 corpus + 8 ownership probes), through an in-process hard cap
 *                         (ceiling <= $3.00 in code; no retry; exit 0 PASS / 3 acceptance FAIL / 2 refused).
 *                         REQUIRES a separately authorized run and SCOUT_EVAL_ANTHROPIC_API_KEY.
 *                         Never reads production credentials, databases or the research budget.
 *
 * Nothing here writes to a database or publishes anything.
 */

const fs = require('node:fs');
const path = require('node:path');
const { runEvaluation } = require('../packages/scout/research/eval/runEvaluation');
const { formatReport } = require('../packages/scout/research/eval/formatReport');
const { plan, runLiveEvaluation, runCompatibilityProbe } = require('../packages/scout/research/eval/liveEvaluation');
const { sanitizedProviderError } = require('../packages/scout/research/eval/providerError');

function parseArgs(argv) {
  const out = { _: [] };
  for (let i = 0; i < argv.length; i += 1) {
    const a = argv[i];
    if (!a.startsWith('--')) { out._.push(a); continue; }
    const key = a.slice(2);
    const next = argv[i + 1];
    if (next !== undefined && !next.startsWith('--')) { out[key] = next; i += 1; } else out[key] = true;
  }
  return out;
}

async function live(a) {
  if (a.live && a.probe) { console.error('choose --live or --probe'); process.exit(2); }
  const missing = [];
  if (!a['model-id']) missing.push('--model-id');
  if (!(Number(a['max-usd']) > 0)) missing.push('--max-usd <positive number>');
  if (!(Number(a['max-calls']) > 0)) missing.push('--max-calls <positive integer>');
  if (a['confirm-paid'] !== true) missing.push('--confirm-paid');
  if (!process.env.SCOUT_EVAL_ANTHROPIC_API_KEY) missing.push('SCOUT_EVAL_ANTHROPIC_API_KEY');
  if (missing.length) { console.error(`live evaluation refused; missing: ${missing.join(', ')}`); process.exit(2); }
  const SDK = require('@anthropic-ai/sdk');
  const Anthropic = SDK.Anthropic || SDK;
  const client = new Anthropic({ apiKey: process.env.SCOUT_EVAL_ANTHROPIC_API_KEY, maxRetries: 0 });
  if (a.preflight) {
    // Free: models.retrieve consumes no tokens. Confirms the id exists for this key.
    try { const m = await client.models.retrieve(a['model-id']); console.error(`preflight ok: ${m && m.id}`); } catch (e) { console.error(`preflight failed: ${JSON.stringify(sanitizedProviderError(e))}`); process.exit(2); }
  }
  let result;
  try {
    result = a.probe
      ? await runCompatibilityProbe({ client, modelId: a['model-id'], maxUsd: Number(a['max-usd']), maxCalls: Number(a['max-calls']) })
      : await runLiveEvaluation({ client, modelId: a['model-id'], maxUsd: Number(a['max-usd']),
        maxCalls: Number(a['max-calls']), referenceLabelVersion: a['reference-labels'] || 'original' });
  } catch (e) {
    if (e.code) { console.error(`live evaluation refused: ${e.message}`); process.exit(2); }
    throw e;
  }
  const outDir = a.out || path.join('artifacts', 'scout-evidence-reader-eval');
  fs.mkdirSync(outDir, { recursive: true });
  const file = path.join(outDir, `${a.probe ? 'probe' : 'live'}-${new Date().toISOString().replace(/[:.]/g, '-')}.json`);
  fs.writeFileSync(file, JSON.stringify(result, null, 2));
  const { raw, ...summary } = result;
  console.log(JSON.stringify({ ...summary, rawResultFile: file }, null, 2));
  process.exit(a.probe ? (result.status === 'read' && !result.spend.refused ? 0 : 3) : (result.acceptance.verdict === 'PASS' ? 0 : 3));
}

(async () => {
  const a = parseArgs(process.argv.slice(2));
  if (a.live || a.probe) return live(a);
  if (a.plan) {
    if (!a['model-id']) { console.error('--plan requires --model-id'); process.exit(2); }
    console.log(JSON.stringify(plan(a['model-id'], a['reference-labels'] || 'original'), null, 2));
    return undefined;
  }
  const result = await runEvaluation();
  if (a.json) { const { detail, ...slim } = result; console.log(JSON.stringify(slim, null, 2)); return undefined; }
  const md = formatReport(result);
  if (a.write) { fs.writeFileSync(a.write, md); console.log(`wrote ${a.write}`); } else console.log(md);
  return undefined;
})().catch((e) => { console.error(e.message); process.exit(1); });
