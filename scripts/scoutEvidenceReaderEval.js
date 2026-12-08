#!/usr/bin/env node
'use strict';

/**
 * SPEC-SCOUT-P0-INTELLIGENCE-FOUNDATION-001 evaluation CLI.
 *
 *   --offline (default)   deterministic reader vs scripted readings; no network, no spend
 *       [--write <file>] [--json]
 *   --plan --model-id <id>
 *                         price the corpus at the model's worst-case reservation; no network
 *   --live --model-id <id> --max-usd <n> --confirm-paid
 *                         one real model call per corpus page, through an in-process hard cap.
 *                         REQUIRES a separately authorized run and SCOUT_EVAL_ANTHROPIC_API_KEY.
 *                         Never reads production credentials, databases or the research budget.
 *
 * Nothing here writes to a database or publishes anything.
 */

const fs = require('node:fs');
const { runEvaluation, runDeterministic, score } = require('../packages/scout/research/eval/runEvaluation');
const { formatReport } = require('../packages/scout/research/eval/formatReport');
const { CASES, NOW } = require('../packages/scout/research/eval/corpusIndex');
const { createAnthropicReaderProvider } = require('../packages/scout/research/providers');
const { createEvidenceReader } = require('../packages/scout/research/EvidenceReader');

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

function plan(modelId) {
  const provider = createAnthropicReaderProvider({ client: { messages: { create: async () => { throw new Error('plan makes no calls'); } } } });
  let total = 0;
  const rows = [];
  for (const c of CASES) {
    const est = provider.estimateUsd(provider.buildRequest({ model: modelId, pageText: c.pageText, category: c.category, now: NOW }));
    if (est == null) throw new Error(`model "${modelId}" cannot be priced; refusing`);
    rows.push({ case: c.id, worstCaseUsd: est });
    total += est;
  }
  return { modelId, pages: rows.length, worstCaseTotalUsd: Math.round(total * 1e4) / 1e4, perPageMaxUsd: Math.max(...rows.map((r) => r.worstCaseUsd)), rows };
}

async function live(a) {
  const missing = [];
  if (!a['model-id']) missing.push('--model-id');
  if (!(Number(a['max-usd']) > 0)) missing.push('--max-usd <positive number>');
  if (a['confirm-paid'] !== true) missing.push('--confirm-paid');
  if (!process.env.SCOUT_EVAL_ANTHROPIC_API_KEY) missing.push('SCOUT_EVAL_ANTHROPIC_API_KEY');
  if (missing.length) { console.error(`live evaluation refused; missing: ${missing.join(', ')}`); process.exit(2); }
  const p = plan(a['model-id']);
  if (p.worstCaseTotalUsd > Number(a['max-usd'])) {
    console.error(`live evaluation refused: worst case $${p.worstCaseTotalUsd} exceeds --max-usd $${a['max-usd']}`);
    process.exit(2);
  }
  const { createEvalSpendCap } = require('../packages/max/interpretation/eval/evalSpendCap');
  const cap = createEvalSpendCap({ maxUsd: Number(a['max-usd']) });
  const SDK = require('@anthropic-ai/sdk');
  const Anthropic = SDK.Anthropic || SDK;
  const client = new Anthropic({ apiKey: process.env.SCOUT_EVAL_ANTHROPIC_API_KEY, maxRetries: 0 });
  const reader = createEvidenceReader({ provider: createAnthropicReaderProvider({ client }), model: a['model-id'], budget: cap });
  const rows = [];
  for (const c of CASES) {
    if (cap.exhausted) break;
    const result = await reader.read({ pageText: c.pageText, category: c.category, now: NOW });
    rows.push({
      caseId: c.id,
      klass: c.klass,
      case: c,
      out: {
        admitted: (result.events || []).filter((e) => e.status === 'verified')
          .map((e) => ({ organizationName: e.claim.organizationName, city: e.claim.city, eventDate: e.claim.eventDate })),
        investigate: (result.events || []).filter((e) => e.status === 'needs_investigation').map((e) => e.reasons.map((r) => r.code)),
        degraded: result.status === 'degraded',
        reason: result.reason,
      },
    });
  }
  const deterministic = score(CASES.map((c) => ({ caseId: c.id, case: c, out: runDeterministic(c) })));
  console.log(JSON.stringify({ model: a['model-id'], spend: cap.snapshot(), pagesRead: rows.length, liveReader: score(rows), deterministic }, null, 2));
}

(async () => {
  const a = parseArgs(process.argv.slice(2));
  if (a.live) return live(a);
  if (a.plan) {
    if (!a['model-id']) { console.error('--plan requires --model-id'); process.exit(2); }
    console.log(JSON.stringify(plan(a['model-id']), null, 2));
    return undefined;
  }
  const result = await runEvaluation();
  if (a.json) { const { detail, ...slim } = result; console.log(JSON.stringify(slim, null, 2)); return undefined; }
  const md = formatReport(result);
  if (a.write) { fs.writeFileSync(a.write, md); console.log(`wrote ${a.write}`); } else console.log(md);
  return undefined;
})().catch((e) => { console.error(e.message); process.exit(1); });
