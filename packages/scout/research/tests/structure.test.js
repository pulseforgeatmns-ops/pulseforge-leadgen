'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');

const ROOT = path.resolve(__dirname, '../../../..');
const RESEARCH = path.join(ROOT, 'packages/scout/research');
const read = (p) => fs.readFileSync(p, 'utf8');
const requires = (src) => [...src.matchAll(/require\(\s*['"]([^'"]+)['"]\s*\)/g)].map((m) => m[1]);

function walk(dir, out = []) {
  for (const e of fs.readdirSync(dir, { withFileTypes: true })) {
    if (['node_modules', '.git', 'artifacts'].includes(e.name)) continue;
    const full = path.join(dir, e.name);
    if (e.isDirectory()) walk(full, out); else if (e.name.endsWith('.js') || e.name.endsWith('.cjs')) out.push(full);
  }
  return out;
}

test('only the existing governed cycle can attach the Max composition point', () => {
  const offenders = [];
  for (const file of walk(ROOT)) {
    const rel = path.relative(ROOT, file);
    if (rel.startsWith('packages/scout/research/') || rel.startsWith('test/') || rel.includes('/tests/') || rel.startsWith('scripts/')) continue;
    const imports = requires(read(file));
    if (imports.some((r) => /scoutIntelligenceBridgeFixture/.test(r))) offenders.push(rel);
    if (imports.some((r) => /scout\/research/.test(r)) && rel !== 'services/maxReliability/scoutResearchCycle.js') offenders.push(rel);
    if (imports.some((r) => /(?:^|\/)scoutResearchCycle(?:\.js)?$/.test(r)) && rel !== 'services/scoutResearchOnlyCycle.js') offenders.push(rel);
  }
  assert.deepEqual(offenders, []);
});

test('the research package cannot reach persistence, qualification, allocation, budget internals, outbound or credentials', () => {
  const forbidden = /(?:^|\/)(?:db|dbClient|anchorTriggerEventQualification|anchorTriggerEventAllocation\w*|anchorTriggerEventResearchBudget|apiSpendControl|maxOutboundControlLoop|emmett\w*|paige\w*|missionLease|externalActionLedger)(?:\.js)?$/i;
  for (const file of walk(RESEARCH)) {
    const rel = path.relative(ROOT, file);
    if (rel.includes('/tests/') || rel.includes('/eval/')) continue;
    for (const r of requires(read(file))) {
      assert.ok(!forbidden.test(r), `${rel} requires ${r}`);
      assert.ok(!/^(?:pg|axios|@anthropic-ai\/sdk|node-fetch|https?)$/.test(r), `${rel} requires network/db module ${r}`);
    }
    assert.ok(!/process\.env|ANTHROPIC_API_KEY/.test(read(file)) || /ShadowEvidenceReader\.js$/.test(file), `${rel} reads environment`);
  }
});

test('the shadow module reads exactly two env names, both default-off switches, and no credentials', () => {
  const src = read(path.join(RESEARCH, 'ShadowEvidenceReader.js'));
  const names = [...src.matchAll(/env\.([A-Z_]+)/g)].map((m) => m[1]).sort();
  assert.deepEqual(names, ['SCOUT_EVIDENCE_READER_MODEL', 'SCOUT_EVIDENCE_READER_SHADOW']);
});

test('eval fixtures are never imported by library code', () => {
  for (const file of walk(RESEARCH)) {
    const rel = path.relative(ROOT, file);
    if (rel.includes('/tests/') || rel.includes('/eval/')) continue;
    assert.ok(!requires(read(file)).some((r) => /eval\//.test(r)), rel);
  }
});

test('the hard aggregate research budget still authorizes no model spend (spending needs a separately reviewed change)', () => {
  const src = read(path.join(ROOT, 'services/anchorTriggerEventResearchBudget.js'));
  assert.ok(!/anthropic|claude|scout_evidence_reader/i.test(src));
  assert.match(src, /anchor_trigger_research_operation_not_authorized/);
});

test('no production code sets a shadow reader', () => {
  const setters = [];
  for (const file of walk(path.join(ROOT, 'services'))) {
    const src = read(file);
    for (const m of src.matchAll(/shadowReader\s*(?::|=(?!=))\s*(?!\s*opts\.shadowReader\b)/g)) setters.push(`${path.relative(ROOT, file)}@${m.index}`);
  }
  // Only the two seam files mention it; the adapter merely forwards an injected value.
  assert.deepEqual(setters, []);
});
