'use strict';

const { createHash } = require('node:crypto');

const TRACKS = Object.freeze([
  { id: 'native_initial', label: 'Model-native, first draft', condition: 'native', kind: 'initial_draft' },
  { id: 'native_revised', label: 'Model-native, after critique and revision', condition: 'native', kind: 'revised_draft' },
  { id: 'pipeline_initial', label: "Inside Paige's composition pipeline, first draft", condition: 'pipeline', kind: 'initial_draft' },
  { id: 'pipeline_revised', label: "Inside Paige's composition pipeline, after critique and revision", condition: 'pipeline', kind: 'revised_draft' },
]);

// Deterministic PRNG so a package can be rebuilt identically from the same seed.
function mulberry(seed) { let a = seed >>> 0; return () => { a |= 0; a = (a + 0x6D2B79F5) | 0; let t = Math.imul(a ^ (a >>> 15), 1 | a); t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t; return ((t ^ (t >>> 14)) >>> 0) / 4294967296; }; }
const seedFrom = (s) => parseInt(createHash('sha256').update(String(s)).digest('hex').slice(0, 8), 16);
function shuffle(arr, rnd) { const a = arr.slice(); for (let i = a.length - 1; i > 0; i--) { const j = Math.floor(rnd() * (i + 1)); [a[i], a[j]] = [a[j], a[i]]; } return a; }

/**
 * Blind side-by-side package. The reviewer sees case context and unlabeled
 * samples. Cohort, model, cost, latency and every model-generated score stay out
 * of the review document; the unblinding key is a separate artifact.
 */
function buildReviewPackage({ records, cases, seed, mock = false }) {
  const byCase = Object.fromEntries(cases.map((c) => [c.id, c]));
  const key = []; const sheet = []; const sections = [];
  const caseIds = [...new Set(records.map((r) => r.caseId))].sort();
  for (const caseId of caseIds) {
    const fx = byCase[caseId]; if (!fx) continue;
    const rnd = mulberry(seedFrom(`${seed}:${caseId}`));
    sections.push(`## ${fx.category.replace(/_/g, ' ')}  (${caseId})`, '',
      `**Format:** ${fx.channel}  `, `**Audience:** ${fx.audience.who}  `, `**Relationship:** ${fx.audience.relationship}  `,
      `**What is at stake:** ${fx.audience.stakes}  `, `**Objective:** ${fx.objective}  `, '**Facts the writer was given:**', ...fx.facts.map((f) => `- ${f.text}`), '');
    // One shuffled label space per case across all tracks, so a label reveals neither track nor cohort.
    const samples = [];
    for (const t of TRACKS) for (const r of records.filter((x) => x.caseId === caseId && x.kind === t.kind && x.condition === t.condition && typeof x.text === 'string' && x.text.trim())) samples.push({ t, r });
    const ordered = shuffle(samples, rnd);
    ordered.forEach((s, i) => {
      const label = `${caseId.slice(4, 6)}-${String.fromCharCode(65 + (i % 26))}${i >= 26 ? Math.floor(i / 26) : ''}`;
      sections.push(`### Sample ${label}`, '', '```text', s.r.text, '```', '');
      key.push({ label, caseId, track: s.t.id, cohortId: s.r.cohortId, modelId: s.r.modelId, textSha256: s.r.textSha256 });
      sheet.push({ label, caseId });
    });
  }
  const header = [
    '# Paige editorial benchmark: blind side-by-side review', '',
    mock ? '> **SYNTHETIC SELF-TEST OUTPUT. Produced by a deterministic mock provider. Not model writing. Do not review.**\n' : '',
    'Rate each sample on the attached sheet (1-5): voice, audience fit, specificity, clarity; then would_send (y/n).',
    'Samples are unlabeled and shuffled within each case. Model scores, cost and latency are withheld on purpose. Score before reading any appendix.', '',
  ].join('\n');
  const csv = ['label,caseId,voice_1_5,audience_fit_1_5,specificity_1_5,clarity_1_5,would_send_y_n,notes', ...sheet.map((s) => `${s.label},${s.caseId},,,,,,`)].join('\n') + '\n';
  return { markdown: `${header}\n${sections.join('\n')}`, csv, key: { seed, mock, entries: key } };
}

module.exports = { buildReviewPackage, TRACKS };
