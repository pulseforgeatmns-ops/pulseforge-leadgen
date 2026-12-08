// SPEC-PENNY-GADS-009 PR 1 — bounded, READ-ONLY live collector verification (operator-run).
// Body template: the generator wraps it with the three collector modules. Not production code.
'use strict';

const path = require('path');
const ANCHOR_CLIENT_ID = 10;
const SEARCH_BUDGET = 40;
const ROW_CAP = 200;

function parseArgs(argv) {
  const a = { confirm: argv.includes('--confirm-production'), days: 14, rows: ROW_CAP };
  for (const x of argv) { if (x.startsWith('--window-days=')) a.days = Number(x.split('=')[1]); if (x.startsWith('--max-rows=')) a.rows = Number(x.split('=')[1]); }
  const unknown = argv.filter((x) => x !== '--confirm-production' && !x.startsWith('--window-days=') && !x.startsWith('--max-rows='));
  if (!Number.isInteger(a.rows) || a.rows < 50 || a.rows > 2000) throw new Error('--max-rows must be an integer 50..2000');
  if (unknown.length) throw new Error(`Unknown argument(s): ${unknown.join(', ')}`);
  if (!Number.isInteger(a.days) || a.days < 1 || a.days > 60) throw new Error('--window-days must be an integer 1..60');
  return a;
}

// Every SQL statement must be a SELECT/WITH or a transaction-control statement inside READ ONLY.
const SQL_OK = /^\s*(select|with|begin transaction read only|commit|rollback|set transaction read only)\b/i;
function guardPool(pool, log) {
  const check = (sql) => {
    const text = typeof sql === 'string' ? sql : (sql && sql.text) || '';
    if (!SQL_OK.test(text) || /\b(insert|update|delete|drop|alter|truncate|create|grant)\b/i.test(text.replace(/'[^']*'/g, ''))) {
      log.sqlRejected += 1;
      throw new Error('READ_ONLY_SQL_GUARD: statement refused');
    }
    log.sql += 1;
  };
  return {
    query: (sql, params) => { check(sql); return pool.query(sql, params); },
    connect: async () => {
      const c = await pool.connect();
      return { query: (sql, params) => { check(sql); return c.query(sql, params); }, release: () => c.release() };
    },
  };
}

const lines = [];
const out = (status, label, detail) => { lines.push({ status, label }); console.log(`${status.padEnd(10)} ${label}${detail ? ` — ${detail}` : ''}`); };

async function main() {
  const args = parseArgs(process.argv.slice(2));
  if (!args.confirm) {
    console.log(`SPEC-PENNY-GADS-009 PR 1 live collector verification (tenant ${ANCHOR_CLIENT_ID})
Usage: node - --confirm-production [--window-days=14] [--max-rows=200] <<'EOF' ...
Read-only: Google Ads OAuth refresh + googleAds:search (budget ${SEARCH_BUDGET}); SELECT-only SQL. No keyword text, identities or credentials are printed.`);
    process.exit(2);
  }
  __baseReq('dotenv').config({ quiet: true });
  const pool = __baseReq(path.join(__base, 'db'));
  const log = { sql: 0, sqlRejected: 0 };
  const guarded = guardPool(pool, log);
  const t0 = Date.now();
  const bundle = await collectDiagnosticEvidence({
    tenantId: ANCHOR_CLIENT_ID, pool: guarded, window: undefined, windowDays: args.days,
    maxRows: args.rows, maxSearchRequests: SEARCH_BUDGET,
  });

  const id = bundle.identity || {};
  out(id.established ? 'PASS' : 'FAIL', 'account identity established (customer.id matches linked account)', id.established ? null : id.reason);
  out(bundle.account && bundle.account.customerId ? 'PASS' : 'FAIL', 'tenant ownership of linked account verified');
  const rz = bundle.reportingTimeZone || {};
  out(rz.source === 'google_ads_account_time_zone' ? 'PASS' : 'INFO', `reporting zone ${rz.timeZone} (source ${rz.source})`, rz.disagreement ? 'account and tenant zones differ' : null);
  if (bundle.window) out('INFO', `window ${bundle.window.start}..${bundle.window.end} (${bundle.window.days}d), history ${bundle.window.historyDays}d from ${bundle.window.historyStart}`);

  console.log('\n-- capability matrix (observed, not assumed) --');
  for (const row of buildCapabilityMatrix(bundle)) {
    const s = bundle.sources[row.sourceId];
    const st = s.state === 'available' ? (s.partial ? 'PARTIAL' : 'PASS') : (s.state === 'unsupported' ? 'UNSUPPORTED' : 'UNVERIFIED');
    const f = row.failure ? ` ${row.failure.kind} ${JSON.stringify(row.failure.providerCodes)}` : '';
    const rm = row.fieldRemovals.length ? ` removed=${row.fieldRemovals.map((r) => r.name).join(',')}` : '';
    out(st, `${row.sourceId}: ${s.state}, rows=${s.rowCount}${s.truncated ? ' TRUNCATED' : ''}, empty=${row.emptyResultMeaning}`, `${f}${rm}`.trim() || row.reason || null);
    if (s.state === 'available') for (const [name, fs] of Object.entries(row.fields)) if (fs !== 'available') console.log(`             field ${name}: ${fs}${s.fields[name].reason ? ` (${s.fields[name].reason})` : ''}`);
  }

  console.log('\n-- operational signals / history / audit --');
  out((bundle.operationalSignals || []).length ? 'FAIL' : 'PASS', 'no operational account failure', (bundle.operationalSignals || []).map((x) => `${x.sourceId}:${x.kind}`).join(', ') || null);
  const hc = bundle.historyCoverage;
  if (hc) {
    out(hc.satisfied.priorPeriod ? 'PASS' : 'INFO', `history for prior-period baseline: need ${hc.requiredDays.priorPeriod}d, requested ${hc.collectedDays}d${hc.truncated ? ' (series TRUNCATED: not established)' : ''}`);
    out(hc.satisfied.trailingMedian ? 'PASS' : 'INFO', `history for 8-week median: need ${hc.requiredDays.trailingMedian}d, requested ${hc.collectedDays}d${hc.truncated ? ' (series TRUNCATED: not established)' : ''}`, hc.observed ? `earliest row ${hc.observed.earliestRowDate} (not an activation date)` : null);
  }
  const tr = bundle.truncation || { any: false, sources: [] };
  console.log('\n-- truncation (a truncated source establishes nothing about health) --');
  out(tr.any ? 'INCOMPLETE' : 'PASS', tr.any ? `${tr.sources.length} source(s) hit the ${args.rows}-row cap` : `no source reached the ${args.rows}-row cap`);
  for (const t of tr.sources) {
    out('INCOMPLETE', `${t.sourceId}: truncated at ${t.rowCap} rows`, `affected fields: ${t.affectedFields.join(', ')}`);
    console.log(`             no healthy/absence conclusion permitted; canAssertNoProblem refuses (${canAssertNoProblem(bundle, t.sourceId, [t.affectedFields[0]]).reason})`);
  }
  if (hc && hc.truncated) out('INCOMPLETE', 'daily history truncated: neither baseline method is established', 're-run with a larger --max-rows to verify baseline coverage');
  const ra = bundle.requestAudit || {};
  out(ra.rejectedRequests === 0 && ra.mutateRequests === 0 ? 'PASS' : 'FAIL', `request audit: token=${ra.tokenRequests} search=${ra.searchRequests} rejected=${ra.rejectedRequests} mutate=${ra.mutateRequests}`);
  out(log.sqlRejected === 0 ? 'PASS' : 'FAIL', `SQL guard: ${log.sql} read-only statements, ${log.sqlRejected} refused`);
  out('INFO', `limitations: ${(bundle.limitations || []).join('; ') || 'none'}`);
  console.log(`\nelapsed ${Date.now() - t0}ms`);
  const failed = lines.some((l) => l.status === 'FAIL');
  const incomplete = lines.some((l) => l.status === 'INCOMPLETE');
  if (incomplete) console.log('\nDIAGNOSTIC LIMITATION: evidence is INCOMPLETE; nothing above supports a healthy-state conclusion for the truncated sources.');
  console.log(failed ? '\nRESULT: FAIL' : incomplete ? '\nRESULT: INCOMPLETE (queries ran; re-run with a larger --max-rows to complete the evidence)' : '\nRESULT: collector verified (see INFO/UNVERIFIED/UNSUPPORTED rows for what the live API did not provide)');
  process.exit(failed ? 1 : 0);
}

main().catch((e) => { console.error('FAIL: verification aborted:', e && e.code ? e.code : 'error', String((e && e.message) || e).slice(0, 200)); process.exit(1); });
