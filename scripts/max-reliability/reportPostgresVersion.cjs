#!/usr/bin/env node
'use strict';

// MAX-P0-005 PR-B2-R2: readable, literal evidence of the PostgreSQL server that
// actually answers queries in CI. Starts one disposable instance exactly the way
// the reliability suites do (helper reads SHOW server_version from the RUNNING
// server), then prints the observed version as a workflow annotation, a
// job-summary table row and plain log lines. node:test rewrites suite stderr, so
// the suites' own version lines are not reliably readable in the hosted log;
// this step is. It exits non-zero when MAX_P005_EXPECT_PG_MAJOR is set and the
// running major differs (the helper throws), or when REQUIRE is set without a pin.
// Read-only apart from a throwaway data directory under the OS temp dir.

const fs = require('node:fs');
const path = require('node:path');
const { startDisposablePostgres } = require(path.join(__dirname, '..', '..', 'test', 'helpers', 'disposablePostgres'));

(async () => {
  const instance = await startDisposablePostgres('pg-version-report-');
  try {
    const expected = process.env.MAX_P005_EXPECT_PG_MAJOR || 'unset';
    const line = `running PostgreSQL server_version=${instance.serverVersion} major=${instance.serverMajor} expected_major=${expected}`;
    const out = [];
    if (process.env.GITHUB_ACTIONS === 'true') out.push(`::notice title=PostgreSQL server_version (running server)::${line}`);
    out.push(line);
    process.stdout.write(`${out.join('\n')}\n`);
    if (process.env.GITHUB_STEP_SUMMARY) {
      fs.appendFileSync(
        process.env.GITHUB_STEP_SUMMARY,
        `### PostgreSQL version evidence\n\n| server_version | major | expected major |\n|---|---|---|\n| ${instance.serverVersion} | ${instance.serverMajor} | ${expected} |\n\n`,
      );
    }
  } finally {
    await instance.stop();
  }
})().catch((error) => {
  process.stderr.write(`${error.message}\n`);
  process.exit(1);
});
