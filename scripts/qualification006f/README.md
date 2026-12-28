# 006F qualification

Use a full clean checkout with the five input commits and their ancestors available locally. Install Node 22, PostgreSQL 18.7 (including server and CLI binaries on PATH), Git, Bash 4+, OpenSSL, tar and an isolated Chrome or Chromium. Use a non-root Linux account, a process reaper, loopback-only test egress, and no database settings, secrets, provider access or workers. Install the pinned dependencies before testing.

```bash
npm ci --ignore-scripts
bash scripts/qualification006f/run.sh
```

The script resolves this clean HEAD once. It checks first-parent reconciliation with R2 and imports the checks directly from E at b3215df3a6c36cff47366090f9f8422504552afe into a temporary Git repository. E's original checkout and pins are unchanged. In this profile R is d03de14b3e3d752e05cee54134e66753187f6605, X remains 005X, C is the resolved 006F commit, and F is an unpublished child of R2. The temporary index substitutes only the two original F blobs, checks paths and modes, and never creates a fallback branch. Each round starts from new target trees and disposable clusters. A PASS requires identical redacted results and clean targets in both rounds. No historical replay, production readiness or live authority is implied.

## Regression comparison

Run on detached R2 and resolved 006F checkouts with identical toolchains and the original job timeouts. Check `git rev-parse HEAD HEAD^{tree}` and clean status before and after. Use each checkout's .github/workflows/full-regression.yml job environment, row-specific overrides and literal commands for all eight matrix rows and amo-ratchet. For anchor-outbound include the native tablet step first. Set CHROMIUM_PATH to the local browser and replace the Signal executable path with that same binary if the Chrome location is unavailable. Put PostgreSQL binaries first on PATH. Keep the AMO ratchet offline with no database URL.

```bash
# Independent diagnostics on both targets
export NODE_ENV=test
node --test --test-reporter=tap test/{clientsStartupHardening,anchorDailyOutboundPromotionSchemaPostgres}.test.js
node --test --test-reporter=tap test/scoutReplenishmentReliabilityQueuePostgres.test.js
npm run test:scout-owner-evidence
for file in packages/acquisition-mission/tests/*.test.js test/acquisitionMission.test.js; do
  NODE_OPTIONS='--require ./test/helpers/denyWebsiteEvidenceNetwork.cjs' node --test --test-reporter=tap "$file" || echo "Failed file $file"
done
# 006F only
node --test --test-reporter=tap --test-concurrency=1 test/runtime*005*.test.js
```

Use E's preparation coverage table and additional matched test selections with R2 and 006F replacing R and C1. The reference is available without a checkout via the command below.

```bash
git show b3215df3a6c36cff47366090f9f8422504552afe:scripts/qualification006e/README.md
```

## Transaction boundaries

Explicit company clients prepare on the supplied connection. Pool preparation precedes checkout. Prepared callers check catalog columns and verified managed callers rely on the restricted schema. A missing column refuses the operation. The legacy owner fixture can roll back its own schema changes.

Ordinary Scout promotion retains the pinned session, provider accounting and inner transaction. The scheduled exception uses the existing private row and adapter binding. Its outer recovery transaction alone commits after the decision, handoff, admission check and final fence. The 005X canonical terminal marker preserves the original queue row. The injected failures check that paid-attempt accounting survives while all promotion writes roll back. No general queue deletion privilege is required.
