# 007Y · Canonical tenant knowledge

This profile compares the frozen conversational workspace with the committed
007Y checkout. It runs the application under the real restricted pool with the
real Max owner. It never needs a production database, stored credentials,
a historical archive or an installed service.

## Inputs

| Input | Commit | Tree |
| --- | --- | --- |
| W, product parent | `7ed192125a6c878a4f9fd431b6c53229bf823ee0` | `5ced7772efefacf0a865f2b87e4794c26f69cc55` |
| X, external tests | `7f2a6c9936819085b079abb9dc518fcefc361bd5` | `c5d17915bf1926834ea1ea858f49428ed7b8a820` |
| S, preparation | `9be2ad0af52a5531dde5f1a9736fb9a16d55d89b` | `5ffa05d286355ff85afd028d2739a3c8344dea84` |
| Release reference only | `c460eee7fb4f4bef8dbbe599ddbc00bf268b37ab` | `e8e29f13a29bb332eaa113e4caf49e96306cb08c` |

Use a clean Linux checkout and non-root account, Bash, Git, Python 3,
Node 22.24.0, PostgreSQL 18.7 client and server binaries, and Chromium
156.0.8078.79. Fetch Git inputs before isolating the host. Supply matching
offline modules from the unchanged lockfile. For an existing offline cache,
use `PUPPETEER_SKIP_DOWNLOAD=true npm ci --offline --no-audit --no-fund`.
Use paths without spaces, private temporary storage, and a loopback-only
test environment. Keep the headless browser sandbox exception confined to
the disposable host. Ensure tools work with an empty environment and PATH,
including any local library wrappers. Supply no .env file, database settings,
tokens or provider keys.

```bash
git switch feat/living-workspace-knowledge-accuracy-007y
git fetch origin refs/heads/feat/living-workspace-restricted-acceptance-007x
git fetch origin refs/heads/feat/living-workspace-spatial-qualification-007s
git log -1 --format='%H %T'
# From here on, run offline.
set -eu
umask 077
export PATH=/opt/node-22.24.0/bin:/opt/postgresql-18.7/bin:$PATH
export CHROMIUM_PATH=/usr/bin/chromium
q=scripts/qualification007y
evidence=$(mktemp -d)
# Frozen W must fail the two new assertions. Preserve its raw exit.
red=0
bash "$q/run.sh" reproduce "$evidence/red" || red=$?
test "$red" = 1
bash "$q/run.sh" control "$evidence/w"
bash "$q/run.sh" qualify "$evidence/y"
python3 -B "$q/compare.py" "$evidence/w" "$evidence/red" "$evidence/y" > "$evidence/comparison.json"
cat "$evidence/y/external/report.json"
```

Use a new directory for every invocation. For development only, `bash
scripts/qualification007y/run.sh focus "$evidence/focus"` runs the
candidate PostgreSQL regressions and the tenant suites without the external
browser and affected selection. Keep all raw logs private. A successful
reproduction command would be unexpected. The comparison additionally
requires the precise two failures, readback, SQLSTATE and browser override.

## What the checks establish

* The first commit after W (`8009a81c724e2c4a919da8df3c5f670ffceacb1f`)
  records the failing tests. The next commit
  (`6b36600a419c34ffd948020aec7483bccc488865`) corrects the two owners and
  three HTTP adapters. No product change follows it.
* The persistent graph stores a textual tenant ID and a composite primary
  key. See `migrations/2026-07-26-knowledge-graph-persistent.sql` and
  `packages/knowledge/repositories/PersistentGraphRepository.js`. One
  parameterized count selects the authenticated tenant. A confirmed zero
  stays Empty with count 0. A failed read becomes Unavailable with count
  null. Max preserves record arrays and accepts only nonnegative safe
  integer counts. The HTTP adapters supply summaries from the server.
  Empty responses retain the legacy array shape. Max refreshes graph
  knowledge without querying the whole optional briefing on every question.
* The disposable graph contains two records for 10 and one for 110, with
  a repeated ID. A fourth node uses the literal decoy `tenant:10`. Tenant
  1 starts empty. The test owner lists identifiers independently and never
  supplies that result to the app. `knowledge/comparison.json` compares
  active, activate, inspection, greeting, tenant context, workspace me,
  Max open and Max ask. The two reasoning counts and workspace runtime
  count are checked separately.
* `acceptance/visits.json` covers 1 → 10 → 1 and 10 → 1 → 10 with two
  logins, a 2 → 3 → 2 owner change, restart and recovery. A limited client
  cannot activate or inspect a foreign tenant. The admin can inspect 110
  without changing the active workspace. Session-only follow-up refreshes
  the count without granting navigation from stale context.
* In separate read-only transactions, pg_catalog-only search path produces
  42P01 and the existing isolated challenge role produces 42501. The latter
  connection is confined to the test parent. The application always runs
  as pulseforge_runtime. The HTTP fault test blocks only the synthetic
  graph table in an owner transaction. The runtime probe cancels only its
  own database role's exact waiting count statement blocked by that specific
  backend. All eight 57014 results must return unavailable. The test rolls
  back the lock and checks recovery. No grants or runtime options change.
* X remains external. `identity.diff` records all tracked substitutions in
  its scratch checkout. The browser profile changes only W SHA and tree
  literals in run.sh, fixture.cjs and validate.py. Separate counts.cjs
  exposes the test parent's two existing fixture pools for supplemental
  checks. The browser fixture never imports that file. The workflow, inventory,
  assertions, application entry point and timeouts remain unchanged. X retains the S-on-R control and labels the application
  directory W even when its recorded identity is Y.
* Require both X validations, 226 matching cases and eight suites with
  hierarchical multiplicities, 35 matching tenant cases and ten additional
  passing cases. Inspect the launch identities, lane exits, TAP, residuals,
  cleanup, SQLSTATEs, affected rows and fingerprints. Each browser database
  must have independent preparation, two successful six-phase starts,
  four runtime probes, 40 protected read denials, 12 matching renders,
  zero DDL, zero outbound rows and stable contents plus xmin after initial
  load. Sessions are counted separately. The legacy affected tests have
  their own fixture DDL observations.

## Reproduction findings and limits

The initial unmodified W run failed both new cases with exit 1. SQL listed
two nodes for tenant 10. Seven routes reported Empty after 42703 on
knowledge_nodes.client_id. Max ask accepted the synthetic count 994. The
resolver returned [2, 0] for two records and their count summary. Both cases
passed after correction. An early additional fault probe supplied PGOPTIONS
for a bounded lock wait. Preflight refused startup before HTTP as designed.
That attempt exited 1 with six passes and one failed parent. Cleanup
reported the unexpected exit, closed both pools, released the lock and
removed the cluster. The current test uses the scoped cancellation described
above. It requires actual database errors and leaves preflight intact.

Optional briefing failures remain observations. On W each restricted
browser run saw 14 missing pending_comments.status reads (42703) and
14 each for missing content_recommendations and sketch_sites (42P01)
on GET /api/v1/command-deck. See services/livingCommandBrief.js,
services/specialistDirection.js and routes/commandDeck.js. The active
route and Max open respectively saw 8 and 2 missing content_outcomes,
16 and 4 missing cie_business_blueprints, and 8 and 2 missing campaigns
(42P01, services/tenantWorkspace.js). Max open also saw two missing
operator_contexts reads. The comparison requires every unrelated error
to stay identical by route, object, SQLSTATE and multiplicity.

The restricted fixture lacks operator_contexts. Earlier expanded-fixture
first-open writes are separate. WorkspaceEngine._openWithOperatorContext
calls OperatorContextLoader, which permits a missing-row rebuild.
services/operatorContext.js owns the context upsert and rebuild event.
This profile does not recreate that expanded schema or change that behavior.
In the cold HTTP-only reproduction the first Max open initializes discovery
profiles. In the browser journey the Command Deck initializes them first.

This is bounded synthetic qualification. Full-platform policy, hosted CI,
cutover, historical replay, representative restoration and production
activation retain their independent gates. No deployment or operational
authorization follows from this profile.
