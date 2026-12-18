# 006M isolated Scout qualification

Use a clean Linux checkout with full pinned Git objects, non-root Bash,
OpenSSL, Node 22, PostgreSQL 18.7 on PATH and a populated offline npm cache.
Use a loopback-only environment with no service credentials, PG settings or
database URLs. Run from the single qualification commit on the R9-first merge.

    npm ci --offline --ignore-scripts --no-audit --no-fund
    bash scripts/qualification006m/run.sh

The runner verifies the merge tree, 19 unchanged R9 paths and the four-file
qualification delta. E runs twice on R9, X, an unpublished two-file R9 fallback
and HEAD. The fallback inherits R9's zero-row refresh and three Brevo issues.
Continuity exercises valid callbacks only. No real schedule travels with a build.
The unchanged K and L checks and the strict Scout cases must also pass.
When ordered promotion fails, the runner records failure and continues the
independent matrix only if the original 006J HTTP case produced a real fixture
receipt. The populated comparison cannot clear that failure.

## Independent checks

    export NODE_ENV=test PF_DISABLE_BACKGROUND_WORKERS=1
    node --test --test-concurrency=1 test/scoutReplenishmentReliability{Successor,Queue}Postgres.test.js test/scoutResearchApprovalPostgres.test.js
    node --test test/qualification006mSuccession.test.js
    PF_006M_CAP=day node --test test/qualification006mSuccession.test.js
    PF_006M_CAP=pair node --test test/qualification006mSuccession.test.js
    PF_006M_DETACHED=1 node --test test/qualification006mSuccession.test.js
    node --test --test-concurrency=1 test/runtime*005*.test.js

For R9 comparison export a disposable R9 archive with the same dependencies.
Overlay only test/helpers/brevo006k.cjs and test/qualification006mSuccession.test.js
for the detached case. The detached test requires rejection for a mailbox
delivery without an execution-linked provider row. It intentionally fails if
planning or retirement accepts it. Run the original queue suite without overlay.
Run the nine full-regression.yml jobs independently on both targets.

## Fixture boundaries

* The synthetic source digest replaces the reviewed digest only inside this
  test process, following the R9 successor fixture. Release strings are fake.
  The K callback fixture binds the approved identifiers to fictional records
  and substitutes offline observation consumers. The 20 legacy holds, failed
  mailbox, retirement and witness are synthetic. Real containment, receipt,
  transaction, witness and continuity functions execute. The restricted login
  checks use the local postgres database name in place of the service name.
* Fixture sessions are seeded in an isolated Express app. Password confirmation
  and both admission actions use the real routes. Only the synthetic runtime
  role has the scoped fixture grants used by these actions. The R9 auth suite
  independently covers normal authentication and denial of unrelated powers.
* The three fictional queue rows use example domains and local page bytes,
  synthetic IDs and hashes, the machining observation and the reviewed facility
  statement. Only the opaque archive attributes rotate. No live page is fetched.
  The database clock for schedule selection is fixed. Empty Hunter results use
  an offline stub. The original queue suite covers successful contact transport,
  uncertainty and promotion. Its manager case substitutes continuity, while
  the integrated manager test uses the actual committed successor.
* No production CLI or production authority is exercised. These checks cannot
  establish production source bytes, historical replay, restore or P0 clearance.
