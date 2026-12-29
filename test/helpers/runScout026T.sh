#!/usr/bin/env bash
# Work exclusively from a clean disposable Git export. Never source application credentials.
set -euo pipefail
test ! -e .git && test ! -e .env
test -z "${DATABASE_URL:-}${ADMIN_DATABASE_URL:-}${PGHOST:-}${PGSERVICE:-}"
: "${SCOUT_PG:?Set to the hydrated embedded PostgreSQL 18.7 package}"
export PATH="$SCOUT_PG/native/bin:$PATH" LD_LIBRARY_PATH="$SCOUT_PG/native/lib:${LD_LIBRARY_PATH:-}"
export CI=true SCOUT_CANDIDATE_REQUIRE_POSTGRES=true MAX_P005_EXPECT_PG_MAJOR=18 MAX_P005_REQUIRE_EXPECTED_PG=1 DOTENV_CONFIG_QUIET=true
node -v | grep '^v22\.'
postgres --version | grep -E 'PostgreSQL\) 18\.7($| )'
node --require ./test/helpers/denyExternalProviders.cjs --test --test-concurrency=1 --test-reporter=tap \
  test/scout{BacklogRecovery,ResearchCandidateAccounting,ResearchOnlyGrant,CandidateEvidenceLifecycleDispatch}Postgres.test.js
node --require ./test/helpers/denyExternalProviders.cjs --test --test-concurrency=1 --test-reporter=tap \
  test/scoutBacklogEligibilityPostgres.test.js test/scoutCandidateEvidenceLifecycle.test.js
ANCHOR_OUTBOUND_TEST_POSTGRES=true DATABASE_URL=postgresql://localhost:1/pulseforge_test_only DATABASE_SSL=false \
  node --require ./test/helpers/denyExternalProviders.cjs --test --test-reporter=tap test/anchorDailyOutboundSupervisedWorker.test.js
