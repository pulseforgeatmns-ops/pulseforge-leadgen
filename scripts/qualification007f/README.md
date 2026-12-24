# 007F frozen 007E integration qualification

Run with offline Node 22.24.0, PostgreSQL 18.7 and Chromium. Use the
original private 006Y archive, detached 007E, 007B and 006Z checkouts
and private output directories. Keep heavy PostgreSQL lanes serial.
The runner requires loopback fixtures and rejects external database
environment settings.

```bash
(cd "$E" && PF_007E_FROZEN_B="$B" PF_007E_FROZEN_Z="$Z" \
  bash scripts/qualification007e/run.sh "$Y_ARCHIVE" "$OUT/controls" staged)
python3 -O scripts/qualification007f/controls.py "$OUT/controls"
(cd scripts/qualification007f && python3 -O -m unittest -v test_validator.py)
bash scripts/qualification007f/run.sh "$E" "$Y_ARCHIVE" "$OUT/one" one
bash scripts/qualification007f/run.sh "$E" "$Y_ARCHIVE" "$OUT/two" two
python3 -O scripts/qualification007f/pair.py "$OUT/one" "$OUT/two"
(cd "$E" && PF_007D_TARGET="$E" node --test scripts/qualification007d/readiness.test.cjs)
# Twice, serially, under the same offline loopback test environment.
(cd "$E" && NODE_ENV=test PF_DISABLE_BACKGROUND_WORKERS=1 \
  python3 scripts/qualification006o/reap.py node --test --test-reporter=tap \
  --test-concurrency=1 test/livingWorkspace*.test.js)
```

The frozen lane runs the exact 007E command. In the archived
`journey.cjs` files the final `assert.deepEqual(faults,[])` is the
historical failing assertion. The original journey changes priority and
session fingerprints. The combined journey additionally seeds discovery
profiles and records the absence of the seven original markers because
it executes the supplemental hydration driver. The independent
historical check verifies names, hashes, exit codes and cleanup.

The separate positive lane assembles disposable adapters from the
checksum-verified archive. It executes the unchanged original browser
driver and the pinned supplemental helper on separate databases. Both
share the prerequisite-complete 181-table schema and the same synthetic
inputs. The selectable Goal records are completed in the positive fixture
so they do not act as live priority signals. The cold fixture assertion
captures that fact and the pinned day-zero AO brief. The frozen control
fixtures remain unchanged.

The original driver's evidence includes the exact seven pass markers
in execution order and seven additional comparisons and keyboard checks.
Original assertions verify source status, rendered titles and lifecycle,
tenant switching and return, keyboard selection, Focus and Explore,
anonymous refusal, denial of a single-client switch, explicit retry,
and absent draft and review routes. Screenshots and observed view
identity preserve details before and after the held success. The
supplemental driver performs all nine automatic login, reload and
restart cases, both stale-response paths, the session cache and detail
checks, retry and single-tenant rendering. Its own completion event
is required. Positive related-link traversal stays unverified.

Every trace includes invocation, driver and fixture database identity.
The HTTP and SQL tracer binds statements to process, PostgreSQL backend,
request, actor and session digest. The validator checks exact session
statement forms, including expiry-only touches per request, login
updates and authenticated tenant switches. It captures resulting
fingerprints and physical tuple versions at checkpoints. SQL and
physical validation retain all 181 tables and sequence state, including
`is_called`. Discovery seeds must match the pinned definitions, one
transaction and both tenant views. No subsequent effective seed writes
are accepted. Priority rows bind the fixture inputs to one AO elevation
and seven normal states. The freeze checks and an independent
read-only projection run protect against startup rewrites.

The pinned matrix exercises the authorized review ceremony and
AMO substitution refusal. The frozen audit query matches exact receipts
with `content_review_only` and `sendAuthority=false`, ten protected
denials, 15 matched claims, one human event and four guarded rollback
refusals. The validator requires all results plus unchanged history
and zero outbound rows. It preserves the raw exits of controls and
attempts. A failed child, ambiguous trace or incomplete teardown fails
qualification.
