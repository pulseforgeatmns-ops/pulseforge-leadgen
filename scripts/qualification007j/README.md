# 007J login persistence

Run native.test.cjs with PF_007J_TARGET set to a clean build. Set
PF_007J_BASELINE=1 for H and R17. It starts disposable PostgreSQL
and uses the real extracted login route, native Session and PgStore.
Only Date.now reads during the native response-end touch are controlled.
The test never calls save a second time. The revocation interleaving
uses the existing account session revocation function.

The correction wraps the rotated session's native touch method and
retains its configured originalMaxAge. Native expiry renewal still runs.
The existing save-content comparison retains real policy changes.

Use Node 22.24.0, PostgreSQL 18.7 and offline dependencies. Prepare the
I adapters outside Git with adapt.py, then use I's documented policy
and local commands on detached J. Keep H independently pinned. The
adapter diff records the changed revision, tree and historical lineage
guards. Preserve all raw child exits, including the expected archived
named-company failures. Production and P0 authorization remain gated.
