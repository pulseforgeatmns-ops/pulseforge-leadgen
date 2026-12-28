# 007E Express fixture qualification

Use a clean detached checkout with Node 22.24.0, PostgreSQL 18.7,
Chromium and installed offline dependencies. Supply the original private
006Y archive and clean detached 007B and 006Z checkouts. Use the existing
loopback-only environment and an empty private output path for each
invocation.

```bash
export PF_007E_FROZEN_B=/path/to/detached-007b
export PF_007E_FROZEN_Z=/path/to/detached-006z
bash scripts/qualification007e/run.sh /path/to/006Y.zip /private/007e-fixture fixture
bash scripts/qualification007e/run.sh /path/to/006Y.zip /private/007e-regression regression
bash scripts/qualification007e/run.sh /path/to/006Y.zip /private/007e-staged staged
```

The fixture matrix compares the original C and D test bytes, then
overlays only the corrected test file onto a disposable D archive and
runs it on E. The observer instruments unchanged startup through its
existing logger argument and records actual PostgreSQL errors and HTTP
responses. The test-only preload binds the real listener to loopback
and uses the existing provider guard.

The revenue base defines `clients.enabled_agents` as JSONB and
`clients.id` as an integer primary key with no default. The overlay
supplies the text array expected by client architecture and an owned
sequence as in the prepared runtime test. It keeps the original keys
and reserves explicit clients 1 and 10 before startup. The test checks
the generated Maynard, Substral and McLeod rows alongside explicit seeds.
Restoring JSONB on the complete fixture makes `CARDINALITY` fail with
42883. Removing the owned sequence and default gives 23502 on the
first slug-generated insert.

Client architecture expects four more scoped relations than the revenue
base supplies. The fixture uses the existing agent actions initializer
and the post analytics and activity shapes from the prepared runtime
test. The pending comments table is a minimal synthetic stand-in matching
that fixture. Its historical schema provenance remains open. Each
omission is reproduced independently against real client architecture
in a disposable transaction with SQLSTATE 42P01 and then rolled back.
The AO roster migration also needs `prospects.assigned_ao_id` for its
partial index. The prepared fixture supplies the same column. Removing it
produces 42703 in the fourth phase while the first three succeed.
A separate existing tenant-picker fallback handles the optional
`setter_pipeline_v2_enabled` column on the minimal fixture. The original
tenant and protected route assertions still apply.

The staged lanes invoke the frozen verification and both original replay
drivers. The original replays retain exit 1 for their inherited
fingerprint failures and absent supplemental markers. The independent
browser and staged verifiers retain separate results and require the
original matrix counts. Historical replay, representative restoration
and production activation remain separately gated.
