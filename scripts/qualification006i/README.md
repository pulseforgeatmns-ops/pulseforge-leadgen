# 006I isolated qualification

Use a clean full checkout with all objects pinned by run.sh. Use non-root
Linux, Bash 4+, Git, OpenSSL, Node 22, PostgreSQL 18.7 server and CLI
binaries on PATH, a process reaper and local Chromium. Restrict test egress
to loopback. Clear inherited credentials, database settings and authority.
Use cached dependencies. Do not run the production Emmett CLI.

```bash
git rev-parse HEAD 'HEAD^{tree}'
npm ci --offline --ignore-scripts
export NODE_ENV=test PF_DISABLE_BACKGROUND_WORKERS=1
node --test --test-reporter=tap --test-concurrency=1 test/{anchorDailyOutboundEmmettVerificationPostgres,qualification006iPostgres}.test.js
bash scripts/qualification006i/run.sh
git status --porcelain
git rev-parse HEAD 'HEAD^{tree}'
```

Run the original Emmett file on R4 as a control. Its independent subcases
reset disposable fixtures. The eight additional cases each start a new
cluster and never clear a claim. Synthetic UUIDs on CRM and related keys,
integer user identity, the session table and role-scoped public schema
usage bridge the release and authenticated gateway fixtures. The fixture
owner prepares data. Emmett uses its restricted login, while protected
writes require the real test mTLS gateway and a separate gateway login.
Transport is a local fetch stub. No HTTP issuer or gateway is mounted by
normal startup.

Each round exercises the Emmett claim across C, temporary F and C in new
processes on one populated shared CRM and draft database. The general
startup matrix uses its own populated E fixture in that round. Both
fixtures are disposable. The R4 fallback is unpublished and keeps the
release's zero-row refresh limitation.

Use the unchanged workflow commands and timeouts on R4 and this HEAD,
including the Anchor tablet step and AMO ratchet. Use the same local
browser path in both. For Signal repetition and the deliberate cleanup
probe follow test/qualification006h.md, substituting the current checkout
and this runner. Use scripts/qualification006g/README.md for the serial
recovery selection and earlier coverage references. Report controls,
blocked follow-on commands, raw AMO and Scout separately from policy.
