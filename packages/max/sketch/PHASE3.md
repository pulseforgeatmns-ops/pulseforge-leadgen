# Sketch Phase 3 rendering foundation

This code is dormant. No route, worker, provider, scheduler or feature flag calls
`runRenderJob`. The Phase 1 Sketch capabilities remain non-callable. No
production migration or publication is part of this change.

`RenderJobV1` binds the tenant, objective, durable task/delegation, source
revision and source artifact manifest/content hashes, profile, fence and
idempotency identity. Only source bundles retrieved and verified by the Phase 2
artifact store are accepted. Source bundles are bounded JSON files containing
local HTML pages; paths cannot be URLs or filesystem paths. The browser sees a
synthetic `sketch.invalid` origin. All requests are intercepted; known fixture
pages are served in memory, unknown paths return 404, and every other request
is aborted. Forms are locally simulated and never submit to live endpoints.

`RenderProfileV1` currently accepts fixture-only profiles. Runtime callers must
inject an independently approved profile registry, trusted task fence reader
and browser launcher. The renderer refuses to launch without a trusted offline
container attestation (network disabled, filesystem read only, no tenant
secrets). The existing CI `--no-sandbox` pattern is not accepted as production
isolation. Production sandbox and profile approval remain operator decisions.

The renderer creates a fresh browser context, enforces page and job deadlines,
screenshots three viewports and closes context/browser on completion, crash,
timeout or cancellation. Findings distinguish pass, fail and indeterminate;
unverified interactive behavior and external form effects remain indeterminate.
Screenshots and evaluation payloads use deterministic artifact/logical IDs and
the Phase 2 immutable store. Read-back verifies artifact bytes and hashes
before returning evidence. A durable admission event rejects conflicting
fingerprints. Exact completed or failed replays read the retained evaluation
without launching another browser. Partial screenshots remain retained if a
later step fails.

`getViewportEvidence` and `getRenderStatus` are read-only retrieval contracts.
They do not initiate rendering or alter Studio state. Full Studio UI and
creative evaluation are later phases.

The browser acceptance test runs inside an isolated Docker container with no
network, a read-only filesystem, dropped capabilities, no new privileges,
resource limits and only fixture environment variables. This is test evidence,
not a production sandbox attestation. Integration with the actual Max task
owner, production storage provider, production sandbox, profile approval and
retention policy remains blocked pending separate operator review.
