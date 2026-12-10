# Sketch Phase 2 foundation

This package is dormant. The migration is operator-applied and is not called by
startup. `PreviewRouter` is not mounted. Nothing here admits a Sketch task,
selects a production blob provider, invokes a model, or publishes a site.

`SketchArtifactStore` takes an injected PostgreSQL pool (`connect`, `query`), a
private blob adapter (`putPrivate`, `getPrivate`) and a trusted task fence reader.
The private adapter must use tenant plus opaque blob ID as its identity; writes
of the same bytes under the same identity must be idempotent, and writes of
different bytes must fail. It must never place bytes beneath a public static
root. The task reader must return authoritative tenant, objective, delegation,
active state and fence epoch under the supplied transaction. It cannot be
provided by a browser request. The bundled memory blob adapter is for isolated
tests only.

Metadata commits check blob SHA-256 and exact revision/task/delegation binding
before inserting immutable manifests. Revision creation serializes on the site
row and checks pointer version, parent revision and current task fence. Exact
replays return prior immutable records without new effects. Historical
revisions remain addressable for comparison and recovery. Approval records
bind an operator, exact artifact and manifest hash; site approval pointers
require compare-and-set and an existing bound record.

`PreviewRouter` requires an injected authenticated authorizer and returns only
rendered-preview artifacts. The response has CSP `sandbox` without
`allow-same-origin`, blocks network/form/top-level effects and is never served
by the legacy `/mockups` or `/preview/:filename` paths. The eventual Studio
iframe must also omit `allow-same-origin` and keep privileged controls in its
parent origin.

Before runtime wiring, the operator must approve a private production storage
provider, retention and abandoned-stage cleanup policy, migration application
against the verified production schema, task-fence reader and authorization
wiring, and preview origin/hosting policy. Phase 2 does not approve any of
those choices. Existing Max objective admission remains closed to Sketch.
