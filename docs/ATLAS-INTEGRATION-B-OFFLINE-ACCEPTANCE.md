# ATLAS-INTEGRATION-B — Dormant persistence and authority boundary

Stage B is an isolated, offline integration. Importing `services/atlasTrustedIntegration.js`
does not register Atlas, mount a route, grant a database role, or change Max's runtime.

## Boundary

- The current Max tenant resolver supplies the active tenant. The client role is
  bound to `user.client_id`; a request's tenant claim must match. The AMO mission
  is read from `acquisition_missions` with both tenant and mission IDs, explicit
  `runtimeOwner: amo`, and its current objective. There is no Mission Engine
  fallback.
- An injected server policy must approve every operator operation. There is no
  default role grant. Ordinary actors cannot write Atlas artifacts through this
  integration; `approval.decide` requires an explicit policy grant and binds the
  approver ID to the authenticated actor. Protected reads and retained audit
  reads also require explicit grants.
- An injected Max invocation verifier must authenticate the server invocation
  before an opaque, process-local ticket is issued. Caller-authored Max fields
  do not issue a ticket. Tickets are not serializable authority: a restarted
  process must verify the invocation again. The artifact store also checks the
  current mission objective on every read and write.
- The ordinary artifact pool and the Max decision-writer pool must be distinct.
  Only the latter receives membership in `atlas_review_decision_writer` in a
  disposable fixture. No production grant is made here.
- Existing Atlas database guards preserve append-only versions, dependencies,
  exact digests, package binding, and review-applicability decisions. The
  additive upgrade migration runs only in disposable PostgreSQL for this phase.
  Retained historical reads after mission deletion require separate audit
  permission and exact tenant/mission/physical ID scope.

## Offline proof and limits

The integration test applies the existing AMO migration, runs the current
`ensureAcquisitionMissionSchema`, then applies the two dormant Atlas migrations
to a disposable PostgreSQL instance. It verifies role separation, trusted Max
ticket issuance, tenant and mission rejection, exact replay, conflict rejection,
restart read-back, stale objective refusal, and retained audit permission.
The established Atlas suites continue to test package invalidation, approval
binding, migration guards, and denied external effects.

## Dormant server binding

Only offline tests construct `createAtlasServerBinding`. Its actor entry point
takes the server session ID separately from an allowlisted command. It reloads
the unexpired PostgreSQL session and active, verified account, checks the
credential tag, role and client assignment, then uses the Max tenant resolver.
Managers and admins can read protected artifacts, inspect packages and decide
exact package digests. Only admins can read retained history. Clients may
inspect package applicability in their own tenant. All other roles are denied.
These are offline Stage B policy choices. No live role grants are made.

Max writes require the current execution fence and an existing Max-owned
durable task whose immutable execution scope names Atlas, the operation,
the AMO objective text and its stored physical ID. The server verifies that
artifact and derives the authorization reference from task ID and epoch.
The store repeats the fence check inside the write transaction, holding a
shared row lock through commit. No task producer or objective bootstrap is
registered. The binding cannot create its own authority.

No production Atlas database role, route, capability, UI, migration runner, worker,
or tenant flag is enabled by this change.

## Initial PR verification record

- Base: `migration/render-current-main` at
  `48cfaf3b0f128dffc57a248c749876da79e0a7e1`.
- Accepted Stage A files: no differences between the Stage A integration head
  and this base under `services/atlas*`, `test/atlas*`, `migrations/*atlas*`,
  `public/shared/atlas*`, or `docs/ATLAS*`.
- Atlas baseline: 207 passed, zero failed. Stage B Atlas suite: 214 passed,
  zero failed. The focused integration suite: seven passed, zero failed.
- Targeted platform run: 26 passed, five failed. Four Max recovery cases
  cannot start because this host lacks `initdb` and `pg_ctl`. The one Scout
  runtime-ownership fixture failure reproduces on the unchanged target SHA.
  These results are recorded as environment or target-baseline limitations,
  not Atlas integration passes.
- No migration was applied to a production database. The release workflow
  checks an exact commit and invokes the Render deploy hook; it does not
  discover or apply Atlas migration files. The changed files add no runtime
  import, route, capability registration, worker, or scheduler entry point.

## Completion verification

The updated candidate was also tested over target
`39b810330b0d9c9fd754ca250c55acba8d51191f`. Disposable PostgreSQL 19
ran all four Max recovery tests and 18 durable execution ownership tests.
The SPEC-170 Scout cross-runtime rejection case fails identically on that
target alone and with Stage B. It remains in the existing AMO baseline.
