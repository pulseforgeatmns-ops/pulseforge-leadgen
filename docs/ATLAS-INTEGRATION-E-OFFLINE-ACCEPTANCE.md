# Atlas Stage E · isolated mission review

The offline harness uses the existing Max mission workspace section from
`public/acquisition-missions.html`. It loads the shared panel explicitly in
Chromium. Production HTML, routing, capabilities and task issuance stay unchanged.
The host selects one mission and disposes its review handle on replacement or
tenant change. The server owns the handle and session. Only the projected model
and exact decision request cross the test bridge.

## Trust and recovery

- Max supplies an actor-scoped selection of exact references and existing
  workspace permissions. The server checks Stage B credentials and mission
  access and reads through a SELECT-only pool. A selection cannot expand a role.
- Stage C supplies client applicability, protected Scout summaries, retained
  admin audit summaries, narrow measurement results and decision read-back.
  Rich editorial records require explicit selection and Stage B access.
  Historical Emmett observations confer no permission to deliver.
- Neither supported operator role grants protected recipient inspection.
  Outreach is inspection-only. The harness does not invent a contact grant.
- A publication decision requires an eligible sealed package, its exact
  article, applicable review, complete dispositions and explicit confirmation.
  A single-use challenge binds the server's current projected view. Max checks
  the fenced command, operator, dependencies and pending state under its
  transaction lock. An existing decision cannot be silently superseded.
- Success requires a matching immutable decision and the recovered journal
  status. On uncertainty, reopen the mission and reconcile before retrying.
  A decision alone establishes neither handoff nor external execution.

## Reproduction

With local PostgreSQL binaries on PATH, CHROMIUM_PATH set and dependencies
installed, run `node --test --test-concurrency=2 test/atlas*.test.js`.
The collaboration suite supplies synthetic sessions, task grants and both
specialist flows in disposable PostgreSQL. The browser bridge intercepts
network requests and checks keyboard confirmation against persisted state.
The panel suite also checks cancellation, stale responses, protected data,
exact finding attribution, focus and narrow layouts. No production credential,
provider, publishing adapter or outbound worker is required.
