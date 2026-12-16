# Atlas Stage C read-only pilot

The isolated caller constructs `createAtlasReadOnlyPilot(readerPool)` and calls
`read(serverSessionId, { action, missionId, physicalId })`. The server supplies the
session ID separately. The caller must already know the exact physical artifact
ID. There is no listing, latest-version substitution, or live evidence lookup.

| Action | Stage B access | Result |
| --- | --- | --- |
| `artifact.read` | Manager or admin, current AMO mission | Allowlisted summary of one verified version |
| `package.inspect` | Client in its own tenant, manager or admin | Current applicability, with a package reference when applicable |
| `audit.read` | Admin only | Scoped event kind and timestamp, including retained history after deletion |

Stage B reloads the session and account on each call. Its tenant resolver and
artifact store bind the operation to the authenticated scope. Unknown fields,
unsupported types, rejected permissions, invalid digests and missing records
fail closed. The pilot never accepts an approver, role, tenant or Max ticket.

A returned reference retains tenant, mission, logical and physical IDs, type,
version and canonical digest. It identifies the stored artifact. The summary
omits recursive input graphs, contact routes, protected identities, raw evidence
sources, free text and credentials. No Stage B role grants contact detail.
A measured zero carries a numeric zero. Missing measurements retain their
availability state without a value. Historical approval and package
applicability cannot prove execution or authorize a new action.

## Offline verification

Run `node --test test/atlasReadOnlyPilotPostgres.test.js` with disposable
PostgreSQL binaries available. Only the fixture owner seeds records and applies
the existing migrations in the disposable database. The separate reader login
has SELECT access to the session, account, AMO and artifact tables. The pilot
uses one repeatable-read, read-only transaction per request. Tests observe
transaction mode, SQL statements and unchanged artifact bytes, simulate a
corrupt response, and deny external transports.

The module has no startup registration, route, default database, provider,
worker, scheduler or decision writer. No production grant or migration is
included. Stage C does not authorize deployment or live use.
