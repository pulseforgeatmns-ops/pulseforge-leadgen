# Atlas Stage D — isolated internal collaboration

The only entry point is the offline factory in `services/atlasInternalCollaboration.js`.
Only the disposable PostgreSQL test imports it. There is no task issuer, default
database, route, UI, registry entry, scheduler, model call, provider or delivery
adapter here. All copy, sources and identities in the test are synthetic.

## Authority and inputs

The fixture owner supplies a pre-existing AMO mission, objective, server accounts,
Max task rows, sender and recipient identities and separate preparation permission.
The submitted command contains only `flow`, `action` and `data`. Max's immutable
execution scope binds the intended contributor, canonical command digest, time,
site and evidence policy, plus the expected operator ID for a decision.
The command digest is a binding on a trusted task. It is never a credential.
The runner verifies the current Max task fence under lock, validates the exact
objective, and rechecks ownership before commit. A new run requires a current
grant even for recovery. No client can choose a session through the command.

The factory takes separate ordinary and review decision pools, an offline
evidence resolver, and validation functions for freshness, destination and
Emmett safety. Tests inject these dependencies explicitly. The fixtures stand
in for authenticated internal contributions and assessment inputs. No specialist
runtime is called. Stage B reloads the operator account from the separately
supplied server session for exact decisions. Stage C remains the restricted
operator read path. The runner returns internal artifact references only.

## Persistence and recovery

A mission advisory lock serializes Stage D commands. Stage A's individual
write transactions use savepoints on the selected connection. The contribution
and audit writes commit together. Recovery validates immutable rows and rebuilds
the Phase 1 journal by predecessor digest, rejecting broken chains. Audit
artifacts bind the original Max task and epoch, contributor, command digest
and objective without recording a lease token. Identical retries preserve that
binding. Conflicting bytes fail closed. Historical approvals remain inspectable
after invalidation. A later decline prevents using the earlier approval for
another handoff.

A handoff records an internal event only. Contact verification grants no
contact permission. Prepared items carry dated assessments and no future send
authority. No approval or handoff publishes, schedules, queues or sends.

## Reproduce offline

Use disposable PostgreSQL binaries on PATH and the repository's offline browser
test prerequisites. Run `node --test test/atlasInternalCollaborationPostgres.test.js`
for Stage D or `node --test test/atlas*.test.js` for the full Atlas suite.
The test creates isolated fixture roles, uses the existing migrations only in
the disposable database, and asserts zero external transport attempts.
It exercises both collaboration flows, restricted inspection, changed authority,
atomic rollback and replay, two cosmetic decisions and subsequent invalidation.
This evidence covers offline composition only. No production permissions or
deployment readiness are implied.
