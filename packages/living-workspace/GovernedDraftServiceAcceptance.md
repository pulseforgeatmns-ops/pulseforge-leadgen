# Governed draft service acceptance (004G)

Status: operator-approved interim authorization and retention policy, enforced
in the isolated repository service. The service has no HTTP route or runtime
consumer. This approval does not grant production activation.

## Operation policy

| Operation | Admin | Manager | Viewer | Client and other roles |
| --- | --- | --- | --- | --- |
| Create draft | Authorized tenant | Bound tenant | Deny | Deny |
| Read or list drafts | Authorized tenant | Bound tenant | Deny | Deny |
| Append revision | Authorized tenant | Bound tenant | Deny | Deny |
| Refresh recipient evidence | Authorized tenant | Bound tenant | Deny | Deny |
| Derive readiness | Authorized tenant | Bound tenant | Deny | Deny |
| Record content review | Explicit human control, authorized tenant | Explicit human control, bound tenant | Deny | Deny |
| Read revision and receipt history | Authorized tenant | Bound tenant | Deny | Deny |
| Administrative access | Existing authenticated admin, selected authorized tenant | No elevated access | Deny | Deny |

All operations require a trusted server session, a currently active database
user with an unchanged role, and an active operator-switchable tenant. A
non-admin user must have a current `users.client_id` matching the active
tenant; an unbound manager is denied. Viewer access is denied regardless of
tenant binding. Impersonation is denied.
Unknown and foreign-tenant artifacts have the same bounded `unavailable`
result. A review additionally requires an explicit authenticated human
control event; conversation text cannot invoke it. The service does not accept
client-supplied actor, role, or tenant fields as authority.

The 004G operator decision approves admin and tenant-bound manager access,
including exact-content review, and denies viewers, clients, and other roles.
This domain-specific denial is stricter than general Command Deck read access.
No existing production endpoint or role grant is changed. Live human-control
binding still requires separate implementation and verification.

## Retention and safe disable

The approved interim policy has no automatic expiry, purge, or cascade deletion
for active or abandoned drafts, immutable revisions, review receipts, audit
records, and recipient-evidence snapshots attached to revisions. Legal holds
remain protected by preserving records. Revision, receipt, and audit rows
reject update and delete; the guarded rollback refuses nonempty tables. The
existing repository does not
establish a domain-wide retention period or a lawful erasure/redaction
procedure for these email artifacts. Final durations, legal-hold handling
details, and an erasure design are unresolved production blockers. Do not
infer a default from another domain.

Safe disable means leave the internal service unmounted, preserve all rows,
and perform no migration or data deletion. Tenant closure disables access
without automatically destroying records. In the isolated database,
deactivating or making a tenant non-switchable causes service reads and writes
to fail closed; restoring the tenant permits reads of unchanged rows. If a
future endpoint is introduced, it needs its own default-off feature control,
CSRF, request identity validation, and operational rollback plan. None exists
in 004G.

## Schema acceptance boundary

The disposable PostgreSQL acceptance test creates the application bootstrap
shapes for `clients` and `users`, UUID-based canonical CRM `companies` and
`prospects`, and applies the existing operator-switchable-client, AMO,
Acquisition Knowledge, and CRM operationalization migrations before the 004C
migration. It proves compatibility for those
dependencies, foreign keys, source-row preservation, service operations,
and guarded rollback. It is not a restored production schema or a full replay
of every historical migration. Predeployment schema inventory and application
role grants remain P0-gated release checks.

The 004C migration follows the repository's transactional advisory-lock
pattern but is a one-time migration: its plain `CREATE TABLE` statements are
not rerunnable. Release preflight must check that the four tables are absent
before applying it and must refuse a second invocation. The repository has no
single migration runner that guarantees this check. An automatic rerun is not
established as a repository-wide requirement and must not be assumed safe.

Content-review receipts retain `authorityScope: content_review_only` and
`sendAuthority: false`. CRM owns recipient evidence; AMO owns prepared
mission outreach and execution approval; outbound retains its independent
governance. There is no draft-to-AMO adapter or send path.
