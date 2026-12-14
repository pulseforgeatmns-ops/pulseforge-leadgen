# Governed draft service acceptance (004D)

Status: repository-only acceptance. The service has no HTTP route or runtime
consumer. This document records the permissions enforced by the internal 004C
service; it does not grant production activation.

## Operation policy

| Operation | Admin | Manager | Viewer | Client and other roles |
| --- | --- | --- | --- | --- |
| Create draft | Authorized tenant | Bound tenant | Deny | Deny |
| Read or list drafts | Authorized tenant | Bound tenant | Bound tenant | Deny |
| Append revision | Authorized tenant | Bound tenant | Deny | Deny |
| Refresh recipient evidence | Authorized tenant | Bound tenant | Deny | Deny |
| Derive readiness | Authorized tenant | Bound tenant | Bound tenant | Deny |
| Record content review | Explicit human control, authorized tenant | Explicit human control, bound tenant | Deny | Deny |
| Read revision and receipt history | Authorized tenant | Bound tenant | Bound tenant | Deny |
| Administrative access | Existing authenticated admin, selected authorized tenant | No elevated access | Deny | Deny |

All operations require a trusted server session, a currently active database
user with an unchanged role, and an active operator-switchable tenant. A
non-admin user must have a current `users.client_id` matching the active
tenant; an unbound manager or viewer is denied. Impersonation is denied.
Unknown and foreign-tenant artifacts have the same bounded `unavailable`
result. Viewer access follows the existing operator read surface, and is
tenant-scoped. A review additionally requires an explicit authenticated human
control event; conversation text cannot invoke it. The service does not accept
client-supplied actor, role, or tenant fields as authority.

This is the minimum repository matrix carried forward from the 004B design
and compatible with existing Command Deck operator roles. Product authorization
of **manager review authority** and **viewer visibility of draft content and
history** remains an operator decision before any live endpoint is designed.
No new role or production permission is created here.

## Retention and safe disable

Drafts, revisions, receipts, and audit records have no automatic expiry or
cascade deletion. Revision, receipt, and audit rows reject update and delete;
the guarded rollback refuses nonempty tables. The existing repository does not
establish a domain-wide retention period or a lawful erasure/redaction
procedure for these email artifacts. Those two decisions are unresolved and
block production activation. Do not infer a default from another domain.

Safe disable means leave the internal service unmounted, preserve all rows,
and perform no migration or data deletion. In the isolated database,
deactivating or making a tenant non-switchable causes service reads and writes
to fail closed; restoring the tenant permits reads of unchanged rows. If a
future endpoint is introduced, it needs its own default-off feature control,
CSRF, request identity validation, and operational rollback plan. None exists
in 004D.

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
