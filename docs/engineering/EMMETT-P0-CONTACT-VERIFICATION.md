# Emmett P0 contact verification

[Emmett outbound safeguards](../specs/SPEC-117_Emmett_Outbound_Infrastructure_Intelligence.md) apply throughout. The command only refreshes stale Bouncer evidence. It cannot qualify a prospect, edit a draft, authorize a send, start discovery or schedule a retry.

## Release and plan

1. Require protected review and regression on the exact release commit. Deploy with `EMMETT_CONTACT_VERIFICATION_AUTHORITY` absent. No schema, grant or service configuration change is required.
2. Use the existing API service Shell with the restricted runtime. Keep the research pause on, background workers disabled and the Scout queue, autosend, preparation, scheduling, execution clock, Max outbound control and recovery maintenance off. Leave the shared Bouncer policy and credentials unchanged.
3. Supply the operator-reviewed JSON subject on stdin to `node scripts/emmettContactVerification.cjs plan`. Use exactly five nonempty string fields, `tenantId` set to `"10"`, lowercase `email`, `firstName`, `lastName` and `company`. Keep personal data out of logs and command arguments.
4. Stop on any hold. The existing identity, current bound pursue decision, verified evidence, recipient eligibility, ownership, quarantine, prior outreach, suppression and stale verification must all pass. The read-only plan returns a binding over the exact contact, CRM identifiers, decision and old verification time. It reserves nothing.

## One authorized invocation

A trusted operator must review the exact input and plan together before supplying the grant. Use a protected, process-local environment only for that invocation. Never set a standing service grant or accept an approval from contact data. The JSON object in `EMMETT_CONTACT_VERIFICATION_AUTHORITY` has exactly these fields.

| Field | Required value |
| --- | --- |
| `tenantId` | `"10"` |
| `operation` | `"emmett_p0_contact_verification_v1"` |
| `release` | Reviewed 40-character lowercase live Git SHA |
| `binding` | Exact 64-character digest returned by the reviewed plan |
| `operatorId` | Positive integer ID of an active Tenant 10 admin or manager on the existing operator allowlist |
| `approvalRef` | Non-secret reference to the specific operator approval |
| `maxCredits` | Integer 1 |
| `validFrom`, `expiresAt` | Approved UTC instants in `YYYY-MM-DDTHH:mm:ss.sssZ` form, start inclusive and end exclusive |

Run `node scripts/emmettContactVerification.cjs execute <binding>` once with the same subject on stdin. The operator allowlist checks identity only. The specific grant is mandatory even for an allowlisted operator. Keep authority out of the parent environment. There is no send step in this command.

## Reconciliation and rollback

- The claim and one Bouncer reservation commit before the request. The command checks the contact and grant again before dispatch. Later invocations cannot replace the recipient or reset the credit.
- Only a matching deliverable result can update the CRM after a final eligibility check. The 30-day window starts at dispatch. A rejected result leaves the old timestamp unchanged.
- On a stop, disconnect, uncertain response or failed commit, do not retry. Inspect the Tenant 10 `emmett_verification_claim` and optional `emmett_verification_outcome` in `acquisition_outbound_events` and the linked `api_usage_events` reservation by ID. An outstanding claim can represent a spent credit. Consult the restricted verifier log for conclusive results. A reservation alone does not establish provider billing.
- Withdraw any unused temporary authority. Use the protected rollback process for a code rollback if necessary. Retain all claims, reservations, verdicts and historical holds. Never clear a claim or replay the attempt. An email still requires its own governed revision, approval and execution checks.
