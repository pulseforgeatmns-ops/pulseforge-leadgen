# Emmett P0 single-recipient revision

This is a manual, one-use Tenant 10 operation. Deployment never sends or activates a worker. There are no migrations or new environment variables. Keep discovery paused, routing, preparation, clocks and autosend off, durable task ownership on and the restricted database login in use.

## Operator procedure

Use the protected release of the reviewed commit and its full release SHA, in the approved service Shell. Check the runtime and revision first. Do not put the contact, message or a credential in repository files, command arguments or environment variables.

1. Supply the operator's reviewed JSON on standard input to `node scripts/emmettExactCanary.cjs plan <release>`. Only the approved request hash is accepted. This includes the existing verification reservation. No verification call is made. Check the subject and body digest (SHA-256 of the UTF-8 JSON array of those two strings), prior revision and time bounds.
2. Supply identical input to `node scripts/emmettExactCanary.cjs prepare <release> <reviewHash>`. This revises Paige and Emmett through the mission router and replaces the empty expired shadow program with a new one-use shadow program. Old closed envelopes remain closed. Retain the returned revision, approval ID, content digest and binding. Only a confirmed authorized envelope with a matching persisted mission approval permits the next step.
3. On December 17, 2026 from 09:00 until just before 17:00 America/New_York, use the same input **once** with `node scripts/emmettExactCanary.cjs execute <release> <binding>`. It checks the reply inbox, suppression, ownership, current qualification, verification, budget and time. The narrow claim commits before Emmett dispatch and is never cleared. No other runner is authorized.
4. Use `node scripts/emmettExactCanary.cjs receipt <release>` without input for readback or after any interruption. Treat missing acknowledgements as unresolved. Never rerun execute. A canonical sent record and matching provider ID establish acceptance. Only an attributed delivery event establishes delivery. Webhook counts are distinct per tenant, normalized provider message ID and recipient.
5. Keep the monitored reply mailbox covered after the send. Use the existing inbound mailbox poll for the bound integration while background workers remain disabled. Inbound capture suppresses immediately, even with classification offline or a paused program. Process opt-outs through existing DNC procedures. Keep all prior holds unchanged.

## Stop and rollback

Before dispatch, use the existing operator pause or revoke on the exact program if cancellation is required. After consumption leave the program paused and preserve dispatch and reconciliation records. Never release the claim, reopen the predecessor, resend, change the address, or refresh the verifier. A code rollback must follow the protected release procedure with routing still disabled. It cannot retract an email.
