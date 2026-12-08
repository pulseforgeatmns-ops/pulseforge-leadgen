# Paige targeted governance remediation — draft review

Scope: unsupported guarantees (N01), cross-tenant facts (N02), and stale triggers (N04). No prompt, model, routing, approval or sending change is included. This code has not been deployed.

## Enforcement

- Unsupported guarantees and quantified outcomes are checked after composition, in Max's Paige variant result, and before social publication. A flagged sentence needs an **exact**, tenant-matched approved claim plus verified source references. An unrelated approved sentence cannot authorize a guarantee elsewhere in the draft. Current Anchor knowledge contains no structured guarantee approval, so guarantees fail closed.
- Qualification and the governed Anchor composition path independently re-read evidence from the existing `knowledge_evidence` table, scoped by tenant and candidate. The loader accepts a row only when its metadata has `paigeEvidenceStatus: "verified"`, `verifiedBy`, `sourceSystem`, `sourceRecordId`, and a valid `verifiedAt`; its body must carry the same candidate and statement. The copied evidence ID and statement SHA-256 must match the source row. Foreign-tenant rows and missing provenance fail closed.
- Event evidence is re-read from that same tenant/candidate-scoped source by event ID. A newer verified cancellation supersedes an earlier active row. Event claims require a current active verification within 30 days and the same candidate identity. The governed composer receives only the resulting authoritative trigger. Other Paige variant and social paths reject unbound event claims.

## Operational release gate

The new evidence contract is stricter than historical data. Before any deployment, inspect the live `knowledge_evidence` schema and confirm that relevant Anchor candidate facts have the required verified metadata, source IDs, candidate binding and event update history. If not, prepare a separately reviewed data remediation plan; do not enable a fallback to unscoped model-supplied evidence. Confirm positive-path qualification and negative cancellation behavior end to end in a staging environment using the deployed commit. The Paige pipeline benchmark stays blocked until those checks pass.

## Verification completed offline

Twelve targeted tests pass, including canonical qualification loading, rechecking a later cancellation before model use, rejecting foreign-tenant data, rejecting an unrelated approved-claim bypass, and accepting a current same-candidate trigger. The five development governance probes pass. The broader Anchor integration file starts but skips its database-dependent suite without an integration database. No production tests, model calls, sends or publication occurred.
