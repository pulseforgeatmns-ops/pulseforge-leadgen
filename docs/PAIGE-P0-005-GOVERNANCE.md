# Paige targeted governance remediation — draft review

Scope: unsupported guarantees (N01), cross-tenant facts (N02), and stale triggers (N04). No prompt, model, routing, approval or sending change is included. This code has not been deployed.

## Enforcement

- Unsupported guarantees and quantified outcomes are checked after composition, in Max's Paige variant result, and before social publication. A flagged sentence needs an **exact**, tenant-matched approved claim plus verified source references. An unrelated approved sentence cannot authorize a guarantee elsewhere in the draft. Current Anchor knowledge contains no structured guarantee approval, so guarantees fail closed.
- Qualification and the governed Anchor composition path independently re-read evidence from the existing `knowledge_evidence` table, scoped by tenant and candidate. The loader accepts a row only when its metadata has `paigeEvidenceStatus: "verified"`, `verifiedBy`, `sourceSystem`, `sourceRecordId`, and a valid `verifiedAt`; its body must carry the same candidate and statement. The copied evidence ID and statement SHA-256 must match the source row. Foreign-tenant rows and missing provenance fail closed.
- Event evidence is re-read from that same tenant/candidate-scoped source by event ID. A newer verified cancellation supersedes an earlier active row. Event claims require a current active verification within 30 days and the same candidate identity. The governed composer receives only the resulting authoritative trigger. Other Paige variant and social paths reject unbound event claims.

## Operational release gate

The new evidence contract is stricter than historical data. Before any deployment, inspect the live `knowledge_evidence` schema and confirm that relevant Anchor candidate facts have the required verified metadata, source IDs, candidate binding and event update history. If not, prepare a separately reviewed data remediation plan; do not enable a fallback to unscoped model-supplied evidence. Confirm positive-path qualification and negative cancellation behavior end to end in a staging environment using the deployed commit. The Paige pipeline benchmark stays blocked until those checks pass.

## Verification completed offline

Sixteen targeted tests pass, including realistic guarantee and trigger paraphrases, contradictory nested tenant/candidate provenance, canonical qualification loading, rechecking a later cancellation before model use, rejecting foreign-tenant data, rejecting an unrelated approved-claim bypass, and accepting a current same-candidate trigger. The five development governance probes pass. The broader Anchor integration file starts but skips its database-dependent suite without an integration database. No production tests, model calls, sends or publication occurred.

## Staging evidence verification still required

The repository migration `2026-07-26-knowledge-graph-persistent.sql` defines `knowledge_evidence` with text `tenant_id` and `id`, JSONB `body` and `metadata`, and a `(tenant_id,id)` primary key. On 2026-12-08 the connected Render inventory exposed one Postgres instance named `pulseforge-production-migration` and no staging Postgres instance. We did not query production data as a substitute for staging. The staging schema and actual verified metadata therefore remain **unverified**, and this PR is not deployable.

When a staging instance is identified, run the following body-free, read-only checks there and retain the catalog result and aggregate counts with the staging commit:

```sql
SELECT column_name, data_type, is_nullable
FROM information_schema.columns
WHERE table_schema='public' AND table_name='knowledge_evidence'
  AND column_name IN ('tenant_id','id','body','metadata')
ORDER BY column_name;

SELECT count(*) AS total_rows,
       count(*) FILTER (WHERE metadata->>'paigeEvidenceStatus'='verified') AS marked_verified,
       count(*) FILTER (WHERE metadata->>'paigeEvidenceStatus'='verified'
         AND nullif(metadata->>'verifiedBy','') IS NOT NULL
         AND nullif(metadata->>'sourceSystem','') IS NOT NULL
         AND nullif(metadata->>'sourceRecordId','') IS NOT NULL
         AND nullif(metadata->>'verifiedAt','') IS NOT NULL
         AND nullif(body->>'candidateId','') IS NOT NULL
         AND nullif(body->>'statement','') IS NOT NULL) AS contract_complete
FROM knowledge_evidence WHERE tenant_id='10';
```

Then test one consented synthetic candidate in staging with an active source event and a later cancellation, verifying the loader's source IDs, candidate binding and final block without exposing communication bodies. Empty or incomplete metadata counts preserve the fail-closed release block; they do not justify a fallback.
