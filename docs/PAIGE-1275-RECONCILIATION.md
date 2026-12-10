# Draft #1275 reconciliation

Status: review inventory only. No merge, migration, production query or deployment has occurred.

| Unique change in #1275 | Disposition |
|---|---|
| Max-to-Paige persisted delegation/result/artifact/mirror/evaluation invariant checker and body-free read-only command | Preserved in this focused tooling draft; run against an approved staging delegation before relying on it operationally. |
| Migration-derived schema contract, read-only live verifier and dependency preflight | Preserved here as read-only tools. The `PAIGE_SCHEMA_MODE` legacy runtime switch and runtime DDL are deliberately excluded. Organic runtime ownership remains in #1280. |
| Creating migration for `paige_social_content_artifacts` | Preserved here for separate review and execution approval. It closes a fresh-database dependency: the September ALTER migrations assume the table already exists. On a fresh build, apply this creating file before those ALTER files despite its later filename; production catalog reconciliation is required before any execution. |
| Legacy organic runtime index addition | The canonical October migration already includes `paige_media_assets_client_discovered_idx`; #1280 removes runtime DDL after migration-first cutover. No dependency is lost. |
| Stand-in benchmark fixture set, 180-sample generator, model/evaluator calls and alternative review package | Do not merge into #1278. The accepted original fixture manifest and bounded 45-draft experiment are authoritative. Reconsider evaluation/revision tooling only under separate authorization. |
| Archive recovery helper tied to an unavailable original archive | Not needed for the verified fixture manifest in #1278. Keep #1275 open until review confirms no distinct archive requirement. |
| Reconstructed provenance diagnostic | Historical provenance work is closed under PAIGE-P0-006; do not reopen or adopt provisional predicates. |

After the three focused PRs and this tooling draft are reviewed, mark #1275 superseded and close it without merging. Link all successor PRs in its closing comment. Confirm its branch has no other unique Paige functionality before closure; preserve the branch and review history. Do not apply its runtime `PAIGE_SCHEMA_MODE` switch over #1280.
