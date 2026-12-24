# 007H authenticated company navigation qualification

Use clean detached G, H and F checkouts, Node 22.24.0, PostgreSQL 18.7,
offline dependencies, Chromium and the original private 006Y archive.
Only the F qualification scripts are needed in the F checkout. Supply
new private output directories outside Git. Use an isolated host and
keep workers and both Scout schedulers disabled. Leave both Scout
authority keys and all database connection variables unset.

```bash
bash "$H/scripts/qualification007h/run.sh" "$H" "$G" "$F" "$Y_ARCHIVE" "$OUT/red" red
bash "$H/scripts/qualification007h/run.sh" "$H" "$G" "$F" "$Y_ARCHIVE" "$OUT/acceptance"
bash "$H/scripts/qualification007d/run-probe.sh" "$H" "$Y_ARCHIVE" "$OUT/probe" "$FROZEN_B"
bash "$FROZEN_A/scripts/qualification007a/run.sh" "$H" "$FROZEN_Z" "$Y_ARCHIVE" "$OUT/stages" stages
PF_006Z_TARGET="$H" node "$FROZEN_Z/scripts/qualification006z/verify.cjs" \
  "$OUT/stages/forward" "$OUT/stages/reverse"
python3 "$F/scripts/qualification007f/controls.py" "$FROZEN_E_CONTROL"
```

The last command validates pre-existing frozen E evidence. It retains the
two original exit codes of 1. The process and staged runners have their
own fixture and trace assertions. G's browser adapter uses only the clean
H commit and tree in place of the original two identity guards. The main
runner validates the archive digest and internal SHA-256 manifest before
assembly. Both unchanged browser drivers run serially in each legacy
round. The original driver explicitly expects an unavailable company on
both selected prospects. Its disposable fixture blanks only those two
company display names after inserting the real prospect links and before
the cold snapshot. The per-round diff records that setup. The original
driver stays byte-identical to 006Y. The supplemental driver keeps the
named fixture and stays byte-identical to the tracked repo helper. Use
the `archived` lane for the original unmodified fixture, where the
unavailable-company assertions are expected to fail on a valid link.
The positive traversal driver runs separately on two other databases.

The traversal uses real session login, the active-tenant selector, real
deck responses, Chromium input via Puppeteer,
and PostgreSQL rows from the restricted fixture. The synthetic extras
share one company, add a distinct same-name company, and cover blank,
unlinked, unrelated and hostile names. The owner prepares these rows
before the cold fingerprint. The 403 fault probes deliberately alter
and restore the synthetic prospect's company ID outside the navigation
windows. Their named PostgreSQL tuple change is accounted for separately
from application writes. PostgreSQL checks cover all 181 relations,
including row versions and sequences. F's archived witness tracks
startup, per-request session writes, seeds, protected denials, audit
joins and immutable history. Redacted receipts are for review only.

Return raw results privately. A passing run does not transfer G's
full-policy or cutover results to H. Hosted CI, production access,
historical replay, representative restoration and P0 clearance are
separate.
