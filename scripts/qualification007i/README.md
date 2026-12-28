# Frozen 007H local qualification

Use four clean detached checkouts for H, G, F and R17, plus frozen A, B
and Z for the historical verifiers. The frozen F script directory can
come from a sparse detached checkout. Keep an offline dependency tree
available to each tested checkout. Use Node 22.24.0, PostgreSQL 18.7 and
Chromium. The environment wrapper must start with a clean environment,
provide those binaries and offline dependencies, and enable the existing
loopback-only preload. Reject configured database targets and Scout
authority keys. Avoid concurrent heavy jobs and use separate private
output directories with space for both the logs and disposable fixtures.

```bash
I_TOOLS="$I/scripts/qualification007i"
bash "$I_TOOLS/run-policy.sh" "$H" "$R17" "$G" "$ENV_WRAPPER" "$LOOPBACK" "$OUT/policy"
"$ENV_WRAPPER" bash "$I_TOOLS/run-local.sh" "$H" "$G" "$F" "$A" "$B" "$Z" "$Y_ARCHIVE" "$OUT/local"
python3 -B -O "$I_TOOLS/validator-tests.py"
```

Run the policy and local commands serially. The policy command runs Max
alone under the existing 1,800-second deadline. It uses G's exact launcher
for all eight workflow jobs and the AMO ratchet on H, plus a matched R17
Anchor run. The validator reads every child, verifies the recorded
command and timing, checks each complete TAP stage, and compares Anchor
by full test path and multiplicity. Its Max boundary fixture is the 24
reviewed crash summaries from the completed G qualification. It verifies
the retained TODO and the separate dead-owner fencing case. A launcher
exit of zero carries no weight when any child is missing or failed.

The local runner invokes the frozen H red, archived and acceptance
lanes independently and retains their raw exits. The archived original
asserts unavailable company text and absence of a link. The preserved
negative fixture blanks only two stored company names before the cold
snapshot and leaves the same prospect relationships intact. The unchanged
supplemental driver still uses named companies. The separate H traversal
tests both tenants, three widths and all three modes.

The updated original named-company journey keeps the F positive fixture
and validates the archived source digest and exact replacement anchors.
In the three keyboard cases and at tenant selection and
stale-response release, it joins the two stored prospects to their
companies and compares the actual authenticated model to the visible
link. It verifies the heading, source, focus and retained selection on
return. The requests, SQL trace, table fingerprints, physical tuples and
sequences stay stable during each navigation window. The original
driver's other assertions and seven markers remain in order. Its paired
supplemental driver remains byte-identical, with nine displays and both
stale-response refusals. Each attempt is bound to the exact H tree,
driver digest, named fixture, unique invocation and independent database.

Managed cutover evidence covers two invocations with two clean rounds
each. The strict fault control also exercises the original migration 201
interruption and clean retry. The separate combined-marker run checks
the original fallback refusal, marker-compatible fallback continuity,
and return to H. Both synthetic fallback tree IDs are computed in a
temporary object directory and their executed differences are recorded.
The process probe and frozen Z two-order validator remain independent.
H is the only candidate runtime. I contains qualification scripts and
evidence validators.

Keep raw logs and snapshots in the private workspace. A local result
does not confer hosted acceptance, historical replay, representative
restore, Scout #1072 clearance or production authorization.

A supplemental login can fail the archived SQL attribution even when its
browser checks pass. Keep the raw failure and its two request-bound
statement receipts. The read-only timing diagnostic uses real G and H
session code and Express Session dependencies with a synthetic clock and
a counting store. It exercises a zero-tick control and a one-millisecond
tick during cookie reset. It does not replace the archived SQL validator
or a browser rerun.

```bash
"$ENV_WRAPPER" node "$I_TOOLS/session-save-timing.cjs" "$G" "$H"
"$ENV_WRAPPER" bash "$I_TOOLS/run-named.sh" "$H" "$G" "$F" "$Y_ARCHIVE" "$OUT/named-repeat"
```
