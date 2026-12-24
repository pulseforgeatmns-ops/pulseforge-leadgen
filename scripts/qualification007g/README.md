# 007G Scout reconciliation

Read test output against the pinned R17 and F controls. Run only on clean
detached checkouts with Node 22.24.0, PostgreSQL 18.7, offline dependencies
and loopback Chromium. Keep both Scout scheduler flags false and both
authority keys absent outside the disposable scenario tests. The workflow
commands run serially, including the complete Max job under one
1,800-second timeout.

The reconciliation puts R17 first and frozen F second. Fixed and
autonomous scheduling retain separate authority and ledger hooks.
Each scheduled promotion passes the original source row, its reviewed
qualification row, the admitted claim and a single private transaction
adapter. The fixed driver repeats the evidence comparison after the
handoff. The autonomous driver checks its durable evidence digest again
through its own admission validator. The only review-clear write is on
a fresh prospect insert in the admitted transaction. Existing prospects
and their review holds stay under their prior controls. If both scheduler
flags are set, restricted startup schedules neither driver.

```bash
python3 scripts/qualification007g/adapt-browser.py "$G" "$F" "$OUT/g-browser"
diff -ru "$F/scripts/qualification007f" "$OUT/g-browser"
bash "$OUT/g-browser/run.sh" "$G" "$Y_ARCHIVE" "$OUT/one" one
bash "$OUT/g-browser/run.sh" "$G" "$Y_ARCHIVE" "$OUT/two" two
python3 -O "$OUT/g-browser/pair.py" "$OUT/one" "$OUT/two"
python3 scripts/qualification007g/policy.py "$G" "$ENV_WRAPPER" "$LOOPBACK" "$OUT/policy"
python3 scripts/qualification007g/policy.py "$R17" "$ENV_WRAPPER" "$LOOPBACK" "$OUT/r17" anchor-outbound
```

For each of R17, F and G, run the queue and promotion evidence files with
`PF_006J_ROUND=0` and `PF_006J_ROUND=1`. Use a fresh private working
directory for each run's HTTP artifacts. The original R17 and F test
files remain available in the detached source controls.

The browser adapter may replace only the verified commit and tree in
F's runner and assembler. Its frozen E baseline is a separate run.
Disposable approval, ledger, provider stubs and browser observations
carry no production authority.
