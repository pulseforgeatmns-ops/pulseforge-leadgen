# SPEC-SCOUT-P0-LABEL-RECOVERY-003

Baseline: #1297 squash merge `d55923b982ebe84d8df336f0b63c7d00fbdc4a01`.
This change reconstructs the first label from a terminal capture and refuses
paid continuation until a verified durable mount is available. It makes no
provider calls and changes no production grants or outbound controls.

## Verified offline recovery evidence

The supplied terminal transcript is **20,650 bytes**, SHA-256
`d8e70078321d52308862f864dd8165686da94d7da3a56fca589fecbc2a942912`.
It contains two byte-identical JSON artifact captures (not two provider calls).
The captured JSON object is **8,974 characters**, SHA-256
`3eb64dfda96f3aa0a43ce16d85685cedc1cbe12d70562f9e59eceb1f5dc4aac7`.
These are hashes of the supplied transcript and its extracted object. The
original Render file's byte hash and mtime are **unknown**; no byte-for-byte
identity with that lost file is claimed.

Read-only inspection against the unchanged corpus manifest
`463bb0ea06054906229f2ffd38aa8e7397d14f268b000a8f254a1e5fd7b4fe0f`
confirmed:

- Source `p02`, text SHA-256
  `408d815f0a57d4764a8b53a75ddb8d4a91297b3632a2e5283ff9848e56e686dc`.
- Requested `claude-haiku-4-5`, served `claude-haiku-4-5-20251001`, prompt
  `field-independent-label-v1`, reservation ID retained in the captured row.
- Usage: 1,059 input and 813 output tokens, zero cache tokens. At the
  recorded Haiku rates: `(1059 × $1 + 813 × $5)/1,000,000 = $0.005124`.
- Exactly one settled attempt, zero uncertain attempts, zero overruns and no
  open reservation. The original `$1.25` cap has `$1.244876` remaining.
- The one complete fenced JSON response parses. Its source citations resolve
  against the immutable p02 text. The opening claim has `eventDate: null`,
  cleaning purchasing responsibility `unresolved`, and disposition `hold`.
  Deterministic verification reports `events[0].event_date_not_cited`.
  It is an **unvalidated AI proposal**, not a canonically qualified prospect.

Reproduce the read-only check from the supplied transcript, with no credential:

```sh
node scripts/scoutFieldLabeling.js --inspect-transcript \
  --transcript /path/to/captured-terminal-transcript.txt
```

The reconstruction class is
`reconstructed_from_captured_terminal_transcript`. The utility stores the
exact transcript separately, the extracted artifact plus explicit provenance,
and a report containing both hashes, response hash, usage, charge, evidence
checks and missing original metadata. The reconstructed artifact gets its own
SHA-256 after storage; that hash is not the lost Render file hash. Distinct
artifact captures, altered source/cost fields, or a tampered transcript fail.
The CLI pins both supplied capture hashes and refuses any changed transcript
before reconstruction or paid continuation.

## Durable storage prerequisite

Render's `pulseforge-api-migration` service currently has no attached disk in
its service configuration. Render documents that ordinary container files are
lost on redeploy. The repository's migration backup bucket is dedicated to
migration backups and has no approval for evaluation artifacts. The CLI now
requires `SCOUT_LABEL_DURABLE_DIR` on an actual non-root ext4/xfs mount and
refuses paid dispatch without it. It also refuses the old fresh 24-call mode
on this already charged corpus. No disk was attached or deployment requested
by this PR.

The smallest storage prerequisite is an approved persistent disk mounted on
the Docker service at `/app/storage`, with an operator-created
`/app/storage/scout-field` directory (mode 0700). Attaching a disk changes
service configuration, triggers a deployment and incurs disk charges; obtain
separate approval. Confirm the configured path and mount after deployment.
An existing separately approved durable store could be used instead only if
it provides an equivalent mounted path; this PR adds no new storage service.

Once the disk is approved, attached, mounted and the corrected code deployed:

1. Transfer the **unchanged** supplied transcript to
   `/app/storage/scout-field/captured-terminal-transcript-input.txt`. Render's
   documented SCP format is:

   ```sh
   scp -s ./captured-terminal-transcript.txt \
     srv-dbtgtp3bc2fs73f5ukr0@ssh.ohio.render.com:/app/storage/scout-field/captured-terminal-transcript-input.txt
   ```

2. On the service shell, set `SCOUT_LABEL_DURABLE_DIR=/app/storage/scout-field`,
   then inspect and reconstruct without a provider call:

   ```sh
   cd /app && export SCOUT_LABEL_DURABLE_DIR=/app/storage/scout-field
   node scripts/scoutFieldLabeling.js --inspect-transcript \
     --transcript "$SCOUT_LABEL_DURABLE_DIR/captured-terminal-transcript-input.txt"
   node scripts/scoutFieldLabeling.js --reconstruct-transcript \
     --transcript "$SCOUT_LABEL_DURABLE_DIR/captured-terminal-transcript-input.txt" \
     --run-id scout-label-recovery-003-20261209-a
   node scripts/scoutFieldLabeling.js --inspect-recovery \
     --artifact "$SCOUT_LABEL_DURABLE_DIR/scout-label-recovery-003-20261209-a/reconstructed-artifact.json"
   ```

   The run ID must be unique. Existing files are never overwritten. The
   reconstruction report prints the new artifact hash. Verify its decision is
   `importable_unvalidated` and the p02 date issue remains. The transcript,
   artifact and report persist under that run directory across redeploys.

3. After reviewing the report and storage check, the **paid** continuation
   command is bounded to the remaining 23 pages and authorization:

   ```sh
   cd /app && export SCOUT_LABEL_DURABLE_DIR=/app/storage/scout-field
   test -n "${SCOUT_LABEL_ANTHROPIC_API_KEY:-}" && \
   node scripts/scoutFieldLabeling.js --continue \
     --artifact "$SCOUT_LABEL_DURABLE_DIR/scout-label-recovery-003-20261209-a/reconstructed-artifact.json" \
     --approved-manifest-sha256 463bb0ea06054906229f2ffd38aa8e7397d14f268b000a8f254a1e5fd7b4fe0f \
     --max-usd 1.244876 --max-calls 23 --confirm-paid \
     --out "$SCOUT_LABEL_DURABLE_DIR/scout-label-recovery-003-20261209-a/continued-labels.json"
   ```

   No such call is made in this PR. The continuation verifies transcript and
   artifact hashes again, imports p02 with its original response, usage and
   reservation ID, skips p02 dispatch, and reserves each of the 23 remaining
   calls under `$1.244876`. The remaining worst-case reservation is
   `$0.881090`. No retry or automatic replay occurs. A crash or uncertain
   provider attempt leaves a durable checkpoint and stops; a second command
   using the same output path refuses to overwrite it. An exclusive
   `continuation-claim.json` also blocks a second output path from replaying
   the same reconstructed first artifact. An interrupted dispatch requires
   operator review; it is not automatically retried.

4. Retrieve durable evidence after a deployment with the service's SSH access:

   ```sh
   scp -s srv-dbtgtp3bc2fs73f5ukr0@ssh.ohio.render.com:/app/storage/scout-field/scout-label-recovery-003-20261209-a/recovery-report.json ./recovery-report.json
   scp -s srv-dbtgtp3bc2fs73f5ukr0@ssh.ohio.render.com:/app/storage/scout-field/scout-label-recovery-003-20261209-a/continued-labels.json ./continued-labels.json
   ```

   Also retrieve `captured-terminal-transcript.txt` and
   `reconstructed-artifact.json` from the same directory when auditing the
   source response. Compare downloaded hashes to the report. Render's disk
   snapshot is disaster recovery, not the per-run artifact retrieval method.

## Remaining blocker

The service has no approved persistent evaluation disk or equivalent mounted
artifact store. Because this PR cannot change production storage or deploy,
actual durable reconstruction and the 23 paid calls remain blocked. The
transcript has been verified offline, but the reconstructed artifact SHA-256
will be available only after writing it to the approved mount. The exact
missing original file metadata remains unverified by design.
