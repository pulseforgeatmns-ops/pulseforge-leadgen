# SPEC-SCOUT-P0-LABEL-RECOVERY-003

Baseline: #1298 squash merge `273e3000260a5365be287957a4bc00b0f7dc8ceb`.
This isolated evaluation reconstructs the first label from a terminal capture
and runs locally in Termux. It makes no provider calls during reconstruction
and changes no production grants or outbound controls.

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

## Local Termux procedure

Use Termux's **app-private home**, which persists across process restarts and
does not require root or a separate Render disk. The evaluator requires
`SCOUT_LABEL_STORAGE_MODE=local` and an explicitly selected absolute directory
inside that home, owned by the current user with mode 0700. It refuses `/tmp`,
Termux's prefix `tmp`, cache directories, symlink escapes and other temporary
locations. Termux home is not a backup against device loss or app removal.
The old fresh 24-call CLI mode remains disabled for this already charged corpus.

1. In Termux, install the local runtime and permit access to the phone's
   Downloads folder. Download the **unchanged** supplied transcript attachment
   as `Pasted text(20261209-033209).txt` into Downloads. The storage permission
   prompt is an Android action, not an evaluation or provider call.

   ```sh
   pkg install nodejs git
   termux-setup-storage
   git clone --branch scout-label-recovery-local \
     https://github.com/pulseforgeatmns-ops/pulseforge-leadgen.git "$HOME/pulseforge-leadgen"
   cd "$HOME/pulseforge-leadgen" && npm ci --ignore-scripts
   umask 077
   export SCOUT_LABEL_STORAGE_MODE=local
   export SCOUT_LABEL_STORAGE_DIR="$HOME/scout-field"
   mkdir -m 700 "$SCOUT_LABEL_STORAGE_DIR"
   test ! -e "$SCOUT_LABEL_STORAGE_DIR/captured-terminal-transcript-input.txt" && \
     cp "$HOME/storage/downloads/Pasted text(20261209-033209).txt" \
       "$SCOUT_LABEL_STORAGE_DIR/captured-terminal-transcript-input.txt"
   chmod 400 "$SCOUT_LABEL_STORAGE_DIR/captured-terminal-transcript-input.txt"
   printf '%s  %s\n' \
     d8e70078321d52308862f864dd8165686da94d7da3a56fca589fecbc2a942912 \
     "$SCOUT_LABEL_STORAGE_DIR/captured-terminal-transcript-input.txt" | sha256sum -c -
   ```

   If the repository is already present, fetch and check out the PR branch
   instead of cloning over it. Keep the downloaded transcript unchanged.

2. Inspect, reconstruct, and inspect again. These commands require **no API
   key** and make **no paid call**:

   ```sh
   cd "$HOME/pulseforge-leadgen"
   node scripts/scoutFieldLabeling.js --inspect-transcript \
     --transcript "$SCOUT_LABEL_STORAGE_DIR/captured-terminal-transcript-input.txt"
   node scripts/scoutFieldLabeling.js --reconstruct-transcript \
     --transcript "$SCOUT_LABEL_STORAGE_DIR/captured-terminal-transcript-input.txt" \
     --run-id scout-label-recovery-003-20261209-a
   node scripts/scoutFieldLabeling.js --inspect-recovery \
     --artifact "$SCOUT_LABEL_STORAGE_DIR/scout-label-recovery-003-20261209-a/reconstructed-artifact.json"
   ```

   The run ID must be new; existing files are never overwritten. Record the
   printed reconstructed artifact hash and confirm `importable_unvalidated`,
   `eventDate: null`, unresolved purchasing responsibility and the date
   evidence issue. The original captured transcript and reconstructed artifact
   are written once with read-only permissions and checked by hash before use.

3. After PR review and recovery inspection, the **paid** continuation is
   bounded to 23 remaining pages and `$1.244876` additional authorization.
   Enter only the dedicated evaluation credential, without placing it in shell
   history:

   ```sh
   cd "$HOME/pulseforge-leadgen"
   read -r -s -p 'Evaluation API key: ' SCOUT_LABEL_ANTHROPIC_API_KEY; printf '\n'
   export SCOUT_LABEL_ANTHROPIC_API_KEY
   node scripts/scoutFieldLabeling.js --continue \
     --artifact "$SCOUT_LABEL_STORAGE_DIR/scout-label-recovery-003-20261209-a/reconstructed-artifact.json" \
     --approved-manifest-sha256 463bb0ea06054906229f2ffd38aa8e7397d14f268b000a8f254a1e5fd7b4fe0f \
     --max-usd 1.244876 --max-calls 23 --confirm-paid \
     --out "$SCOUT_LABEL_STORAGE_DIR/scout-label-recovery-003-20261209-a/continued-labels.json"
   unset SCOUT_LABEL_ANTHROPIC_API_KEY
   ```

   No such call is made by this PR. The continuation rechecks provenance,
   imports p02 with its original response, usage and reservation ID, skips p02
   dispatch, and reserves each remaining call. Remaining worst-case reservation
   is `$0.881090`. It has no retry or automatic replay. An interrupted or
   uncertain attempt leaves a checkpoint and requires operator review; an
   exclusive continuation claim refuses a second output path.

4. Retrieve the run bundle from Android Downloads, then compare the report's
   transcript and artifact hashes with the extracted files. The private copy
   remains in Termux home:

   ```sh
   tar -czf "$HOME/storage/downloads/scout-label-recovery-003-20261209-a.tar.gz" \
     -C "$SCOUT_LABEL_STORAGE_DIR" scout-label-recovery-003-20261209-a
   sha256sum "$HOME/storage/downloads/scout-label-recovery-003-20261209-a.tar.gz"
   ```

   Transfer the archive from the phone's Downloads folder to the review
   workstation and retain the printed checksum. The archive contains source
   responses; keep it private and remove the Downloads copy after retrieval.

The original Render file hash and modification time remain unverified. The
reconstructed artifact hash is known only after local reconstruction.
