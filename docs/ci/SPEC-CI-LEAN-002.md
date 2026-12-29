# Development feedback and production certification

## Which checks run

| Change | PR suites in addition to global safety | Pushed range |
|---|---|---|
| `services/scoutCandidateTickets.js` | Both Anchor jobs | Startup, Scout, outbound and Max replenishment contracts |
| `maxAgent.js` | Max orchestration and all eight reliability partitions | Startup, Max authorization, reliability and Scout replenishment |
| `docs/design.md` | Planner and gate only beyond global | Startup and mandatory Scout controls |
| `db.js` | Anchor, Paige, Revenue PostgreSQL | Full regression |
| Unmapped code, unreadable, empty or ambiguous range | Every mapped suite | Full regression |

Use Node 22. For a local committed branch, run the following with the intended target fetched. Include working tree edits when selecting tests during implementation. Run the directly affected tests, their dependencies and the mandatory global checks. No application service or production credentials are needed.

```bash
PR_BASE=$(git rev-parse origin/migration/render-current-main) GITHUB_SHA=$(git rev-parse HEAD) node .github/scripts/ci-plan-pr.js --pr-range
node --test test/ciPlanPr.test.js test/ciPostgresProvisioning.test.js test/engineeringLoop.test.js test/ciLean002.test.js test/ciReleaseCertificate.test.js test/releaseGateRatchet.test.js test/anchorV3Release.test.js
SUITES='["global","anchor-outbound"]' node .github/scripts/ci-post-merge.js smoke
SUITES='["global","max"]' node .github/scripts/ci-post-merge.js smoke
SUITES='["global"]' node .github/scripts/ci-post-merge.js smoke
```

Within a development cycle, record the command, revision, test fixtures, dependency and source hashes, tool versions, environment and passing log. Reuse a result only when every relevant input is demonstrably unchanged. Treat uncommitted edits as inputs. Invalidate on uncertainty. Continue unrelated authorized work during asynchronous checks. The hosted PR gate is still mandatory. Local results cannot grant release approval.

## Triggers and dependencies

The prior full workflow ran on every push to main and migration/render-current-main, manual dispatch and the nightly cron. The draft moves push ownership to post-merge.yml. It walks every introduced commit, including transient changes, merge resolutions and both sides of renames. A non-ancestor, deleted or missing ref, Git failure, unmapped path or shared escalation invokes the complete reusable workflow. A failed planner also requests full coverage and stays red. The smoke runner deduplicates paths, isolates shared PostgreSQL tests and retains PR CI's walkthrough route scope. The advertising page contract is unrelated to that route scope.

PR CI uses the complete PR diff, cancels only superseded runs of the same PR and keeps the required check name. The planner tests run before dependency installation. Global checks and every selected job must succeed. Explicit shell scripts, worker deadlines, browser checks, PostgreSQL guards, dependency mappings and the acquisition mission ratchet retain their safety requirements. Special-purpose identity and domain workflows remain separate. The Phase 3F release rehearsal invokes `npm test` only on dispatch or its dedicated path-filtered rehearsal branch. Local operators and agent task manifests can also launch `npm test` (top-level test glob), explicit broad scripts or a manual full workflow. The engineering loop runs declared validation commands. The shadow rollout helper inspects existing results. None of these is an automatic full-platform development requirement.

The existing 06:00 UTC schedule runs the default branch. A manual full run on the actual deployment branch is needed when no qualifying result exists. A reusable fallback is recorded under its caller, so it cannot masquerade as standalone release evidence. Roll out these changes through normal review on each long-lived branch. This PR targets migration/render-current-main only. GitHub evaluates push workflows from the branch receiving the push.

## Release boundary

Rules on the protected deployment branch require a current **PR CI gate** from GitHub Actions (integration 15368), a pull request, dismissal of stale reviews and restrictions on deletion and force pushes. No protection changes are included. The main branch API reports protection enabled with no required contexts in the returned list. Classic administration endpoint access was restricted.

1. Record the exact protected tip. Request a standalone full regression for that SHA on its trusted ref. If the tip changes, start again.
2. Require the latest complete successful attempt and all nine named jobs on the same run, attempt and revision. An incomplete list, cancellation, skipped job, stale SHA, pending run, mixed rerun or missing ratchet fails closed. Existing workflow health requirements remain. Fix-forward retains its extra tests and cannot omit certification.
3. The existing release workflow retains the production environment and approval boundary. Standard and fix-forward require a fresh protected dispatch at the candidate SHA. The separately pinned V3 path still requires its specific PR, parent, tree, operator, protected controller and full regression. The deployment hook is downstream of verification and bound to the verified commit. Never use the provider dashboard or API to bypass the workflow. Auto-deploy must remain disabled and secret access restricted to the protected environment. External settings were not inspected or changed.
4. Gate proof preceded the trigger change. Commit `9589584f38eebc9b6f53d66a32ca8e34e7a0df09` passed 71 release checks. The validator accepted nine matching jobs from GitHub run 52599172244 for `c22d33f8fa4b36fae232048045c1abe189184f51`. The test matrix exercises refusal cases with no deployment. No production approval is asserted here.

## Measurements

Five recent successful pushes and five successful pull requests were sampled from GitHub Actions on 2026-12-29. Timings in seconds are medians. First and latest dispatch delays include orchestration and queueing. They cannot identify time spent solely waiting for a runner. Latest delay starts at creation for pushes and at plan completion for dependent PR jobs.

| Sample | Wall | First runner | Latest ready job start | Installs | Summed install time | Longest job | Peak simultaneous jobs |
|---|---:|---:|---:|---:|---:|---:|---:|
| Protected pushes | 1210 | 6 | 18 | 9 | 52 | 1101 | 9 |
| Pull requests | 1054 | 6 | 17 | 5 | 36 | 1021 | 5 |

Push run IDs were 52599172244, 52372691247, 51350800415, 50935010938 and 50928826442. PR IDs were 52602630240, 52594082047, 52593766295, 52587476861 and 52586442853. The Max reliability step took 877, 995 and 1120 seconds when selected. Parallelism trades additional clean installs for shorter critical paths on standard runners. Inspect queue delay and runner minutes alongside latency. Nightlies 52066681319 and 52237229470 passed. Run 52461799467 failed Anchor governed outbound before this change.

At the base all 18 distinct named npm test scripts and 20 literal test paths in full regression also occurred in the union of PR lanes. Different commits, guards or environments still need independent validation. Within one PR the duplicate Scout recovery, query continuation and commercial preview invocations are consolidated into the existing equivalent or stricter jobs. The complete Max glob retains objective verification. The partition test checks the union against the canonical reliability command. No production certificate reuses PR evidence.

Local Node 22 smoke measurements on a single CPU with installed dependencies were 9.69s Scout (76 passed), 9.29s Max (113 passed), 5.95s documentation (50 passed). Each reported three private-cohort skips. Other domain contracts passed 227 plus 23 serial evidence checks and 15 walkthrough checks, with three cohort skips. The initial Max smoke blocked the test's ephemeral loopback fetch. Only the two local HTTP suites can use literal local fetch with redirects refused. Running the entire walkthrough file also exposed an existing out-of-scope homepage copy mismatch. The route check uses the same selection as the PR. No fixture or application changes. Local durations exclude installation and queues. Hosted five-minute PR and three-minute routine push targets require post-adoption measurement. Do not extrapolate hosted speedups from these figures.

## Rollback

Revert the selection, scheduling and partition changes through an ordinary reviewed PR while retaining the certification commit. Revert the new post-merge caller and restore the previous direct push triggers together to avoid missed or duplicate ranges. Restore the previous PR job layout and corresponding gate wiring in that same change. Rerun workflow contract tests and verify the next push covers every mandatory job. Leave the protected release checks, branch rules, secrets and approvals intact. If certification cannot be demonstrated, keep deployment blocked.

## Hosted validation during review

The first draft run 52610771278 completed seven file partitions in 23–63 seconds each, while the eighth still ran at five minutes. The Anchor jobs finished within four minutes. The protected tip advanced to b922f352 and required an updated branch. The revised partitioner assigns independent crash cases to the same eight standard runners. Each of the two long post-source deadline cases gets a dedicated runner. The other six share the remaining files and crash cases. Node filters only top-level tests. Each selected case retains the full sequence of statement boundaries, restarts, verification and original timeouts. Every current scenario/mode pair must emit its completion record. The complement runner checks the fence and picks up additional names. The PR contract test proves unique assignment, including the complement, and rejects incomplete or duplicate summaries. No change to the canonical test file, release command or dedicated PG18 command.

Node 22 also matches test ancestors. The second draft used a negative name filter that could select the containing file and repeat work. The complement now uses an explicit skip pattern for cases executed by the other partitions. A CLI regression executes the actual eight selectors on generated names in separate Node processes, checks each case has one owner, and rejects unexpected counts. This does not omit any case from the combined mandatory matrix.
