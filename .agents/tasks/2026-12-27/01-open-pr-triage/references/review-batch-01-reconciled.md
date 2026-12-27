# Review batch 01 — reconciled verdicts and attempted disposition

**Captured:** 2026-12-27 UTC
**Reviewed heads:** #4454 `37b3de13446d7f42a8054fc89b9f0a831214a531`; #5404 `aa599253569424705e62f4e5cb46d06cae06be1e`; #5454 `311fb246270a711e97d90ec4e6e1021daa13421a`; #5455 `5090e4b0ae7583a4954713e612764a1d6c8ab2b4`.
**Reviewers:** one primary and one independent challenger. See [challenger findings](review-batch-01-challenger.md); the primary report is linked in the parent thread.

## Reconciled verdicts

| PR | Verdict | Evidence / next action |
|---|---|---|
| [#4454](https://github.com/inngest/inngest/pull/4454) | Do not merge; close and require rework | Both reviewers independently reproduced trace regressions after conflict resolution. The temporary merge also fails to compile because `finalize.go` calls `inngestgo.Ptr` without the import. The T3 snapshot shows 697 commits behind, conflicting, three unresolved threads, and old passing checks. Keep the idea of reducing duplicate output, but preserve trace step identity/status/output or move the loader and test it. |
| [#5404](https://github.com/inngest/inngest/pull/5404) | Not merge-ready; close pending build and rollout fixes | Challenger found the current-main caller of `SandboxSecretsPanel` does not pass `canManage`, while this PR makes that prop required. This is confirmed by fetching `ComputeSecrets.tsx` from default `main` and `SandboxSecretsPanel.tsx` from the exact PR head: the current caller omits it and the PR head makes it required. Primary did not run the integrated type-check and identified other flag-off behavior and backend prerequisites. |
| [#5454](https://github.com/inngest/inngest/pull/5454) | Blocked; close as a stacked dependent | It is stacked on #5404, which is not ready. Its declared monorepo #10120 dependency and server-side authorization could not be verified. |
| [#5455](https://github.com/inngest/inngest/pull/5455) | Blocked; close as a stacked dependent | It is stacked on #5454 and #5404. The declared monorepo #10128 public app ID field could not be verified. |

The two review reports differ on how close #5454 and #5455 are to merge readiness. Neither report supplies the inaccessible backend evidence; because the stack's parent fails the integrated type-check and dependencies are unknown, the safe disposition is to close the stack and reopen only after those prerequisites are verified.

## Comments and closure permissions

Comments explaining the specific disposition were posted to all four PRs. Each close request through T3 `pull_request_update` failed with: `You need write access on this repository, or to have opened this change request, to close it.` The connected GitHub integration returned HTTP 403 `Resource not accessible by integration`; GitHub Helper returned 404. **No PR was closed.** All four remain open until an integration with repository write access is available.

## Source verification

- The exact PR #5404 head declares `canManage: boolean` in `SandboxSecretsPanel` props.
- Current default `main`'s `ComputeSecrets` calls `SandboxSecretsPanel` without `canManage`.
- The current T3 PR snapshot for #5404 still says open, head unchanged, 15 checks passed, mergeable, and 32 commits behind.
- The current T3 PR snapshots for #5454 and #5455 still say open with unchanged heads, passing checks, and mergeable against their stacked parent branches.

No merge or close action succeeded. Comment posting did succeed. The comments are externally visible and should not be reposted.
