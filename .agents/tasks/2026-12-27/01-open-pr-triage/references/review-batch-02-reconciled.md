# Review batch 02 — reconciled verdicts and merge attempt

**Captured:** 2026-12-27 UTC
**Repository snapshot:** `inngest/inngest` upstream `main` at `367eacf06` (v1.60.0), per both reviewers.
**Reviewers:** independent Sonnet primary and challenger. Their full reports are linked in the parent thread.

## Reconciled verdicts

Both reviewers found no blocking defect and recommended merging all four PRs. Each was reported mergeable, non-draft, with passing checks and no unresolved threads. Their diffs do not overlap and have no cross-PR dependencies.

| PR | Head SHA | Checks | Risk | Verdict |
|---|---|---:|---|---|
| [#5447](https://github.com/inngest/inngest/pull/5447) | `0a509d9eedf0a873900bc197275e3ec49155747f` | 13/13 | Low | Ready to merge |
| [#5390](https://github.com/inngest/inngest/pull/5390) | `28d8fdf4c8db9bb81890908a2278e11194437b77` | 55/55 | Medium | Ready to merge; add release note if practical |
| [#5388](https://github.com/inngest/inngest/pull/5388) | `83447b38237cae93785a85cb583502867a6b16f9` | 54/54 | Low | Ready to merge |
| [#5389](https://github.com/inngest/inngest/pull/5389) | `1e94e5dc257b61303052753a50d50289bc7e3d23` | 54/54 | Low | Ready to merge |

Reviewers merged each PR separately into a temporary copy of upstream `main` at `367eacf06`. Package tests passed for the changed Go code; #5390's focused race tests and `go vet` passed; the dashboard check and 916 tests passed for #5447. CI itself ran on older bases. The challenger notes local Node 26 produced 83 localStorage-related failures while Node 22 passed.

## Follow-up evidence that does not block the merge

- #5447: some other billing dates remain formatted in local time, but no confirmed midnight-UTC failure was established. No browser check was run.
- #5390: a related invoke pause can still remain after its parent is gone if the child reaches the pause-expiration path; deletion is permanent and Cloud state-backend behavior was not verified. The PR fixes the reported endless redelivery path. Its `Release note: None` understates the user-visible retry-loop fix.
- #5388: `pkg/dateutil/dateutil.go` has a similar `int64` millisecond multiplication overflow outside this PR. The event API itself was not tested over HTTP.
- #5389: a test hash assertion compares two empty strings; the value change is consistency for this repository and was reported to have no visible runtime effect here.

The reviews also identify duplicates: #5390 supersedes #5065; #5388 supersedes #5190 and #5468; #5389 supersedes #5193. Close those only after the replacement merge, with a specific comment.

## Merge permission failure

Immediately before action, the T3 PR reader confirmed all four heads still matched the reviewed SHAs and were open, mergeable, with passing checks and zero unresolved threads. The merge attempt for #5447 with expected head `0a509d9eedf0a873900bc197275e3ec49155747f` failed with: `You need write access on this repository to merge.` The connected GitHub integration previously returned HTTP 403 for closing PRs; no merge or close succeeded. These four PRs remain open until an integration with repository write access is available.
