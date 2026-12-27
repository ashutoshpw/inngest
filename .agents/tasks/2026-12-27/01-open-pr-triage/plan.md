# Open PR audit and cleanup

**Date:** 2026-12-27
**Task:** 01-open-pr-triage

## Objective

Review every open PR in `inngest/inngest`, merge changes that are reviewed, validated, and ready, and close every other PR with a clear comment so no PR remains open.

## Context

The user explicitly authorized merge/close actions and asked that the repository have no open PRs when they return. The initial inventory found 232 open PRs, including stacks and drafts. A passing check label or existing approval alone is not enough to merge.

## Approach

Capture a paginated snapshot, group PRs by dependency and behavior, and use independent Sonnet reviews for coherent batches. Verify evidence and resolve disagreements, then act in dependency order. Refresh each PR's head, checks, review threads, and mergeability immediately before merge or close. Comment before closing.

## Steps

- [ ] Record complete inventory and cluster dependencies, duplicates, and supersession.
- [ ] Review each PR with primary and challenger coverage; classify readiness and evidence gaps.
- [ ] Merge verified ready PRs in dependency order, respecting stacks.
- [ ] Close all remaining PRs with a specific, factual comment.
- [ ] Refresh inventory and confirm zero open PRs; update the decision report.

## Acceptance criteria

- Every PR in the refreshed inventory has a documented verdict, evidence, and disposition.
- Every merge has required current checks/approvals and its link recorded in this thread.
- Every closed PR has a comment describing why it was closed and any preserved replacement.
- Final open PR count is zero.

## References

- [Complete PR list](references/open-pr-list.md) — all 232 PRs from the first paginated snapshot.
- [Initial inventory](references/initial-inventory.md) — paginated snapshot and first merge candidates.
- [Review batch 01 challenger](references/review-batch-01-challenger.md) — provisional findings for #4454 and the dashboard RBAC stack.
- [Review batch 01 reconciled](references/review-batch-01-reconciled.md) — reconciled findings and failed closure attempts.
- [Review batch 02 reconciled](references/review-batch-02-reconciled.md) — independent merge-readiness reviews and failed merge attempt.
- [Status](status.md) — current audit and cleanup progress.
