# Initial open PR inventory

**Captured:** 2026-12-27 UTC, from the repository's authenticated T3 PR API.
**Scope:** all open PRs returned by three paginated reads; drafts and stacked PRs included.
**Total:** 232. The tool's list summary previously reported 78 passing checks, 123 failing, 42 drafts, 33 approved, and 14 non-main base branches; these categories overlap.

See [open-pr-list.md](open-pr-list.md) for all 232 rows, including author, branches, draft status, review decision, summarized checks, and update time.

## First candidates requiring source review

The following 12 are currently non-draft, approved, and marked passing. This is only an intake filter, not a merge verdict.

| PR | Title | Base | Head |
|---|---|---|---|
| [#4454](https://github.com/inngest/inngest/pull/4454) | fix(tracing): Drop duplicate step output spans | main | riley/exe-1892-separate-step-span-and-request-spans-cleanup |
| [#5404](https://github.com/inngest/inngest/pull/5404) | feat(dashboard): use session permissions for dashboard controls | main | jacob/dashboard-permission-controls |
| [#5455](https://github.com/inngest/inngest/pull/5455) | fix(dashboard): keep pages usable with partial permissions | jacob/dashboard-role-settings | jacob/dashboard-event-permissions |
| [#5454](https://github.com/inngest/inngest/pull/5454) | feat(dashboard): manage custom roles, members and invitations | jacob/dashboard-permission-controls | jacob/dashboard-role-settings |
| [#5447](https://github.com/inngest/inngest/pull/5447) | fix(dashboard): Format billing payment due date in UTC | main | riley/exe-2475-billing-due-date-utc |
| [#5390](https://github.com/inngest/inngest/pull/5390) | fix(executor): Drop orphaned invoke pauses when parent run is missing | main | riley/exe-2291-invoke-resume-run-not-found |
| [#5388](https://github.com/inngest/inngest/pull/5388) | fix(event): Avoid int64 overflow in Event.Validate timestamps | main | riley/exe-2341-event-ts-overflow |
| [#5389](https://github.com/inngest/inngest/pull/5389) | fix(inngest): Backfill Step for numeric ConcurrencyLimits | main | riley/exe-2340-concurrency-step-backfill |
| [#5234](https://github.com/inngest/inngest/pull/5234) | chore(executor): improve ordering of terminal ops | main | chore/handle-terminal-ops |
| [#4547](https://github.com/inngest/inngest/pull/4547) | test: regression tests for parallel step in V3 SDK | main | riadh/fix-v1-request-coalescing |
| [#5321](https://github.com/inngest/inngest/pull/5321) | fix(duckdb): Harden tracing, insights and federate | riley/lake-review-fixes | riley/duckdb-tracing-and-federate-hardening |
| [#5090](https://github.com/inngest/inngest/pull/5090) | refactor(cancellation): remove unused Redis implementation | main | riadh/remove-unused-redis-cancellation |

PRs 5454 and 5455 form a stack rooted at 5404; PR 5321 is based on another non-main branch. Verify stack order and exact SHAs before any merge.

## First review batch snapshot

Captured with full bodies, diffs, threads, and check summaries on 2026-12-27 UTC. The review agents are assessing these exact head commits independently.

| PR | Head SHA | Mergeability | Checks | Open review threads | Initial observation |
|---|---|---|---|---:|---|
| [#4454](https://github.com/inngest/inngest/pull/4454) | `37b3de13446d7f42a8054fc89b9f0a831214a531` | conflicting | 53 passed | 3 | Trace response attributes moved from execution span to finalization span; unresolved thread/conflict blocks merge. |
| [#5404](https://github.com/inngest/inngest/pull/5404) | `aa599253569424705e62f4e5cb46d06cae06be1e` | mergeable | 15 passed | 0 | RBAC UI foundation; body cites monorepo PR #10054 and staged feature flag/design-review rollout. |
| [#5454](https://github.com/inngest/inngest/pull/5454) | `311fb246270a711e97d90ec4e6e1021daa13421a` | mergeable | 8 passed | 0 | Role/member settings; stacked on #5404; body cites monorepo PR #10120 and staged rollout. |
| [#5455](https://github.com/inngest/inngest/pull/5455) | `5090e4b0ae7583a4954713e612764a1d6c8ab2b4` | mergeable | 10 passed | 0 | Partial permission access; stacked on #5454; body cites monorepo PR #10128. |

These are intake facts, not review verdicts. The T3 PR reader did not expose base commit SHAs in its response, so the captured identity is the base branch plus the exact head SHA. Refresh base/head and all gates before action.

## Snapshot limitations

The list endpoint supplies summary metadata only. Base/head SHAs, full changed files, unresolved review threads, and exact check-run details remain to be collected for every PR during review. Refresh all state before disposition because this snapshot is not a merge guarantee.
