# Review batch 01 — challenger findings

**Captured:** 2026-12-27 UTC
**Repository snapshot:** `main` at `367eacf06`; PR head SHAs match [initial-inventory.md](initial-inventory.md).
**Reviewer:** independent Sonnet challenger. This is one reviewer's evidence, not the final reconciled verdict.

## Summary

No PR in this batch is ready to merge. #4454 has correctness and compile blockers. The #5404 → #5454 → #5455 dashboard stack has a type-check failure when integrated with current `main`; backend/deployment prerequisites also remain unverified. No PR action has been taken.

| PR | Provisional verdict | Risk / confidence | Main blocker |
|---|---|---|---|
| [#4454](https://github.com/inngest/inngest/pull/4454) | Rewrite recommended | High / high | Trace behavior regresses; merged resolution misses an import; current PR conflicts. |
| [#5404](https://github.com/inngest/inngest/pull/5404) | Small touch-ups | High / high | Current `main` + PR tree fails type-check; Compute secrets permission needs design and implementation. |
| [#5454](https://github.com/inngest/inngest/pull/5454) | Blocked | High / medium | Depends on #5404 and an inaccessible backend API change. |
| [#5455](https://github.com/inngest/inngest/pull/5455) | Blocked | High / medium | Depends on #5454 and an inaccessible backend field/API change. |

## #4454 — duplicate step output spans

The change intends to keep output on a run span while removing duplicate output from the execution span. In the reviewed diff, `ExecutionDriverResponseAttrs` also removes `DropSpan`, response output size, and generator metadata from the execution span. The challenger reports that this makes waits, retries, failures, and sleeps render incorrectly in the dev server UI: waits show as completed executions without the step operation; finalization groups disappear; retry attempt counts read as zero.

In a temporary conflict-resolved copy, the challenger reports six trace tests failed (`TestWait`, `TestRetry`, `TestSleep`, `TestFunctionFailure`, `TestFunctionFailureWithRetries`, `TestFunctionResponseTooLargeFailure`); the seven relevant tests passed on plain `main`. The temporary merge also failed to compile because `finalize.go` uses `inngestgo.Ptr` without importing `inngestgo`. The newer V3 listener still places output on the execution span. This conflicts with the PR's three unresolved threads, including an author note about `DropSpan` being ignored.

Useful idea to preserve: split run-span and execution-span attributes and remove the always-nil output span parameter. A proposed replacement is to reference the step span output from the execution span via `StepOutputRef`; that alternative was not tested. No local or hosted renderer validation was available.

## Dashboard RBAC stack — #5404 → #5454 → #5455

The challenger combined the stack with current `main` and reports 983 dashboard tests plus 510 shared component tests passing, but `tsc --noEmit` failing. The reported failure is in `ComputeSecrets.tsx`: a `canManage` prop became required on `PageAccess` and the current caller does not supply it. `#5455` by itself and plain `main` type-check. The reviewer also reports that adding an unconditional `canManage={true}` would leave Compute secret controls available to read-only roles; the feature needs the matching `env_secrets` permission checks.

Additional #5404 concerns:

- Permission loading can show a skeleton to every signed-in user until LaunchDarkly identifies the user, with the reviewed path bounded by the 5-second timeout.
- The Webhooks page requires `event_keys:read:list`; whether webhook-only roles can exist is unknown.
- The PR description says keep `dashboard-rbac` off until the legacy fallback is removed and design review is complete.

The reviewer found no blocking defect in #5454's role settings code, but flags non-admin behavior for confirmation and notes CodeQL did not run against its non-main base. #5455 appears additive in the reviewed paths; its session event sending can partially succeed under rate limiting, and branch-environment targeting remains unverified.

The dashboard PR descriptions cite monorepo PRs #10054, #10120, and #10128. Those PRs were not visible to the reviewer's GitHub account, so merge/deployment state and server-side enforcement are unknown. All three dashboard approvals predate their current heads. LaunchDarkly client flag availability also needs confirmation.

Provisional order if repaired and prerequisites verified: update/rebase #5404, then #5454, then #5455. Keep `dashboard-rbac` disabled until required backend changes are deployed and the documented rollout conditions are met.

## Validation and limits

The reviewer used temporary copies only; the shared repository was unchanged. Validation used SQLite with key queues disabled. There was no signed-in browser test, hosted backend verification, or line-by-line review of all 178 dashboard files. All four PRs require refreshed heads, approvals, checks, and mergeability before any action.
