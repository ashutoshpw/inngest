# Scope correction and verified history

The audit must use the fork `ashutoshpw/inngest`. The main checkout's `origin` is `https://github.com/ashutoshpw/inngest.git`, and `gh` is authenticated as `ashutoshpw`. The explicit command `gh pr list --repo ashutoshpw/inngest --state open` returned no rows: the fork has zero open PRs.

The earlier 232-PR snapshot and associated reviews came from upstream `inngest/inngest` and were unrelated to fork work. No upstream PR was merged or closed. Four comments were posted by `ashutoshpw` during the mistake; each was confirmed against its issue URL and unchanged body before deletion, and each comment now returns 404:

| Upstream PR | Comment ID | Result |
| --- | ---: | --- |
| #4454 | 8107787187 | Deleted; absent on verification |
| #5404 | 8107787605 | Deleted; absent on verification |
| #5454 | 8107788012 | Deleted; absent on verification |
| #5455 | 8107788485 | Deleted; absent on verification |

Use `--repo ashutoshpw/inngest` on future `gh` PR commands. No file in `docs/plans/` referenced the mistaken inventory or these reports.
