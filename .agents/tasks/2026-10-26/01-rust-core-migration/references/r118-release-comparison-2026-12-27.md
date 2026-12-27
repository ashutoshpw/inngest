# R118 bounded release comparison

This is a three-trial comparison of one fixed workload. It is local evidence
for this workload and setup, not a general performance claim.

## Workload and setup

- 16 input events per measured trial, one `step.Run` per run, fixed seed
  `inngest-r118-v1`, 4 concurrent sends, 8 queue workers.
- Three fresh Go/Rust trial pairs, with two completed and output-validated
  warmup runs before each backend trial. Warmup SDK counters and timing/resource
  markers were reset before measurement.
- Both services, Valkey, and the SDK client had matching limits of 2 CPU and
  2 GiB. Each backend/trial used fresh SQLite state and a fresh Valkey 8.0.3
  container. Go and Rust used different SQLite drivers; their versions are in
  the JSON artifact.
- Go used the legacy backend from source revision
  `40a76cd1334ba5108425a6010f07f8fa72d50e69`. The tracked Go source has no
  `.go` diff from baseline `2298761a7`; the added R118 fixture is test-only.
  Rust used the release binary built from archived snapshot
  `2298761a7725d0ea5b68be10602e62a99d9f2116` with Rust/Cargo 1.94.0 and its
  archived lockfile.
- Go was built with `go build -trimpath -buildvcs=false`; Rust used
  `cargo +1.94.0 build --release --locked`. Neither binary used race
  instrumentation.
- Docker server 28.3.2; Go image `golang:1.26` with image digest recorded in
  the JSON; Valkey image `valkey/valkey:8.0.3` with image digest recorded there.

## Measurement and validation

Per-run latency is measured from the event-send timestamp to GraphQL
`run.endedAt`. A run counts as complete only after both `run.status` and the
root trace status are `COMPLETED`. Trial wall time is the latest service
`endedAt` minus the fixture stopwatch started before the first measured send.
The Go SDK recorder reports only measured-run requests.

After the timed boundary, the fixture reads each run trace, requires one unique
run/step identity per event, and checks every physical `StepRun` row for a
nonempty step ID, `COMPLETED` status, and nonempty output ID. It fetches every
referenced output and verifies the deterministic event sequence and result.
The same input and output digests matched across all six trials. All measured
trials completed 16 runs and 16 step bodies with zero errors and zero retry
requests.

## Results

Values below are medians across the three trials. Run and SDK p50/p95/p99 are
computed within each trial using linear interpolation at position
`p * (n - 1)`, then medianed across trials.

| Backend | Wall ms | Runs/s | Run p50 ms | Run p95 ms | Run p99 ms | SDK p50 ms | SDK p95 ms | SDK p99 ms | CPU s | Peak RSS MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Legacy Go | 165.024 | 96.955 | 117.737 | 164.064 | 164.084 | 0.119 | 0.178 | 0.193 | 0.150 | 110.4 |
| Rust archived snapshot | 3054.658 | 5.238 | 1652.481 | 2893.602 | 3014.440 | 0.175 | 0.220 | 0.240 | 2.870 | 32.3 |

Each trial completed 16/16 runs, 16/16 logical steps, and 16 step bodies. The
Go GraphQL trace contained 32 physical StepRun rows (16 same-parent sibling
groups), with all 32 output references checked. Rust exposed 16 physical rows
and all 16 output references were checked. The Go SDK body count remained 16
and there were no retries, so the extra Go trace rows did not correspond to
extra body executions in this fixture.

Go resource sampling captured two or three samples per trial; Rust captured 29
to 31. Resource sampling is every 100 ms against the host `/proc` counters for
the service container init PID. It includes completion-poll traffic and ends
before trace/output validation.

## Limitations

- This is one 16-run workload with one step per run, three repeats, and one
  host. It does not characterize other workloads or deployment environments.
- CPU quotas match, but CPU affinity is not pinned and host interference is not
  eliminated.
- The fixture polls GraphQL for completion, adding one request per run with a
  bounded 10 ms retry cadence. Both backends receive the same polling pattern.
- The SQLite implementations differ, and Go resource sample counts are small;
  CPU and RSS are directional observations for this trial.
- The Rust binary is the archived 2298761a7 snapshot, not the current direct
  session implementation.

The sanitized, per-trial metrics and provenance are in
[`r118-release-comparison-2026-12-27.json`](r118-release-comparison-2026-12-27.json).

## Reproduction

Build the archived Rust release binary from commit `2298761a7` with Rust/Cargo
1.94.0 and its lockfile, then run the test-only harness from this repository
with the same options:

```sh
R118_REPO="$PWD"
mkdir -p /tmp/inngest-r118-2298761a7-src
git archive --format=tar 2298761a7 | tar -x -C /tmp/inngest-r118-2298761a7-src
cd /tmp/inngest-r118-2298761a7-src/rust
CARGO_TARGET_DIR=/tmp/inngest-r118-target-2298761a7-release \
  cargo +1.94.0 build --release --locked --bin inngest
cd "$R118_REPO"
sg docker -c 'python3 rust/scripts/r118_bench/run.py \
  --rust-binary /tmp/inngest-r118-target-2298761a7-release/release/inngest \
  --rust-revision 2298761a7725d0ea5b68be10602e62a99d9f2116 \
  --rust-cargo-lock /tmp/inngest-r118-2298761a7-src/rust/Cargo.lock \
  --rust-profile release --runs 16 --workers 8 --send-concurrency 4 \
  --repeats 3 --cpus 2 --memory 2g \
  --out rust/target/r118-reproduction-2026-12-27'
```
