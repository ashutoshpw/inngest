# R118 direct-worker release comparison

This archives three paired Go/Rust trials run on 2026-12-28. It is local,
bounded evidence for one workload, not a general performance claim.

## Workload and provenance

- Each trial sent 16 events with one `step.Run` per run, four concurrent senders,
  eight workers, and seed `inngest-r118-v1`. Each backend had two completed,
  output-validated warmup runs. Measured trials had 16 completed runs, 16 step
  bodies, 32 SDK requests, and zero errors, SDK errors, or retries.
- Both services, Valkey, and the SDK client had matching limits of 2 CPU and
  2 GiB. Service, Valkey, and SDK client were pinned to CPUs
  `1,3,4,7,9,13,14,15`, selected as distinct physical cores. The run started
  at 10:11:12 UTC with 1-minute host load 7.94 over 32 logical CPUs; a short
  `mpstat` sample showed 83.2% whole-host idle and 89.4% average idle on the
  selected CPUs. These are pre-run snapshots, not a full-run host profile.
- Rust binary SHA-256:
  `a7d789d9824fa042534b48f2646e25cc175e861ea8c8da98e74af5c27138800c`.
  Go binary SHA-256:
  `50ebb761fb0546a4bb4324a7c769386bce2a44ee4797f935c80928490b869b9b`.
- The tested source snapshot was
  `4f2eb28e63c94d2d1ca18e4208229a06ba1cb8bd`. Archive-time repository HEAD is
  `9c255c2f3045d6d30072689dddca550dc5087004`; the benchmark binary predates
  that later HEAD. Rust used release mode and Rust/Cargo 1.94.0. Go used Go
  1.26.12. Docker server was 28.3.2 and Valkey was 8.0.3. Exact image digests,
  all per-trial latencies, CPU seconds, and peak RSS are in the adjacent JSON.

## Results

Medians across the three trials:

| Backend | Wall ms | Runs/s | Run p50 ms | Run p95 ms | SDK p50 ms | SDK p95 ms | CPU seconds | Peak RSS MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Go | 182.673 | 87.588 | 115.711 | 181.510 | 0.119 | 0.203 | 0.140 | 109.375 |
| Rust direct | 794.428 | 20.140 | 486.054 | 725.436 | 0.141 | 0.221 | 0.570 | 37.384 |

Trial wall times were Go `170.897, 232.596, 182.673 ms` and Rust
`1140.120, 794.428, 606.972 ms`. Rust per-run completion samples show clusters
near 200 ms boundaries in two trials (for example 214/410/560/705 ms in trial
2). SDK call p50 differs by only 0.022 ms between backends, so the benchmark
points to work outside the SDK request as the main latency area. The artifact
has no internal stage spans, so this does not prove which source path accounts
for the gap.

Resource sampling ran every 100 ms against the host `/proc` counters for each
service container init PID. Go captured only 2-3 samples per trial; Rust
captured 7-11. CPU and peak RSS are directional observations.

## Performance investigation

The R118 harness passes `--tick 20` to both backends, so the direct queue
consumer runs at 20 ms for this comparison. The Rust direct scheduler still
has a fixed 200 ms idle poll (`DISPATCH_POLL_INTERVAL` in `lifecycle.rs`).
This is consistent with the observed ~200 ms latency clusters, though the
benchmark does not include internal timestamps that prove causation. A bounded
next experiment is to instrument enqueue/claim/SDK-start monotonic timestamps
in the direct test harness, then compare the existing 200 ms cadence with a
20 ms cadence using the same fixed binary/workload and matched quotas. Keep
recovery cadence separate from the hot schedule wake path; do not lower retry,
timeout, or recovery intervals as a proxy. Preserve an idle-load measurement
and run the paired three-trial matrix before adopting a cadence change.

## Limitations

This is one host, three trial pairs, and a 16-run one-step workload. CPU
affinity was pinned but other host activity was not eliminated. The backends
use different SQLite drivers. Run latency ends at GraphQL `run.endedAt` after
both run and root trace report completion; the wall interval closes before
output/trace validation. Percentiles use linear interpolation at position
`p * (n - 1)`, and reported p50/p95 are medians of the per-trial percentiles.

The companion JSON is sanitized: it retains exact binary/source/image hashes,
aggregate and per-trial measurements, but omits run IDs and local log paths.
